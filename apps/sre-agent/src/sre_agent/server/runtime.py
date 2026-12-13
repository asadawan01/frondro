"""The runtime: one asyncio loop hosting the gRPC server, the turns, the heartbeat and retention (spec L2-M3-S08 §6.13;
D12, D13, D19, D22, D28; D-260 executed).

`Runtime` is an async context manager. On enter: the heartbeat task, the event log, the LangGraph saver (built inside
the running loop, §7 F7), the configuration compiled again with that saver (D12), the GetGraph layout, the host and
its recovery (D36), then the server with the secret check on every call, then the retention timer. On exit: stopping
is set, the server stops, the turn tasks are cancelled and awaited, and only then the saver and the store close (§7
gotcha 5). A stop appends nothing: the next start pauses what ran (D22). `serve` is the CLI's async body: the MCP
gateway and the LLM client run on the same loop (never two loops on one gateway), and SIGTERM/SIGINT stop it.
"""

import asyncio
import logging
import signal
import time
from collections.abc import Callable
from contextlib import AsyncExitStack
from pathlib import Path
from types import FrameType, TracebackType
from typing import TYPE_CHECKING, Final, Self

import anyio
from grpc import aio

from observability.sre.v1 import investigator_pb2 as pb
from observability.sre.v1 import investigator_pb2_grpc as pb_grpc
from sre_agent import heartbeat
from sre_agent.config import load_and_compile
from sre_agent.config.loader import LoadedConfig
from sre_agent.conversation.runner import run_turn
from sre_agent.gateway import Gateway
from sre_agent.llm.client import LLMClient
from sre_agent.registry import Registries
from sre_agent.server.checkpoints import open_saver
from sre_agent.server.host import Runner, TurnHost
from sre_agent.server.hub import Hub
from sre_agent.server.layout import graph_layout
from sre_agent.server.secret import SecretCheck
from sre_agent.server.service import Service
from sre_agent.server.store import Store

if TYPE_CHECKING:
    from sre_agent.graph.compiler import CompiledGraph

LISTEN: Final = "0.0.0.0:50051"  # inside the compose network, never published (invariant 10)
MAX_CONCURRENT_RPCS: Final = 256
SHUTDOWN_GRACE_S: Final = 2.0
RETENTION_INTERVAL_S: Final = 3600
CONVERSATIONS_FILE: Final = "conversations.sqlite"
CHECKPOINTS_FILE: Final = "checkpoints.sqlite"

log = logging.getLogger("sre_agent")


class BindError(Exception):
    """The listen address could not be bound."""

    def __init__(self, listen: str) -> None:
        super().__init__(f"cannot listen on {listen}")


class Runtime:
    port: int
    host: TurnHost
    loaded: LoadedConfig
    compiled: "CompiledGraph"
    graph: pb.Graph
    store: Store

    def __init__(
        self,
        *,
        state_dir: Path,
        config_dir: Path,
        registries: Registries,
        gateway: Gateway,
        llm: LLMClient,
        secret: bytes,
        listen: str,
        now_ns: Callable[[], int] = time.time_ns,
        monotonic_ns: Callable[[], int] = time.monotonic_ns,
        runner: Runner = run_turn,
    ) -> None:
        self._state_dir = state_dir
        self._config_dir = config_dir
        self._registries = registries
        self._gateway = gateway
        self._llm = llm
        self._secret = secret
        self._listen = listen
        self._now_ns = now_ns
        self._monotonic_ns = monotonic_ns
        self._runner = runner
        self._stack = AsyncExitStack()

    async def __aenter__(self) -> Self:
        stack = self._stack
        ok = False
        try:
            self._state_dir.mkdir(parents=True, exist_ok=True)
            beating = asyncio.create_task(heartbeat.arun(self._state_dir))
            stack.push_async_callback(_cancel, beating)
            self.store = Store.open(self._state_dir / CONVERSATIONS_FILE, now_ns=self._now_ns)
            stack.callback(self.store.close)
            saver = await open_saver(self._state_dir / CHECKPOINTS_FILE, self._registries)
            stack.push_async_callback(saver.conn.close)
            self.saver = saver
            self.loaded, self.compiled = load_and_compile(self._config_dir, self._registries, checkpointer=saver)
            self.graph = graph_layout(self.loaded.graph, self.loaded.digest)
            hub = Hub()
            self.host = TurnHost(
                store=self.store,
                hub=hub,
                loaded=self.loaded,
                compiled=self.compiled,
                gateway=self._gateway,
                llm=self._llm,
                saver=saver,
                runner=self._runner,
                now_ns=self._now_ns,
                monotonic_ns=self._monotonic_ns,
            )
            stack.push_async_callback(self.host.stop)
            await self.host.recover()
            server = aio.server(interceptors=[SecretCheck(self._secret)], maximum_concurrent_rpcs=MAX_CONCURRENT_RPCS)
            pb_grpc.add_InvestigatorServiceServicer_to_server(
                Service(self.host, self.store, hub, self.graph, self._llm), server
            )
            try:
                self.port = server.add_insecure_port(self._listen)
            except RuntimeError as exc:
                raise BindError(self._listen) from exc
            await server.start()
            stack.push_async_callback(server.stop, SHUTDOWN_GRACE_S)
            stack.callback(self._set_stopping)
            retention = asyncio.create_task(self._retain())
            stack.push_async_callback(_cancel, retention)
            ok = True
        finally:
            if not ok:
                await stack.aclose()
        return self

    def _set_stopping(self) -> None:
        self.host.stopping = True

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Stop serving and close everything, in the order above; a second call does nothing."""
        await self._stack.aclose()

    async def _retain(self) -> None:
        while True:
            await asyncio.sleep(RETENTION_INTERVAL_S)
            await self.host.sweep()


async def _cancel(task: "asyncio.Task[None]") -> None:
    task.cancel()
    await asyncio.wait({task})


async def serve(
    *,
    state_dir: Path,
    config_dir: Path,
    listen: str,
    secret: bytes,
    registries: Registries,
    gateway: Gateway,
    llm: LLMClient,
) -> int:
    """The `serve` command's loop; returns its exit code once SIGTERM or SIGINT stopped it."""
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()

    # PID 1 ignores a signal left at its default disposition (no loop.add_signal_handler on Windows, gotcha 12).
    def on_signal(signum: int, frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(stop.set)

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    try:
        runtime = Runtime(
            state_dir=state_dir,
            config_dir=config_dir,
            registries=registries,
            gateway=gateway,
            llm=llm,
            secret=secret,
            listen=listen,
        )
        # Entered before the task group, so a start-up failure reaches the CLI as itself (exit 1, one line); the
        # gateway and the client run inside it, and the server and the turns stop before they do.
        async with runtime, anyio.create_task_group() as tg:
            tg.start_soon(gateway.run)
            tg.start_soon(llm.run)
            log.info(
                "sre-agent serve started: grpc on %s, at most %d turns, heartbeat every %.0fs",
                listen,
                runtime.host.bounds.max_running_turns,
                heartbeat.INTERVAL_S,
            )
            await stop.wait()
            await runtime.aclose()
            tg.cancel_scope.cancel()
    finally:
        with anyio.CancelScope(shield=True):
            await llm.aclose()
    log.info("sre-agent serve stopped")
    return 0
