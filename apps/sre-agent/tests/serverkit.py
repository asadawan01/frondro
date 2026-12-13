"""Helpers for the server tests (spec L2-M3-S08 §6.16, D34): an in-process `Runtime` on 127.0.0.1:0 over tmp_path
state, the committed graph with the production registries, `FakeMcp`/`FakeOpenAI` (and `FakeAuth` for the plan), an
authenticated `aio` stub, a graceful `restart`, and `ScriptedRunner`, a stand-in with run_turn's signature for the
host's own logic. The *Done when* legs use the real `run_turn`. The secret is built at runtime (S03 G11)."""

import secrets
import sqlite3
from collections import deque
from collections.abc import Callable, Iterable, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import anyio
from authfake import FakeAuth, credential_file
from differentialkit import APP, differential_config, overlay
from differentialkit import script as script_overlay
from google.protobuf.message import Message
from grpc import aio
from llmfake import FakeOpenAI, Sleeps
from mcpfake import Clock, FakeMcp, fixture, make_token, ready
from mcpfake import Reply as McpReply
from reconkit import load_scenario, ns

from observability.sre.v1 import investigator_pb2 as pb
from observability.sre.v1.investigator_pb2_grpc import InvestigatorServiceStub
from sre_agent.config import load_config
from sre_agent.config.loader import LoadedConfig
from sre_agent.conversation.runner import Resume, TurnInput, TurnOutcome, run_turn
from sre_agent.graph.context import NodeContext
from sre_agent.llm import LLMClient, PlanSession
from sre_agent.llm.plan.session import load_plan
from sre_agent.registry import production_registries
from sre_agent.server.host import Runner
from sre_agent.server.runtime import CONVERSATIONS_FILE, Runtime
from sre_agent.server.store import Store

if TYPE_CHECKING:
    from observability.sre.v1.investigator_pb2_grpc import InvestigatorServiceAsyncStub

SECRET: Final = secrets.token_hex(32)
DEADLINE_S: Final = 60.0  # a stream that never ends fails its test instead of hanging the suite
AUTH: Final = (("authorization", "Bearer " + SECRET),)
NOW: Final = "2026-11-26T12:00:00Z"


class Ticker:
    """The runtime's clock: the scenario's now, 1 µs later on each read, so event times are distinct; tests move it."""

    def __init__(self, now: int) -> None:
        self.now = now

    def __call__(self) -> int:
        self.now += 1_000
        return self.now


# --- ScriptedRunner (D34) -------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Step:
    emit: Message | None = None
    gate: anyio.Event | None = None
    error: BaseException | None = None
    chunk: dict[str, Any] | None = None  # a `tasks` chunk for observe, at the root namespace
    state: int = 0


def emit(message: Message) -> Step:
    return Step(emit=message)


def gate(event: anyio.Event) -> Step:
    return Step(gate=event)


def raise_(exc: BaseException) -> Step:
    return Step(error=exc)


def task(chunk: dict[str, Any]) -> Step:
    return Step(chunk=chunk)


def outcome(state: int) -> Step:
    return Step(state=state)


def answered(*before: Step) -> list[Step]:
    """A routed, answered, completed turn, with `before` between its RouteChosen and its AnswerReady."""
    return [
        emit(pb.RouteChosen(route=pb.ROUTE_ANSWER, reason="scripted")),
        *before,
        emit(pb.AnswerReady(segments=[pb.AnswerSegment(text="Done.", general=True)])),
        outcome(pb.TURN_STATE_COMPLETED),
    ]


@dataclass
class Received:
    turn: TurnInput
    ledger: list[str]
    resume: Resume | None
    scope: object


class ScriptedRunner:
    """run_turn's signature; each call plays the next script (default: `answered()`), with the scope's turn open."""

    def __init__(self) -> None:
        self.scripts: deque[list[Step]] = deque()
        self.calls: list[Received] = []

    def script(self, *steps: Step) -> None:
        self.scripts.append(list(steps))

    async def __call__(
        self,
        compiled: Any,
        ctx: NodeContext,
        turn: TurnInput,
        *,
        emit: Callable[[Message], None],
        modes: Sequence[str] = (),
        observe: Any = None,
        resume: Resume | None = None,
    ) -> TurnOutcome:
        self.calls.append(Received(turn, list(ctx.scope.ledger), resume, ctx.scope))
        steps = self.scripts.popleft() if self.scripts else answered()
        ctx.scope.begin_turn(turn.turn_id)
        try:
            for step in steps:
                if step.emit is not None:
                    emit(step.emit)
                elif step.gate is not None:
                    await step.gate.wait()
                elif step.error is not None:
                    raise step.error
                elif step.chunk is not None:
                    observe((), "tasks", step.chunk)
                else:
                    return TurnOutcome(pb.TurnState.ValueType(step.state), "answer", (), "")
        finally:
            ctx.scope.end_turn()
        raise AssertionError("a script ends with outcome() or raise_()")


# --- the agent under test --------------------------------------------------------------------------------------------


@dataclass
class Agent:
    """A served agent over the committed graph; use as `async with Agent(tmp_path) as agent`."""

    tmp_path: Path
    scenario: str | None = None
    edit: Callable[[Path], None] | None = None
    llm: FakeOpenAI = field(default_factory=FakeOpenAI)
    mcp: FakeMcp = field(default_factory=lambda: FakeMcp(make_token()))
    plan: bool = False
    runner: Runner = run_turn
    loaded: LoadedConfig = field(init=False)
    client: LLMClient = field(init=False)
    clock: Ticker = field(init=False)
    runtime: Runtime = field(init=False)
    stub: "InvestigatorServiceAsyncStub" = field(init=False)
    _channel: aio.Channel = field(init=False)
    _stack: AsyncExitStack = field(init=False, default_factory=AsyncExitStack)

    @property
    def state_dir(self) -> Path:
        return self.tmp_path / "state"

    async def __aenter__(self) -> "Agent":
        self._config = differential_config(self.tmp_path, edit=self.edit, graph=APP / "config" / "graph.yaml")
        self.loaded = load_config(self._config, production_registries())
        now = ns(NOW)
        if self.scenario is not None:
            found = load_scenario(self.scenario)
            script_overlay(self.mcp, found, overlay(self.scenario))
            now = found.now_ns
        self.mcp.script("get_container_stats", McpReply(fixture("get_container_stats.sampled")))
        self.clock = Ticker(now)
        self._gateway = await self._stack.enter_async_context(ready(self.loaded.agent.mcp, self.mcp, self.tmp_path))
        agent = self.loaded.agent
        if self.plan:
            auth = FakeAuth()
            path = self.tmp_path / "plan" / "chatgpt-credentials.json"
            credential_file(path, auth)
            session = load_plan(path, http=auth.client())
            assert isinstance(session, PlanSession), session
            self.llm.listed, self.llm.plan = list(agent.providers.chatgpt_plan.models.values()), True
            self.client = self.llm.client(
                agent, provider="chatgpt_plan", credentials=session, sleep=Sleeps(), clock=Clock()
            )
        else:
            self.llm.listed = list(agent.providers.openai_api_key.models.values())
            self.client = self.llm.client(agent, sleep=Sleeps(), clock=Clock())
        assert (await self.client.check()).ready
        await self._open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self._close()
        await self.client.aclose()
        await self._stack.aclose()

    async def _open(self) -> None:
        self.runtime = Runtime(
            state_dir=self.state_dir,
            config_dir=self._config,
            registries=production_registries(),
            gateway=self._gateway,
            llm=self.client,
            secret=SECRET.encode(),
            listen="127.0.0.1:0",
            now_ns=self.clock,
            runner=self.runner,
        )
        await self.runtime.__aenter__()
        self._channel = aio.insecure_channel(f"127.0.0.1:{self.runtime.port}")
        self.stub = InvestigatorServiceStub(self._channel)

    async def _close(self) -> None:
        await self._channel.close()
        await self.runtime.aclose()

    async def restart(self, between: Callable[[sqlite3.Connection], None] | None = None) -> None:
        """Stop gracefully, optionally edit the stopped event log (store surgery), then start again on the same
        state."""
        await self._close()
        if between is not None:
            conn = sqlite3.connect(self.state_dir / CONVERSATIONS_FILE, isolation_level=None)
            try:
                between(conn)
            finally:
                conn.close()
        await self._open()

    def append(self, conversation_id: str, turn_id: str, message: Message) -> None:
        """Store surgery while stopped: append through the store only (no order check, no hub)."""
        store = Store.open(self.state_dir / CONVERSATIONS_FILE, now_ns=self.clock)
        try:
            store.append(conversation_id, turn_id, message)
        finally:
            store.close()

    # --- calls ---------------------------------------------------------------------------------------------------

    async def create(self, context: pb.ConversationContext | None = None) -> str:
        reply = await self.stub.CreateConversation(pb.CreateConversationRequest(context=context), metadata=AUTH)
        return reply.conversation.conversation_id

    async def send(self, conversation_id: str, text: str) -> list[pb.ConversationEvent]:
        """One turn's SendMessage stream, read to its end."""
        call = self.stub.SendMessage(pb.SendMessageRequest(conversation_id=conversation_id, text=text), metadata=AUTH)
        with anyio.fail_after(DEADLINE_S):
            return [r.event async for r in call]

    def attach(self, conversation_id: str, from_seq: int = 0) -> Any:
        return self.stub.Attach(pb.AttachRequest(conversation_id=conversation_id, from_seq=from_seq), metadata=AUTH)

    async def conversation(self, conversation_id: str) -> pb.GetConversationResponse:
        request = pb.GetConversationRequest(conversation_id=conversation_id)
        return await self.stub.GetConversation(request, metadata=AUTH)

    async def turn(self, conversation_id: str, turn_id: str = "t1") -> pb.Turn:
        (turn,) = [t for t in (await self.conversation(conversation_id)).turns if t.turn_id == turn_id]
        return turn

    def log(self, conversation_id: str) -> list[pb.ConversationEvent]:
        return self.runtime.store.all_events(conversation_id)


async def until(call: Any, done: Callable[[list[pb.ConversationEvent]], bool]) -> list[pb.ConversationEvent]:
    """Read a stream until `done(events so far)`, then cancel it."""
    events: list[pb.ConversationEvent] = []
    with anyio.fail_after(DEADLINE_S):
        async for reply in call:
            events.append(reply.event)
            if done(events):
                break
    call.cancel()
    return events


def finished(turn_id: str | None = None) -> Callable[[list[pb.ConversationEvent]], bool]:
    """A stream's stop condition: the (given) turn's TurnFinished arrived."""

    def done(events: list[pb.ConversationEvent]) -> bool:
        last = events[-1]
        return last.HasField("turn_finished") and turn_id in (None, last.turn_id)

    return done


def kinds(events: Iterable[pb.ConversationEvent]) -> list[str]:
    return [str(e.WhichOneof("kind")) for e in events]


def of(events: Iterable[pb.ConversationEvent], kind: str) -> list[Any]:
    return [getattr(e, kind) for e in events if e.WhichOneof("kind") == kind]
