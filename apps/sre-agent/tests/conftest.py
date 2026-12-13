"""Shared fixtures (spec L2-M3-S01 §10; L2-M3-S03 D13): a copy of the valid fixture configuration, fresh registries
of stub functions (so production placeholders never reach a fixture check), and the autouse network guard."""

import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import httpx2
import pytest
from langchain_core.runnables import RunnableConfig
from pydantic import Field

from sre_agent.config import load_config
from sre_agent.config.models import AgentConfig
from sre_agent.graph.state import GraphState
from sre_agent.graph.turn import ROUTE_OUTCOMES
from sre_agent.registry import Registries, production_registries

FIXTURE_CONFIG = Path(__file__).parent / "fixtures" / "config"


class StubConversation(GraphState):
    pass


class StubInvestigation(GraphState):
    items: list[int] = Field(default_factory=lambda: [1, 2])


def _done(state: Any) -> str:
    return "done"


def _investigate(state: Any) -> str:
    return "investigate"


def _stub_registries(
    calls: list[str],
    *,
    after_verify: Callable[[Any], str] = _done,
    turn: Callable[[Any], str] = _investigate,
    noop: Callable[..., Any] | None = None,
) -> Registries:
    reg = Registries()

    def record(state: Any, config: RunnableConfig) -> None:
        calls.append(config["metadata"]["langgraph_node"])

    for name in ("stub.choose", "stub.record"):
        reg.node(name)(record)
    reg.node("stub.noop")(noop or record)
    reg.node("stub.think", needs={"function_calling"})(record)
    reg.router("stub.turn", outcomes=ROUTE_OUTCOMES, turn=True)(turn)
    reg.router("stub.plain3", outcomes=ROUTE_OUTCOMES)(lambda state: "investigate")
    reg.router("stub.after_verify", outcomes={"done", "again", "give_up"})(after_verify)
    reg.state("stub.conversation")(StubConversation)
    reg.state("stub.investigation")(StubInvestigation)
    for name in ("stub.signal_a", "stub.signal_b"):
        reg.signal(name)(_done)
    reg.diagnostic("stub.check_a")(_done)
    return reg


# The environment an OpenAI client could read (spec L2-M3-S03 D13): no test sees a developer's key or provider.
SCRUBBED_ENV = (
    "OPENAI_API_KEY",
    "OPENAI_API_KEY_FILE",
    "OPENAI_BASE_URL",
    "OPENAI_ORG_ID",
    "OPENAI_PROJECT_ID",
    "OPENAI_ADMIN_KEY",
    "OPENAI_LOG",
    "SRE_AGENT_CHATGPT_CREDENTIALS_FILE",
    "SRE_LLM_PROVIDER",
)
LOOPBACK = frozenset({"127.0.0.1", "localhost", "::1"})


@pytest.fixture(autouse=True)
def blocked_requests(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """No test reaches a host outside the loopback (D13): the real httpx2/httpx transports record and refuse it.
    In-process transports (MockTransport, ASGITransport) are untouched. Returns `<METHOD> <host><path>` per refusal."""
    for key in SCRUBBED_ENV:
        monkeypatch.delenv(key, raising=False)
    blocked: list[str] = []

    def allowed(method: str, host: str, path: str) -> bool:
        if host in LOOPBACK:
            return True
        blocked.append(f"{method} {host}{path}")
        return False

    real2_async = httpx2.AsyncHTTPTransport.handle_async_request
    real2_sync = httpx2.HTTPTransport.handle_request
    real1_async = httpx.AsyncHTTPTransport.handle_async_request
    real1_sync = httpx.HTTPTransport.handle_request

    async def guard2_async(self: httpx2.AsyncHTTPTransport, request: httpx2.Request) -> httpx2.Response:
        if not allowed(request.method, request.url.host, request.url.path):
            raise httpx2.ConnectError("refused by the test network guard", request=request)
        return await real2_async(self, request)

    def guard2_sync(self: httpx2.HTTPTransport, request: httpx2.Request) -> httpx2.Response:
        if not allowed(request.method, request.url.host, request.url.path):
            raise httpx2.ConnectError("refused by the test network guard", request=request)
        return real2_sync(self, request)

    async def guard1_async(self: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        if not allowed(request.method, request.url.host, request.url.path):
            raise httpx.ConnectError("refused by the test network guard", request=request)
        return await real1_async(self, request)

    def guard1_sync(self: httpx.HTTPTransport, request: httpx.Request) -> httpx.Response:
        if not allowed(request.method, request.url.host, request.url.path):
            raise httpx.ConnectError("refused by the test network guard", request=request)
        return real1_sync(self, request)

    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", guard2_async)
    monkeypatch.setattr(httpx2.HTTPTransport, "handle_request", guard2_sync)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", guard1_async)
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", guard1_sync)
    return blocked


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"  # the anyio pytest plugin's backend (spec L2-M3-S02 G8)


@pytest.fixture(scope="session")
def committed_agent() -> AgentConfig:
    """The committed agent.yaml, through the loader (spec L2-M3-S02 §10)."""
    return load_config(Path(__file__).resolve().parents[1] / "config", production_registries()).agent


@pytest.fixture
def config_dir(tmp_path: Path) -> Path:
    return Path(shutil.copytree(FIXTURE_CONFIG, tmp_path / "config"))


@pytest.fixture
def stub_registries() -> Callable[..., Registries]:
    return _stub_registries


Mutate = Callable[[Path, str, str, str], None]


def _mutate(root: Path, file: str, old: str, new: str) -> None:
    """Replace `old`, which must occur exactly once (so a defect row cannot silently stop applying)."""
    path = root / file
    text = path.read_text(encoding="utf-8")
    assert text.count(old) == 1, f"{old!r} occurs {text.count(old)} times in {file}"
    path.write_text(text.replace(old, new), encoding="utf-8", newline="\n")


@pytest.fixture
def mutate() -> Mutate:
    return _mutate
