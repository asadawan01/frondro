"""Helpers for the differential tests (spec L2-M3-S06 §10.2, D27): the committed catalog, playbooks and prompt with the
differential fixture graph, compiled with the real S05 and S06 functions; S06's overlay scripted before a scenario; a
run context with the fake model; and one run of the `investigate` subgraph, kept as its events and node updates.
S07 (spec L2-M3-S07 §6.14, D23): `graph="committed"` runs the committed graph with the production registries, and
`data_blocks` reads a request's data blocks."""

import json
import re
import shutil
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final, Literal

from google.protobuf.message import Message
from llmfake import FakeOpenAI, Json, Reply, Sleeps
from mcpfake import Clock, FakeMcp, make_token, ready
from mcpfake import Reply as McpReply
from reconkit import Scenario, load_scenario
from reconkit import script as script_scenario

from sre_agent.config import load_and_compile
from sre_agent.config.loader import LoadedConfig
from sre_agent.gateway import ConversationScope, Gateway
from sre_agent.graph.context import NodeContext
from sre_agent.investigation import signals
from sre_agent.investigation.diagnostics import DIAGNOSTICS
from sre_agent.investigation.state import InvestigationState
from sre_agent.registry import Registries, production_registries

TESTS: Final = Path(__file__).parent
APP: Final = TESTS.parent
FIXTURES: Final = TESTS / "fixtures" / "differential"
QUESTION: Final = "Why did the api container's memory climb to its limit?"
S05_S06_NODES: Final = (
    "intake.frame",
    "recon.evidence_pack",
    "recon.fetch",
    "signals.detect",
    "llm.hypothesize",
    "tests.rank_by_split",
    "analysts.dispatch",
    "analysts.run",
    "beliefs.update",
)
_DATA: Final = re.compile(r'<data id="([^"]+)">\n(.*?)\n</data>', re.DOTALL)


def differential_config(
    tmp_path: Path, *, edit: Callable[[Path], None] | None = None, graph: Path = FIXTURES / "graph.yaml"
) -> Path:
    """The committed agent.yaml, hypotheses, playbooks and prompts, plus `graph` (the fixture), in tmp_path/config."""
    config = tmp_path / "config"
    config.mkdir()
    shutil.copy(APP / "config" / "agent.yaml", config / "agent.yaml")
    for directory in ("hypotheses", "playbooks", "prompts"):
        shutil.copytree(APP / "config" / directory, config / directory)
    shutil.copy(graph, config / "graph.yaml")
    if edit is not None:
        edit(config)
    return config


def differential_subgraph(
    config_dir: Path, stub_registries: Callable[..., Registries], calls: list[str], **stubs: Any
) -> tuple[Any, int, LoadedConfig]:
    """The fixture graph's `investigate` body over the production S05/S06 entries (needs kept), and the config."""
    reg = stub_registries(calls, **stubs)
    prod = production_registries()
    for name in S05_S06_NODES:
        node = prod.nodes.get(name)
        assert node is not None, name
        reg.node(name, needs=node.needs)(node.fn)
    router = prod.routers.get("tests.after_plan")
    assert router is not None
    reg.router(router.name, outcomes=router.outcomes)(router.fn)
    reg.state("investigation.v1")(InvestigationState)
    for name, fn in signals.SIGNALS.items():
        reg.signal(name)(fn)
    for name, d in DIAGNOSTICS.items():
        reg.diagnostic(name)(d.fn)
    loaded, compiled = load_and_compile(config_dir, reg)
    return dict(compiled.graph.get_subgraphs())["investigate"], compiled.recursion_limit, loaded


def committed_subgraph(config_dir: Path) -> tuple[Any, int, LoadedConfig]:
    """The committed graph's `investigate` body over the production registries (S07 D23), and the config."""
    loaded, compiled = load_and_compile(config_dir, production_registries())
    return dict(compiled.graph.get_subgraphs())["investigate"], compiled.recursion_limit, loaded


def data_blocks(body: Json) -> dict[str, str]:
    """Every data block of a recorded request body's input, id -> text (the S03 rendering, llm/request.py:144)."""
    texts = [item["content"] for item in body["input"] if isinstance(item.get("content"), str)]
    return {m.group(1): m.group(2) for text in texts for m in _DATA.finditer(text)}


def overlay(name: str) -> list[dict[str, Any]]:
    replies: list[dict[str, Any]] = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))["replies"]
    return replies


def script(fake: FakeMcp, scenario: Scenario, replies: Sequence[dict[str, Any]]) -> None:
    """S06's replies first (§7 gotcha 1: FakeMcp serves the first script whose `when` matches), then the scenario's."""
    for reply in replies:
        fake.script(reply["tool"], McpReply(reply["result"]), when=reply["when"])
    script_scenario(fake, scenario)


async def context(loaded: LoadedConfig, gateway: Gateway, scenario: Scenario, model: FakeOpenAI) -> NodeContext:
    """A scope with an open turn, a ready client on the fake model, the scenario's clock and the loaded config."""
    scope = ConversationScope("conv-s06", loaded.agent.budgets, loaded.agent.mcp.cache)
    scope.begin_turn("t1")
    model.listed = list(loaded.agent.providers.openai_api_key.models.values())
    client = model.client(loaded.agent, sleep=Sleeps(), clock=Clock())
    assert (await client.check()).ready
    return NodeContext(gateway, scope, now_ns=lambda: scenario.now_ns, llm=client, config=loaded)


@dataclass
class Trace:
    """One run: the final state, the custom events, and each node update with the event count when it streamed."""

    final: dict[str, Any] = field(default_factory=dict)
    events: list[Message] = field(default_factory=list)
    steps: list[tuple[str, Any, int]] = field(default_factory=list)

    @property
    def visits(self) -> list[str]:
        return [node for node, _, _ in self.steps]


async def run(subgraph: Any, limit: int, start: dict[str, Any], ctx: NodeContext, trace: Trace) -> None:
    """Stream the subgraph into `trace` (kept even when the run raises)."""
    async for mode, chunk in subgraph.astream(
        start, {"recursion_limit": limit}, stream_mode=["custom", "values", "updates"], context=ctx
    ):
        if mode == "custom":
            trace.events.append(chunk)
        elif mode == "values":
            trace.final = chunk
        else:
            trace.steps += [(node, update, len(trace.events)) for node, update in chunk.items()]


@dataclass
class Investigation:
    """A scenario with S06's overlay, the fake model scripted with `model`, run once (spec §10.2). With
    `graph="committed"`, the committed graph runs with the production registries and `stubs` are ignored."""

    tmp_path: Path
    stub_registries: Callable[..., Registries]
    model: Sequence[Reply]
    scenario: str = "memory_to_limit"
    question: str = QUESTION
    edit: Callable[[Path], None] | None = None
    stubs: dict[str, Any] = field(default_factory=dict)
    graph: Literal["fixture", "committed"] = "fixture"
    llm: FakeOpenAI = field(default_factory=FakeOpenAI)
    mcp: FakeMcp = field(default_factory=lambda: FakeMcp(make_token()))
    trace: Trace = field(default_factory=Trace)
    calls: list[str] = field(default_factory=list)
    loaded: LoadedConfig = field(init=False)
    ctx: NodeContext = field(init=False)

    async def go(self) -> "Investigation":
        if self.graph == "committed":
            config_dir = differential_config(self.tmp_path, edit=self.edit, graph=APP / "config" / "graph.yaml")
            subgraph, limit, self.loaded = committed_subgraph(config_dir)
        else:
            config_dir = differential_config(self.tmp_path, edit=self.edit)
            subgraph, limit, self.loaded = differential_subgraph(
                config_dir, self.stub_registries, self.calls, **self.stubs
            )
        found = load_scenario(self.scenario)
        script(self.mcp, found, overlay(self.scenario))
        self.llm.script(*self.model)
        failure: Exception | None = None
        async with ready(self.loaded.agent.mcp, self.mcp, self.tmp_path) as gateway:
            self.ctx = await context(self.loaded, gateway, found, self.llm)
            start = {"subject": found.subject.model_dump(), "question": self.question}
            try:
                await run(subgraph, limit, start, self.ctx, self.trace)
            except Exception as exc:  # raised outside the gateway's task group, so it is not wrapped in a group
                failure = exc
        if failure is not None:
            raise failure
        return self

    @property
    def scope(self) -> ConversationScope:
        return self.ctx.scope
