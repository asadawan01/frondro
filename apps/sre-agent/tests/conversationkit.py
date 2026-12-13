"""Helpers for the conversation tests (spec L2-M3-S09 §6.15, D27): the committed configuration with the production
registries and an in-memory checkpointer, the scenario's MCP scripts with S06's overlay, one gateway and one fake-model
client shared across turns, a clock that never moves, and one `TurnTrace` per turn run through `run_turn`. Evidence
ids are runtime facts, so replies that cite them are computed from the request (S07 D23)."""

import re
from collections.abc import Callable, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

from differentialkit import APP, data_blocks, differential_config, overlay
from differentialkit import script as script_overlay
from langgraph.checkpoint.memory import InMemorySaver
from llmfake import FakeOpenAI, Json, Reply, Sleeps, call, computed
from mcpfake import Clock, Events, FakeMcp, fixture, make_token, ready
from mcpfake import Reply as McpReply
from reconkit import load_scenario, ns

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config import load_and_compile
from sre_agent.config.loader import LoadedConfig
from sre_agent.conversation.lookup import CATALOGUE
from sre_agent.conversation.runner import TurnInput, TurnOutcome, run_turn
from sre_agent.conversation.state import ConversationState
from sre_agent.gateway import ConversationScope
from sre_agent.graph.compiler import CompiledGraph
from sre_agent.graph.context import NodeContext
from sre_agent.investigation.state import Subject
from sre_agent.registry import production_registries

NOW: Final = "2026-11-26T12:00:00Z"
CONVERSATION: Final = "conv-s09"
NEAR_LIMIT: Final = "memory.near_limit |"


@dataclass
class TurnTrace:
    """One turn: its events, its outcome or the exception it raised, the model posts, the MCP requests it caused and
    the non-custom stream chunks."""

    events: Events = field(default_factory=Events)
    outcome: TurnOutcome | None = None
    error: Exception | None = None
    posts: list[Json] = field(default_factory=list)
    requests: int = 0
    updates: list[tuple[tuple[str, ...], Any]] = field(default_factory=list)

    def of[T](self, kind: type[T]) -> list[T]:
        return [e for e in self.events if isinstance(e, kind)]


@dataclass
class Chat:
    """A conversation over the committed graph (§6.15); use as `async with Chat(...) as chat`."""

    tmp_path: Path
    target: Subject | None
    scenario: str | None = "memory_to_limit"
    edit: Callable[[Path], None] | None = None
    llm: FakeOpenAI = field(default_factory=FakeOpenAI)
    mcp: FakeMcp = field(default_factory=lambda: FakeMcp(make_token()))
    loaded: LoadedConfig = field(init=False)
    compiled: CompiledGraph = field(init=False)
    ctx: NodeContext = field(init=False)
    _stack: AsyncExitStack = field(init=False, default_factory=AsyncExitStack)
    _number: int = field(init=False, default=0)

    async def __aenter__(self) -> "Chat":
        config_dir = differential_config(self.tmp_path, edit=self.edit, graph=APP / "config" / "graph.yaml")
        self.loaded, self.compiled = load_and_compile(config_dir, production_registries(), checkpointer=InMemorySaver())
        now = ns(NOW)
        if self.scenario is not None:
            found = load_scenario(self.scenario)
            script_overlay(self.mcp, found, overlay(self.scenario))
            now = found.now_ns
        self.mcp.script("get_container_stats", McpReply(fixture("get_container_stats.sampled")))
        gateway = await self._stack.enter_async_context(ready(self.loaded.agent.mcp, self.mcp, self.tmp_path))
        self.llm.listed = list(self.loaded.agent.providers.openai_api_key.models.values())
        client = self.llm.client(self.loaded.agent, sleep=Sleeps(), clock=Clock())
        assert (await client.check()).ready
        agent = self.loaded.agent
        scope = ConversationScope(CONVERSATION, agent.budgets, agent.mcp.cache, clock=Clock())
        self.ctx = NodeContext(gateway, scope, now_ns=lambda: now, llm=client, config=self.loaded)
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self._stack.aclose()

    @property
    def scope(self) -> ConversationScope:
        return self.ctx.scope

    async def turn(self, text: str) -> TurnTrace:
        self._number += 1
        trace = TurnTrace()
        posts, requests = len(self.llm.posts()), self.mcp.calls()

        def observe(namespace: tuple[str, ...], mode: str, chunk: Any) -> None:
            trace.updates.append((namespace, chunk))

        turn = TurnInput(f"t{self._number}", self._number, text, self.target)
        try:
            trace.outcome = await run_turn(self.compiled, self.ctx, turn, emit=trace.events, observe=observe)
        except Exception as exc:  # captured for the test to assert on, never re-raised
            trace.error = exc
        trace.posts = [p.json for p in self.llm.posts()[posts:] if p.json is not None]
        trace.requests = self.mcp.calls() - requests
        return trace

    async def snapshot(self) -> Any:
        return await self.compiled.graph.aget_state({"configurable": {"thread_id": CONVERSATION}})

    async def state(self) -> ConversationState:
        return ConversationState.model_validate((await self.snapshot()).values)


def route_reply(route: str, reason: str, container: str = "") -> Reply:
    return call("choose_route", {"route": route, "reason": reason, "container": container})


def pick(tool: str, **args: Any) -> Json:
    """A pick with every field of its model, None for the ones not given (strict schemas have no defaults)."""
    fields = [f for f in CATALOGUE[tool].model.model_fields if f != "tool"]
    return {"tool": tool, **{f: args.get(f) for f in fields}}


def step_reply(*picks: Json) -> Reply:
    return call("lookup_step", {"calls": list(picks)})


def dispatch(**by_name: Reply) -> Reply:
    """A reply chosen by the request's function name ("text" when it has none): for a run whose number of model calls
    is a runtime fact."""

    def choose(body: Json) -> Reply:
        tools = body.get("tools") or []
        return by_name[tools[0]["name"] if tools else "text"]

    return computed(choose)


def block_id(body: Json, prefix: str) -> str:
    """The id of the one data block whose text starts with `prefix`."""
    (found,) = [i for i, text in data_blocks(body).items() if text.startswith(prefix)]
    return found


def case_file_writer(
    extra: Sequence[tuple[str, list[str]]] = (), steps: Sequence[str] = (), seen: dict[str, str] | None = None
) -> Reply:
    """The kit's computed `case_file` reply (after S07's T1 writer): one valid near-limit timeline entry, then `extra`
    as (text, ids) at the same time, and `steps`. `seen` receives the near-limit id, its time and the valid text."""

    def writer(body: Json) -> Reply:
        n = block_id(body, NEAR_LIMIT)
        _, span, excerpt = data_blocks(body)[n].split(" | ", 2)
        when = span.split(" to ")[0]
        pct = re.search(r"\((\d+(?:\.\d+)?)%\)", excerpt)
        assert pct is not None, excerpt
        valid = f"Memory passed 90% of its limit and peaked at {pct.group(1)}%."
        if seen is not None:
            seen.update(n=n, t=when, valid=valid)
        timeline = [{"time": when, "text": valid, "evidence_ids": [n]}]
        timeline += [{"time": when, "text": text, "evidence_ids": ids} for text, ids in extra]
        return call("case_file", {"timeline": timeline, "next_steps": list(steps)})

    return computed(writer)


def tool_calls(events: Sequence[Any]) -> list[pb.ToolCall]:
    return [e for e in events if isinstance(e, pb.ToolCall)]
