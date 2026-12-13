"""The lookup (spec L2-M3-S09 §6.8; D5, D6, D7, D10, D29): a bounded loop in which the model picks MCP reads, then
answers.

Each step is one forced `lookup_step` call through `LLMClient.structured` whose `calls` are a union of one pick model
per tool. Optional arguments are required-nullable, and `None` means "leave it out". The union is discriminated on
`tool` for validation only (owner hotfix 2026-11-29): S03's sanitizer renders the `oneOf` as `anyOf` and drops the
`discriminator` key, so the schema sent is the plain union's (§7 F8), while a bad pick's errors name its own tool
instead of all eleven and the one retry's note says what was wrong. The tool catalogue with each tool's purpose is a
trusted Python constant, offered as the catalogue ∩ `agent.yaml` `mcp.tools`; MCP's own descriptions never reach
instructions (D-250). The loop runs inside the node: at most `conversation.lookup.max_steps` steps of at most
`max_calls_per_step` reads, made sequentially in pick order through `Gateway.call` (D6). A step that picks nothing ends
it. Results reach the model only as data blocks; the answer streams as AnswerDelta. A `BudgetExhausted` from a step, a
read or the answer ends the turn with what it has (D7); after a tool-budget stop the model still answers. A free-scope
lookup records the containers its `list_containers` replies listed and ends with the cited looked-at segment (D10).
The one `ModelError` caught (D-281, amended by the owner's hotfix of 2026-11-29) is a step's `invalid_result` after its
retry: the loop stops and the model answers from what was read, with a general notice that says so; every other
`ModelError` propagates. The log carries ids, the turn number and counts only.
"""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Final, Literal, cast

from langchain_core.runnables import RunnableConfig
from pydantic import BaseModel, ConfigDict, Field

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import ConversationConfig
from sre_agent.config.prompts import Prompts
from sre_agent.conversation.answer import budget_segments, compose, limit_of
from sre_agent.conversation.history import (
    cited_ids,
    evidence_items,
    history_items,
    mark,
    request_input,
    trusted_context,
)
from sre_agent.conversation.inventory import (
    containers_block,
    hosts_from,
    looked_at_segment,
    merge_seen,
    offered_containers,
    seen_from,
)
from sre_agent.conversation.state import ConversationState, Seen
from sre_agent.gateway import BudgetExhausted, JsonValue, ToolReply
from sre_agent.gateway.scope import cache_key
from sre_agent.graph.context import node_context
from sre_agent.llm.client import node_model_role, node_prompt
from sre_agent.llm.errors import ModelError
from sre_agent.llm.request import DataBlock, Instructions, ModelRequest
from sre_agent.registry import REGISTRIES

MAX_ERROR_CHARS: Final = 300
STEP_INVALID_TEXT: Final = (
    "This lookup stopped early, when the model's next choice of reads was not valid, and answers with what it had."
)

Level = Literal["trace", "debug", "info", "warn", "error"]
ContainerState = Literal["created", "running", "paused", "restarting", "removing", "exited", "dead", "unknown"]
Stopped = Literal["", "steps", "budget", "invalid"]

log = logging.getLogger("sre_agent")


class PickBase(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ListHosts(PickBase):
    tool: Literal["list_hosts"]


class GetHost(PickBase):
    tool: Literal["get_host"]
    host: str


class ListContainers(PickBase):
    tool: Literal["list_containers"]
    host: str | None
    state: ContainerState | None
    include_removed: bool | None


class GetContainer(PickBase):
    tool: Literal["get_container"]
    container: str
    host: str | None


class GetContainerLogs(PickBase):
    tool: Literal["get_container_logs"]
    container: str
    host: str | None
    lines: int | None
    since: str | None
    until: str | None
    level: Level | None
    before: str | None
    after: str | None


class SearchContainerLogs(PickBase):
    tool: Literal["search_container_logs"]
    container: str
    query: str
    host: str | None
    limit: int | None
    level: Level | None
    since: str | None
    until: str | None
    before: str | None


class GetContainerStats(PickBase):
    tool: Literal["get_container_stats"]
    container: str
    host: str | None
    include_samples: bool | None


class GetContainerStatsHistory(PickBase):
    tool: Literal["get_container_stats_history"]
    container: str
    since: str
    host: str | None
    until: str | None
    points: int | None


class GetLogContext(PickBase):
    tool: Literal["get_log_context"]
    container: str
    cursor: str
    host: str | None
    lines_before: int | None
    lines_after: int | None


class GetLogHistogram(PickBase):
    tool: Literal["get_log_histogram"]
    container: str
    host: str | None
    since: str | None
    until: str | None
    buckets: int | None
    query: str | None
    level: Level | None


class SearchLogs(PickBase):
    tool: Literal["search_logs"]
    query: str
    host: str | None
    name: str | None
    compose_service: str | None
    limit: int | None
    level: Level | None
    since: str | None
    until: str | None


Pick = (
    ListHosts
    | GetHost
    | ListContainers
    | GetContainer
    | GetContainerLogs
    | SearchContainerLogs
    | GetContainerStats
    | GetContainerStatsHistory
    | GetLogContext
    | GetLogHistogram
    | SearchLogs
)


class LookupStep(BaseModel):
    """Choose the next MCP reads, or none to answer now."""

    calls: list[Annotated[Pick, Field(discriminator="tool")]]


@dataclass(frozen=True)
class ToolSpec:
    model: type[PickBase]
    purpose: str  # trusted text for lookup.j2 (docs/mcp.md §7's "Returns")


CATALOGUE: Final[Mapping[str, ToolSpec]] = {
    "list_hosts": ToolSpec(ListHosts, "every host you may view, with its status and its newest heartbeat"),
    "get_host": ToolSpec(GetHost, "one host's status and live Docker summary"),
    "list_containers": ToolSpec(ListContainers, "the containers on one host, or on every host, with their state"),
    "get_container": ToolSpec(GetContainer, "one container's details"),
    "get_container_logs": ToolSpec(
        GetContainerLogs, "one container's log lines, oldest first; since, until, before and after read the archive"
    ),
    "search_container_logs": ToolSpec(
        SearchContainerLogs, "the newest matches of a plain substring over one container's archived logs"
    ),
    "get_container_stats": ToolSpec(
        GetContainerStats, "one container's CPU, memory and network over the last five minutes or so"
    ),
    "get_container_stats_history": ToolSpec(
        GetContainerStatsHistory, "one container's recorded CPU, memory and network history between since and until"
    ),
    "get_log_context": ToolSpec(GetLogContext, "the archived lines around a cursor another read returned"),
    "get_log_histogram": ToolSpec(GetLogHistogram, "one container's archived line counts per time bucket"),
    "search_logs": ToolSpec(SearchLogs, "the matches of a plain substring in many containers' archives"),
}
INVENTORY: Final = frozenset({"list_hosts", "get_host", "list_containers"})  # D21


def offered_tools(mcp_tools: Mapping[str, Any]) -> list[str]:
    """The catalogue's tools that `agent.yaml` configures, in catalogue order."""
    return [name for name in CATALOGUE if name in mcp_tools]


def sanitize_picks(
    calls: Sequence[PickBase], offered: Sequence[str], max_calls: int
) -> tuple[list[tuple[str, dict[str, JsonValue]]], int]:
    """(the reads to make, in pick order; the number refused): an unoffered tool or a pick past `max_calls` is
    refused; a repeat of a kept read is dropped silently."""
    kept: list[tuple[str, dict[str, JsonValue]]] = []
    keys: set[str] = set()
    refused = 0
    for pick in calls:
        tool = str(getattr(pick, "tool", ""))
        if tool not in offered:
            refused += 1
            continue
        args = cast(dict[str, JsonValue], pick.model_dump(exclude={"tool"}, exclude_none=True))
        key = cache_key(tool, args)
        if key in keys:
            continue
        if len(kept) >= max_calls:
            refused += 1
            continue
        keys.add(key)
        kept.append((tool, args))
    return kept, refused


def error_block(reply: ToolReply, tool: str) -> DataBlock:
    """A failed read as the model sees it: its call id, the tool and the redacted error."""
    word = "busy" if reply.outcome == pb.TOOL_OUTCOME_BUSY else "error"
    return DataBlock(reply.call_id, f"{tool} {word}: {reply.error[:MAX_ERROR_CHARS]}")


def _blocks(
    state: ConversationState,
    ledger: Mapping[str, pb.Evidence],
    results: Sequence[str],
    errors: Sequence[DataBlock],
    seen: Sequence[Seen],
    cfg: ConversationConfig,
) -> list[DataBlock]:
    prefer = [*reversed(results), *cited_ids(state.turns, state.case_files)]
    blocks = [*evidence_items(ledger, prefer, cfg.evidence), *errors]
    offered = offered_containers(seen) if state.target is None else []
    if offered:
        blocks.append(containers_block(offered))
    return blocks


def lookup_request(
    prompts: Prompts,
    prompt: str,
    state: ConversationState,
    blocks: Sequence[DataBlock],
    cfg: ConversationConfig,
    now_ns: int,
    *,
    mode: Literal["step", "answer"],
    tools: Sequence[str] = (),
    steps_left: int = 0,
    stopped: Stopped = "",
) -> ModelRequest:
    """Pure: `lookup.j2` in `step` or `answer` mode, with trusted values only (D29)."""
    listed = [
        {
            "name": name,
            "purpose": CATALOGUE[name].purpose,
            "arguments": [f for f in CATALOGUE[name].model.model_fields if f != "tool"],
        }
        for name in tools
    ]
    context = {
        **trusted_context(state, now_ns),
        "mode": mode,
        "tools": listed,
        "max_calls": cfg.lookup.max_calls_per_step,
        "steps_left": steps_left,
        "stopped": stopped,
    }
    instructions = Instructions.from_prompt(prompts, prompt, **context)
    history = history_items(state.turns, state.summary, cfg.history)
    return ModelRequest(instructions, request_input(history, blocks, state.message, cfg.history.turn_chars))


@REGISTRIES.node("turn.lookup", needs={"streaming", "function_calling"})
async def lookup(state: ConversationState, config: RunnableConfig) -> dict[str, Any]:
    """`lookup`: model-picked reads in bounded steps, then a streamed answer (§6.8.3)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    loaded = ctx.require_config()
    llm = ctx.require_llm()
    role = node_model_role(config)
    prompt = node_prompt(config)
    if prompt is None:
        raise ValueError("lookup needs a prompt (graph.yaml prompt:)")
    node_id = str((config.get("metadata") or {})["langgraph_node"])
    cfg = loaded.agent.conversation
    offered = offered_tools(loaded.agent.mcp.tools)
    emit = get_stream_writer()
    scope = ctx.scope
    before = set(scope.ledger)

    results: list[str] = []  # evidence ids returned this turn, cache hits included, in order
    errors: list[DataBlock] = []
    looked: dict[str, str] = {}  # container id -> host id, first seen first
    looked_ids: list[str] = []  # inventory and container-scoped records
    hosts: list[tuple[str, str]] = []
    seen = list(state.seen)
    limit = ""
    stop: Stopped = ""
    steps = reads = refused = 0
    while True:
        if steps == cfg.lookup.max_steps:
            stop = "steps"
            break
        blocks = _blocks(state, scope.ledger, results, errors, seen, cfg)
        request = lookup_request(
            loaded.prompts,
            prompt,
            state,
            blocks,
            cfg,
            ctx.now_ns(),
            mode="step",
            tools=offered,
            steps_left=cfg.lookup.max_steps - steps,
        )
        try:
            step = (
                await llm.structured(
                    role,
                    request,
                    LookupStep,
                    name="lookup_step",
                    description=LookupStep.__doc__ or "",
                    budget=scope.budget,
                    emit=emit,
                )
            ).value
        except BudgetExhausted as exc:
            limit, stop = limit_of(exc), "budget"
            break
        except ModelError as exc:  # the step stayed invalid after its retry: answer from what was read (owner hotfix)
            if exc.reason != "invalid_result":
                raise
            stop = "invalid"
            break
        steps += 1
        picks, n = sanitize_picks(step.calls, offered, cfg.lookup.max_calls_per_step)
        refused += n
        if not picks:
            break
        for tool, args in picks:  # sequential, in pick order (D6)
            try:
                reply = await ctx.gateway.call(scope, tool, args, node_id=node_id, emit=emit)
            except BudgetExhausted as exc:
                limit, stop = limit_of(exc), "budget"
                break
            reads += 1
            results += [ev.evidence_id for ev in reply.evidence]
            if reply.outcome != pb.TOOL_OUTCOME_OK:
                errors.append(error_block(reply, tool))
                continue
            if tool == "list_containers":
                listed = seen_from(reply.data)
                seen = merge_seen(seen, listed)
                for s in listed:
                    looked.setdefault(s.container_id, s.host_id)
            if tool in ("list_hosts", "list_containers"):
                hosts += hosts_from(reply.data)
            for ev in reply.evidence:
                ref = ev.container
                if ref.container_id:
                    looked.setdefault(ref.container_id, ref.host_id)
                if (tool in INVENTORY or ref.container_id) and ev.evidence_id not in looked_ids:
                    looked_ids.append(ev.evidence_id)
        if limit:
            break

    blocks = _blocks(state, scope.ledger, results, errors, seen, cfg)
    request = lookup_request(loaded.prompts, prompt, state, blocks, cfg, ctx.now_ns(), mode="answer", stopped=stop)
    try:
        text = (await llm.text(role, request, budget=scope.budget, emit=emit, deltas=pb.AnswerDelta)).text
    except BudgetExhausted as exc:
        text = ""
        limit = limit or limit_of(exc)
    segments: list[str] = []
    if state.target is None:
        segment = looked_at_segment([(host, cid) for cid, host in looked.items()], hosts, seen, looked_ids)
        if segment is not None:
            segments.append(segment)
    segments += [mark(n, []) for n in state.notices]
    if stop == "invalid":
        segments.append(mark(STEP_INVALID_TEXT, []))
    if limit:
        segments += budget_segments(limit, [i for i in scope.ledger if i not in before])
    log.info(
        "lookup %s turn %d: %d steps, %d reads (%d refused), %d records, %d looked at, stopped %s",
        scope.conversation_id,
        state.number,
        steps,
        reads,
        refused,
        len(dict.fromkeys(results)),
        len(looked),
        stop or "done",
    )
    return {"draft": compose(text, segments), "limit": limit, "seen": seen}
