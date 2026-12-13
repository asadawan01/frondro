"""The turn runner (spec L2-M3-S09 §6.4; D3, D7, D13, D14, D15, D18): one turn of a conversation, for S08 to host.

`run_turn` opens the scope's turn, streams the compiled conversation graph on the LangGraph thread keyed by the
conversation id (`subgraphs=True`, so the investigation's events reach `emit`, §7 F1), forwards every custom event in
arrival order, writes the turn's closing state (history fold, case-file history) with one `aupdate_state(...,
as_node="check_answer")`, and emits the turn's one `AnswerReady` from the verified answer, last among S09's events.
It catches only `BudgetExhausted`, which only the investigation lets escape the graph: the turn then answers with the
records it read and says so (D7). Anything else, `ModelError` and `GatewayNotReady` included, propagates with the
scope's turn closed, no `AnswerReady` and no history record (D14, D18). S08 owns TurnStarted, UserMessage,
TurnFinished, Failed and Paused. `rebuild_scope` restores a conversation's ledger, gaps, call ids and budget usage from
its event log after a restart (D15); the cache is not restored (S02 D10). The log carries ids and counts only.
S08 resumes through `resume=` (spec L2-M3-S08 D11): from the last checkpoint when the thread already holds the turn,
skipping a close the thread already holds, with the turn's budget continued from its last BudgetTick.
"""

import logging
import re
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

from langchain_core.runnables import RunnableConfig

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.claims import Claim, answer_segments, rejected_event, verify_answer
from sre_agent.config.models import AgentConfig, ConversationConfig
from sre_agent.conversation.answer import budget_segments
from sre_agent.conversation.history import MAX_CASE_FILES, fold, record_of
from sre_agent.conversation.state import ConversationState
from sre_agent.gateway import BudgetExhausted, ConversationScope, Emit
from sre_agent.graph.context import NodeContext
from sre_agent.investigation.state import Subject

if TYPE_CHECKING:
    from langgraph.types import StreamMode

    from sre_agent.graph.compiler import CompiledGraph

HOST_ID: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
CLOSING_NODE: Final = "check_answer"

_CALL_ID: Final = re.compile(r"c(\d+)")

log = logging.getLogger("sre_agent")

Observe = Callable[[tuple[str, ...], str, Any], None]  # (namespace, mode, chunk) for each non-custom chunk


@dataclass(frozen=True)
class TurnInput:
    turn_id: str  # S08's
    number: int  # S08's (P02 D8), 1-based
    text: str  # the user's message, already bounded by S08
    target: Subject | None  # subject_of(conversation.context)


@dataclass(frozen=True)
class Resume:
    """S08's resume of a paused turn (spec L2-M3-S08 D11)."""

    tick: pb.BudgetTick | None  # the turn's last BudgetTick; None when it has none
    evidence: frozenset[str]  # the evidence ids this turn added before it stopped


@dataclass(frozen=True)
class TurnOutcome:
    state: pb.TurnState.ValueType  # TURN_STATE_COMPLETED or TURN_STATE_OVER_BUDGET
    route: str  # the outcome taken
    segments: tuple[pb.AnswerSegment, ...]  # exactly what AnswerReady carried
    limit: str  # "" or "<scope>.<metric>"


def turn_start(turn: TurnInput) -> dict[str, Any]:
    """The turn's input: exactly the per-turn keys. Every other key persists on the thread (§7 F2, gotcha 7)."""
    return {
        "number": turn.number,
        "message": turn.text,
        "target": turn.target,
        "route": None,
        "notices": [],
        "limit": "",
        "draft": "",
        "answer": [],
        "case_file": None,
    }


def close_update(
    state: ConversationState, answer: Sequence[Claim], limit: str, cfg: ConversationConfig
) -> dict[str, Any]:
    """The turn's closing state: the verified answer, the history fold and the case-file history."""
    record = record_of(state, answer, limit, cfg.history)
    turns, summary = fold(state.turns, state.summary, record, cfg.history)
    case_files = list(state.case_files)
    if state.case_file is not None:
        case_files = [*case_files, state.case_file][-MAX_CASE_FILES:]
    return {"answer": list(answer), "limit": limit, "turns": turns, "summary": summary, "case_files": case_files}


async def run_turn(
    compiled: "CompiledGraph",
    ctx: NodeContext,
    turn: TurnInput,
    *,
    emit: Emit,
    modes: Sequence["StreamMode"] = ("updates",),
    observe: Observe | None = None,
    resume: Resume | None = None,
) -> TurnOutcome:
    """Run one turn (§6.4.1). `compiled` must have a checkpointer; its absence is LangGraph's error. With `resume`
    (spec L2-M3-S08 D11) it continues a paused turn: nodes are at least once, so an interrupted node re-runs."""
    loaded = ctx.require_config()
    cfg: RunnableConfig = {
        "configurable": {"thread_id": ctx.scope.conversation_id},
        "recursion_limit": compiled.recursion_limit,
    }
    before = set(ctx.scope.ledger) - (resume.evidence if resume is not None else frozenset())
    ctx.scope.begin_turn(turn.turn_id)
    if resume is not None and resume.tick is not None:
        ctx.scope.budget.resume_turn(resume.tick)
    try:
        inp: dict[str, Any] | None = turn_start(turn)
        if resume is not None:
            values = (await compiled.graph.aget_state(cfg)).values
            if values and ConversationState.model_validate(values).number == turn.number:
                inp = None  # continue from the last checkpoint; a crash before it starts the turn fresh
        exhausted: BudgetExhausted | None = None
        try:
            async for item in compiled.graph.astream(
                inp, cfg, stream_mode=["custom", *modes], subgraphs=True, context=ctx
            ):
                namespace, mode, chunk = cast(tuple[tuple[str, ...], str, Any], item)
                if mode == "custom":
                    emit(chunk)
                elif observe is not None:
                    observe(namespace, mode, chunk)
        except BudgetExhausted as exc:  # only the investigation's escapes the graph (D7)
            exhausted = exc
        state = ConversationState.model_validate((await compiled.graph.aget_state(cfg)).values)
        # The close was written before a crash (S09 R7): never fold the turn into the history twice.
        closed = resume is not None and bool(state.turns) and state.turns[-1].number == turn.number
        if exhausted is None:
            answer, limit = list(state.answer), state.limit
        else:
            limit = f"{exhausted.scope}.{exhausted.metric}"
            new = [i for i in ctx.scope.ledger if i not in before]
            answer, dropped = verify_answer(" ".join(budget_segments(limit, new)), ctx.scope.ledger)
            for r in dropped:
                emit(rejected_event(r))
        if not closed:
            update = close_update(state, answer, limit, loaded.agent.conversation)
            await compiled.graph.aupdate_state(cfg, update, as_node=CLOSING_NODE)
        segments = answer_segments(answer)
        emit(pb.AnswerReady(segments=segments))
    finally:
        ctx.scope.end_turn()
    route = state.route.outcome if state.route is not None else "answer"
    outcome = pb.TURN_STATE_OVER_BUDGET if limit else pb.TURN_STATE_COMPLETED
    log.info(
        "turn %s %d: %s via %s, %d segments (%d general)",
        ctx.scope.conversation_id,
        turn.number,
        "over_budget" if limit else "completed",
        route,
        len(segments),
        sum(1 for s in segments if s.general),
    )
    return TurnOutcome(outcome, route, tuple(segments), limit)


def subject_of(context: pb.ConversationContext | None) -> Subject | None:
    """The conversation's target, or None for free scope (§6.4.3). ValueError for a container without a range, a
    host id outside HOST_ID, or values Subject refuses; S08 maps it to INVALID_ARGUMENT at CreateConversation."""
    if context is None or not context.HasField("container"):
        return None
    c = context.container
    if not c.container_id or not context.HasField("range"):
        raise ValueError("a conversation context needs a container id and a range")
    if HOST_ID.fullmatch(c.host_id) is None:
        raise ValueError(f"host id must match {HOST_ID.pattern}")
    return Subject(
        host_id=c.host_id,
        container_id=c.container_id,
        start_unix_nano=context.range.start_unix_nano,
        end_unix_nano=context.range.end_unix_nano,
    )


def rebuild_scope(
    conversation_id: str,
    agent: AgentConfig,
    events: Iterable[pb.ConversationEvent],
    *,
    clock: Callable[[], float] = time.monotonic,
) -> ConversationScope:
    """Pure over the event log (§6.4.4): the ledger, the gaps, the next call id and the conversation's budget usage."""
    evidence: list[pb.Evidence] = []
    gaps: list[pb.Gap] = []
    calls = 0
    tick: pb.BudgetTick | None = None
    for event in events:
        kind = event.WhichOneof("kind")
        if kind == "evidence_added":
            ev = pb.Evidence()
            ev.CopyFrom(event.evidence_added.evidence)
            evidence.append(ev)
        elif kind == "gap_found":
            gap = pb.Gap()
            gap.CopyFrom(event.gap_found.gap)
            gaps.append(gap)
        elif kind == "tool_call":
            m = _CALL_ID.fullmatch(event.tool_call.call_id)
            if m is not None:
                calls = max(calls, int(m.group(1)))
        elif kind == "budget_tick":
            tick = event.budget_tick
    scope = ConversationScope(
        conversation_id, agent.budgets, agent.mcp.cache, clock=clock, evidence=evidence, gaps=gaps, calls=calls
    )
    if tick is not None:
        scope.budget.restore(tick.conversation)
    return scope
