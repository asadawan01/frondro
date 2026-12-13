"""Answers (spec L2-M3-S09 §6.7; D3, D7, D25, D29): composing a draft, the trusted notices, and the `answer` and
`brief` nodes.

Every route writes `draft` in the answer form (S07 D14) and the root's `check_answer` verifies it. `compose` closes the
model's unmarked trailing text with ` [general]` before Python appends its own segments (looked-at, notices, budget),
so the two never merge into one claim (D25). Notices and the over-budget text are trusted constants with no checkable
token (D29). `turn.answer` makes one writer call from the thread, or none after a router budget stop; a
`BudgetExhausted` from its call ends the turn with what it has and says so (D7). `turn.brief` renders the
investigation's case file into the draft with no model call (D3). No `except ModelError` (D-281). The log carries ids
and counts only.
"""

import logging
import re
from collections.abc import Mapping, Sequence
from typing import Any, Final

from langchain_core.runnables import RunnableConfig

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.claims import _MARKER, parse_answer
from sre_agent.config.models import ConversationConfig
from sre_agent.config.prompts import Prompts
from sre_agent.conversation.history import (
    case_blocks,
    cited_ids,
    evidence_items,
    history_items,
    mark,
    request_input,
    trusted_context,
)
from sre_agent.conversation.inventory import looked_at_segment
from sre_agent.conversation.state import ConversationState
from sre_agent.gateway import BudgetExhausted
from sre_agent.gateway.normalize import format_time_ns
from sre_agent.graph.context import node_context
from sre_agent.investigation.skeptic import support_ids
from sre_agent.investigation.state import CaseFileData, Contribution
from sre_agent.llm.client import node_model_role, node_prompt
from sre_agent.llm.request import DataMessage, Instructions, ModelRequest
from sre_agent.registry import REGISTRIES

NEEDS_CONTAINER_NOTICE: Final = "To investigate, name one of the containers listed here."
RANGE_NOTICE: Final = (
    "An investigation needs a container and a range that spans a few minutes and ends at least "
    "half a minute ago: name a longer or earlier range."
)
OVER_BUDGET_TEXT: Final = "This turn stopped at the {where} {what} budget and answers with what it had."
WHERE: Final[Mapping[str, str]] = {"turn": "turn's", "conversation": "conversation's"}
METRIC_TEXT: Final[Mapping[str, str]] = {
    "tool_calls": "tool-call",
    "model_calls": "model-call",
    "tokens": "token",
    "wall_time_ms": "time",
}
READ_TEXT: Final = "It read these records before it stopped."
MAX_BRIEF_IDS: Final = 6
MAX_READ_IDS: Final = 12

_ENDS_MARKED: Final = re.compile(_MARKER.pattern + r"[.,;:!?]*\Z")

log = logging.getLogger("sre_agent")


def compose(text: str, segments: Sequence[str]) -> str:
    """The model's text, closed with ` [general]` when it ends unmarked (D25), then the Python segments as a paragraph
    of their own after a blank line, so they never run on from the model's last line or table row (owner change
    2026-11-29; the blank line reaches the web through `claims.parse_answer`)."""
    t = text.strip()
    if t and _ENDS_MARKED.search(t) is None:
        t += " [general]"
    return "\n\n".join(part for part in (t, " ".join(segments).strip()) if part)


def limit_of(exc: BudgetExhausted) -> str:
    return f"{exc.scope}.{exc.metric}"


def budget_segments(limit: str, ids: Sequence[str]) -> list[str]:
    """The general over-budget notice, then the records the turn read (cited) when there are any."""
    scope, _, metric = limit.partition(".")
    out = [mark(OVER_BUDGET_TEXT.format(where=WHERE[scope], what=METRIC_TEXT[metric]), [])]
    if ids:
        out.append(mark(READ_TEXT, ids[:MAX_READ_IDS]))
    return out


def answer_request(
    prompts: Prompts,
    prompt: str,
    state: ConversationState,
    ledger: Mapping[str, pb.Evidence],
    cfg: ConversationConfig,
    now_ns: int,
) -> ModelRequest:
    """Pure: trusted context into `answer.j2`; history, evidence items and case files as messages and blocks (D9)."""
    instructions = Instructions.from_prompt(prompts, prompt, **trusted_context(state, now_ns))
    blocks = evidence_items(ledger, cited_ids(state.turns, state.case_files), cfg.evidence) + case_blocks(
        state.case_files
    )
    history = history_items(state.turns, state.summary, cfg.history)
    return ModelRequest(instructions, request_input(history, blocks, state.message, cfg.history.turn_chars))


def brief_draft(case: CaseFileData, contributions: Sequence[Contribution], looked: str | None) -> str:
    """The case file in the answer form (§6.7.3): the verdict, the timeline, what would settle it, then `looked`."""
    conclusive = not case.inconclusive and bool(case.hypothesis_id)
    support = support_ids(case.hypothesis_id, contributions)[:MAX_BRIEF_IDS] if conclusive else []
    segments = [mark(case.verdict, support)]
    segments += [mark(f"{format_time_ns(e.time_unix_nano)} {e.text}", e.evidence_ids) for e in case.timeline]
    if case.inconclusive and case.settle_with:
        segments.append(mark(case.settle_with, []))
    if looked:
        segments.append(looked)
    return " ".join(segments)


@REGISTRIES.node("turn.answer", needs={"streaming"})
async def answer(state: ConversationState, config: RunnableConfig) -> dict[str, Any]:
    """`answer`: one writer call from what the thread holds, no tool call; none after a router budget stop (D7)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    loaded = ctx.require_config()
    role = node_model_role(config)
    prompt = node_prompt(config)
    if prompt is None:
        raise ValueError("answer needs a prompt (graph.yaml prompt:)")
    cfg = loaded.agent.conversation
    if state.limit:  # the router stopped at a budget: no model call can be made
        log.info(
            "answer %s turn %d: %d history turns, 0 evidence items, %d notices, model skipped",
            ctx.scope.conversation_id,
            state.number,
            len(state.turns),
            len(state.notices),
        )
        return {"draft": compose("", budget_segments(state.limit, []))}
    request = answer_request(loaded.prompts, prompt, state, ctx.scope.ledger, cfg, ctx.now_ns())
    limit = ""
    try:
        text = (
            await ctx.require_llm().text(
                role, request, budget=ctx.scope.budget, emit=get_stream_writer(), deltas=pb.AnswerDelta
            )
        ).text
    except BudgetExhausted as exc:
        text, limit = "", limit_of(exc)
    segments = [mark(n, []) for n in state.notices] + (budget_segments(limit, []) if limit else [])
    items = [b for m in request.input if isinstance(m, DataMessage) for b in m.blocks if not b.id.startswith("case-")]
    log.info(
        "answer %s turn %d: %d history turns, %d evidence items, %d notices, model %s",
        ctx.scope.conversation_id,
        state.number,
        len(state.turns),
        len(items),
        len(state.notices),
        "skipped" if limit else "called",
    )
    return {"draft": compose(text, segments), "limit": limit}


@REGISTRIES.node("turn.brief")
async def brief(state: ConversationState) -> dict[str, Any]:
    """`brief`: the investigation's case file as the draft `check_answer` verifies (D3); free scope adds the cited
    looked-at segment (D10). No model call."""
    ctx = node_context()
    case = state.case_file
    if case is None:
        raise ValueError("brief needs the investigation's case file")
    looked: str | None = None
    subject = state.subject
    if state.target is None and subject is not None:
        records = [(i, ev) for i, ev in ctx.scope.ledger.items() if ev.container.container_id == subject.container_id]
        preferred = [i for i, ev in records if ev.tool == "get_container"] or [i for i, _ in records]
        ids = preferred[-1:]
        looked = looked_at_segment([(subject.host_id, subject.container_id)], [], state.seen, ids)
    draft = brief_draft(case, state.contributions, looked)
    log.info("brief %s turn %d: %d segments", ctx.scope.conversation_id, state.number, len(parse_answer(draft)))
    return {"draft": draft}
