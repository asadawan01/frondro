"""The turn router (spec L2-M3-S09 §6.5; D4, D7, D11, D12, D24, D29): `turn.choose_route` and `route.turn`.

One closed-vocabulary model call per turn picks a route and a reason code (and, in free scope, a container key). The
pure `resolve_route` then guards the choice: it corrects a reason that does not belong to the route, resolves the
investigation's subject, downgrades to `lookup`/`needs_container` or `answer`/`range_too_short` with a trusted
notice, and marks a same-container follow-up `extends`. `RouteChosen` carries `route_for(outcome)` and the reason
rendered from `REASON_TEXT`, never model text (D29). It is the turn's first event from S09: the call's own BudgetTick
is buffered and emitted after it, and flushed on any raised error before it propagates (D24). A spent budget routes
`answer`/`over_budget` with no call (D7). Routers are sync, so `route.turn` reads the recorded decision. The log
carries ids, the turn number and codes only.
"""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

from google.protobuf.message import Message
from langchain_core.runnables import RunnableConfig
from pydantic import BaseModel, ValidationError

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import ConversationConfig
from sre_agent.config.prompts import Prompts
from sre_agent.conversation.answer import NEEDS_CONTAINER_NOTICE, RANGE_NOTICE, limit_of
from sre_agent.conversation.history import history_items, request_input, trusted_context
from sre_agent.conversation.inventory import containers_block, offered_containers
from sre_agent.conversation.state import ConversationState, Reason, RouteDecision, Seen
from sre_agent.gateway import BudgetExhausted
from sre_agent.graph.context import node_context
from sre_agent.graph.turn import ROUTE_OUTCOMES, route_for
from sre_agent.investigation.recon import ReconInputError, plan_recon
from sre_agent.investigation.state import Subject
from sre_agent.llm.client import node_model_role, node_prompt
from sre_agent.llm.request import Instructions, ModelRequest
from sre_agent.registry import REGISTRIES

FREE_WINDOW_S: Final = 3600

ROUTE_REASONS: Final[Mapping[str, tuple[Reason, ...]]] = {
    "answer": ("held", "general"),
    "lookup": ("quick_lookup",),
    "investigate": ("needs_investigation",),
}  # the first is each route's default
REASON_TEXT: Final[Mapping[Reason, str]] = {
    "held": "The conversation already holds what this needs.",
    "general": "This is a general question, so it needs no reads.",
    "quick_lookup": "A few reads answer this.",
    "needs_investigation": "This needs the full investigation.",
    "extends": "This extends the earlier investigation, reusing what it gathered.",
    "needs_container": "An investigation needs a container, so this looks it up first.",
    "range_too_short": (
        "The range is too short or too recent to investigate, so this answers from what the conversation holds."
    ),
    "over_budget": "The budget is spent, so this answers with what the conversation holds.",
}

_S: Final = 1_000_000_000

log = logging.getLogger("sre_agent")


class RouteChoice(BaseModel):
    """Choose how this turn answers the operator's message."""

    route: Literal["answer", "lookup", "investigate"]
    reason: Literal["held", "general", "quick_lookup", "needs_investigation"]
    container: str  # free scope: a key of the containers block (k1, k2, …), else ""


@dataclass(frozen=True)
class Resolution:
    decision: RouteDecision
    subject: Subject | None  # set only for investigate
    notices: tuple[str, ...]


def _free_subject(seen: Seen, previous: Subject | None, now_ns: int) -> Subject | None:
    if previous is not None and previous.container_id == seen.container_id:
        return previous
    try:
        return Subject(
            host_id=seen.host_id,
            container_id=seen.container_id,
            start_unix_nano=now_ns - FREE_WINDOW_S * _S,
            end_unix_nano=now_ns,
        )
    except ValidationError:  # a seen entry Subject refuses (an id that is not 64-hex) is no valid key
        return None


def resolve_route(
    choice: RouteChoice,
    target: Subject | None,
    offered: Sequence[tuple[str, Seen]],
    previous: Subject | None,
    case_files: int,
    now_ns: int,
) -> Resolution:
    """Pure (§6.5): the reason, the subject, the range pre-check and `extends`, in that order."""
    reasons = ROUTE_REASONS[choice.route]
    reason: Reason = choice.reason if choice.reason in reasons else reasons[0]
    if choice.route != "investigate":
        return Resolution(RouteDecision(outcome=choice.route, reason=reason), None, ())
    if target is not None:
        subject = target  # container scope: the key is ignored
    else:
        seen = dict(offered).get(choice.container)
        free = None if seen is None else _free_subject(seen, previous, now_ns)
        if free is None:
            return Resolution(
                RouteDecision(outcome="lookup", reason="needs_container"), None, (NEEDS_CONTAINER_NOTICE,)
            )
        subject = free
    try:
        plan_recon(subject, now_ns)
    except ReconInputError:
        return Resolution(RouteDecision(outcome="answer", reason="range_too_short"), None, (RANGE_NOTICE,))
    if case_files > 0 and previous is not None and previous.container_id == subject.container_id:
        reason = "extends"
    return Resolution(RouteDecision(outcome="investigate", reason=reason), subject, ())


def route_request(
    prompts: Prompts,
    prompt: str,
    state: ConversationState,
    offered: Sequence[tuple[str, Seen]],
    evidence_count: int,
    now_ns: int,
    cfg: ConversationConfig,
) -> ModelRequest:
    """Pure: trusted context into `route.j2`; the containers block (free scope) and history as input (D9, D29)."""
    context = {
        **trusted_context(state, now_ns),
        "evidence_count": evidence_count,
        "case_file_count": len(state.case_files),
        "has_containers": bool(offered),
    }
    instructions = Instructions.from_prompt(prompts, prompt, **context)
    blocks = [containers_block(offered)] if offered else []
    history = history_items(state.turns, state.summary, cfg.history)
    return ModelRequest(instructions, request_input(history, blocks, state.message, cfg.history.turn_chars))


@REGISTRIES.node("turn.choose_route", needs={"streaming", "function_calling"})
async def choose_route(state: ConversationState, config: RunnableConfig) -> dict[str, Any]:
    """`route`: one structured call (none when the budget is spent), then `resolve_route`; RouteChosen first (D24)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    loaded = ctx.require_config()
    llm = ctx.require_llm()
    role = node_model_role(config)
    prompt = node_prompt(config)
    if prompt is None:
        raise ValueError("route needs a prompt (graph.yaml prompt:)")
    offered = offered_containers(state.seen) if state.target is None else []
    emit = get_stream_writer()
    request = route_request(
        loaded.prompts, prompt, state, offered, len(ctx.scope.ledger), ctx.now_ns(), loaded.agent.conversation
    )
    buffer: list[Message] = []
    choice: RouteChoice | None = None
    limit = ""
    pending = True
    try:
        try:
            result = await llm.structured(
                role,
                request,
                RouteChoice,
                name="choose_route",
                description=RouteChoice.__doc__ or "",
                budget=ctx.scope.budget,
                emit=buffer.append,
            )
            choice = result.value
        except BudgetExhausted as exc:
            limit = limit_of(exc)
        pending = False
    finally:
        if pending:  # a raised error still shows the call's ticks (D24); no `except ModelError` (D-281)
            for message in buffer:
                emit(message)
    if choice is None:
        res = Resolution(RouteDecision(outcome="answer", reason="over_budget"), None, ())
    else:
        res = resolve_route(choice, state.target, offered, state.subject, len(state.case_files), ctx.now_ns())
    emit(pb.RouteChosen(route=route_for(res.decision.outcome), reason=REASON_TEXT[res.decision.reason]))
    for message in buffer:
        emit(message)
    log.info(
        "route %s turn %d: %s (%s)",
        ctx.scope.conversation_id,
        state.number,
        res.decision.outcome,
        res.decision.reason,
    )
    update: dict[str, Any] = {"route": res.decision, "notices": list(res.notices), "limit": limit}
    if res.decision.outcome == "investigate":
        update.update(subject=res.subject, question=state.message)
    return update


@REGISTRIES.router("route.turn", outcomes=ROUTE_OUTCOMES, turn=True)
def route_turn(state: Any) -> str:
    """The outcome `turn.choose_route` recorded."""
    route = getattr(state, "route", None)
    if not isinstance(route, RouteDecision):
        raise ValueError("route.turn needs the decision that turn.choose_route records")
    return route.outcome
