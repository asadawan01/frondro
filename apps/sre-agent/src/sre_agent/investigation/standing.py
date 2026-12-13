"""`verify` and `route.after_verify` (spec L2-M3-S07 §6.5; D2, D8, D13, D17): the investigation's standing, recorded in
state, and the bounded route that reads it.

`claims.standing` decides with no model call: a confident leader (confidence ≥ `CONCLUDE_AT`, a log-odds margin ≥
`MARGIN_AT` over the runner-up) that no open or upheld challenge blocks concludes; otherwise the investigation tests
more when the next round is non-empty and at least `LOOP_MODEL_CALLS` model calls remain, else it is inconclusive. The
next round is `planning.next_round` with the same budget tick `plan_tests` will see, so `test_more` never loops into an
empty round. The router returns the recorded outcome; the compiler forces `on_max_loops` past `max_loops` (D-249)
without writing it to state, so `case_file` reads a recorded `test_more` as the loop limit. Thresholds are provisional
`Final`s (D25). The log carries ids and counts only.
"""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.graph.context import node_context
from sre_agent.investigation import planning
from sre_agent.investigation.beliefs import by_confidence
from sre_agent.investigation.skeptic import resolution
from sre_agent.investigation.state import (
    Challenge,
    DiagnosticResult,
    HypothesisEntry,
    InvestigationState,
    Outcome,
    Standing,
    Why,
)
from sre_agent.registry import REGISTRIES

CONCLUDE_AT: Final = 0.75
MARGIN_AT: Final = 0.8
LOOP_MODEL_CALLS: Final = 2  # one critic call and one writer call

log = logging.getLogger("sre_agent")


@dataclass(frozen=True)
class Decision:
    outcome: Outcome
    why: Why
    leader: str
    runner_up: str


def decide(
    hypotheses: Sequence[HypothesisEntry],
    challenges: Sequence[Challenge],
    results: Mapping[str, DiagnosticResult],
    next_tests: Sequence[str],
    model_calls_left: int | None,
) -> Decision:
    """Pure: §6.5's table, first match wins (D17)."""
    live = [h for h in by_confidence(hypotheses) if h.status == "live"]
    leader = live[0] if live else None
    runner = live[1] if len(live) > 1 else None
    names = (leader.id if leader else "", runner.id if runner else "")
    can_loop = bool(next_tests) and (model_calls_left is None or model_calls_left >= LOOP_MODEL_CALLS)

    def undecided(why: Why) -> Decision:
        return Decision("test_more" if can_loop else "inconclusive", why, *names)

    if leader is None:
        return undecided("no_live_hypothesis")
    margin = leader.log_odds - (runner.log_odds if runner else 0.0)
    blocking = {resolution(c, results) for c in challenges if c.hypothesis_id == leader.id}
    if leader.confidence < CONCLUDE_AT:
        return undecided("low_confidence")
    if margin < MARGIN_AT:
        return undecided("small_margin")
    if "open" in blocking:
        return undecided("challenge_open")
    if "upheld" in blocking:
        return undecided("challenge_upheld")
    return Decision("conclude", "confident", *names)


def remaining_model_calls(tick: pb.BudgetTick) -> int | None:
    """The smaller of the turn's and the conversation's remaining model calls; None when neither is limited."""
    left = [max(0, b.limit - b.used) for b in (tick.turn.model_calls, tick.conversation.model_calls) if b.limit > 0]
    return min(left) if left else None


@REGISTRIES.node("claims.standing")
async def standing(state: InvestigationState) -> dict[str, Any]:
    """`verify`: records the standing every pass; a bounded route's node returns a dict (§7 gotcha 2)."""
    from langgraph.config import get_config  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    node_id = str(get_config()["metadata"]["langgraph_node"])
    tick = ctx.scope.budget.tick()
    next_tests = [t.use for t in planning.next_round(state, tick)]
    results = {r.use: r for r in state.test_results}  # the last entry wins
    d = decide(state.hypotheses, state.challenges, results, next_tests, remaining_model_calls(tick))
    runs = state.loops.get(node_id, 0) + 1
    log.info(
        "standing %s: run %d, %s (%s), %d tests next",
        ctx.scope.conversation_id,
        runs,
        d.outcome,
        d.why,
        len(next_tests),
    )
    record = Standing(
        outcome=d.outcome, why=d.why, leader=d.leader, runner_up=d.runner_up, runs=runs, next_tests=next_tests
    )
    return {"standing": record}


@REGISTRIES.router("route.after_verify", outcomes={"conclude", "test_more", "inconclusive"})
def after_verify(state: InvestigationState) -> str:
    """The outcome `verify` recorded (D8)."""
    if state.standing is None:
        raise ValueError("route.after_verify needs the standing that claims.standing records")
    return state.standing.outcome
