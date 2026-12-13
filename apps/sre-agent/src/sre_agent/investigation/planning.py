"""`plan_tests` (spec L2-M3-S06 §6.10; D12, D14): rank the live hypotheses' unrun tests by how many hypotheses each
separates, against its cost, and cut the round by its bounds and the remaining tool budget (invariant 5).

With `n` live hypotheses and `k` of them listing a test, it separates `k * (n + 1 - k)` pairs ("none of them" counts as
one more alternative). Ranking: separation/cost descending, then separation descending, cost ascending, name. Greedy:
a test is taken while the round holds fewer than MAX_ROUND_TESTS and its declared calls fit both MAX_ROUND_CALLS and
the remaining turn/conversation tool calls; one that does not fit is skipped and cheaper ones are still tried. The node
always writes `planned_tests`, `[]` included, so no stale list is re-sent on a loop; `tests.after_plan` routes an empty
plan to `beliefs` (D12). Constants are provisional `Final`s (D29).

S07 (spec L2-M3-S07 §6.8, D20): the skeptic's requested tests that have not run are taken first, in request order, then
the ranking, under the same greedy caps. `next_round` is the round `plan_tests` runs; `claims.standing` calls it with
the same budget tick, so the standing's next round is the round that runs. This module imports `skeptic`, never the
reverse.
"""

import logging
from collections.abc import Collection, Mapping, Sequence
from typing import Any, Final

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.graph.context import node_context
from sre_agent.investigation import skeptic
from sre_agent.investigation.diagnostics import DIAGNOSTICS
from sre_agent.investigation.state import (
    HypothesisEntry,
    InvestigationState,
    PlannedTest,
    ReconCall,
    Subject,
    Window,
)
from sre_agent.registry import REGISTRIES

MAX_ROUND_TESTS: Final = 6
MAX_ROUND_CALLS: Final = 12

_INCIDENT: Final = "incident"

log = logging.getLogger("sre_agent")


def plan(
    hypotheses: Sequence[HypothesisEntry],
    done: Collection[str],
    calls_of: Mapping[str, int],
    subject: Subject,
    windows: Sequence[Window],
    remaining_calls: int | None,
    *,
    requested: Sequence[str] = (),
) -> list[PlannedTest]:
    """Pure: this round's tests, the requested ones first (S07 D20), then best first (D14)."""
    live = [h for h in hypotheses if h.status == "live"]
    n = len(live)
    listers: dict[str, list[HypothesisEntry]] = {}
    costs: dict[str, int] = {}
    for h in live:
        for t in h.tests:
            if t.use in done:
                continue
            listers.setdefault(t.use, []).append(h)
            costs[t.use] = max(costs.get(t.use, 0), t.cost)
    asked = [u for u in dict.fromkeys(requested) if u not in done]
    for use in [*asked, *listers]:
        if use not in calls_of:
            raise ValueError(f"no diagnostic {use!r} is registered")

    def separation(use: str) -> int:
        k = len(listers[use])
        return k * (n + 1 - k)

    ranked = sorted(listers, key=lambda u: (-separation(u) / costs[u], -separation(u), costs[u], u))
    order = asked + [u for u in ranked if u not in asked]
    budget = MAX_ROUND_CALLS if remaining_calls is None else min(MAX_ROUND_CALLS, remaining_calls)
    taken: list[PlannedTest] = []
    spent = 0
    for use in order:
        if len(taken) == MAX_ROUND_TESTS:
            break
        if spent + calls_of[use] > budget:
            continue
        spent += calls_of[use]
        taken.append(
            PlannedTest(
                use=use,
                cost=costs.get(use, 0),
                calls=calls_of[use],
                hypotheses=[h.id for h in listers.get(use, [])],
                subject=subject,
                windows=list(windows),
            )
        )
    return taken


def recon_windows(recon_plan: Sequence[ReconCall]) -> list[Window]:
    """The incident window, then each distinct baseline window in plan order."""
    windows: dict[str, Window] = {}
    for call in recon_plan:
        if call.window not in windows:
            windows[call.window] = Window(
                name=call.window, start_unix_nano=call.start_unix_nano, end_unix_nano=call.end_unix_nano
            )
    if _INCIDENT not in windows:
        raise ValueError("the recon plan has no incident window")
    return [windows[_INCIDENT], *(w for name, w in windows.items() if name != _INCIDENT)]


def remaining_tool_calls(tick: pb.BudgetTick) -> int | None:
    """The smaller of the turn's and the conversation's remaining tool calls; None when neither is limited."""
    left = [max(0, b.limit - b.used) for b in (tick.turn.tool_calls, tick.conversation.tool_calls) if b.limit > 0]
    return min(left) if left else None


def next_round(state: InvestigationState, tick: pb.BudgetTick) -> list[PlannedTest]:
    """The round `plan_tests` runs from this state and budget tick (S07 D20)."""
    if state.subject is None or not state.recon_plan:
        raise ValueError("plan_tests needs the subject and the recon plan")
    done = {r.use for r in state.test_results}
    return plan(
        state.hypotheses,
        done,
        {name: d.calls for name, d in DIAGNOSTICS.items()},
        state.subject,
        recon_windows(state.recon_plan),
        remaining_tool_calls(tick),
        requested=skeptic.requested_tests(state.challenges, done),
    )


@REGISTRIES.node("tests.rank_by_split")
async def rank_by_split(state: InvestigationState) -> dict[str, Any]:
    """`plan_tests`: always writes `planned_tests` (D12)."""
    ctx = node_context()
    tick = ctx.scope.budget.tick()
    planned = next_round(state, tick)
    remaining = remaining_tool_calls(tick)
    log.info(
        "plan %s: %d tests, %d calls planned, %s tool calls left",
        ctx.scope.conversation_id,
        len(planned),
        sum(t.calls for t in planned),
        "unlimited" if remaining is None else str(remaining),
    )
    return {"planned_tests": planned}


@REGISTRIES.router("tests.after_plan", outcomes={"run", "skip"})
def after_plan(state: InvestigationState) -> str:
    """`run` the analysts when the round has tests, else `skip` to `beliefs` (D12)."""
    return "run" if state.planned_tests else "skip"
