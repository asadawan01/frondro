"""Test planning (spec L2-M3-S06 T13-T14; AC4; D14; invariant 5): rank by hypotheses separated against cost, then cut
by the round's bounds and the remaining tool budget. `plan` is pure; hypotheses and call counts are synthetic."""

from collections.abc import Sequence

import pytest
from reconkit import INCIDENT, NOW, ns, subject_of

from sre_agent.investigation import planning
from sre_agent.investigation.planning import plan, recon_windows
from sre_agent.investigation.recon import plan_recon
from sre_agent.investigation.state import DiagnosticLine, HypothesisEntry, HypothesisStatusName

SUBJECT = subject_of(*INCIDENT)
WINDOWS = recon_windows(plan_recon(SUBJECT, ns(NOW)))


def entry(hid: str, tests: Sequence[tuple[str, int]], status: HypothesisStatusName = "live") -> HypothesisEntry:
    return HypothesisEntry(
        id=hid,
        title=hid,
        origin="catalog",
        predicts=[],
        refuted_by=[],
        tests=[DiagnosticLine(use=u, cost=c, weight=1.0) for u, c in tests],
        absent=0.4,
        blind_spots=[],
        status=status,
    )


def uses(hs: Sequence[HypothesisEntry], calls: dict[str, int], remaining: int | None) -> list[str]:
    return [t.use for t in plan(hs, set(), calls, SUBJECT, WINDOWS, remaining)]


@pytest.mark.parametrize("row", ["ranking", "caps"])
def test_plan(row: str) -> None:
    """T13 (ranking) and T14 (caps)."""
    if row == "ranking":
        # n = 5 live: A separates 3 * (6 - 3) = 9 pairs at cost 9 (its largest live listing); B, C, P separate 5 each.
        hs = [
            entry("h1", [("t.a", 2), ("t.b", 1)]),
            entry("h2", [("t.a", 4), ("t.d", 2)]),
            entry("h3", [("t.a", 9), ("t.e", 1)]),
            entry("h4", [("t.p", 5)]),
            entry("h5", [("t.c", 1)]),
            entry("h6", [("t.a", 50), ("t.g", 1)], "refuted"),
            entry("h7", [("t.g", 1)], "untestable"),
        ]
        calls = dict.fromkeys(["t.a", "t.b", "t.c", "t.d", "t.e", "t.g", "t.p"], 1)
        planned = plan(hs, {"t.e"}, calls, SUBJECT, WINDOWS, None)
        assert [t.use for t in planned] == ["t.b", "t.c", "t.d", "t.a", "t.p"]  # 5, 5 (by name), 2.5, 1 (sep 9), 1
        a = planned[3]
        assert (a.cost, a.hypotheses, a.calls) == (9, ["h1", "h2", "h3"], 1)
        assert (a.subject, a.windows) == (SUBJECT, WINDOWS) and WINDOWS[0].name == "incident"
        return

    singles = [entry(f"h{i}", [(f"t.{i}", 1)]) for i in range(8)]
    assert uses(singles[:3], {"t.0": 4, "t.1": 2, "t.2": 2}, 3) == ["t.1"]  # 4 > 3 skipped, 2 taken, 2 + 2 > 3
    assert len(uses(singles, dict.fromkeys((f"t.{i}" for i in range(8)), 1), None)) == planning.MAX_ROUND_TESTS
    heavy = dict.fromkeys((f"t.{i}" for i in range(4)), 5)
    taken = plan(singles[:4], set(), heavy, SUBJECT, WINDOWS, None)
    assert sum(t.calls for t in taken) <= planning.MAX_ROUND_CALLS < sum(t.calls for t in taken) + 5
    assert uses(singles[:3], {"t.0": 1, "t.1": 1, "t.2": 1}, 0) == []
