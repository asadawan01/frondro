"""Beliefs as recorded log-odds contributions (spec L2-M3-S06 T2-T6; AC1, AC6; D3, D4, D5).

`weigh` is pure: these cases build the hypotheses, hits, statuses, sources and test results directly. The table in
spec §6.12 is the contract; the status rule makes a hypothesis whose tests all hit blind spots untestable, never
refuted, however its signals weigh.
"""

import math
from collections.abc import Sequence

import pytest

from sre_agent.investigation.beliefs import REFUTED_AT, confidence, weigh
from sre_agent.investigation.state import (
    DiagnosticLine,
    DiagnosticResult,
    HypothesisEntry,
    Line,
    SignalHit,
    SignalStatus,
)

ABSENT = 0.4


def entry(
    hid: str,
    *,
    predicts: Sequence[tuple[str, float]] = (),
    refuted_by: Sequence[tuple[str, float]] = (),
    tests: Sequence[tuple[str, float]] = (),
    absent: float = ABSENT,
) -> HypothesisEntry:
    return HypothesisEntry(
        id=hid,
        title=hid,
        origin="model" if hid.startswith("added-") else "catalog",
        predicts=[Line(name=n, weight=w) for n, w in predicts],
        refuted_by=[Line(name=n, weight=w) for n, w in refuted_by],
        tests=[DiagnosticLine(use=u, cost=1, weight=w) for u, w in tests],
        absent=absent,
        blind_spots=[],
    )


def result(use: str, status: str, *ids: str) -> DiagnosticResult:
    blind = "x.unavailable" if status == "blind" else ""
    return DiagnosticResult.model_validate(
        {"use": use, "status": status, "evidence_ids": list(ids), "blind_spot": blind, "calls": 1}
    )


SOURCES = {"memory.rise": "e10", "cpu.rise": "e11"}
HITS = [SignalHit(name="memory.rise", evidence_id="e1"), SignalHit(name="memory.fall", evidence_id="e3")]
ROWS: dict[str, tuple[HypothesisEntry, dict[str, SignalStatus], list[DiagnosticResult], str]] = {
    "only_test_blind_refuted_signals": (
        entry("h", predicts=[("memory.rise", 1.0)], refuted_by=[("memory.fall", 2.0)], tests=[("t.blind", 2.0)]),
        {"memory.rise": "none", "memory.fall": "found"},
        [result("t.blind", "blind")],
        "untestable",
    ),
    "no_tests_all_no_data": (
        entry("h", predicts=[("memory.rise", 1.0)], refuted_by=[("memory.fall", 2.0)]),
        {"memory.rise": "no_data", "memory.fall": "no_data"},
        [],
        "untestable",
    ),
    "blind_and_observed_tests": (
        entry("h", refuted_by=[("memory.fall", 2.0)], predicts=[("cpu.rise", 1.0)], tests=[("t.a", 1.0), ("t.b", 1.0)]),
        {"memory.fall": "found", "cpu.rise": "no_data"},
        [result("t.a", "blind"), result("t.b", "none", "e20")],
        "refuted",
    ),
    "pending_test": (
        entry("h", predicts=[("memory.rise", 1.0)], tests=[("t.a", 1.0), ("t.b", 1.0)]),
        {"memory.rise": "found"},
        [result("t.a", "blind")],
        "live",
    ),
}


@pytest.mark.parametrize("row", list(ROWS))
def test_status(row: str) -> None:
    """T2-T5 (AC1, AC6; D3, D4): UNTESTABLE before REFUTED; log_odds is the exact sum of the contributions."""
    h, status, results, expected = ROWS[row]
    (out,), contributions = weigh([h], HITS, status, SOURCES, {r.use: r for r in results})

    assert out.status == expected
    assert out.log_odds == math.fsum(c.weight for c in contributions) and out.confidence == confidence(out.log_odds)
    if row == "only_test_blind_refuted_signals":
        assert out.log_odds <= REFUTED_AT  # it would be refuted, but its only test hit a blind spot
    if row == "no_tests_all_no_data":
        assert (contributions, out.log_odds, out.confidence) == ([], 0.0, 0.5)


def test_contribution_rules() -> None:
    """T6 (AC6; D5): every row of §6.12's table, on a catalog and a model-added hypothesis."""
    cat = entry(
        "oom-kill",
        predicts=[("memory.rise", 2.0), ("cpu.rise", 1.0), ("logs.error_burst", 1.0)],
        refuted_by=[("memory.fall", 2.0), ("cpu.fall", 1.0), ("correlation.errors_cpu", 1.0)],
        tests=[("t.found", 2.0), ("t.none", 1.0), ("t.blind", 1.0)],
    )
    added = entry("added-gc-pause", predicts=[("memory.rise", 0.25), ("cpu.rise", 0.25)], absent=0.25)
    hits = [
        SignalHit(name="memory.rise", evidence_id="e1"),
        SignalHit(name="memory.rise", evidence_id="e2"),
        SignalHit(name="memory.fall", evidence_id="e3"),
    ]
    status: dict[str, SignalStatus] = {
        "memory.rise": "found",
        "cpu.rise": "none",
        "logs.error_burst": "no_data",
        "memory.fall": "found",
        "cpu.fall": "none",
        "correlation.errors_cpu": "no_data",
    }
    results = [result("t.found", "found", "e20", "e21"), result("t.none", "none", "e22"), result("t.blind", "blind")]

    entries, contributions = weigh([cat, added], hits, status, SOURCES, {r.use: r for r in results})

    assert [(c.hypothesis_id, c.line, c.evidence_id, c.weight, c.stance) for c in contributions] == [
        ("oom-kill", "memory.rise", "e1", 2.0, "supports"),  # a found prediction cites its first hit
        ("oom-kill", "cpu.rise", "e11", -ABSENT, "refutes"),  # an observed absence cites its source
        ("oom-kill", "memory.fall", "e3", -2.0, "refutes"),  # a found refuter; a none refuter adds nothing
        ("oom-kill", "t.found", "e20", 2.0, "supports"),
        ("oom-kill", "t.none", "e22", -ABSENT, "refutes"),
        ("added-gc-pause", "memory.rise", "e1", 0.25, "supports"),
        ("added-gc-pause", "cpu.rise", "e11", -0.25, "refutes"),
    ]
    assert [e.log_odds for e in entries] == [math.fsum([2.0, -ABSENT, -2.0, 2.0, -ABSENT]), 0.0]
    # Stable at both ends (no OverflowError); e^-800 underflows to 0.0 in a double, e^-700 does not.
    assert 0.0 <= confidence(-800.0) < 1e-300 and 0.0 < confidence(-700.0) and confidence(800.0) == 1.0
    assert confidence(0.0) == 0.5

    with pytest.raises(ValueError, match=r"cpu\.rise"):
        weigh([cat], hits, status, {}, {})
