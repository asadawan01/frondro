"""`beliefs` (spec L2-M3-S06 §6.12, §6.13; D3, D4, D5, D26): confidence as recorded log-odds contributions, each citing
one evidence id.

There is no prior: `log_odds` is the exactly rounded sum of a hypothesis's contribution weights, as the proto
defines it, and `confidence` is its logistic. A found line adds its YAML weight (a refuter subtracts it); an observed
absence of a prediction or a test subtracts the hypothesis's weak `absent` weight, citing the record that saw nothing;
`no_data` signals and `blind` tests add nothing (D-272). A hypothesis with no pending and no observed test that hit a
blind spot, or that has no observable line at all, is `untestable`, which precedes `refuted` (D3). Statuses are
recomputed from scratch each pass. Only new contributions and changed hypotheses are emitted, so a loop that learns
nothing emits nothing. The log carries ids and counts only.
"""

import logging
import math
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any, Final

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.graph.context import node_context
from sre_agent.investigation import signals
from sre_agent.investigation.differential import changed
from sre_agent.investigation.state import (
    Contribution,
    DiagnosticResult,
    HypothesisEntry,
    HypothesisStatusName,
    InvestigationState,
    SignalHit,
    SignalStatus,
)
from sre_agent.registry import REGISTRIES

# signal → the recon key whose evidence an absence cites: spec S05 §6.6's first "Needs" source (D5)
SIGNAL_SOURCE: Final[Mapping[str, str]] = {
    "lifecycle.started": "detail@incident",
    "lifecycle.exited": "detail@incident",
    "lifecycle.killed": "detail@incident",
    "memory.rise": "stats@incident",
    "memory.fall": "stats@incident",
    "memory.near_limit": "stats@incident",
    "cpu.rise": "stats@incident",
    "cpu.fall": "stats@incident",
    "logs.error_burst": "errors_histogram@incident",
    "logs.new_template": "error_lines@incident",
    "correlation.errors_memory": "errors_histogram@incident",
    "correlation.errors_cpu": "errors_histogram@incident",
}
if set(SIGNAL_SOURCE) != set(signals.SIGNALS):
    raise RuntimeError(
        f"beliefs.SIGNAL_SOURCE and signals.SIGNALS differ: {sorted(set(SIGNAL_SOURCE) ^ set(signals.SIGNALS))}"
    )

REFUTED_AT: Final = -2.0
_EPSILON: Final = 1e-9

log = logging.getLogger("sre_agent")


def confidence(log_odds: float) -> float:
    """The logistic function of log_odds, computed without overflow."""
    if log_odds >= 0:
        return 1.0 / (1.0 + math.exp(-log_odds))
    z = math.exp(log_odds)
    return z / (1.0 + z)


def by_confidence(hs: Sequence[HypothesisEntry]) -> list[HypothesisEntry]:
    """By log_odds descending, ties in set order (D8)."""
    return [h for _, h in sorted(enumerate(hs), key=lambda p: (-p[1].log_odds, p[0]))]


def _line(hypothesis_id: str, line: str, evidence_id: str, weight: float) -> Contribution:
    return Contribution(
        hypothesis_id=hypothesis_id,
        line=line,
        evidence_id=evidence_id,
        weight=weight,
        stance="supports" if weight > 0 else "refutes",
    )


def weigh(
    hypotheses: Sequence[HypothesisEntry],
    hits: Sequence[SignalHit],
    status: Mapping[str, SignalStatus],
    sources: Mapping[str, str],
    results: Mapping[str, DiagnosticResult],
) -> tuple[list[HypothesisEntry], list[Contribution]]:
    """Pure: §6.12's contribution table, then each hypothesis's log_odds, confidence and status."""
    first: dict[str, str] = {}
    for hit in hits:
        first.setdefault(hit.name, hit.evidence_id)
    entries: list[HypothesisEntry] = []
    contributions: list[Contribution] = []
    for h in hypotheses:
        mine: list[Contribution] = []
        observed_signal = False
        for lines, predicted in ((h.predicts, True), (h.refuted_by, False)):
            for line in lines:
                st = status.get(line.name)
                if st is None:
                    raise ValueError(f"signal {line.name!r} has no status")
                if st == "no_data":
                    continue
                observed_signal = True
                if st == "found":
                    if line.name not in first:
                        raise ValueError(f"signal {line.name!r} is found but has no hit")
                    mine.append(_line(h.id, line.name, first[line.name], line.weight if predicted else -line.weight))
                elif predicted:
                    if line.name not in sources:
                        raise ValueError(f"signal {line.name!r} is none but its source has no evidence")
                    mine.append(_line(h.id, line.name, sources[line.name], -h.absent))
        pending = observed_test = blind_test = False
        for t in h.tests:
            result = results.get(t.use)
            if result is None:
                pending = True
            elif result.status == "blind":
                blind_test = True
            else:
                observed_test = True
                weight = t.weight if result.status == "found" else -h.absent
                mine.append(_line(h.id, t.use, result.evidence_ids[0], weight))
        log_odds = math.fsum(c.weight for c in mine)
        new_status: HypothesisStatusName
        if not pending and not observed_test and (blind_test or not observed_signal):
            new_status = "untestable"
        elif log_odds <= REFUTED_AT:
            new_status = "refuted"
        else:
            new_status = "live"
        entries.append(
            h.model_copy(update={"status": new_status, "log_odds": log_odds, "confidence": confidence(log_odds)})
        )
        contributions += mine
    return entries, contributions


def _contribution(c: Contribution) -> pb.BeliefContribution:
    stance = pb.STANCE_SUPPORTS if c.stance == "supports" else pb.STANCE_REFUTES
    return pb.BeliefContribution(
        hypothesis_id=c.hypothesis_id, evidence_id=c.evidence_id, weight=c.weight, stance=stance
    )


@REGISTRIES.node("beliefs.update")
async def update(state: InvestigationState) -> dict[str, Any]:
    """`beliefs`: weigh, check every cited id is in the ledger, emit what is new (D26)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    recon = {r.key: r for r in state.recon}
    sources: dict[str, str] = {}
    for name, st in state.signal_status.items():
        result = recon.get(SIGNAL_SOURCE.get(name, ""))
        if st == "none" and result is not None and result.evidence_ids:
            sources[name] = result.evidence_ids[0]
    results = {r.use: r for r in state.test_results}  # the last entry wins
    entries, contributions = weigh(state.hypotheses, state.signals, state.signal_status, sources, results)
    uncited = sorted({c.evidence_id for c in contributions} - set(ctx.scope.ledger))
    if uncited:
        raise ValueError(f"contributions cite ids not in the ledger: {uncited}")

    emit = get_stream_writer()
    known = {(c.hypothesis_id, c.line, c.evidence_id) for c in state.contributions}
    previous = {h.id: h for h in state.hypotheses}
    new = 0
    for entry in entries:
        for c in contributions:
            if c.hypothesis_id == entry.id and (c.hypothesis_id, c.line, c.evidence_id) not in known:
                emit(_contribution(c))
                new += 1
        old = previous[entry.id]
        if old.status != entry.status or abs(old.log_odds - entry.log_odds) > _EPSILON:
            emit(changed(entry))
    counts = Counter(e.status for e in entries)
    log.info(
        "beliefs %s: %d live, %d refuted, %d untestable, %d new contributions",
        ctx.scope.conversation_id,
        counts["live"],
        counts["refuted"],
        counts["untestable"],
        new,
    )
    return {"hypotheses": entries, "contributions": contributions}
