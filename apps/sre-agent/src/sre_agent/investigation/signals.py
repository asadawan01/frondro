"""The deterministic signals (spec L2-M3-S05 §6.6, §6.9-§6.11; D4, D16-D18, D25, D26; L2 🔶9 choice 11): no model call.

Twelve registered names, which S06's hypotheses use (D4), computed from the recon's extracts in catalog order: lifecycle
instants, change points in memory, CPU and the error rate (§6.7), memory headroom, new log templates against the 24 h
baseline (§6.8), and lag correlation (§6.9). A signal whose required sources are not usable is `no_data` and records
nothing (D16). Signal functions are pure; `signals.detect` runs them off the event loop and records each finding as
derived evidence with its provenance (D26), emitting `EvidenceAdded` after the recon's `ToolResult`s (D18).
"""

import logging
import math
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Final, Literal

import anyio
import numpy as np

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.gateway import ConversationScope, normalize
from sre_agent.gateway.normalize import format_time_ns, parse_time_ns
from sre_agent.gateway.values import JsonValue
from sre_agent.graph.context import node_context
from sre_agent.investigation import changes, templates
from sre_agent.investigation.changes import Change, ChangeSpec, Series
from sre_agent.investigation.recon import ReconInputError
from sre_agent.investigation.state import (
    DetailExtract,
    HistogramExtract,
    InvestigationState,
    LinesExtract,
    ReconCall,
    ReconResult,
    SignalHit,
    SignalStatus,
    StatsExtract,
    Subject,
)
from sre_agent.registry import REGISTRIES

NEAR_LIMIT: Final = 0.90
R_MIN: Final = 0.7
MAX_LAG: Final = 10
MAX_EXCERPT_CHARS: Final = 1000
_TIMES: Final = "\N{MULTIPLICATION SIGN}"  # in §6.6's fixed form for new templates

_S: Final = 1_000_000_000
_INCIDENT: Final = "incident"
_STATS: Final = "stats@incident"
_DETAIL: Final = "detail@incident"
_ERRORS: Final = "errors_histogram@incident"
_LINES: Final = "error_lines@incident"

log = logging.getLogger("sre_agent")

Metric = Literal["memory", "cpu"]


@dataclass(frozen=True)
class Finding:
    start_ns: int
    end_ns: int
    sources: tuple[str, ...]  # recon keys, in derived_from order (§6.6)
    excerpt: str
    logs_at: str = ""  # set: logs_link(ref, logs_at); empty: stats_link(ref, <stats@incident range>)


class NoData(Exception):
    """The signal's required sources are not usable."""


@dataclass
class Recon:
    """The recon's results and plan, keyed by `ReconCall.key`; memoizes per-series analyses."""

    subject: Subject
    results: Mapping[str, ReconResult]
    calls: Mapping[str, ReconCall]
    _memo: dict[tuple[str, str], list[Change] | None] = field(default_factory=dict, repr=False)

    def usable[X](self, key: str, kind: type[X]) -> X | None:
        result = self.results.get(key)
        if result is None or result.outcome != pb.TOOL_OUTCOME_OK or not isinstance(result.extract, kind):
            return None
        return result.extract

    def window(self, key: str) -> tuple[int, int]:
        call = self.calls[key]
        return call.start_unix_nano, call.end_unix_nano

    def baselines(self, role: str) -> list[str]:
        """The keys of `role`'s baseline calls, in plan order."""
        return [key for key, c in self.calls.items() if c.role == role and c.window != _INCIDENT]

    def series_changes(self, key: str, series: str) -> list[Change] | None:
        """detect_changes over one series of one result, once per run (§6.11)."""
        if (key, series) not in self._memo:
            self._memo[key, series] = _detect(self, key, series)
        return self._memo[key, series]


SignalFn = Callable[[Recon], list[Finding]]
SIGNALS: Final[dict[str, SignalFn]] = {}


def signal(name: str) -> Callable[[SignalFn], SignalFn]:
    """Register a signal in REGISTRIES (D-246) and in SIGNALS, in catalog order."""

    def register(fn: SignalFn) -> SignalFn:
        REGISTRIES.signal(name)(fn)
        SIGNALS[name] = fn
        return fn

    return register


# --- series and formats ---------------------------------------------------------------------------------------------

_SPECS: Final[Mapping[str, ChangeSpec]] = {"memory": changes.MEMORY, "cpu": changes.CPU, "errors": changes.ERRORS}


def _nan(values: list[float | None]) -> list[float]:
    return [math.nan if v is None else v for v in values]


def _detect(recon: Recon, key: str, series: str) -> list[Change] | None:
    if series == "errors":
        hist = recon.usable(key, HistogramExtract)
        if hist is None or hist.step_s <= 0:
            return None
        step_ns = int(hist.step_s * _S)
        rates = [c / (hist.step_s / 60) for c in hist.counts]
        return changes.detect_changes(Series([s + step_ns for s in hist.starts_ns], step_ns, rates), _SPECS[series])
    stats = recon.usable(key, StatsExtract)
    if stats is None or stats.step_s <= 0:
        return None
    values = stats.memory if series == "memory" else stats.cpu
    return changes.detect_changes(Series(stats.times_ns, int(stats.step_s * _S), _nan(values)), _SPECS[series])


def _value(metric: str, x: float) -> str:
    return f"{x / 1048576:.1f} MiB" if metric == "memory" else f"{x:.1f}%"


def _secs(x: float) -> str:
    return f"{x:g}"


def _window_of(key: str) -> str:
    return key.split("@", 1)[1]


def _clip(text: str) -> str:
    return text if len(text) <= MAX_EXCERPT_CHARS else text[: MAX_EXCERPT_CHARS - 1] + "…"


# --- lifecycle (rows 1-3; D1) -----------------------------------------------------------------------------------------


def _detail(recon: Recon) -> tuple[DetailExtract, int, int]:
    detail = recon.usable(_DETAIL, DetailExtract)
    if detail is None:
        raise NoData
    return (detail, *recon.window(_DETAIL))


def _exited(recon: Recon) -> tuple[DetailExtract, int] | None:
    detail, w0, w1 = _detail(recon)
    t = parse_time_ns(detail.finished_at)
    if detail.state not in ("exited", "dead") or t is None or not w0 <= t <= w1:
        return None
    return detail, t


@signal("lifecycle.started")
def lifecycle_started(recon: Recon) -> list[Finding]:
    detail, w0, w1 = _detail(recon)
    t = parse_time_ns(detail.started_at)
    if t is None or not w0 <= t <= w1:
        return []
    excerpt = f"container started at {format_time_ns(t)} (state {detail.state})"
    return [Finding(t, t, (_DETAIL,), _clip(excerpt), detail.started_at)]


@signal("lifecycle.exited")
def lifecycle_exited(recon: Recon) -> list[Finding]:
    exited = _exited(recon)
    if exited is None:
        return []
    detail, t = exited
    code = "unknown" if detail.exit_code is None else str(detail.exit_code)
    excerpt = f"container exited at {format_time_ns(t)} with exit code {code} (state {detail.state})"
    return [Finding(t, t, (_DETAIL,), _clip(excerpt), detail.finished_at)]


@signal("lifecycle.killed")
def lifecycle_killed(recon: Recon) -> list[Finding]:
    exited = _exited(recon)
    if exited is None or exited[0].exit_code != 137:
        return []
    detail, t = exited
    excerpt = f"container was killed (exit code 137, SIGKILL) at {format_time_ns(t)}"
    return [Finding(t, t, (_DETAIL,), _clip(excerpt), detail.finished_at)]


# --- change points (rows 4, 5, 7, 8; §6.7) ----------------------------------------------------------------------------


def _metric_changes(recon: Recon, metric: Metric, direction: int) -> list[Finding]:
    found = recon.series_changes(_STATS, metric)
    stats = recon.usable(_STATS, StatsExtract)
    if found is None or stats is None:
        raise NoData
    w0, w1 = recon.window(_STATS)
    step_ns = int(stats.step_s * _S)
    kept = [c for c in found if c.direction == direction]
    sources = [_STATS]
    notes = []
    for key in recon.baselines("stats"):
        baseline = recon.series_changes(key, metric)
        if baseline is None:
            notes.append(f"{_window_of(key)} no data")
            continue
        sources.append(key)
        notes.append(f"{_window_of(key)} no change")
        b0 = recon.window(key)[0]
        kept = [c for c in kept if not changes.recurs(c, w0, baseline, b0, step_ns, w1 - w0)]
    verb = "rose" if direction > 0 else "fell"
    return [
        Finding(
            c.start_ns,
            c.end_ns,
            tuple(sources),
            _clip(
                f"{metric} {verb} from {_value(metric, c.level_a)} to {_value(metric, c.level_b)} between "
                f"{format_time_ns(c.start_ns)} and {format_time_ns(c.end_ns)} (step {_secs(stats.step_s)} s); "
                f"baselines: {', '.join(notes)}"
            ),
        )
        for c in kept
    ]


@signal("memory.rise")
def memory_rise(recon: Recon) -> list[Finding]:
    return _metric_changes(recon, "memory", 1)


@signal("memory.fall")
def memory_fall(recon: Recon) -> list[Finding]:
    return _metric_changes(recon, "memory", -1)


# --- headroom (row 6; §6.10) ----------------------------------------------------------------------------------------


@signal("memory.near_limit")
def memory_near_limit(recon: Recon) -> list[Finding]:
    stats = recon.usable(_STATS, StatsExtract)
    if stats is None or not stats.limit_bytes or stats.limit_bytes <= 0:
        raise NoData
    peaks = [mx if mx is not None else m for m, mx in zip(stats.memory, stats.memory_max, strict=True)]
    present = [p for p in peaks if p is not None]
    if len(present) < changes.MIN_POINTS:
        raise NoData
    limit = stats.limit_bytes
    first = next((i for i, p in enumerate(peaks) if p is not None and p >= NEAR_LIMIT * limit), None)
    if first is None:
        return []
    peak = max(present)
    t = stats.times_ns[first]
    excerpt = (
        f"memory peaked at {_value('memory', peak)} of a {_value('memory', limit)} limit ({peak / limit * 100:.1f}%); "
        f"first above {NEAR_LIMIT:.0%} in the point ending {format_time_ns(t)}"
    )
    return [Finding(t - int(stats.step_s * _S), t, (_STATS,), _clip(excerpt))]


@signal("cpu.rise")
def cpu_rise(recon: Recon) -> list[Finding]:
    return _metric_changes(recon, "cpu", 1)


@signal("cpu.fall")
def cpu_fall(recon: Recon) -> list[Finding]:
    return _metric_changes(recon, "cpu", -1)


# --- logs (rows 9, 10) ------------------------------------------------------------------------------------------------


@signal("logs.error_burst")
def logs_error_burst(recon: Recon) -> list[Finding]:
    found = recon.series_changes(_ERRORS, "errors")
    hist = recon.usable(_ERRORS, HistogramExtract)
    if found is None or hist is None:
        raise NoData
    w0, w1 = recon.window(_ERRORS)
    step_ns = int(hist.step_s * _S)
    kept = [c for c in found if c.direction > 0]
    sources = [_ERRORS]
    notes = []
    for key in recon.baselines("errors_histogram"):
        baseline = recon.series_changes(key, "errors")
        if baseline is None:
            notes.append(f"{_window_of(key)} baseline: no data")
            continue
        sources.append(key)
        notes.append(f"{_window_of(key)} baseline: no change")
        b0 = recon.window(key)[0]
        kept = [c for c in kept if not changes.recurs(c, w0, baseline, b0, step_ns, w1 - w0)]
    return [
        Finding(
            c.start_ns,
            c.end_ns,
            tuple(sources),
            _clip(
                f"error-level lines rose from {c.level_a:.1f}/min to {c.level_b:.1f}/min between "
                f"{format_time_ns(c.start_ns)} and {format_time_ns(c.end_ns)} (bucket {_secs(hist.step_s)} s); "
                f"{', '.join(notes)}"
            ),
            format_time_ns(c.start_ns),
        )
        for c in kept
    ]


def _read_to(lines: LinesExtract) -> str:
    return format_time_ns(lines.times_ns[-1]) if lines.times_ns else "-"


@signal("logs.new_template")
def logs_new_template(recon: Recon) -> list[Finding]:
    incident = recon.usable(_LINES, LinesExtract)
    keys = recon.baselines("error_lines")
    baseline = recon.usable(keys[0], LinesExtract) if keys else None
    if incident is None or baseline is None:
        raise NoData
    limit = ", line limit reached" if incident.more else ""
    return [
        Finding(
            new.first_ns,
            new.first_ns,
            (_LINES, keys[0]),
            _clip(
                f'new log template since {format_time_ns(new.first_ns)}: "{new.template}" {_TIMES}{new.count} in the '
                f"window's first {len(incident.texts)} error lines (read to {_read_to(incident)}{limit}); 0 in the "
                f"{_window_of(keys[0])} baseline's first {len(baseline.texts)} (read to {_read_to(baseline)})"
            ),
            new.first,
        )
        for new in templates.compare_templates(incident, baseline)
    ]


# --- lag correlation (rows 11, 12; §6.9) ----------------------------------------------------------------------------


def _correlation(recon: Recon, metric: Metric) -> list[Finding]:
    hist = recon.usable(_ERRORS, HistogramExtract)
    stats = recon.usable(_STATS, StatsExtract)
    if hist is None or len(hist.counts) < changes.MIN_POINTS or stats is None or stats.step_s <= 0:
        raise NoData
    m = np.asarray(_nan(stats.memory if metric == "memory" else stats.cpu), dtype=float)
    if int(np.count_nonzero(~np.isnan(m))) < changes.MIN_POINTS:
        raise NoData
    step_ns = int(stats.step_s * _S)
    starts = np.asarray(hist.starts_ns, dtype=np.int64)
    counts = np.asarray(hist.counts, dtype=float)
    e = np.full(m.size, math.nan)
    for i, t in enumerate(stats.times_ns):  # the error count on the stats grid; no bucket in the point: no value
        inside = (starts >= t - step_ns) & (starts < t)
        if inside.any():
            e[i] = float(counts[inside].sum())

    both = ~np.isnan(e) & ~np.isnan(m)
    if int(np.count_nonzero(both)) < changes.MIN_POINTS:
        return []
    if (
        float(np.nanmax(e) - np.nanmin(e)) < stats.step_s / 60
        or float(np.nanmax(m) - np.nanmin(m)) < _SPECS[metric].abs_min
    ):
        return []
    n = m.size
    lag_max = min(MAX_LAG, n // 4)
    best: tuple[float, int, int, float] | None = None  # (|r|, -|L|, L, r): the largest wins
    for lag in range(-lag_max, lag_max + 1):
        pairs = np.arange(max(0, -lag), min(n, n - lag))
        pairs = pairs[~np.isnan(e[pairs]) & ~np.isnan(m[pairs + lag])]
        if pairs.size < changes.MIN_POINTS:
            continue
        x, y = e[pairs], m[pairs + lag]
        if float(x.std()) == 0.0 or float(y.std()) == 0.0:
            continue
        r = float(np.corrcoef(x, y)[0, 1])
        candidate = (round(abs(r), 12), -abs(lag), lag, r)
        if best is None or candidate[:3] > best[:3]:
            best = candidate
    if best is None or best[0] < R_MIN:
        return []
    _, _, lag, r = best
    if lag > 0:
        relation = "follows errors by"
    elif lag < 0:
        relation = "leads errors by"
    else:
        relation = "moves with errors"
    w0, w1 = recon.window(_STATS)
    excerpt = (
        f"error rate and {metric} correlate (r={r:.2f}); {metric} {relation} {_secs(abs(lag) * stats.step_s)} s "
        f"({abs(lag)} points)"
    )
    return [Finding(w0, w1, (_ERRORS, _STATS), _clip(excerpt))]


@signal("correlation.errors_memory")
def correlation_errors_memory(recon: Recon) -> list[Finding]:
    return _correlation(recon, "memory")


@signal("correlation.errors_cpu")
def correlation_errors_cpu(recon: Recon) -> list[Finding]:
    return _correlation(recon, "cpu")


# --- the node (§6.11) ---------------------------------------------------------------------------------------------


def evaluate(recon: Recon) -> list[tuple[str, SignalStatus, list[Finding]]]:
    """Every catalog signal, in order: (name, status, findings sorted by start)."""
    out: list[tuple[str, SignalStatus, list[Finding]]] = []
    for name, fn in SIGNALS.items():
        try:
            findings = sorted(fn(recon), key=lambda f: f.start_ns)
        except NoData:
            out.append((name, "no_data", []))
            continue
        out.append((name, "found" if findings else "none", findings))
    return out


def _stats_span(recon: Recon, scope: ConversationScope) -> pb.TimeRange:
    """The stats@incident evidence's range, else its call's window."""
    result = recon.results.get(_STATS)
    for evidence_id in result.evidence_ids if result is not None else []:
        ev = scope.ledger.get(evidence_id)
        if ev is not None and ev.HasField("range"):
            return ev.range
    start, end = recon.window(_STATS)
    return pb.TimeRange(start_unix_nano=start, end_unix_nano=end)


def _evidence(name: str, finding: Finding, recon: Recon, scope: ConversationScope, ref: pb.ContainerRef) -> pb.Evidence:
    derived_from = [eid for key in finding.sources for eid in recon.results[key].evidence_ids]
    sources: list[JsonValue] = [*derived_from]
    span: list[JsonValue] = [finding.start_ns, finding.end_ns]
    if finding.logs_at:
        link = normalize.logs_link(ref, finding.logs_at)
    else:
        link = normalize.stats_link(ref, _stats_span(recon, scope))
    ev = pb.Evidence(
        signal=name,
        arguments_digest=normalize.arguments_digest({"signal": name, "derived_from": sources, "range": span}),
        excerpt=finding.excerpt,
        link=link,
    )
    ev.derived_from.extend(derived_from)
    ev.container.CopyFrom(ref)
    ev.range.CopyFrom(pb.TimeRange(start_unix_nano=finding.start_ns, end_unix_nano=finding.end_ns))
    return ev


@REGISTRIES.node("signals.detect")
async def detect(state: InvestigationState) -> dict[str, Any]:
    """`signals`: the catalog over the recon, off the event loop; each finding recorded once as derived evidence."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    if state.subject is None:
        raise ReconInputError("no subject: frame sets the container and range before gather")
    recon = Recon(state.subject, {r.key: r for r in state.recon}, {c.key: c for c in state.recon_plan})
    evaluated = await anyio.to_thread.run_sync(evaluate, recon)

    emit = get_stream_writer()
    ref = pb.ContainerRef(host_id=state.subject.host_id, container_id=state.subject.container_id)
    hits: list[SignalHit] = []
    status: dict[str, SignalStatus] = {}
    new = 0
    for name, outcome, findings in evaluated:
        status[name] = outcome
        for finding in findings:
            record, created = ctx.scope.record_derived(_evidence(name, finding, recon, ctx.scope, ref))
            if created:
                emit(pb.EvidenceAdded(evidence=record))
                new += 1
            hits.append(SignalHit(name=name, evidence_id=record.evidence_id))
    counts = Counter(status.values())
    log.info(
        "signals %s: %d found, %d none, %d no data, %d new evidence",
        ctx.scope.conversation_id,
        counts["found"],
        counts["none"],
        counts["no_data"],
        new,
    )
    return {"signals": hits, "signal_status": status}
