"""The diagnostic tests (spec L2-M3-S06 §6.11; D1, D3, D13, D16, D22, D23): reads that separate hypotheses.

A test is `async (PlannedTest, Reads) -> Outcome`, registered with `diagnostic(name, calls=)`; its name's first
segment is one of the four analyst families (D1). `Reads` is its only door to MCP: `Gateway.call` with the run's scope,
node id and writer (D-252), refusing one call more than the test declared (D13). A read that fails or returns unusable
data makes the test `blind` with `<tool>.unavailable`, never `none`; evidence no MCP tool provides is a static blind
spot returned without a call (D3, D16). `BudgetExhausted` and `GatewayNotReady` propagate: nothing here catches an
exception. Thresholds are provisional `Final`s (D-277); reads reuse the recon's constants (gotcha 6).
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Final

import anyio

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.gateway.gateway import ToolReply
from sre_agent.gateway.normalize import format_time_ns, parse_time_ns, stats_link
from sre_agent.gateway.values import Emit, JsonValue
from sre_agent.graph.context import NodeContext
from sre_agent.investigation import changes, recon
from sre_agent.investigation.changes import Change, Series
from sre_agent.investigation.state import DiagnosticStatus, PlannedTest, StatsExtract, Subject, Window
from sre_agent.registry import REGISTRIES

FAMILIES: Final = ("metrics", "logs", "lifecycle", "neighbours")
OOM_QUERIES: Final = ("out of memory", "outofmemory")
OOM_MATCH_LIMIT: Final = 5
RATE_MIN_LINES: Final = 5
RATE_RATIO: Final = 3.0
MAX_NEIGHBOURS: Final = 3

_S: Final = 1_000_000_000


@dataclass(frozen=True)
class Derived:
    """A found result computed from reads, recorded by `run_test` through `record_derived` (D-273)."""

    container: pb.ContainerRef
    start_ns: int
    end_ns: int
    excerpt: str  # MCP-derived, already redacted: data
    link: str
    derived_from: tuple[str, ...]  # evidence ids already in the ledger


@dataclass(frozen=True)
class Outcome:
    status: DiagnosticStatus
    evidence_ids: tuple[str, ...] = ()
    blind_spot: str = ""
    derived: Derived | None = None


class Reads:
    """A diagnostic's only door to MCP: Gateway.call with the run's scope, node id and writer, at most `limit` calls."""

    def __init__(self, ctx: NodeContext, *, name: str, limit: int, node_id: str, emit: Emit) -> None:
        self._ctx = ctx
        self._name = name
        self._limit = limit
        self._node_id = node_id
        self._emit = emit
        self.calls = 0

    async def call(self, tool: str, arguments: Mapping[str, JsonValue]) -> ToolReply:
        if self.calls >= self._limit:
            raise ValueError(f"diagnostic {self._name!r} declared {self._limit} calls")
        self.calls += 1
        return await self._ctx.gateway.call(self._ctx.scope, tool, arguments, node_id=self._node_id, emit=self._emit)


DiagnosticFn = Callable[[PlannedTest, Reads], Awaitable[Outcome]]


@dataclass(frozen=True)
class Diagnostic:
    name: str
    fn: DiagnosticFn
    calls: int


DIAGNOSTICS: Final[dict[str, Diagnostic]] = {}


def diagnostic(name: str, *, calls: int) -> Callable[[DiagnosticFn], DiagnosticFn]:
    """Register in REGISTRIES (D-246) and DIAGNOSTICS; the name's first segment must be a family (ValueError)."""
    family, dot, _ = name.partition(".")
    if not dot or family not in FAMILIES:
        raise ValueError(f"diagnostic {name!r} must start with one of the families {', '.join(FAMILIES)}")
    if calls < 0:
        raise ValueError(f"diagnostic {name!r} declares a negative call count")

    def register(fn: DiagnosticFn) -> DiagnosticFn:
        REGISTRIES.diagnostic(name)(fn)
        DIAGNOSTICS[name] = Diagnostic(name, fn, calls)
        return fn

    return register


# --- helpers --------------------------------------------------------------------------------------------------------


def _data(reply: ToolReply) -> dict[str, JsonValue] | None:
    """The reply's object when it is usable: OK, an object, and its one evidence record (to cite)."""
    if reply.outcome != pb.TOOL_OUTCOME_OK or not isinstance(reply.data, dict) or not reply.evidence:
        return None
    return reply.data


def _ev(reply: ToolReply) -> str:
    return reply.evidence[0].evidence_id


def _blind(tool: str) -> Outcome:
    return Outcome("blind", blind_spot=f"{tool}.unavailable")


def _incident(test: PlannedTest) -> Window:
    return test.windows[0]


def _baseline(test: PlannedTest) -> Window:
    if len(test.windows) < 2:
        raise ValueError(f"planned test {test.use!r} has no baseline window")
    return test.windows[1]


def _span(w: Window) -> dict[str, JsonValue]:
    return {"since": format_time_ns(w.start_unix_nano), "until": format_time_ns(w.end_unix_nano)}


def _int(v: JsonValue) -> int:
    return v if isinstance(v, int) and not isinstance(v, bool) else 0


def _objs(v: JsonValue) -> list[dict[str, JsonValue]]:
    return [x for x in v if isinstance(x, dict)] if isinstance(v, list) else []


def _str(v: JsonValue) -> str:
    return v if isinstance(v, str) else ""


# --- static blind spots (D3, D16) -----------------------------------------------------------------------------------


@diagnostic("lifecycle.oom_events", calls=0)
async def lifecycle_oom_events(test: PlannedTest, reads: Reads) -> Outcome:
    """No Docker `oom` event reaches MCP (scope §4 :363)."""
    return Outcome("blind", blind_spot="lifecycle.oom_event")


@diagnostic("metrics.cpu_throttling", calls=0)
async def metrics_cpu_throttling(test: PlannedTest, reads: Reads) -> Outcome:
    """No throttling counter is recorded."""
    return Outcome("blind", blind_spot="cpu.throttled_periods")


# --- logs -----------------------------------------------------------------------------------------------------------


@diagnostic("logs.oom_messages", calls=len(OOM_QUERIES))
async def logs_oom_messages(test: PlannedTest, reads: Reads) -> Outcome:
    """The runtime's own out-of-memory text in the incident window."""
    s, w = test.subject, _incident(test)
    replies = [
        await reads.call(
            "search_container_logs",
            {
                "container": s.container_id,
                "host": s.host_id,
                "query": q,
                **_span(w),
                "include_removed": True,
                "limit": OOM_MATCH_LIMIT,
            },
        )
        for q in OOM_QUERIES
    ]
    usable = [(r, data) for r in replies if (data := _data(r)) is not None]
    for r, data in usable:
        if _int(data.get("totalMatches")) > 0 or _objs(data.get("matches")):
            return Outcome("found", (_ev(r),))
    if len(usable) == len(replies):
        return Outcome("none", (_ev(usable[0][0]),))
    return _blind("search_container_logs")


async def _rate_rise(test: PlannedTest, reads: Reads, query: str) -> Outcome:
    """Warn-level lines matching `query`: found when the incident's count is high and RATE_RATIO x the baseline's."""
    s = test.subject
    totals: list[int] = []
    cited: list[str] = []
    for w in (_incident(test), _baseline(test)):
        reply = await reads.call(
            "get_log_histogram",
            {
                "container": s.container_id,
                "host": s.host_id,
                **_span(w),
                "buckets": recon.HISTOGRAM_BUCKETS,
                "include_removed": True,
                "level": "warn",
                "query": query,
            },
        )
        data = _data(reply)
        if data is None:
            return _blind("get_log_histogram")
        total = data.get("total")
        if isinstance(total, int) and not isinstance(total, bool):
            totals.append(total)
        else:
            totals.append(sum(_int(b.get("stdout")) + _int(b.get("stderr")) for b in _objs(data.get("buckets"))))
        cited.append(_ev(reply))
    t_w, t_b = totals
    found = t_w >= RATE_MIN_LINES and t_w >= RATE_RATIO * max(t_b, 1)
    return Outcome("found" if found else "none", (cited[0],))


@diagnostic("logs.timeouts", calls=2)
async def logs_timeouts(test: PlannedTest, reads: Reads) -> Outcome:
    return await _rate_rise(test, reads, "timeout")


@diagnostic("logs.retries", calls=2)
async def logs_retries(test: PlannedTest, reads: Reads) -> Outcome:
    return await _rate_rise(test, reads, "retry")


# --- lifecycle: the predecessor's image (D23) -----------------------------------------------------------------------


@dataclass(frozen=True)
class _Host:
    reply: ToolReply
    entry: dict[str, JsonValue]


async def _host_entry(reads: Reads, subject: Subject) -> _Host | None:
    """The subject host's `list_containers` entry, or None when the read or the host's entry failed."""
    reply = await reads.call("list_containers", {"host": subject.host_id, "include_removed": True})
    data = _data(reply)
    if data is None:
        return None
    entry = next((h for h in _objs(data.get("hosts")) if h.get("hostId") == subject.host_id), None)
    if entry is None or entry.get("error"):
        return None
    return _Host(reply, entry)


async def _image_test(test: PlannedTest, reads: Reads, *, same: bool) -> Outcome:
    s, w = test.subject, _incident(test)
    host = await _host_entry(reads, s)
    if host is None:
        return _blind("list_containers")
    containers, removed = _objs(host.entry.get("containers")), _objs(host.entry.get("removed"))
    me = next((c for c in (*containers, *removed) if c.get("containerId") == s.container_id), None)
    if me is None:
        return _blind("list_containers")
    name, image = _str(me.get("name")), _str(me.get("image"))

    def in_window(r: dict[str, JsonValue]) -> bool:
        at = parse_time_ns(r.get("removedAt"))
        return at is not None and w.start_unix_nano <= at <= w.end_unix_nano

    predecessors = [r for r in removed if r.get("name") == name and r.get("containerId") != s.container_id]
    found = any((_str(r.get("image")) == image) == same for r in predecessors if in_window(r))
    return Outcome("found" if found else "none", (_ev(host.reply),))


@diagnostic("lifecycle.new_image", calls=1)
async def lifecycle_new_image(test: PlannedTest, reads: Reads) -> Outcome:
    """A predecessor of the same name, removed in the window, ran another image: a redeploy."""
    return await _image_test(test, reads, same=False)


@diagnostic("lifecycle.same_image", calls=1)
async def lifecycle_same_image(test: PlannedTest, reads: Reads) -> Outcome:
    """A predecessor of the same name, removed in the window, ran the same image: a restart or config change."""
    return await _image_test(test, reads, same=True)


# --- neighbours (D16) -----------------------------------------------------------------------------------------------


def _level(metric: str, x: float) -> str:
    return f"{x / 1048576:.1f} MiB" if metric == "memory" else f"{x:.1f}%"


def _first_rise(stats: StatsExtract) -> tuple[bool, str, Change | None]:
    """(usable, metric, the first rise): memory, then CPU. Runs off the event loop (D-277)."""
    if stats.step_s <= 0:
        return False, "", None
    step_ns = int(stats.step_s * _S)
    usable = False
    for metric, values, spec in (("memory", stats.memory, changes.MEMORY), ("cpu", stats.cpu, changes.CPU)):
        found = changes.detect_changes(
            Series(stats.times_ns, step_ns, [float("nan") if v is None else v for v in values]), spec
        )
        if found is None:
            continue
        usable = True
        rise = next((c for c in found if c.direction > 0), None)
        if rise is not None:
            return True, metric, rise
    return usable, "", None


@diagnostic("neighbours.concurrent_rise", calls=1 + MAX_NEIGHBOURS)
async def neighbours_concurrent_rise(test: PlannedTest, reads: Reads) -> Outcome:
    """A running neighbour on the same host whose memory or CPU rose in the incident window."""
    s, w = test.subject, _incident(test)
    host = await _host_entry(reads, s)
    if host is None:
        return _blind("list_containers")
    running = [
        c
        for c in _objs(host.entry.get("containers"))
        if c.get("state") == "running" and _str(c.get("containerId")) and c.get("containerId") != s.container_id
    ]
    neighbours = sorted(running, key=lambda c: (_str(c.get("name")), _str(c.get("containerId"))))[:MAX_NEIGHBOURS]
    if not neighbours:
        return Outcome("none", (_ev(host.reply),))
    reads_of: list[tuple[dict[str, JsonValue], ToolReply]] = []
    for n in neighbours:
        args: dict[str, JsonValue] = {
            "container": _str(n.get("containerId")),
            "host": s.host_id,
            **_span(w),
            "points": recon.STATS_POINTS,
        }
        reads_of.append((n, await reads.call("get_container_stats_history", args)))
    first_usable: ToolReply | None = None
    for n, reply in reads_of:
        data = _data(reply)
        if data is None:
            continue
        stats = recon.parse_stats(data)
        usable, metric, rise = await anyio.to_thread.run_sync(_first_rise, stats)
        if not usable:
            continue
        first_usable = first_usable or reply
        if rise is None:
            continue
        ref = pb.ContainerRef(host_id=s.host_id, container_id=_str(n.get("containerId")))
        record = reply.evidence[0]
        excerpt = (
            f"neighbour {_str(n.get('name'))} {metric} rose from {_level(metric, rise.level_a)} to "
            f"{_level(metric, rise.level_b)} between {format_time_ns(rise.start_ns)} and "
            f"{format_time_ns(rise.end_ns)} (step {stats.step_s:g} s) on host {s.host_id}"
        )
        link = stats_link(ref, record.range if record.HasField("range") else None)
        derived = Derived(ref, rise.start_ns, rise.end_ns, excerpt, link, (_ev(host.reply), record.evidence_id))
        return Outcome("found", derived=derived)
    if first_usable is not None:
        return Outcome("none", (_ev(first_usable),))
    return _blind("get_container_stats_history")
