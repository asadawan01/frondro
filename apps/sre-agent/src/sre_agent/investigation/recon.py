"""The recon: nine fixed MCP reads planned by `gather`, fanned out by `Send` to `fetch` (spec L2-M3-S05 §6.4, §6.5;
D2, D3, D9, D10, D11, D30).

Every read is a `Gateway.call` (D-252): the gateway classifies, budgets, redacts and records it. `fetch` keeps only a
typed, bounded extract of the redacted reply (D7, D-257); its parsers never raise on a missing or ill-typed field. A
failed or busy call is a result with no extract, never an exception; `BudgetExhausted` and `GatewayNotReady` propagate.
The log carries counts only (§6.17).
"""

import logging
import re
from collections.abc import Sequence
from typing import Any, Final

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.gateway.gateway import ToolReply
from sre_agent.gateway.normalize import format_time_ns, parse_time_ns
from sre_agent.gateway.values import JsonValue
from sre_agent.graph.context import node_context
from sre_agent.investigation.state import (
    DetailExtract,
    HistogramExtract,
    InvestigationState,
    LinesExtract,
    ReconCall,
    ReconResult,
    StatsExtract,
    Subject,
)
from sre_agent.registry import REGISTRIES

DEFAULT_BASELINES: Final = ("24h", "7d")
MARGIN_MIN_S: Final = 300
MARGIN_MAX_S: Final = 86_400
HISTORY_TRAIL_S: Final = 30  # D-234: history trails real time by about 30 s
MIN_WINDOW_S: Final = 120
STATS_POINTS: Final = 60
HISTOGRAM_BUCKETS: Final = 120
ERROR_LINES: Final = 300
MAX_LINE_CHARS: Final = 512

_S: Final = 1_000_000_000
_DURATION: Final = re.compile(r"([1-9][0-9]*)([mhd])")
_UNIT_S: Final = {"m": 60, "h": 3_600, "d": 86_400}

log = logging.getLogger("sre_agent")


class ReconInputError(ValueError):
    """The recon cannot be planned: no subject, or a window too short to read (D11)."""


def parse_duration(text: str) -> int:
    """A baseline Duration (`24h`, `7d`, `90m`) in seconds."""
    m = _DURATION.fullmatch(text)
    if m is None:
        raise ReconInputError(f"baseline {text!r} is not a duration such as 24h or 7d")
    return int(m.group(1)) * _UNIT_S[m.group(2)]


def _floor_s(ns: int) -> int:
    return ns // _S * _S


def plan_recon(subject: Subject, now_ns: int, baselines: Sequence[str] = DEFAULT_BASELINES) -> list[ReconCall]:
    """The nine calls of §6.4, in order; pure. Raises ReconInputError for a window shorter than MIN_WINDOW_S."""
    if not baselines:
        raise ReconInputError("the recon needs at least one baseline")
    length = subject.end_unix_nano - subject.start_unix_nano
    margin = min(max(length // 2, MARGIN_MIN_S * _S), MARGIN_MAX_S * _S)
    w_start = _floor_s(subject.start_unix_nano - margin)
    w_end = _floor_s(min(subject.end_unix_nano + margin, now_ns - HISTORY_TRAIL_S * _S))
    if w_end - w_start < MIN_WINDOW_S * _S:
        raise ReconInputError(
            f"the incident window {format_time_ns(max(w_start, 0))} to {format_time_ns(max(w_end, 0))} is shorter "
            f"than {MIN_WINDOW_S} s (history trails real time by {HISTORY_TRAIL_S} s)"
        )
    windows = {"incident": (w_start, w_end)}
    for b in baselines:
        shift = parse_duration(b) * _S
        windows[b] = (w_start - shift, w_end - shift)
    at: dict[str, str | int | bool] = {"container": subject.container_id, "host": subject.host_id}

    def call(role: str, window: str, tool: str, **arguments: str | int | bool) -> ReconCall:
        start, end = windows[window]
        return ReconCall.model_validate(
            {
                "role": role,
                "window": window,
                "start_unix_nano": start,
                "end_unix_nano": end,
                "tool": tool,
                "arguments": {**at, **arguments},
            }
        )

    def span(window: str) -> dict[str, str]:
        start, end = windows[window]
        return {"since": format_time_ns(start), "until": format_time_ns(end)}

    base = baselines[0]
    histogram: dict[str, str | int | bool] = {"buckets": HISTOGRAM_BUCKETS, "include_removed": True}
    lines: dict[str, str | int | bool] = {"level": "error", "lines": ERROR_LINES, "include_removed": True}
    return [
        call("detail", "incident", "get_container"),
        *(
            call("stats", w, "get_container_stats_history", **span(w), points=STATS_POINTS)
            for w in ("incident", *baselines)
        ),
        call("histogram", "incident", "get_log_histogram", **span("incident"), **histogram),
        call("errors_histogram", "incident", "get_log_histogram", **span("incident"), **histogram, level="error"),
        call("errors_histogram", base, "get_log_histogram", **span(base), **histogram, level="error"),
        # since only, no until: the archive is read forward from the window's start, oldest first (D3)
        call("error_lines", "incident", "get_container_logs", since=span("incident")["since"], **lines),
        call("error_lines", base, "get_container_logs", since=span(base)["since"], **lines),
    ]


@REGISTRIES.node("recon.evidence_pack")
async def evidence_pack(state: InvestigationState) -> dict[str, Any]:
    """`gather`: plan the recon for the state's subject over the playbook's baselines; never empty (D11)."""
    ctx = node_context()
    if state.subject is None:
        raise ReconInputError("no subject: frame sets the container and range before gather")
    plan = plan_recon(state.subject, ctx.now_ns(), state.baselines or DEFAULT_BASELINES)  # frame's playbook (S06 D10)
    log.debug("recon plan %d calls", len(plan))
    return {"recon_plan": plan}


@REGISTRIES.node("recon.fetch")
async def fetch(item: Any) -> dict[str, list[ReconResult]]:
    """`fetch`: one recon read through the gateway. `item` is typed Any on purpose: a Pydantic annotation would make
    LangGraph add the model's fields as graph channels (D30)."""
    from langgraph.config import get_config, get_stream_writer  # LangGraph is imported only by what runs a graph

    call = item if isinstance(item, ReconCall) else ReconCall.model_validate(item)
    ctx = node_context()
    node_id = str(get_config()["metadata"]["langgraph_node"])
    reply = await ctx.gateway.call(ctx.scope, call.tool, call.arguments, node_id=node_id, emit=get_stream_writer())
    result = ReconResult(
        key=call.key,
        call_id=reply.call_id,
        outcome=reply.outcome,
        cached=reply.cached,
        evidence_ids=[e.evidence_id for e in reply.evidence],
        extract=extract(call, reply),
    )
    return {"recon": [result]}


# --- extracts (§6.5): defensive readers of the redacted reply ------------------------------------------------------


def extract(call: ReconCall, reply: ToolReply) -> DetailExtract | StatsExtract | HistogramExtract | LinesExtract | None:
    if reply.outcome != pb.TOOL_OUTCOME_OK or not isinstance(reply.data, dict):
        return None
    data = reply.data
    if call.role == "detail":
        return parse_detail(data)
    if call.role == "stats":
        return parse_stats(data)
    if call.role == "errors_histogram":
        return parse_histogram(data)
    if call.role == "error_lines":
        return parse_lines(data, call.end_unix_nano)
    return None  # the all-levels histogram is recon evidence only


def _str(v: JsonValue) -> str:
    return v if isinstance(v, str) else ""


def _int(v: JsonValue) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def _float(v: JsonValue) -> float | None:
    return float(v) if isinstance(v, int | float) and not isinstance(v, bool) else None


def _objs(v: JsonValue) -> list[dict[str, JsonValue]]:
    return [x for x in v if isinstance(x, dict)] if isinstance(v, list) else []


def parse_detail(data: dict[str, JsonValue]) -> DetailExtract | None:
    """A usable detail needs a `container` object (§6.6)."""
    container = data.get("container")
    if not isinstance(container, dict):
        return None
    return DetailExtract(
        state=_str(container.get("state")),
        started_at=_str(container.get("startedAt")),
        finished_at=_str(container.get("finishedAt")),
        exit_code=_int(container.get("exitCode")),
    )


def parse_stats(data: dict[str, JsonValue]) -> StatsExtract:
    """Points in order, `null` kept as None; a note reply gives empty lists."""
    times: list[int] = []
    memory: list[float | None] = []
    memory_max: list[float | None] = []
    cpu: list[float | None] = []
    for point in _objs(data.get("points")):
        t = parse_time_ns(point.get("time"))
        if t is None:
            continue
        times.append(t)
        memory.append(_float(point.get("memoryBytes")))
        memory_max.append(_float(point.get("memoryBytesMax")))
        cpu.append(_float(point.get("cpuPercent")))
    return StatsExtract(
        step_s=_float(data.get("stepSeconds")) or 0.0,
        times_ns=times,
        memory=memory,
        memory_max=memory_max,
        cpu=cpu,
        limit_bytes=_int(data.get("memoryLimitBytes")),
    )


def parse_histogram(data: dict[str, JsonValue]) -> HistogramExtract:
    starts: list[int] = []
    counts: list[int] = []
    for bucket in _objs(data.get("buckets")):
        t = parse_time_ns(bucket.get("start"))
        if t is None:
            continue
        starts.append(t)
        counts.append((_int(bucket.get("stdout")) or 0) + (_int(bucket.get("stderr")) or 0))
    return HistogramExtract(step_s=_float(data.get("stepSeconds")) or 0.0, starts_ns=starts, counts=counts)


def parse_lines(data: dict[str, JsonValue], end_ns: int) -> LinesExtract:
    """Real lines only (no gap or divider rows), oldest first, none after the window's end, at most ERROR_LINES
    (D3, §6.14)."""
    times_ns: list[int] = []
    times: list[str] = []
    texts: list[str] = []
    for line in _objs(data.get("lines")):
        stamp = _str(line.get("timestamp"))
        t = parse_time_ns(stamp)
        if line.get("kind") is not None or t is None or t > end_ns:
            continue
        if len(times_ns) == ERROR_LINES:
            break
        times_ns.append(t)
        times.append(stamp)
        texts.append(_str(line.get("message"))[:MAX_LINE_CHARS])
    order = sorted(range(len(times_ns)), key=times_ns.__getitem__)
    return LinesExtract(
        times_ns=[times_ns[i] for i in order],
        times=[times[i] for i in order],
        texts=[texts[i] for i in order],
        more=bool(_str(data.get("newerCursor"))),
    )
