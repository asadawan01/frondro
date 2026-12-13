"""Normalizing MCP results into sre/v1 Evidence and Gaps (spec L2-M3-S02 §6.4, §6.5; D7, D8).

Every function here reads the **redacted** result. Evidence is a compact excerpt with a link into the dashboard, never
a raw page; every missing-data field becomes a Gap of one of the proto's ten kinds (`investigator.proto:327`), in the
§6.4 table's row order, then in source order. Ids are assigned by the conversation scope, not here.
"""

import calendar
import hashlib
import json
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final
from urllib.parse import quote

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.gateway.values import JsonValue, canonical_json

MIN_RANGE_MS: Final = 60_000  # statsRange.ts MIN_RANGE_MS: a Custom range is at least a minute
_RFC3339: Final = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt]([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]{1,9}))?([Zz]|[+-][0-9]{2}:[0-9]{2})"
)
_HEX64: Final = re.compile(r"[0-9a-f]{64}")

LINE_TOOLS: Final = frozenset({"get_container_logs", "search_container_logs", "get_log_context"})
_SUMMARIES: Final = ("cpuPercent", "memoryBytes", "networkRxBytesPerSecond", "networkTxBytesPerSecond")
_SERIES_KEYS: Final = frozenset({"lines", "matches", "buckets", "points", "samples", "containers"})
_HISTOGRAM_COLUMNS: Final = ("start", "stdout", "stderr")
_POINT_COLUMNS: Final = (
    "time",
    "cpuPercent",
    "cpuPercentMax",
    "memoryBytes",
    "memoryBytesMax",
    "networkRxBytesPerSecond",
    "networkTxBytesPerSecond",
)
_SAMPLE_COLUMNS: Final = (
    "timestamp",
    "cpuPercent",
    "memoryUsedBytes",
    "memoryPercent",
    "networkRxBytesPerSecond",
    "networkTxBytesPerSecond",
)
# Error codes that are missing data (rows 18-20); every other error is a wrong call or a failure, not a Gap (D7).
ERROR_GAP_KINDS: Final = {
    "metrics_disabled": "metrics_disabled",
    "archive_disabled": "archive_disabled",
    "metrics_unavailable": "unavailable",
    "archive_unavailable": "unavailable",
    "host_unavailable": "unavailable",
}

type Obj = dict[str, JsonValue]


def parse_time_ns(value: JsonValue) -> int | None:
    """UTC RFC 3339 with up to nine fractional digits to integer nanoseconds, by hand (G6)."""
    if not isinstance(value, str):
        return None
    m = _RFC3339.fullmatch(value)
    if m is None:
        return None
    year, month, day, hour, minute, second, fraction, zone = m.groups()
    if not (1 <= int(month) <= 12 and 1 <= int(day) <= 31 and int(hour) < 24 and int(minute) < 60):
        return None
    seconds = calendar.timegm((int(year), int(month), int(day), int(hour), int(minute), int(second), 0, 0, 0))
    if zone not in ("Z", "z"):
        sign = 1 if zone[0] == "+" else -1
        seconds -= sign * (int(zone[1:3]) * 3600 + int(zone[4:6]) * 60)
    return seconds * 1_000_000_000 + int((fraction or "").ljust(9, "0"))


_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)


def format_time_ns(ns: int) -> str:
    """The inverse of parse_time_ns, as Go's RFC3339Nano: UTC, the fraction's trailing zeros trimmed (spec L2-M3-S05
    D27)."""
    seconds, fraction = divmod(ns, 1_000_000_000)
    text = (_EPOCH + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{text}.{fraction:09d}".rstrip("0") + "Z" if fraction else f"{text}Z"


def _obj(v: JsonValue) -> Obj:
    return v if isinstance(v, dict) else {}


def _objs(v: JsonValue) -> list[Obj]:
    return [item for item in v if isinstance(item, dict)] if isinstance(v, list) else []


def _str(v: JsonValue) -> str:
    return v if isinstance(v, str) else ""


def _int(v: JsonValue) -> int:
    return v if isinstance(v, int) and not isinstance(v, bool) else 0


def _num(v: JsonValue) -> str:
    return json.dumps(v, ensure_ascii=False)


def _lines(data: Obj) -> list[Obj]:
    return _objs(data["matches"] if "matches" in data else data.get("lines"))


def _container(data: Obj) -> pb.ContainerRef | None:
    host = _str(data.get("hostId"))
    cid = _str(data.get("containerId")) or _str(_obj(data.get("container")).get("containerId"))  # get_container
    return pb.ContainerRef(host_id=host, container_id=cid) if host and cid else None


def _time_range(start: int | None, end: int | None) -> pb.TimeRange | None:
    if start is None and end is None:
        return None
    return pb.TimeRange(start_unix_nano=start or 0, end_unix_nano=end or 0)


def _line_range(lines: list[Obj]) -> pb.TimeRange | None:
    times = [t for t in (parse_time_ns(line.get("timestamp")) for line in lines) if t is not None]
    return _time_range(times[0], times[-1]) if times else None


def _call_range(arguments: Mapping[str, JsonValue]) -> pb.TimeRange | None:
    return _time_range(parse_time_ns(arguments.get("since")), parse_time_ns(arguments.get("until")))


def _reply_range(data: Obj, arguments: Mapping[str, JsonValue]) -> pb.TimeRange | None:
    start, end = parse_time_ns(data.get("from")), parse_time_ns(data.get("to"))
    if start is not None and end is not None:
        return _time_range(start, end)
    return _line_range(_lines(data)) or _call_range(arguments)


# --- gaps (§6.4) --------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _At:
    tool: str
    container: pb.ContainerRef | None
    range: pb.TimeRange | None


def _gap(at: _At, kind: str, detail: str) -> pb.Gap:
    gap = pb.Gap(kind=kind, tool=at.tool, detail=detail)
    if at.container is not None:
        gap.container.CopyFrom(at.container)
    if at.range is not None:
        gap.range.CopyFrom(at.range)
    return gap


def _groups(tool: str, data: Obj) -> list[tuple[_At, Obj]]:
    if tool != "search_logs":
        return []
    return [(_At(tool, _container(g), _line_range(_lines(g))), g) for g in _objs(data.get("containers"))]


def ok_gaps(tool: str, arguments: Mapping[str, JsonValue], data: Obj) -> list[pb.Gap]:
    """The Gaps of a successful result, in the table's row order, then source order (D7)."""
    at = _At(tool, _container(data), _reply_range(data, arguments))
    hosts = _objs(data.get("hosts")) if tool == "list_containers" else []
    host_at = _At(tool, None, None)
    groups = _groups(tool, data)
    lines = _lines(data)
    out: list[pb.Gap] = []
    note_reply = "note" in data and not data.get("points")

    if tool == "get_container_stats_history":
        coverage = data.get("coverage")
        if isinstance(coverage, int | float) and not isinstance(coverage, bool) and coverage < 1:  # 1
            points = data.get("points")
            count = len(points) if isinstance(points, list) else 0
            out.append(_gap(at, "coverage", f"coverage {_num(coverage)} over {count} points"))
        if note_reply:  # 2
            out.append(_gap(at, "coverage", "no settled point in the range"))
        for seg in _objs(data.get("segments")):  # 3
            if seg.get("status") == "unavailable":
                detail = (
                    f"{_str(seg.get('tier'))} tier unavailable from {_str(seg.get('from'))} to {_str(seg.get('to'))}"
                )
                out.append(_gap(at, "unavailable", detail))
        if not note_reply:  # 4
            for metric in _SUMMARIES:
                if metric in data and data[metric] is None:
                    out.append(_gap(at, "null_points", f"{metric} has no point in the range"))
    unsearched = _objs(data.get("unsearched"))  # 5
    if unsearched:
        ids = ",".join(_str(h.get("hostId")) for h in unsearched)
        out.append(_gap(at, "unsearched", f"{len(unsearched)} host(s) not searched: {ids}"))
    if tool in ("get_container_logs", "search_container_logs"):
        if data.get("archive") == "not_archived":  # 6
            out.append(_gap(at, "not_archived", "not archived: the newest lines from the agent only"))
        elif data.get("archive") == "unavailable":  # 7
            out.append(_gap(at, "unavailable", "archive unavailable: the newest lines from the agent only"))
    for where, source in ([(at, data)] if tool in LINE_TOOLS else []) + groups:  # 8
        if _int(source.get("omitted")) > 0:
            out.append(_gap(where, "omitted", f"{_int(source.get('omitted'))} lines left out by the 64 KiB reply cap"))
    for host in hosts:  # 9
        if _int(host.get("removedOmitted")) > 0:
            detail = f"host {_str(host.get('hostId'))}: {_int(host.get('removedOmitted'))} removed containers left out"
            out.append(_gap(host_at, "omitted", detail))
    for where, group_lines in [(at, lines), *((w, _lines(g)) for w, g in groups)]:  # 10
        cut = sum(1 for line in group_lines if line.get("truncated") is True)
        if cut:
            out.append(_gap(where, "truncated", f"{cut} lines cut at 2 KiB"))
    if data.get("truncated") is True:  # 11
        if tool in ("get_container_logs", "search_container_logs"):
            out.append(_gap(at, "truncated", "the agent dropped older lines"))
        elif tool == "get_container_stats":
            out.append(_gap(at, "truncated", "the agent dropped the oldest samples"))
    scanned = {"get_log_histogram": "scannedTo", "search_container_logs": "totalScannedTo"}.get(tool)  # 12
    if scanned is not None and isinstance(data.get(scanned), str):
        out.append(_gap(at, "truncated", f"counted only to {_str(data.get(scanned))}"))
    for where, group_lines in [(at, lines), *((w, _lines(g)) for w, g in groups)]:  # 13
        rows = sum(1 for line in group_lines if line.get("kind") == "gap")
        if rows:
            out.append(_gap(where, "unavailable", f"{rows} archive gap rows"))
    if tool == "get_container_stats" and data.get("sampled") is False:  # 14
        out.append(_gap(at, "unavailable", f"not sampled: {_str(data.get('note'))}"))
    if tool == "search_logs" and _int(data.get("containersNotSearched")) > 0:  # 15
        out.append(
            _gap(at, "containers_not_searched", f"{_int(data.get('containersNotSearched'))} containers not searched")
        )
    for host in hosts:  # 16
        if _str(host.get("error")):
            out.append(_gap(host_at, "unavailable", f"host {_str(host.get('hostId'))}: {_str(host.get('error'))}"))
    for host in hosts:  # 17
        code = _str(host.get("archiveError"))
        if code:
            kind = "archive_disabled" if code == "archive_disabled" else "unavailable"
            out.append(_gap(host_at, kind, f"host {_str(host.get('hostId'))}: archive {code}"))
    return out


def _call_at(tool: str, arguments: Mapping[str, JsonValue]) -> _At:
    host, container = arguments.get("host"), arguments.get("container")
    ref = None
    if isinstance(host, str) and host and isinstance(container, str) and _HEX64.fullmatch(container):
        ref = pb.ContainerRef(host_id=host, container_id=container)
    return _At(tool, ref, _call_range(arguments))


def error_gaps(tool: str, arguments: Mapping[str, JsonValue], code: str) -> list[pb.Gap]:
    """Rows 18-20: the errors that are missing data; every other code yields no Gap."""
    kind = ERROR_GAP_KINDS.get(code)
    return [] if kind is None else [_gap(_call_at(tool, arguments), kind, code)]


def busy_gap(tool: str, arguments: Mapping[str, JsonValue], retries: int) -> pb.Gap:
    """Row 21: still busy after the last retry (D6)."""
    return _gap(_call_at(tool, arguments), "unavailable", f"busy after {retries} retries")


# --- renderers (§6.5) ---------------------------------------------------------------------------------------------


def _marker(k: int) -> str:
    return f"[{k} lines not shown]"


def _clip(text: str, room: int) -> str:
    return text if len(text) <= room else (text[: max(room - 1, 0)] + "…" if room > 0 else "")


def _keep(rows: list[str], order: Iterator[int], head: list[str], max_chars: int) -> str:
    """`head`, then the marker when rows are cut, then the rows taken in `order` while they fit, in row order."""
    n = len(rows)
    fixed = sum(len(h) for h in head)
    worst = len(_marker(n))
    chosen: list[int] = []
    used = 0
    indices = list(order)
    for i in indices:
        k = len(chosen) + 1
        cut = n - k
        parts = len(head) + (1 if cut else 0) + k
        if fixed + (worst if cut else 0) + used + len(rows[i]) + parts - 1 > max_chars:
            break
        chosen.append(i)
        used += len(rows[i])
    if not chosen and indices:  # not even the anchor-end row fits whole: clip it
        cut = n - 1
        parts = len(head) + (1 if cut else 0) + 1
        room = max_chars - fixed - (worst if cut else 0) - (parts - 1)
        if room > 0:
            first = indices[0]
            rows = [*rows]
            rows[first] = _clip(rows[first], room)
            chosen = [first]
    cut = n - len(chosen)
    return "\n".join([*head, *([_marker(cut)] if cut else []), *(rows[i] for i in sorted(chosen))])


def _line_text(line: Obj, anchor: bool) -> str:
    kind = line.get("kind")
    if kind == "divider":
        text = f"-- earlier container {_str(line.get('containerId'))[:12]} --"
    elif kind == "gap":
        text = "-- archive gap --"
    else:
        parts = (_str(line.get("timestamp")), _str(line.get("stream")), _str(line.get("message")))
        text = " ".join(p for p in parts if p) + (" [cut]" if line.get("truncated") is True else "")
    return "> " + text if anchor else text


def _nearest(n: int, anchor: int) -> Iterator[int]:
    yield anchor
    for d in range(1, n):
        if anchor - d >= 0:
            yield anchor - d
        if anchor + d < n:
            yield anchor + d


def render_lines(lines: list[Obj], max_chars: int, *, anchor: int | None = None, head: list[str] | None = None) -> str:
    """One row per line; kept from the newest end, or nearest the anchor for get_log_context."""
    head = head or []
    if not lines:
        return _clip("\n".join([*head, "(no lines)"]), max_chars)
    rows = [_line_text(line, i == anchor) for i, line in enumerate(lines)]
    order = _nearest(len(rows), anchor) if anchor is not None else iter(range(len(rows) - 1, -1, -1))
    return _keep(rows, order, head, max_chars)


def _cell(v: JsonValue) -> str:
    return "-" if v is None else (v if isinstance(v, str) else _num(v))


def render_series(items: list[Obj], columns: tuple[str, ...], max_chars: int) -> str:
    """A header naming the columns, then one compact row per item, kept from the newest end."""
    rows = [" ".join(_cell(item.get(c)) for c in columns) for item in items]
    header = " ".join(columns)
    if len(header) > max_chars:
        return ""
    return _keep(rows, iter(range(len(rows) - 1, -1, -1)), [header], max_chars)


def render_object(data: Obj, max_chars: int) -> str:
    """Compact JSON of the result without its line and series arrays, cut at a character boundary."""
    obj = {("totalMatches≈" if k == "totalMatches" else k): v for k, v in data.items() if k not in _SERIES_KEYS}
    text = json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
    if len(text) <= max_chars:
        return text
    keep = max(max_chars - len(f" …[{len(text)} chars cut]"), 0)
    return text[:keep] + f" …[{len(text) - keep} chars cut]"


def _object_and_series(data: Obj, items: list[Obj], columns: tuple[str, ...], max_chars: int) -> str:
    head = render_object(data, max_chars)
    room = max_chars - len(head) - 1
    series = render_series(items, columns, room) if items and room > 0 else ""
    return f"{head}\n{series}" if series else head


# --- evidence (§6.5) ----------------------------------------------------------------------------------------------


def _container_path(ref: pb.ContainerRef | None, arguments: Mapping[str, JsonValue]) -> tuple[str, bool]:
    """`C`, or the fallback `/hosts/<host>` or `/`; the flag says whether it is a container route."""
    if ref is not None:
        return f"/hosts/{quote(ref.host_id, safe='')}/containers/{quote(ref.container_id, safe='')}", True
    host = arguments.get("host")
    return (f"/hosts/{quote(host, safe='')}", False) if isinstance(host, str) and host else ("/", False)


def _logs_at(path: str, is_container: bool, t: str) -> str:
    return f"{path}?logsAt={quote(t, safe=':')}" if is_container and t else path


def _stats_link(path: str, is_container: bool, span: pb.TimeRange | None) -> str:
    if not is_container:
        return path
    if span is None or not span.end_unix_nano:
        return f"{path}?tab=stats"
    to_ms = span.end_unix_nano // 1_000_000
    from_ms = min(span.start_unix_nano // 1_000_000, to_ms - MIN_RANGE_MS)
    return f"{path}?tab=stats&statsRange={from_ms}_{to_ms}"


def logs_link(ref: pb.ContainerRef, t: str) -> str:
    """D-255's logs form for a derived record (spec L2-M3-S05 D27): `C?logsAt=<t>`, or `C` when `t` is empty."""
    path, is_container = _container_path(ref, {})
    return _logs_at(path, is_container, t)


def stats_link(ref: pb.ContainerRef, span: pb.TimeRange | None) -> str:
    """D-255's stats form for a derived record (spec L2-M3-S05 D27): `C?tab=stats&statsRange=<from>_<to>`."""
    path, is_container = _container_path(ref, {})
    return _stats_link(path, is_container, span)


def _newest_time(lines: list[Obj]) -> str:
    for line in reversed(lines):
        if parse_time_ns(line.get("timestamp")) is not None:
            return _str(line.get("timestamp"))
    return ""


def _cursor(data: Obj) -> str:
    return _str(data.get("olderCursor")) or _str(data.get("newerCursor"))


def arguments_digest(arguments: Mapping[str, JsonValue]) -> str:
    return "sha256:" + hashlib.sha256(canonical_json(dict(arguments)).encode("utf-8")).hexdigest()


def evidence(
    tool: str,
    arguments: Mapping[str, JsonValue],
    data: Obj,
    max_chars: int,
    read_ns: int,
    redact: Callable[[str], str],
) -> list[pb.Evidence]:
    """The evidence records of one OK result (D8): one, or one per `search_logs` group. `arguments` are redacted."""
    digest = arguments_digest(arguments)

    def record(ref: pb.ContainerRef | None, span: pb.TimeRange | None, cursor: str, excerpt: str, link: str) -> None:
        ev = pb.Evidence(tool=tool, arguments_digest=digest, cursor=cursor, excerpt=redact(excerpt), link=link)
        if ref is not None:
            ev.container.CopyFrom(ref)
        if span is not None:
            ev.range.CopyFrom(span)
        out.append(ev)

    out: list[pb.Evidence] = []
    ref = _container(data)
    path, is_container = _container_path(ref, arguments)
    if tool in LINE_TOOLS:
        lines = _lines(data)
        raw = data.get("anchor") if tool == "get_log_context" else None
        anchor = raw if isinstance(raw, int) and not isinstance(raw, bool) and 0 <= raw < len(lines) else None
        at_anchor = _str(lines[anchor].get("timestamp")) if anchor is not None else ""
        t = at_anchor if parse_time_ns(at_anchor) is not None else _newest_time(lines)
        total = data.get("totalMatches")
        head = [f"totalMatches≈{_num(total)}"] if tool == "search_container_logs" and total is not None else []
        excerpt = render_lines(lines, max_chars, anchor=anchor, head=head)
        record(ref, _line_range(lines), _cursor(data), excerpt, _logs_at(path, is_container, t))
    elif tool == "get_log_histogram":
        buckets = _objs(data.get("buckets"))
        busiest, most = "", -1
        for bucket in buckets:  # ties → the newest
            count = _int(bucket.get("stdout")) + _int(bucket.get("stderr"))
            if count >= most:
                busiest, most = _str(bucket.get("start")), count
        t = busiest if _int(data.get("total")) > 0 else ""
        span = _time_range(parse_time_ns(data.get("from")), parse_time_ns(data.get("to")))
        excerpt = _object_and_series(data, buckets, _HISTOGRAM_COLUMNS, max_chars)
        record(ref, span, _cursor(data), excerpt, _logs_at(path, is_container, t))
    elif tool == "search_logs":
        groups = _objs(data.get("containers"))
        if not groups:
            record(None, None, "", render_object(data, max_chars), "/")
        for group in groups:
            gref = _container(group)
            gpath, gis = _container_path(gref, {})
            matches = _lines(group)
            excerpt = render_lines(matches, max_chars)
            record(gref, _line_range(matches), _cursor(group), excerpt, _logs_at(gpath, gis, _newest_time(matches)))
    elif tool == "get_container_stats":
        span = _time_range(parse_time_ns(data.get("first")), parse_time_ns(data.get("last")))
        samples = _objs(data.get("samples"))
        excerpt = _object_and_series(data, samples, _SAMPLE_COLUMNS, max_chars)
        link = _stats_link(path, is_container, span if data.get("sampled") is not False else None)
        record(ref, span, "", excerpt, link)
    elif tool == "get_container_stats_history":
        span = _time_range(parse_time_ns(data.get("from")), parse_time_ns(data.get("to")))
        if span is None or not span.start_unix_nano:  # a note reply: the call's range, until defaulting to now
            since, until = parse_time_ns(arguments.get("since")), parse_time_ns(arguments.get("until"))
            span = _time_range(since, until if until is not None else read_ns) if since is not None else None
        excerpt = _object_and_series(data, _objs(data.get("points")), _POINT_COLUMNS, max_chars)
        record(ref, span, "", excerpt, _stats_link(path, is_container, span))
    elif tool == "get_container":
        record(ref, None, "", render_object(data, max_chars), path)
    else:  # list_hosts, get_host, list_containers
        record(None, None, "", render_object(data, max_chars), path)
    return out
