"""The claim verifier (spec L2-M3-S07 §6.3; D2, D3, D14, D19, D21; L2 🔶10): every claim about the system cites
evidence that the ledger supports, checked with no model call.

A claim is `Claim{text, evidence_ids, general}`. `check_claims` drops a claim with no ids unless it is a general
candidate with no checkable token (UNCITED), one citing an id the ledger lacks (UNKNOWN_EVIDENCE), and one with a time
or a value that no cited record, nor a record it was derived from, supports (MISMATCH); a time matches within
`TIME_TOLERANCE_NS`, a value within half a unit of the claim's last digit, after unit conversion. Unit-less numbers are
not checked. Free-text answers use the answer form: segments end with `[e3]`, `[e3, e5]` or `[general]`, and unmarked
trailing text is a general candidate (`parse_answer`). The reusable node `claims.verify` checks any state that inherits
`AnswerFields` (`draft` → `answer`) and emits one `ClaimRejected` per drop; it never emits `AnswerReady` (S09 does,
from `answer_segments`). It is package level because the conversation and the investigation both use it. The log
carries counts only, never a claim.
"""

import logging
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.gateway.normalize import parse_time_ns
from sre_agent.graph.context import node_context
from sre_agent.registry import REGISTRIES

TIME_TOLERANCE_NS: Final = 60_000_000_000
DAY_NS: Final = 86_400_000_000_000

_S: Final = 1_000_000_000
_UNITS: Final[Mapping[str, tuple[str, float]]] = {
    "%": ("percent", 1.0),
    "KiB": ("bytes", 2.0**10),
    "MiB": ("bytes", 2.0**20),
    "GiB": ("bytes", 2.0**30),
    "KB": ("bytes", 2.0**10),
    "MB": ("bytes", 2.0**20),
    "GB": ("bytes", 2.0**30),
    "/min": ("rate", 1.0),
}
_UNIT: Final = r"(%|KiB|MiB|GiB|KB|MB|GB|/min)(?!\w)"
_ABSOLUTE: Final = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.(\d{1,9}))?(?:Z|[+-]\d{2}:\d{2})")
_CLOCK: Final = re.compile(r"(?<![\d:])([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?(?![\d:])(?: UTC|Z)?")
_QUANTITY: Final = re.compile(r"(?<![\w.])(\d+(?:\.\d+)?)\s?" + _UNIT)
_NUMBER: Final = re.compile(r"(?<![\w.])(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)(?:\s?" + _UNIT + ")?")
_MENTION: Final = re.compile(r"\b[eg]\d+\b")
_MARKER: Final = re.compile(r"\[\s*(general|e\d+(?:\s*,\s*e\d+)*)\s*\]")
_PUNCT: Final = re.compile(r"[.,;:!?]+")
_GENERAL: Final = "general"

log = logging.getLogger("sre_agent")


class Claim(BaseModel):
    """One claim: its text, the evidence it cites and whether it is a general candidate (D14)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    text: str
    evidence_ids: list[str]
    general: bool = False  # a general candidate: [general], unmarked text, or a next step


RejectionReason = Literal["uncited", "unknown_evidence", "mismatch"]

_REASONS: Final[Mapping[RejectionReason, pb.RejectionReason.ValueType]] = {
    "uncited": pb.REJECTION_REASON_UNCITED,
    "unknown_evidence": pb.REJECTION_REASON_UNKNOWN_EVIDENCE,
    "mismatch": pb.REJECTION_REASON_MISMATCH,
}


@dataclass(frozen=True)
class Rejection:
    claim: Claim
    reason: RejectionReason


class AnswerFields(BaseModel):
    """The mixin a state inherits to use `claims.verify` (S09: `conversation.v1`)."""

    draft: str = ""  # the unverified answer text, in the answer form (§6.3.2)
    answer: list[Claim] = Field(default_factory=list)  # what survived, in order; general ones marked


@dataclass(frozen=True)
class Quantity:
    value: float  # in base units: bytes, percent or per minute
    tolerance: float
    family: str


@dataclass(frozen=True)
class Specifics:
    """A text's checkable tokens (§6.3.1)."""

    times: tuple[tuple[int, int], ...]  # absolute instants as [t, t + w)
    clocks: tuple[tuple[int, int], ...]  # times of day in UTC: (ns since midnight, w)
    quantities: tuple[Quantity, ...]
    mentions: tuple[str, ...]  # e<n>/g<n>: the general screen only
    unparsed: int  # absolute-time matches that do not parse: each is a mismatch

    @property
    def empty(self) -> bool:
        return not (self.times or self.clocks or self.quantities or self.mentions or self.unparsed)


def _width(fraction: str | None) -> int:
    return _S if not fraction else 10 ** (9 - len(fraction))


def _absolute(text: str) -> tuple[list[tuple[int, int]], int]:
    times: list[tuple[int, int]] = []
    unparsed = 0
    for m in _ABSOLUTE.finditer(text):
        t = parse_time_ns(m.group(0))
        if t is None:
            unparsed += 1
        else:
            times.append((t, _width(m.group(1))))
    return times, unparsed


def specifics(text: str) -> Specifics:
    """The times, clock times, quantities and id mentions in `text` (D14)."""
    times, unparsed = _absolute(text)
    rest = _ABSOLUTE.sub(" ", text)  # §7 gotcha 9: a clock time inside an absolute one is not counted twice
    clocks = []
    for m in _CLOCK.finditer(rest):
        hours, minutes, seconds = m.group(1), m.group(2), m.group(3)
        tod = (int(hours) * 3600 + int(minutes) * 60 + int(seconds or 0)) * _S
        clocks.append((tod, _S if seconds else 60 * _S))
    quantities = []
    for m in _QUANTITY.finditer(rest):
        number, unit = m.group(1), m.group(2)
        family, factor = _UNITS[unit]
        decimals = len(number.partition(".")[2])
        quantities.append(Quantity(float(number) * factor, 0.5 * 10.0**-decimals * factor, family))
    return Specifics(tuple(times), tuple(clocks), tuple(quantities), tuple(_MENTION.findall(text)), unparsed)


@dataclass(frozen=True)
class _Candidate:
    value: float
    family: str  # "" for a raw number


def _record_side(records: Sequence[pb.Evidence]) -> tuple[list[tuple[int, int]], list[_Candidate]]:
    windows: list[tuple[int, int]] = []
    candidates: list[_Candidate] = []
    for ev in records:
        if ev.HasField("range") and ev.range.start_unix_nano > 0:
            start = ev.range.start_unix_nano
            windows.append((start, max(start, ev.range.end_unix_nano)))
        times, _ = _absolute(ev.excerpt)
        windows += [(t, t + w) for t, w in times]
        for m in _NUMBER.finditer(ev.excerpt):
            value = float(m.group(1))
            if not math.isfinite(value):
                continue
            if m.group(2):
                family, factor = _UNITS[m.group(2)]
                candidates.append(_Candidate(value * factor, family))
            else:
                candidates.append(_Candidate(value, ""))
    return windows, candidates


def _absolute_matches(a: int, w: int, windows: Sequence[tuple[int, int]]) -> bool:
    return any(a < e + TIME_TOLERANCE_NS and a + w > s - TIME_TOLERANCE_NS for s, e in windows)


def _clock_matches(tod: int, w: int, windows: Sequence[tuple[int, int]]) -> bool:
    for s, e in windows:
        lo, hi = s - TIME_TOLERANCE_NS, e + TIME_TOLERANCE_NS
        if hi - lo >= DAY_NS:
            return True
        for day in {lo // DAY_NS, hi // DAY_NS}:
            x = day * DAY_NS + tod
            if x <= hi and x + w > lo:
                return True
    return False


def _quantity_matches(q: Quantity, candidates: Sequence[_Candidate]) -> bool:
    slack = q.tolerance + 1e-9 * max(1.0, abs(q.value))
    return any((not c.family or c.family == q.family) and abs(q.value - c.value) <= slack for c in candidates)


def _check(claim: Claim, ids: Sequence[str], ledger: Mapping[str, pb.Evidence]) -> RejectionReason | None:
    found = specifics(claim.text)
    if not ids:
        return None if claim.general and found.empty else "uncited"
    if any(i not in ledger for i in ids):
        return "unknown_evidence"
    record_ids = list(ids)
    for i in ids:
        record_ids += [d for d in ledger[i].derived_from if d in ledger]
    windows, candidates = _record_side([ledger[i] for i in dict.fromkeys(record_ids)])
    if found.unparsed:
        return "mismatch"
    if not all(_absolute_matches(a, w, windows) for a, w in found.times):
        return "mismatch"
    if not all(_clock_matches(tod, w, windows) for tod, w in found.clocks):
        return "mismatch"
    if not all(_quantity_matches(q, candidates) for q in found.quantities):
        return "mismatch"
    return None


def check_claims(claims: Sequence[Claim], ledger: Mapping[str, pb.Evidence]) -> tuple[list[Claim], list[Rejection]]:
    """§6.3.1, per claim and in input order: the claims kept (general ones marked) and the rejections."""
    kept: list[Claim] = []
    dropped: list[Rejection] = []
    for claim in claims:
        ids = list(dict.fromkeys(claim.evidence_ids))
        reason = _check(claim, ids, ledger)
        if reason is not None:
            dropped.append(Rejection(claim, reason))
        else:
            kept.append(Claim(text=claim.text, evidence_ids=ids, general=not ids))
    return kept, dropped


def _breaks(raw: str) -> str:
    """The line breaks before a segment: none, one, or a blank line. They are kept at the head of the claim's text so
    that the web can rebuild the answer's Markdown blocks (a table's rows, a paragraph before a table) from the
    segments; everything else around a segment is trimmed (owner change 2026-11-29)."""
    count = raw[: len(raw) - len(raw.lstrip())].count("\n")
    return "\n\n" if count >= 2 else "\n" * count


def parse_answer(text: str) -> list[Claim]:
    """The answer form (§6.3.2): segments cut at citation markers, unmarked trailing text a general candidate. A
    segment keeps the line breaks before it (`_breaks`), so the claims rejoined give back the answer's layout."""
    claims: list[Claim] = []
    cut = 0
    for m in _MARKER.finditer(text):
        raw = text[cut : m.start()]
        segment = raw.strip()
        end = m.end()
        punct = _PUNCT.match(text, end)
        tail = ""
        if punct is not None:
            tail, end = punct.group(0), punct.end()
        body = m.group(1)
        ids = [] if body == _GENERAL else [i.strip() for i in body.split(",")]
        if segment:
            claims.append(Claim(text=_breaks(raw) + segment + tail, evidence_ids=ids, general=not ids))
        elif claims:  # a marker right after another: it extends the previous segment
            prev = claims[-1]
            merged = list(dict.fromkeys([*prev.evidence_ids, *ids]))
            claims[-1] = Claim(text=prev.text + tail, evidence_ids=merged, general=not merged)
        cut = end
    rest = text[cut:].strip()
    if rest:
        claims.append(Claim(text=_breaks(text[cut:]) + rest, evidence_ids=[], general=True))
    return claims


def verify_answer(text: str, ledger: Mapping[str, pb.Evidence]) -> tuple[list[Claim], list[Rejection]]:
    return check_claims(parse_answer(text), ledger)


def rejected_event(r: Rejection) -> pb.ClaimRejected:
    """The drop as shown on the wire: the claim's text and what it cited."""
    return pb.ClaimRejected(claim=r.claim.text, evidence_ids=list(r.claim.evidence_ids), reason=_REASONS[r.reason])


def answer_segments(claims: Sequence[Claim]) -> list[pb.AnswerSegment]:
    """The verified answer for S09's AnswerReady: evidence ids are empty exactly when general (proto :254)."""
    return [pb.AnswerSegment(text=c.text, evidence_ids=list(c.evidence_ids), general=c.general) for c in claims]


@REGISTRIES.node("claims.verify")
async def verify(state: Any) -> dict[str, Any]:
    """`check_answer`: `draft` → `answer`, one ClaimRejected per drop, no AnswerReady (D3). `state` is typed Any on
    purpose: an AnswerFields annotation would make LangGraph add its fields as graph channels (§7 F1)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    if not isinstance(state, AnswerFields):
        raise ValueError("claims.verify needs a state that inherits claims.AnswerFields")
    ctx = node_context()
    kept, dropped = verify_answer(state.draft, ctx.scope.ledger)
    emit = get_stream_writer()
    for r in dropped:
        emit(rejected_event(r))
    log.info(
        "verify %s: %d segments (%d general), %d claims dropped",
        ctx.scope.conversation_id,
        len(kept),
        sum(1 for c in kept if c.general),
        len(dropped),
    )
    return {"answer": kept}
