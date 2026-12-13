"""One conversation's ledger, gaps, cache, id counters and budget meter (spec L2-M3-S02 §6.7; D9, D10; 🔶10).

S09 creates one per conversation and opens a turn around each turn; the class gates stay gateway-wide. After a restart
S09 rebuilds the ledger and gaps from the conversation's EvidenceAdded/GapFound events; the cache is not restored, so a
restart costs re-reads, never a wrong answer. Evidence a signal derived enters through `record_derived`, deduped by its
digest, an index rebuilt from the ledger (spec L2-M3-S05 D26).
"""

import re
import time
from collections import OrderedDict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

import anyio

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import Budgets, CacheBounds
from sre_agent.gateway.budget import BudgetMeter
from sre_agent.gateway.values import JsonValue, canonical_json
from sre_agent.registry import NAME_PATTERN

_ID: Final = re.compile(r"[a-z]([0-9]+)")

# The time anchors (docs/mcp.md §7): with them a read names a fixed window, so its result never changes (D9).
_ABSOLUTE_WITH: Final[Mapping[str, tuple[str, ...]]] = {
    "get_log_context": (),
    "get_container_logs": ("before", "until"),
    "search_container_logs": ("before", "until"),
    "get_log_histogram": ("until",),
    "search_logs": ("until",),
    "get_container_stats_history": ("until",),
}


def cache_key(tool: str, arguments: Mapping[str, JsonValue]) -> str:
    """Tool + canonical JSON of the **unredacted** arguments: key order ignored, defaults never filled in (D9)."""
    return f"{tool} {canonical_json(dict(arguments))}"


def is_absolute(tool: str, arguments: Mapping[str, JsonValue]) -> bool:
    anchors = _ABSOLUTE_WITH.get(tool)
    if anchors is None:
        return False
    return not anchors or any(arguments.get(a) is not None for a in anchors)


@dataclass(frozen=True)
class CachedResult:
    data: JsonValue  # redacted
    evidence: tuple[pb.Evidence, ...]
    gaps: tuple[pb.Gap, ...]
    size: int
    expires_at: float | None  # None: absolute, kept for the conversation's life


class ResultCache:
    """OK results only, LRU-bounded by entries and bytes (invariant 5); an entry larger than the cap is not kept."""

    def __init__(self, bounds: CacheBounds, clock: Callable[[], float]) -> None:
        self._bounds = bounds
        self._clock = clock
        self._entries: OrderedDict[str, CachedResult] = OrderedDict()
        self._bytes = 0

    def get(self, key: str) -> CachedResult | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        if entry.expires_at is not None and self._clock() >= entry.expires_at:
            self._drop(key)
            return None
        self._entries.move_to_end(key)  # a hit refreshes the LRU position, not the expiry
        return entry

    def put(
        self, key: str, data: JsonValue, evidence: Sequence[pb.Evidence], gaps: Sequence[pb.Gap], live: bool
    ) -> None:
        size = len(canonical_json(data)) + sum(len(e.excerpt) for e in evidence)
        if size > self._bounds.max_bytes:
            return
        if key in self._entries:
            self._drop(key)
        expires = self._clock() + self._bounds.live_ttl_ms / 1000 if live else None
        self._entries[key] = CachedResult(data, tuple(evidence), tuple(gaps), size, expires)
        self._bytes += size
        while len(self._entries) > self._bounds.max_entries or self._bytes > self._bounds.max_bytes:
            self._drop(next(iter(self._entries)))

    def _drop(self, key: str) -> None:
        self._bytes -= self._entries.pop(key).size

    def __len__(self) -> int:
        return len(self._entries)


def _next_after(ids: Iterable[str]) -> int:
    numbers = [int(m.group(1)) for m in (_ID.fullmatch(i) for i in ids) if m is not None]
    return max(numbers, default=0) + 1


class ConversationScope:
    def __init__(
        self,
        conversation_id: str,
        budgets: Budgets,
        cache: CacheBounds,
        *,
        clock: Callable[[], float] = time.monotonic,
        evidence: Iterable[pb.Evidence] = (),
        gaps: Iterable[pb.Gap] = (),
        calls: int = 0,
    ) -> None:
        self.conversation_id = conversation_id
        self.budget = BudgetMeter(budgets, clock)
        self.cache = ResultCache(cache, clock)
        self._ledger: dict[str, pb.Evidence] = {e.evidence_id: e for e in evidence}
        self._derived: dict[str, pb.Evidence] = {e.arguments_digest: e for e in self._ledger.values() if e.signal}
        self._gaps: list[pb.Gap] = list(gaps)
        self._next_evidence = _next_after(self._ledger)
        self._next_gap = _next_after(g.gap_id for g in self._gaps)
        self._next_call = calls + 1
        self._turn_id: str | None = None
        # Identical calls in flight (single-flight, D9): entries live only while their call does.
        self.in_flight: dict[str, anyio.Event] = {}

    @property
    def turn_id(self) -> str | None:
        return self._turn_id

    def begin_turn(self, turn_id: str) -> None:
        if self._turn_id is not None:
            raise RuntimeError(f"turn {self._turn_id} is still open")
        self._turn_id = turn_id
        self.budget.begin_turn()

    def end_turn(self) -> None:
        if self._turn_id is None:
            raise RuntimeError("no turn is open")
        self.budget.end_turn()
        self._turn_id = None

    @property
    def ledger(self) -> Mapping[str, pb.Evidence]:
        return MappingProxyType(self._ledger)

    @property
    def gaps(self) -> Sequence[pb.Gap]:
        return tuple(self._gaps)

    def next_call_id(self) -> str:
        call_id = f"c{self._next_call}"
        self._next_call += 1
        return call_id

    def record(self, evidence: Sequence[pb.Evidence], gaps: Sequence[pb.Gap]) -> None:
        """Assign `e<n>`/`g<n>` in place and append to the ledger and the gap list."""
        for ev in evidence:
            ev.evidence_id = f"e{self._next_evidence}"
            self._next_evidence += 1
            self._ledger[ev.evidence_id] = ev
        for gap in gaps:
            gap.gap_id = f"g{self._next_gap}"
            self._next_gap += 1
            self._gaps.append(gap)

    def record_derived(self, ev: pb.Evidence) -> tuple[pb.Evidence, bool]:
        """Record evidence a signal derived (spec L2-M3-S05 D26): (the ledger record, whether it is new).

        Refuses a record whose provenance is wrong; a digest already recorded returns that record unchanged. Never
        touches the gaps, the cache or the budget.
        """
        if not NAME_PATTERN.fullmatch(ev.signal):
            raise ValueError(f"derived evidence needs a registered signal name, not {ev.signal!r}")
        if ev.tool:
            raise ValueError("derived evidence has no tool")
        if not ev.arguments_digest:
            raise ValueError("derived evidence needs an arguments digest")
        if not ev.derived_from:
            raise ValueError("derived evidence needs the evidence it was derived from")
        unknown = [i for i in ev.derived_from if i not in self._ledger]
        if unknown:
            raise ValueError(f"derived evidence cites ids not in the ledger: {unknown}")
        existing = self._derived.get(ev.arguments_digest)
        if existing is not None:
            return existing, False
        ev.evidence_id = f"e{self._next_evidence}"
        self._next_evidence += 1
        self._ledger[ev.evidence_id] = ev
        self._derived[ev.arguments_digest] = ev
        return ev, True
