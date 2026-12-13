"""Concurrency classes from YAML (spec L2-M3-S02 §6.3; D5; invariants 5 and 9).

`store` allows 2 in flight overall and `agent` 2 per host, matching MCP's per-caller shares and never looser. A
per-host key means a slow host never holds another host's reads (invariant 9); a key's semaphore lives only while a
call holds or awaits it (invariant 5). Keys are acquired in one global order, overall classes first, so no deadlock.
"""

from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import anyio

from sre_agent.config.models import ConcurrencyClass, ToolRule
from sre_agent.gateway.values import JsonValue

type ClassKey = tuple[str, str]  # (class name, "" for overall | host | "*")


def classify(
    rules: Mapping[str, ToolRule],
    classes: Mapping[str, ConcurrencyClass],
    tool: str,
    arguments: Mapping[str, JsonValue],
) -> tuple[ClassKey, ...] | None:
    """The keys a call takes, in acquisition order; None when the tool is not configured (D4)."""
    rule = rules.get(tool)
    if rule is None:
        return None
    names = rule.classes
    if rule.when_any is not None and any(arguments.get(a) is not None for a in rule.when_any.arguments):
        names = rule.when_any.classes
    keys: list[ClassKey] = []
    for name in sorted(names, key=lambda n: (classes[n].per_host, n)):
        if classes[name].per_host:
            host = arguments.get("host")
            keys.append((name, str(host) if host is not None and str(host) != "" else "*"))
        else:
            keys.append((name, ""))
    return tuple(keys)


@dataclass
class _Slot:
    semaphore: anyio.Semaphore
    users: int = 0  # holders and waiters
    holders: int = 0


@dataclass
class ClassGate:
    limits: Mapping[str, int]
    _slots: dict[ClassKey, _Slot] = field(default_factory=dict)
    max_in_flight: dict[ClassKey, int] = field(default_factory=dict)

    @classmethod
    def of(cls, classes: Mapping[str, ConcurrencyClass]) -> "ClassGate":
        return cls({name: c.limit for name, c in classes.items()})

    @asynccontextmanager
    async def hold(self, keys: Sequence[ClassKey]) -> AsyncIterator[None]:
        held: list[ClassKey] = []
        try:
            for key in keys:
                slot = self._slots.get(key)
                if slot is None:
                    slot = self._slots[key] = _Slot(anyio.Semaphore(self.limits[key[0]]))
                slot.users += 1
                try:
                    await slot.semaphore.acquire()
                except BaseException:
                    self._leave(key, slot)
                    raise
                slot.holders += 1
                self.max_in_flight[key] = max(self.max_in_flight.get(key, 0), slot.holders)
                held.append(key)
            yield
        finally:
            for key in reversed(held):
                slot = self._slots[key]
                slot.holders -= 1
                slot.semaphore.release()
                self._leave(key, slot)

    def _leave(self, key: ClassKey, slot: _Slot) -> None:
        slot.users -= 1
        if slot.users == 0:
            del self._slots[key]

    def in_flight(self) -> dict[ClassKey, int]:
        return {key: slot.holders for key, slot in self._slots.items() if slot.holders}
