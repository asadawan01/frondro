"""Redaction from YAML, on by default (spec L2-M3-S02 §6.9; D13; L2 choice 10a).

Applied once, inside the gateway, before anything is cached, recorded, returned or emitted. Dict keys are left alone,
and so are the values of the server-made opaque identifiers, so paging and links keep working.
"""

import re
from collections.abc import Mapping
from typing import Final

from sre_agent.config.models import Redaction
from sre_agent.gateway.values import JsonValue

EXEMPT_KEYS: Final = frozenset({"cursor", "olderCursor", "newerCursor", "hostId", "containerId"})


class Redactor:
    def __init__(self, redaction: Redaction) -> None:
        self.enabled = redaction.enabled
        self._patterns = [(re.compile(p.regex), p.replacement) for p in redaction.patterns] if self.enabled else []

    def text(self, s: str) -> str:
        for pattern, replacement in self._patterns:
            s = pattern.sub(replacement, s)
        return s

    def arguments(self, args: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
        """A call's arguments, redacted as one JSON object."""
        return {k: (v if k in EXEMPT_KEYS else self.value(v)) for k, v in args.items()}

    def value(self, v: JsonValue) -> JsonValue:
        if not self._patterns:
            return v
        if isinstance(v, str):
            return self.text(v)
        if isinstance(v, list):
            return [self.value(item) for item in v]
        if isinstance(v, dict):
            return {k: (item if k in EXEMPT_KEYS else self.value(item)) for k, item in v.items()}
        return v
