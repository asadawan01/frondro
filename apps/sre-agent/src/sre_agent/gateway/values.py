"""The gateway's shared value types (spec L2-M3-S02 §6.6, D12, D24): JSON data and the emission seam."""

import json
from collections.abc import Callable, Mapping

from google.protobuf.message import Message

type JsonValue = bool | int | float | str | list[JsonValue] | dict[str, JsonValue] | None

# Receives the generated sre/v1 messages themselves (ToolCall, BudgetTick, EvidenceAdded, GapFound, ToolResult), in
# D12's order; a node passes LangGraph's get_stream_writer() and S08 wraps each in a ConversationEvent.
type Emit = Callable[[Message], None]


def discard(message: Message) -> None:
    """The default Emit: nothing is listening."""


def canonical_json(value: JsonValue | Mapping[str, JsonValue]) -> str:
    """Key order ignored, no whitespace, UTF-8 kept: the cache key's and the arguments digest's form (D8, D9)."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
