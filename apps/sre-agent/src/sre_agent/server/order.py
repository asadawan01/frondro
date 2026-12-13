"""A turn's event order, enforced at append (spec L2-M3-S08 §6.4; D7, D18; D-243; P02 §6.2 rules 1-6).

`TurnOrder` is per turn and pure: `check` runs before every append, and a violating event is never written; it raises
`EventOrderError`, which ends the turn FAILED naming the rule. It checks order, never who produced an event, so the
derived work events that arrive outside call brackets are accepted (S05 H3, S06 H3, S07 H1). `fold` rebuilds the
state from a turn's logged events after a restart.
"""

from collections.abc import Iterable, Mapping
from typing import Final

from google.protobuf.message import Message

from observability.sre.v1 import investigator_pb2 as pb

# The oneof field of ConversationEvent for each event message type, by full name.
KIND_FIELD: Final[Mapping[str, str]] = {
    f.message_type.full_name: f.name
    for f in pb.ConversationEvent.DESCRIPTOR.oneofs_by_name["kind"].fields
    if f.message_type is not None
}
_PRE_ROUTE: Final = frozenset({"node_started", "node_finished", "budget_tick", "paused", "failed", "turn_finished"})
_NOT_AFTER_ANSWER: Final = frozenset({"answer_delta", "case_file_ready", "finished"})
_ANSWERED: Final = frozenset({pb.TURN_STATE_COMPLETED, pb.TURN_STATE_OVER_BUDGET})
_UNANSWERED: Final = frozenset({pb.TURN_STATE_CANCELLED, pb.TURN_STATE_FAILED})


def kind_of(message: Message) -> str:
    """The ConversationEvent oneof field that carries `message`; TypeError for a message that is not an event kind."""
    kind = KIND_FIELD.get(message.DESCRIPTOR.full_name)
    if kind is None:
        raise TypeError(f"{message.DESCRIPTOR.full_name} is not a ConversationEvent kind")
    return kind


class EventOrderError(Exception):
    """An event would break the turn's order; it was not written (D18)."""

    def __init__(self, rule: int, kind: str) -> None:
        super().__init__(f"event order: rule {rule} ({kind})")
        self.rule = rule
        self.kind = kind


class TurnOrder:
    def __init__(self) -> None:
        self.count = 0
        self.routed = False
        self.answered = False
        self.finished = False
        self.paused = False  # rule 6: from a Paused event until the turn's next event

    @classmethod
    def fold(cls, events: Iterable[pb.ConversationEvent]) -> "TurnOrder":
        order = cls()
        for event in events:
            kind = event.WhichOneof("kind")
            if kind is None:
                raise EventOrderError(1, "")
            order.check(kind, getattr(event, kind))
        return order

    def check(self, kind: str, message: Message) -> None:
        """Accept the event as the turn's next one, or raise EventOrderError leaving the state unchanged."""
        if self.finished:
            raise EventOrderError(5, kind)
        first = ("turn_started", "user_message")
        if self.count < 2:
            if kind != first[self.count]:
                raise EventOrderError(1, kind)
        elif kind in first:
            raise EventOrderError(1, kind)
        routed, answered, finished = self.routed, self.answered, False
        if self.count >= 2:
            if kind == "route_chosen":
                if routed:
                    raise EventOrderError(2, kind)
                routed = True
            elif not routed and kind not in _PRE_ROUTE:
                raise EventOrderError(2, kind)
            if answered and kind in _NOT_AFTER_ANSWER:
                raise EventOrderError(3, kind)
            if kind == "answer_ready":
                if answered:
                    raise EventOrderError(4, kind)
                answered = True
            elif kind == "turn_finished":
                state = getattr(message, "state", pb.TURN_STATE_UNSPECIFIED)
                if state not in _ANSWERED | _UNANSWERED:
                    raise EventOrderError(5, kind)
                if (state in _ANSWERED) != answered:
                    raise EventOrderError(4, kind)
                finished = True
        self.count += 1
        self.routed, self.answered, self.finished = routed, answered, finished
        self.paused = kind == "paused"
