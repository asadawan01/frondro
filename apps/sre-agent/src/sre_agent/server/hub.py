"""Subscribers to a conversation's live events (spec L2-M3-S08 §6.5; D15; invariant 5).

Each `Attach` and each `SendMessage` stream holds one `Subscriber`: a bounded queue of `subscriber_buffer` events. An
event that finds the queue full is not queued; the subscriber is marked lagged at that seq and dropped from the
fan-out, and its stream ends RESOURCE_EXHAUSTED naming the seq to re-attach from, so it never blocks the turn and never
skips an event silently. `Hub.close` marks every subscriber of a deleted conversation gone. Everything here runs on
the event-loop thread; `publish` is synchronous, called right after the event's append (appended before sent).
"""

import asyncio
from collections import deque

from observability.sre.v1 import investigator_pb2 as pb


class Lagged(Exception):
    """The subscriber fell behind its buffer; `seq` is the first event it did not receive."""

    def __init__(self, seq: int) -> None:
        super().__init__(f"lagged at seq {seq}")
        self.seq = seq


class Gone(Exception):
    """The conversation was deleted."""


class Subscriber:
    def __init__(self, buffer: int, turn_id: str | None, cutoff: int) -> None:
        self.buffer = buffer
        self.turn_id = turn_id  # SendMessage's stream follows its own turn only
        self.cutoff = cutoff  # the conversation's last_seq when it subscribed
        self.lagged_at: int | None = None
        self._queue: deque[pb.ConversationEvent] = deque()
        self._wake = asyncio.Event()
        self._gone = False

    def offer(self, event: pb.ConversationEvent) -> bool:
        """Queue the event; False once the subscriber has lagged (the hub then drops it from the fan-out)."""
        if self.turn_id is not None and event.turn_id != self.turn_id:
            return True
        if len(self._queue) >= self.buffer:
            self.lagged_at = event.seq
            self._wake.set()
            return False
        self._queue.append(event)
        self._wake.set()
        return True

    def close(self) -> None:
        self._gone = True
        self._wake.set()

    async def next(self) -> pb.ConversationEvent:
        """The next buffered event in order; once drained, Lagged or Gone, else wait."""
        while True:
            if self._queue:
                return self._queue.popleft()
            if self.lagged_at is not None:
                raise Lagged(self.lagged_at)
            if self._gone:
                raise Gone
            self._wake.clear()
            await self._wake.wait()


class Hub:
    def __init__(self) -> None:
        self._subscribers: dict[str, set[Subscriber]] = {}

    def subscribe(self, conversation_id: str, *, cutoff: int, turn_id: str | None, buffer: int) -> Subscriber:
        sub = Subscriber(buffer, turn_id, cutoff)
        self._subscribers.setdefault(conversation_id, set()).add(sub)
        return sub

    def unsubscribe(self, conversation_id: str, sub: Subscriber) -> None:
        subs = self._subscribers.get(conversation_id)
        if subs is not None:
            subs.discard(sub)
            if not subs:
                del self._subscribers[conversation_id]

    def publish(self, conversation_id: str, event: pb.ConversationEvent) -> None:
        for sub in list(self._subscribers.get(conversation_id, ())):
            if not sub.offer(event):
                self.unsubscribe(conversation_id, sub)

    def close(self, conversation_id: str) -> None:
        for sub in self._subscribers.pop(conversation_id, set()):
            sub.close()
