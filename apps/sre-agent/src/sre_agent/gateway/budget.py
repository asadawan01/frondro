"""The budget meter (spec L2-M3-S02 §6.7; D11; invariant 5): tool calls, model calls, tokens and wall time, per turn and
per conversation. The gateway enforces tool calls and wall time before each request; S03 charges model calls and
tokens through the same meter (H2). Every charge emits one BudgetTick carrying both scopes. Conversation wall time is
the sum of its turns' open time.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import BudgetLimits, Budgets
from sre_agent.gateway.values import Emit

Scope = Literal["turn", "conversation"]


class BudgetExhausted(Exception):
    """A limit is reached; the turn (S09) ends OVER_BUDGET and says so (H3)."""

    def __init__(self, metric: str, scope: Scope) -> None:
        super().__init__(f"the {scope}'s {metric} budget is spent")
        self.metric = metric
        self.scope: Scope = scope


@dataclass
class _Used:
    tool_calls: int = 0
    model_calls: int = 0
    tokens: int = 0


class BudgetMeter:
    def __init__(self, budgets: Budgets, clock: Callable[[], float] = time.monotonic) -> None:
        self._budgets = budgets
        self._clock = clock
        self._turn = _Used()
        self._conversation = _Used()
        self._turn_started: float | None = None
        self._closed_wall_ms = 0  # the conversation's ended turns

    def begin_turn(self) -> None:
        self._turn = _Used()
        self._turn_started = self._clock()

    def end_turn(self) -> None:
        self._closed_wall_ms += self._turn_wall_ms()
        self._turn_started = None

    def _turn_wall_ms(self) -> int:
        return 0 if self._turn_started is None else int((self._clock() - self._turn_started) * 1000)

    def _scopes(self) -> tuple[tuple[Scope, _Used, BudgetLimits, int], ...]:
        turn_wall = self._turn_wall_ms()
        return (
            ("turn", self._turn, self._budgets.turn, turn_wall),
            ("conversation", self._conversation, self._budgets.conversation, self._closed_wall_ms + turn_wall),
        )

    def _ensure(self, metrics: tuple[str, ...]) -> None:
        for scope, used, limits, wall_ms in self._scopes():
            for metric in metrics:
                spent = wall_ms if metric == "wall_time_ms" else getattr(used, metric)
                if spent >= getattr(limits, metric):
                    raise BudgetExhausted(metric, scope)

    def ensure_tool_call(self) -> None:
        self._ensure(("tool_calls", "wall_time_ms"))

    def ensure_model_call(self, estimated_tokens: int = 0) -> None:
        """S03, before a model request; also refuses one whose estimated input would pass a token limit (S03 D6)."""
        self._ensure(("model_calls", "tokens", "wall_time_ms"))
        if estimated_tokens > 0:
            for scope, used, limits, _ in self._scopes():
                if used.tokens + estimated_tokens > limits.tokens:
                    raise BudgetExhausted("tokens", scope)

    def charge_tool_call(self, emit: Emit) -> None:
        for used in (self._turn, self._conversation):
            used.tool_calls += 1
        emit(self.tick())

    def record_model(self, tokens: int, emit: Emit) -> None:
        """S03, after a model call: +1 model call and +tokens; never raises."""
        for used in (self._turn, self._conversation):
            used.model_calls += 1
            used.tokens += max(tokens, 0)
        emit(self.tick())

    def restore(self, usage: pb.BudgetUsage) -> None:
        """S09 (spec L2-M3-S09 D15): the conversation's usage from its last BudgetTick, before its first turn after a
        restart. RuntimeError while a turn is open."""
        if self._turn_started is not None:
            raise RuntimeError("the conversation's budget usage is restored only while no turn is open")
        self._conversation = _Used(usage.tool_calls.used, usage.model_calls.used, usage.tokens.used)
        self._closed_wall_ms = usage.wall_time_ms.used

    def resume_turn(self, tick: pb.BudgetTick) -> None:
        """S08 (spec L2-M3-S08 D11): a resumed turn continues from its last BudgetTick; RuntimeError unless a turn is
        open. Conversation wall time = closed turns + this turn, so the closed part is the difference."""
        if self._turn_started is None:
            raise RuntimeError("a turn's budget usage is resumed only while its turn is open")
        turn, conv = tick.turn, tick.conversation
        self._turn = _Used(turn.tool_calls.used, turn.model_calls.used, turn.tokens.used)
        self._conversation = _Used(conv.tool_calls.used, conv.model_calls.used, conv.tokens.used)
        self._turn_started = self._clock() - turn.wall_time_ms.used / 1000
        self._closed_wall_ms = max(0, conv.wall_time_ms.used - turn.wall_time_ms.used)

    def remaining_wall_ms(self) -> int:
        """The smaller of the turn's and the conversation's remaining wall time."""
        return max(0, min(limits.wall_time_ms - wall_ms for _, _, limits, wall_ms in self._scopes()))

    def tick(self) -> pb.BudgetTick:
        def usage(used: _Used, limits: BudgetLimits, wall_ms: int) -> pb.BudgetUsage:
            return pb.BudgetUsage(
                tool_calls=pb.Budget(used=used.tool_calls, limit=limits.tool_calls),
                model_calls=pb.Budget(used=used.model_calls, limit=limits.model_calls),
                tokens=pb.Budget(used=used.tokens, limit=limits.tokens),
                wall_time_ms=pb.Budget(used=wall_ms, limit=limits.wall_time_ms),
            )

        (_, turn, turn_limits, turn_wall), (_, conv, conv_limits, conv_wall) = self._scopes()
        return pb.BudgetTick(turn=usage(turn, turn_limits, turn_wall), conversation=usage(conv, conv_limits, conv_wall))
