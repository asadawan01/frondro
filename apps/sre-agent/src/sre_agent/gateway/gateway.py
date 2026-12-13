"""The MCP tool gateway (spec L2-M3-S02 §6.6; D5, D6, D8, D9, D11, D12, D13, D14, D21, D25).

The SRE agent's only way into the system. Every call is classified (an unclassified call is never made), served from
the conversation's cache when it can be, charged to the turn's and the conversation's budgets, bounded by its classes
and a deadline, retried on `busy` with jittered backoff, redacted once, and normalized into Evidence and Gaps. Events
go to `emit` in D12's order. The log carries ids, tool names, codes and counts, never arguments, results or server
messages (D14).
"""

import json
import logging
import random
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Final, cast

import anyio
import httpx2
from mcp.types import CallToolResult, TextContent

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import McpConfig
from sre_agent.gateway import backoff, normalize
from sre_agent.gateway.classes import ClassGate, ClassKey, classify
from sre_agent.gateway.redact import Redactor
from sre_agent.gateway.scope import CachedResult, ConversationScope, cache_key, is_absolute
from sre_agent.gateway.session import GatewayNotReady, McpSession, Readiness, failure_reason
from sre_agent.gateway.values import Emit, JsonValue, canonical_json, discard

_ERROR_CODE: Final = re.compile(r"([a-z_]+): ")
_OUTCOME_WORD: Final = {pb.TOOL_OUTCOME_OK: "ok", pb.TOOL_OUTCOME_ERROR: "error", pb.TOOL_OUTCOME_BUSY: "busy"}

log = logging.getLogger("sre_agent")


@dataclass(frozen=True)
class ToolReply:
    call_id: str
    outcome: int  # investigator_pb2.ToolOutcome value
    cached: bool
    busy_retries: int
    data: JsonValue  # the redacted structured result; None unless OK
    evidence: tuple[pb.Evidence, ...]
    gaps: tuple[pb.Gap, ...]
    error: str  # "<code>" or "<code>: <redacted message>"; "" unless ERROR


@dataclass
class GatewayStats:
    """Counts for X04's scored run and `mcp check`'s drill (D6)."""

    calls: int = 0
    requests: int = 0
    cached: int = 0
    busy_retries: int = 0
    busy_outcomes: int = 0
    errors: int = 0
    max_in_flight: dict[ClassKey, int] = field(default_factory=dict)


@dataclass(frozen=True)
class _Outcome:
    outcome: pb.ToolOutcome.ValueType
    data: JsonValue = None
    error: str = ""
    evidence: tuple[pb.Evidence, ...] = ()
    gaps: tuple[pb.Gap, ...] = ()


class Gateway:
    def __init__(
        self,
        mcp: McpConfig,
        *,
        token_file: Path | None,
        transport: httpx2.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
        rng: random.Random | None = None,
    ) -> None:
        self._mcp = mcp
        self._session = McpSession(mcp, token_file, transport)
        self._gate = ClassGate.of(mcp.classes)
        self._redactor = Redactor(mcp.redaction)
        self._clock = clock
        self._wall = wall
        self._sleep = sleep
        self._rng = rng or random.Random()  # noqa: S311 - jitter, not a secret
        self._stats = GatewayStats()
        if not mcp.redaction.enabled:
            log.warning("redaction disabled by agent.yaml")

    async def run(self) -> None:
        """The owner task: probe, hold the session, reconnect; until cancelled."""
        await self._session.run()

    @property
    def readiness(self) -> Readiness:
        return self._session.readiness

    async def wait_ready(self, timeout_s: float) -> Readiness:
        return await self._session.wait_ready(timeout_s)

    @property
    def stats(self) -> GatewayStats:
        return replace(self._stats, max_in_flight=dict(self._gate.max_in_flight))

    def in_flight(self) -> Mapping[ClassKey, int]:
        return self._gate.in_flight()

    async def call(
        self,
        scope: ConversationScope,
        tool: str,
        arguments: Mapping[str, JsonValue],
        *,
        node_id: str,
        emit: Emit = discard,
    ) -> ToolReply:
        if scope.turn_id is None:
            raise RuntimeError("Gateway.call needs an open turn")
        started = self._clock()
        if not _is_json_object(arguments):
            return self._refuse(scope, tool, arguments, node_id, emit, "invalid_arguments")
        args = dict(arguments)
        keys = classify(self._mcp.tools, self._mcp.classes, tool, args)
        if keys is None:
            return self._refuse(scope, tool, args, node_id, emit, "tool_not_configured")
        if not self.readiness.ready:
            raise GatewayNotReady(self.readiness.reason)

        key = cache_key(tool, args)
        redacted_args = self._redactor.arguments(args)
        while True:
            hit = scope.cache.get(key)
            if hit is not None:
                return self._from_cache(scope, tool, redacted_args, node_id, emit, hit)
            flight = scope.in_flight.get(key)
            if flight is None:
                break
            await flight.wait()  # an identical call is in flight: one request, the rest served as cached

        scope.budget.ensure_tool_call()  # raises BudgetExhausted with no request and no event
        done = scope.in_flight[key] = anyio.Event()
        try:
            call_id = scope.next_call_id()
            emit(pb.ToolCall(call_id=call_id, tool=tool, arguments_json=canonical_json(redacted_args), node_id=node_id))
            scope.budget.charge_tool_call(emit)
            retries, result = await self._request(scope, tool, args, keys)
            out = self._normalize(tool, redacted_args, retries, result)
            scope.record(out.evidence, out.gaps)
            for ev in out.evidence:
                emit(pb.EvidenceAdded(evidence=ev))
            for gap in out.gaps:
                emit(pb.GapFound(gap=gap))
            if out.outcome == pb.TOOL_OUTCOME_OK:
                scope.cache.put(key, out.data, out.evidence, out.gaps, live=not is_absolute(tool, args))
        finally:
            del scope.in_flight[key]
            done.set()

        duration_ms = int((self._clock() - started) * 1000)
        evidence_ids = [ev.evidence_id for ev in out.evidence]
        emit(
            pb.ToolResult(
                call_id=call_id,
                outcome=out.outcome,
                duration_ms=duration_ms,
                busy_retries=retries,
                cached=False,
                evidence_ids=evidence_ids,
                error=out.error,
            )
        )
        self._stats.calls += 1
        self._stats.busy_retries += retries
        if out.outcome == pb.TOOL_OUTCOME_BUSY:
            self._stats.busy_outcomes += 1
            log.info("mcp call %s %s busy after %d retries", call_id, tool, retries)
        elif out.outcome == pb.TOOL_OUTCOME_ERROR:
            self._stats.errors += 1
            log.info("mcp call %s %s error %s", call_id, tool, _code_of(out.error))
        self._log_call(scope, call_id, tool, out.outcome, duration_ms, retries, False, len(out.evidence), len(out.gaps))
        return ToolReply(call_id, out.outcome, False, retries, out.data, out.evidence, out.gaps, out.error)

    async def _request(
        self, scope: ConversationScope, tool: str, args: dict[str, JsonValue], keys: tuple[ClassKey, ...]
    ) -> tuple[int, CallToolResult | str]:
        """The busy loop under one deadline: (busy retries, the result or a failure code)."""
        deadline_s = min(self._mcp.call_timeout_ms, scope.budget.remaining_wall_ms()) / 1000
        retries = 0
        try:
            with anyio.fail_after(deadline_s):
                while True:
                    async with self._gate.hold(keys):
                        client = self._session.client
                        if client is None:
                            return retries, self.readiness.reason
                        self._stats.requests += 1
                        result = await client.call_tool(tool, args)
                    if not (result.is_error and _error_code(result) == "busy") or retries >= self._mcp.busy.max_retries:
                        return retries, result
                    retries += 1  # the slots are released while sleeping
                    await self._sleep(backoff.delay_s(retries, self._mcp.busy, self._rng))
        except TimeoutError:
            return retries, "timeout"
        except Exception as exc:  # D21: the hook's reason first (401, MCP off), else the failure's
            return retries, self._session.broken_reason or failure_reason(exc)

    def _normalize(self, tool: str, args: dict[str, JsonValue], retries: int, result: CallToolResult | str) -> _Outcome:
        redact = self._redactor.text
        if isinstance(result, str):
            return _Outcome(pb.TOOL_OUTCOME_ERROR, error=result)
        if result.is_error:
            code = _error_code(result)
            if code == "busy":
                gap = normalize.busy_gap(tool, args, retries)
                return _Outcome(pb.TOOL_OUTCOME_BUSY, gaps=(gap,))
            message = _first_text(result)
            m = _ERROR_CODE.match(message)
            detail = message[m.end() :] if m else message
            gaps = normalize.error_gaps(tool, args, code)
            for gap in gaps:
                gap.detail = redact(gap.detail)
            return _Outcome(
                pb.TOOL_OUTCOME_ERROR, error=f"{code}: {redact(detail)}" if detail else code, gaps=tuple(gaps)
            )
        data = self._redactor.value(_structured(result))
        obj = data if isinstance(data, dict) else {}
        read_ns = int(self._wall() * 1_000_000_000)
        max_chars = self._mcp.evidence.excerpt_max_chars
        evidence = normalize.evidence(tool, args, obj, max_chars, read_ns, redact)
        gaps = normalize.ok_gaps(tool, args, obj)
        for gap in gaps:
            gap.detail = redact(gap.detail)
        return _Outcome(pb.TOOL_OUTCOME_OK, data=data, evidence=tuple(evidence), gaps=tuple(gaps))

    def _refuse(
        self, scope: ConversationScope, tool: str, arguments: object, node_id: str, emit: Emit, code: str
    ) -> ToolReply:
        """D25: a call-level refusal the model can see, with no request and no charge."""
        call_id = scope.next_call_id()
        try:
            arguments_json = canonical_json(self._redactor.value(cast(JsonValue, arguments)))
        except (TypeError, ValueError):
            arguments_json = ""
        emit(
            pb.ToolCall(call_id=call_id, tool=self._redactor.text(tool), arguments_json=arguments_json, node_id=node_id)
        )
        emit(pb.ToolResult(call_id=call_id, outcome=pb.TOOL_OUTCOME_ERROR, error=code))
        self._stats.calls += 1
        self._stats.errors += 1
        shown = tool if tool in self._mcp.tools else "-"  # a name the model made up is not logged (D14)
        log.info("mcp call %s %s error %s", call_id, shown, code)
        self._log_call(scope, call_id, shown, pb.TOOL_OUTCOME_ERROR, 0, 0, False, 0, 0)
        return ToolReply(call_id, pb.TOOL_OUTCOME_ERROR, False, 0, None, (), (), code)

    def _from_cache(
        self,
        scope: ConversationScope,
        tool: str,
        redacted_args: dict[str, JsonValue],
        node_id: str,
        emit: Emit,
        hit: CachedResult,
    ) -> ToolReply:
        """D9: no request and no charge; ToolCall then ToolResult{cached}, with the original evidence ids."""
        call_id = scope.next_call_id()
        emit(pb.ToolCall(call_id=call_id, tool=tool, arguments_json=canonical_json(redacted_args), node_id=node_id))
        ids = [ev.evidence_id for ev in hit.evidence]
        emit(pb.ToolResult(call_id=call_id, outcome=pb.TOOL_OUTCOME_OK, duration_ms=0, cached=True, evidence_ids=ids))
        self._stats.calls += 1
        self._stats.cached += 1
        self._log_call(scope, call_id, tool, pb.TOOL_OUTCOME_OK, 0, 0, True, len(hit.evidence), len(hit.gaps))
        return ToolReply(call_id, pb.TOOL_OUTCOME_OK, True, 0, hit.data, hit.evidence, hit.gaps, "")

    def _log_call(
        self,
        scope: ConversationScope,
        call_id: str,
        tool: str,
        outcome: pb.ToolOutcome.ValueType,
        ms: int,
        retries: int,
        cached: bool,
        evidence: int,
        gaps: int,
    ) -> None:
        log.debug(
            "mcp call %s %s %s %s %dms busy_retries=%d cached=%s evidence=%d gaps=%d",
            scope.conversation_id,
            call_id,
            tool,
            _OUTCOME_WORD.get(outcome, "error"),
            ms,
            retries,
            cached,
            evidence,
            gaps,
        )


def _is_json_object(arguments: object) -> bool:
    if not isinstance(arguments, Mapping) or not all(isinstance(k, str) for k in arguments):
        return False
    try:
        canonical_json(dict(arguments))
    except (TypeError, ValueError):
        return False
    return True


def _first_text(result: CallToolResult) -> str:
    return next((block.text for block in result.content if isinstance(block, TextContent)), "")


def _error_code(result: CallToolResult) -> str:
    """A tool error's code: the text's `^([a-z_]+): ` prefix, else server_error."""
    m = _ERROR_CODE.match(_first_text(result))
    return m.group(1) if m else "server_error"


def _code_of(error: str) -> str:
    return error.split(":", 1)[0]


def _structured(result: CallToolResult) -> JsonValue:
    """structured_content if it is a dict, else the first text content parsed as JSON, else {"text": text}."""
    if isinstance(result.structured_content, dict):
        return result.structured_content
    text = _first_text(result)
    try:
        parsed: JsonValue = json.loads(text)
    except ValueError:
        return {"text": text}
    return parsed if isinstance(parsed, dict) else {"text": text}
