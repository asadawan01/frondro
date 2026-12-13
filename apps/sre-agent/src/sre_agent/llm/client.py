"""The LLM client (spec L2-M3-S03 §6.4-§6.6, §6.12; D2-D7, D15-D17, D22, D24).

A thin client over the `openai` SDK's Responses API, written to the ChatGPT plan's restrictions: every request
streams, sets store off and carries its system text in `instructions`, and its body comes from an allow-list
(request.py). A structured result is one forced function call validated by Pydantic, retried once when invalid (D3).
Free text streams to the conversation as coalesced AnswerDelta (or NarrativeDelta) messages through `emit` (D17).
Every request is charged to the BudgetMeter, which emits the BudgetTick (D6). Retries happen here and only here,
before any output was shown, under a LangGraph RetryPolicy built from YAML, with the SDK's own retries off (D5).
Readiness never gates `serve` or `health` (D7): a call while not ready raises without a request. Logs carry kinds,
roles, model ids, reasons, statuses and counts, never text, arguments, provider messages or the key (D16).

The ChatGPT plan sits behind the same client (spec L2-M3-S04 §6.9; D13-D20): its SDK awaits the plan session's access
token before every request, a 401 refreshes once and retries once, its listing is `models[]`, its limit and failed
streams pause the turn (a held provider, never a move to the API key), and `status()` reports both providers.
"""

import json
import logging
import random
import time
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Final, Literal, get_args

import anyio
import httpx2
import openai
from langchain_core.runnables import RunnableConfig
from langgraph.types import RetryPolicy
from openai import AsyncStream
from openai.types.responses import (
    Response,
    ResponseCompletedEvent,
    ResponseErrorEvent,
    ResponseFailedEvent,
    ResponseFunctionCallArgumentsDeltaEvent,
    ResponseFunctionToolCall,
    ResponseIncompleteEvent,
    ResponseOutputItemDoneEvent,
    ResponseOutputMessage,
    ResponseOutputRefusal,
    ResponseRefusalDeltaEvent,
    ResponseRefusalDoneEvent,
    ResponseStreamEvent,
    ResponseTextDeltaEvent,
)
from pydantic import BaseModel, ValidationError

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import AgentConfig, ModelRetry
from sre_agent.gateway.budget import BudgetMeter
from sre_agent.gateway.values import Emit, discard
from sre_agent.llm.errors import ModelError, ModelErrorReason, safe_code
from sre_agent.llm.key import ApiKey, KeyProblem
from sre_agent.llm.plan.endpoints import LIMIT_CODE, RESOURCE
from sre_agent.llm.plan.session import PlanSession
from sre_agent.llm.provider import (
    LOCAL,
    TRANSIENT,
    PlanProblem,
    ProviderName,
    Readiness,
    ReadinessReason,
    missing_roles,
)
from sre_agent.llm.request import (
    ModelRequest,
    build_request,
    estimate_tokens,
    function_tool,
    retry_note,
    validation_problems,
)
from sre_agent.llm.status import provider_status

API_BASE_URL: Final = RESOURCE  # https://api.openai.com/v1, fixed in code, never configured (D15; S04 §6.1)
CONNECT_TIMEOUT_S: Final = 10.0
MAX_LISTED_MODELS: Final = 10_000

# The reasons a credential problem or a refresh failure leaves readiness at (S04 §6.2); the plan's held reasons (D16).
_READINESS: Final[Mapping[str, ReadinessReason]] = {
    reason: reason
    for reason in (
        *get_args(KeyProblem),
        *get_args(PlanProblem),
        "plan_limit",
        "forbidden",
        "rate_limited",
        "unreachable",
        "server_error",
        "timeout",
    )
}
_KEY_PROBLEMS: Final = frozenset(get_args(KeyProblem))
_PLAN_PROBLEMS: Final = frozenset(get_args(PlanProblem))
_PLAN_HOLDS: Final = frozenset({*_PLAN_PROBLEMS, "plan_limit", "forbidden"})

type Kind = Literal["text", "structured"]
type Deltas = type[pb.AnswerDelta] | type[pb.NarrativeDelta]

log = logging.getLogger("sre_agent")


@dataclass(frozen=True)
class Usage:
    model_id: str
    tokens: int  # charged across all requests of the call
    requests: int  # requests sent (retries and the invalid-result retry included)
    prompt_hash: str


# Every successful call's Usage is reported here when set (spec L2-M3-S08 D2): S08's turn task sets it to attribute
# tokens and the model id to the running node's NodeFinished. Additive; the client still never emits NodeFinished.
UsageSink = Callable[[Usage], None]
USAGE_SINK: Final[ContextVar[UsageSink | None]] = ContextVar("sre_agent_llm_usage_sink", default=None)


@dataclass(frozen=True)
class TextResult:
    text: str
    usage: Usage


@dataclass(frozen=True)
class StructuredResult[T: BaseModel]:
    value: T
    usage: Usage


def retryable(exc: Exception) -> bool:
    """The RetryPolicy's retry_on: a retryable reason, and no delta shown yet (D5). Never LangGraph's default."""
    return isinstance(exc, ModelError) and exc.retryable


def model_retry_policy(cfg: ModelRetry) -> RetryPolicy:
    return RetryPolicy(
        initial_interval=cfg.initial_interval_ms / 1000,
        backoff_factor=2.0,
        max_interval=cfg.max_interval_ms / 1000,
        max_attempts=cfg.max_attempts,
        jitter=True,
        retry_on=retryable,
    )


def delay_s(policy: RetryPolicy, attempt: int, rng: random.Random) -> float:
    """LangGraph's own formula (§7 F14) for the sleep after attempt `attempt` (1-based)."""
    base = min(policy.max_interval, policy.initial_interval * policy.backoff_factor ** (attempt - 1))
    return base + (rng.uniform(0, 1) if policy.jitter else 0.0)


def node_model_role(config: RunnableConfig) -> str:
    """The calling node's YAML `model:` role, from LangGraph node metadata (D11)."""
    role = (config.get("metadata") or {}).get("model_role")
    if not isinstance(role, str):
        raise LookupError("the node has no model role (graph.yaml model:)")
    return role


def node_prompt(config: RunnableConfig) -> str | None:
    """The calling node's YAML `prompt:` file, if it has one (D11)."""
    prompt = (config.get("metadata") or {}).get("prompt")
    return prompt if isinstance(prompt, str) else None


def _status_reason(status: int, code: str) -> ModelErrorReason:
    if status == 401:
        return "unauthenticated"
    if status == 403:
        return "forbidden"
    if status == 404:
        return "model_not_found"
    if status == 408:
        return "timeout"
    if status == 409 or status >= 500:
        return "server_error"
    if status == 429:
        if code == LIMIT_CODE:
            return "plan_limit"  # the ChatGPT plan's usage limit: the turn pauses (S04 D14)
        return "quota_exceeded" if code == "insufficient_quota" else "rate_limited"
    return "bad_request"


def _detail(exc: ModelError) -> str:
    return (
        (f" HTTP {exc.status}" if exc.status else "")
        + (f" code={exc.code}" if exc.code else "")
        + (f" param={exc.param}" if exc.param else "")
    )


def _stream_reason(code: str) -> ModelErrorReason:
    return "plan_limit" if code == LIMIT_CODE else "stream_failed"  # the limit can arrive mid-stream (S04 D15)


def _plan_listed(body: object) -> tuple[set[str], int]:
    """The plan's GET /v1/models: `models[]` entries with visibility "list" (S04 D19); any other shape is ValueError."""
    entries = body.get("models") if isinstance(body, dict) else None
    if not isinstance(entries, list):
        raise ValueError("not the plan's model list")
    listed = {
        entry["slug"]
        for entry in entries[:MAX_LISTED_MODELS]
        if isinstance(entry, dict) and entry.get("visibility") == "list" and isinstance(entry.get("slug"), str)
    }
    return listed, len(listed)


@dataclass
class _Tally:
    tokens: int = 0
    requests: int = 0


@dataclass
class _Stream:
    """One request's parse state (§6.5)."""

    last_emit: float
    opened: bool = False
    shown: bool = False  # a delta was emitted: after_output
    output_chars: int = 0
    pending: str = ""
    text: list[str] = field(default_factory=list)
    calls: list[tuple[str, str]] = field(default_factory=list)
    refused: bool = False
    usage: int | None = None
    deltas: int = 0


def _mapped(exc: Exception, state: _Stream) -> ModelError | None:
    """The closed reason of a request failure (§6.2); the SDK's message is dropped (G4)."""
    if isinstance(exc, ModelError):
        return exc
    shown = state.shown
    if isinstance(exc, TimeoutError | openai.APITimeoutError | httpx2.TimeoutException):
        return ModelError("timeout", after_output=shown)
    if isinstance(exc, openai.APIStatusError):
        status = exc.status_code
        code = exc.code if isinstance(exc.code, str) else ""
        param = exc.param if isinstance(exc.param, str) else ""
        return ModelError(_status_reason(status, code), status=status, code=code, param=param, after_output=shown)
    if isinstance(exc, openai.APIConnectionError):
        return ModelError("unreachable", after_output=shown)
    if isinstance(exc, openai.APIError | httpx2.HTTPError | json.JSONDecodeError):
        if not state.opened:
            return ModelError("unreachable", after_output=shown)
        code = safe_code(getattr(exc, "code", ""))
        return ModelError(_stream_reason(code), code=code, after_output=shown)
    return None


def _total_tokens(response: Response) -> int | None:
    return response.usage.total_tokens if response.usage is not None else None


def _has_refusal(response: Response) -> bool:
    return any(
        isinstance(part, ResponseOutputRefusal)
        for item in response.output
        if isinstance(item, ResponseOutputMessage)
        for part in item.content
    )


def _validated[T: BaseModel](calls: list[tuple[str, str]], name: str, result_type: type[T]) -> tuple[T | None, str]:
    """The result, or None and the problems for the retry note: locations and error types only (D3)."""
    matching = [arguments for called, arguments in calls if called == name]
    if not matching:
        return None, "no call"
    if len(calls) > 1:
        return None, f"{len(calls)} calls"
    try:
        return result_type.model_validate_json(matching[0]), ""
    except ValidationError as exc:
        return None, validation_problems(exc)


class LLMClient:
    def __init__(
        self,
        agent: AgentConfig,
        provider: ProviderName,
        sdk: openai.AsyncOpenAI | None,
        reason: ReadinessReason,
        *,
        sleep: Callable[[float], Awaitable[None]],
        rng: random.Random,
        clock: Callable[[], float],
        plan: PlanSession | None = None,
    ) -> None:
        cfg = agent.providers.openai_api_key if provider == "openai_api_key" else agent.providers.chatgpt_plan
        self._llm = agent.llm
        self._provider: ProviderName = provider
        self._models: Mapping[str, str] = MappingProxyType(dict(cfg.models))
        self._strict = "strict_functions" in cfg.flags
        self._sdk = sdk
        self._sleep = sleep
        self._rng = rng
        self._clock = clock
        self._policy = model_retry_policy(agent.llm.retry)
        self._readiness = Readiness(provider, False, reason, self._models)
        self._plan = plan  # the ChatGPT plan's session; None for the API key (S04 D17)
        self._last: ModelError | None = None  # the last call's final transient failure, until a success (S04 D14)
        self._listed = 0  # ids listed at the last ready check

    @property
    def readiness(self) -> Readiness:
        return self._readiness

    def model_id(self, role: str) -> str:
        try:
            return self._models[role]
        except KeyError:
            raise ValueError(f"model role {role!r} is not configured for {self._provider}") from None

    def _not_ready(
        self, reason: ReadinessReason, missing: tuple[str, ...] = (), listed: int = 0, *, code: str = ""
    ) -> Readiness:
        return Readiness(self._provider, False, reason, self._models, missing, listed, code)

    def _set(self, readiness: Readiness) -> None:
        if readiness == self._readiness:
            return
        self._readiness = readiness
        if readiness.ready:
            self._listed = readiness.listed
            log.info(
                "llm ready: %s, %d roles, %d model ids listed",
                readiness.provider,
                len(readiness.models),
                readiness.listed,
            )
        elif readiness.missing:
            log.warning("llm not ready: %s (roles: %s)", readiness.reason, ", ".join(readiness.missing))
        else:
            log.warning("llm not ready: %s", readiness.reason)

    async def check(self) -> Readiness:
        """One GET /v1/models, or none for a local reason (D7); every role's id must be listed (D10). A plan pause is
        never cleared here (S04 D16)."""
        if self._sdk is None or self._readiness.reason in LOCAL or self._readiness.reason == "plan_limit":
            return self._readiness
        if self._plan is not None:
            return await self._check_plan(self._sdk, self._plan)
        listed: set[str] = set()
        count = 0
        try:
            with anyio.fail_after(self._llm.call_timeout_ms / 1000):
                async for model in self._sdk.models.list():
                    listed.add(model.id)
                    count += 1
                    if count >= MAX_LISTED_MODELS:
                        break
        except (TimeoutError, openai.APITimeoutError, httpx2.TimeoutException):
            self._set(self._not_ready("timeout"))
        except openai.APIStatusError as exc:
            by_status: dict[int, ReadinessReason] = {401: "unauthenticated", 403: "forbidden", 429: "rate_limited"}
            self._set(self._not_ready(by_status.get(exc.status_code, "server_error")))
        except (openai.APIConnectionError, httpx2.TransportError):
            self._set(self._not_ready("unreachable"))
        except (openai.OpenAIError, httpx2.HTTPError, ValueError):
            self._set(self._not_ready("server_error"))
        else:
            missing = missing_roles(self._models, listed)
            if missing:
                self._set(self._not_ready("models_missing", missing, count))
            else:
                self._set(Readiness(self._provider, True, None, self._models, (), count))
        return self._readiness

    async def _check_plan(self, sdk: openai.AsyncOpenAI, plan: PlanSession) -> Readiness:
        """The plan's listing through the SDK (its bearer, base URL and errors; S04 D19); a 401 refreshes once."""
        try:
            with anyio.fail_after(self._llm.call_timeout_ms / 1000):
                try:
                    response = await sdk.get("/models", cast_to=httpx2.Response)
                except openai.APIStatusError as exc:
                    if exc.status_code != 401:
                        raise
                    await plan.reject(plan.sent_authorization())  # the SDK strips it from exc.request
                    response = await sdk.get("/models", cast_to=httpx2.Response)
                listed, count = _plan_listed(response.json())
        except ModelError as exc:  # from the session: a credential problem or a transient refresh failure
            self._set(self._not_ready(_READINESS.get(exc.reason, "server_error")))
        except (TimeoutError, openai.APITimeoutError, httpx2.TimeoutException):
            self._set(self._not_ready("timeout"))
        except openai.APIStatusError as exc:
            by_status: dict[int, ReadinessReason] = {401: "unauthenticated", 403: "forbidden", 429: "rate_limited"}
            self._set(self._not_ready(by_status.get(exc.status_code, "server_error"), code=safe_code(exc.code)))
        except (openai.APIConnectionError, httpx2.TransportError):
            self._set(self._not_ready("unreachable"))
        except (openai.OpenAIError, httpx2.HTTPError, ValueError):
            self._set(self._not_ready("server_error"))
        else:
            missing = missing_roles(self._models, listed)
            if missing:
                self._set(self._not_ready("models_missing", missing, count))
            else:
                self._set(Readiness(self._provider, True, None, self._models, (), count))
        return self._readiness

    async def run(self) -> None:
        """Check; re-check a transient reason every models_check_retry_ms; return once settled (D7, D24)."""
        while True:
            readiness = await self.check()
            if readiness.ready or readiness.reason not in TRANSIENT:
                return
            await self._sleep(self._llm.models_check_retry_ms / 1000)

    def _require_ready(self) -> None:
        if not self._readiness.ready:
            raise ModelError(self._readiness.reason or "checking")

    def _usage(self, model_id: str, request: ModelRequest, tally: _Tally) -> Usage:
        usage = Usage(model_id, tally.tokens, tally.requests, request.instructions.prompt_hash)
        sink = USAGE_SINK.get()
        if sink is not None:
            sink(usage)
        return usage

    async def text(
        self,
        role: str,
        request: ModelRequest,
        *,
        budget: BudgetMeter,
        emit: Emit = discard,
        deltas: Deltas | None = pb.AnswerDelta,
    ) -> TextResult:
        """Free text; with `deltas`, streamed through `emit` as coalesced deltas, then the request's BudgetTick."""
        self._require_ready()
        model_id = self.model_id(role)
        tally = _Tally()
        state = await self._request(
            "text", role, model_id, build_request(model_id, request, None), budget, emit, deltas, tally
        )
        return TextResult("".join(state.text), self._usage(model_id, request, tally))

    async def structured[T: BaseModel](
        self,
        role: str,
        request: ModelRequest,
        result_type: type[T],
        *,
        name: str,
        description: str,
        budget: BudgetMeter,
        emit: Emit = discard,
    ) -> StructuredResult[T]:
        """One forced call of function `name`, validated as `result_type`; one retry when invalid (D3)."""
        self._require_ready()
        model_id = self.model_id(role)
        tool = function_tool(result_type, name=name, description=description, strict=self._strict)
        tally = _Tally()
        body = build_request(model_id, request, tool)
        state = await self._request("structured", role, model_id, body, budget, emit, None, tally)
        value, problems = _validated(state.calls, name, result_type)
        if value is None:
            log.info("llm call structured %s invalid result, retrying once", role)
            body = build_request(model_id, request, tool, retry_note=retry_note(name, problems))
            state = await self._request("structured", role, model_id, body, budget, emit, None, tally)
            value, _ = _validated(state.calls, name, result_type)
            if value is None:
                log.warning("llm call structured %s failed: invalid_result", role)
                raise ModelError("invalid_result")
        return StructuredResult(value, self._usage(model_id, request, tally))

    async def _request(
        self,
        kind: Kind,
        role: str,
        model_id: str,
        body: dict[str, Any],
        budget: BudgetMeter,
        emit: Emit,
        deltas: Deltas | None,
        tally: _Tally,
    ) -> _Stream:
        """The request loop (§6.4 step 3): bounded attempts, retryable reasons only, none past the wall time."""
        fields = {k: v for k, v in body.items() if k != "stream"}  # stream=True is passed literally (G9)
        input_chars = len(body["instructions"]) + sum(len(item["content"]) for item in body["input"])
        if "tools" in body:
            input_chars += len(json.dumps(body["tools"]))
        estimated = estimate_tokens(input_chars)
        attempt = 0
        rejected = False  # the plan's one 401 refresh-retry per call, outside the retry policy (S04 D13)
        while True:
            attempt += 1
            budget.ensure_model_call(estimated_tokens=estimated)
            try:
                return await self._attempt(
                    kind, role, model_id, fields, input_chars, attempt, budget, emit, deltas, tally
                )
            except ModelError as exc:
                plan = self._plan is not None
                if exc.reason == "unauthenticated" and plan and not rejected and not exc.after_output:
                    rejected = True
                    log.info("llm call %s %s 401: refreshing the plan sign-in once", kind, role)
                    continue
                tries = attempt - rejected
                if retryable(exc) and tries < self._policy.max_attempts:
                    delay = delay_s(self._policy, tries, self._rng)
                    if delay * 1000 < budget.remaining_wall_ms():
                        log.info(
                            "llm call %s %s retry %d after %s in %dms",
                            kind,
                            role,
                            attempt,
                            exc.reason,
                            round(delay * 1000),
                        )
                        await self._sleep(delay)
                        continue
                if plan and exc.reason == "stream_failed":  # no retry left: the plan pauses the turn (S04 D15)
                    paused = ModelError(
                        "plan_stream_failed",
                        status=exc.status,
                        code=exc.code,
                        param=exc.param,
                        after_output=exc.after_output,
                    )
                    log.warning("llm call %s %s failed: %s%s", kind, role, paused.reason, _detail(paused))
                    raise paused from None
                if plan and exc.reason == "unauthenticated":
                    self._set(self._not_ready("unauthenticated"))  # a second 401: held until restart (S04 D13)
                log.warning("llm call %s %s failed: %s%s", kind, role, exc.reason, _detail(exc))
                raise

    async def _attempt(
        self,
        kind: Kind,
        role: str,
        model_id: str,
        fields: dict[str, Any],
        input_chars: int,
        attempt: int,
        budget: BudgetMeter,
        emit: Emit,
        deltas: Deltas | None,
        tally: _Tally,
    ) -> _Stream:
        """One request: sent, parsed and charged once, whatever its outcome (D6)."""
        sdk = self._sdk
        if sdk is None:
            raise ModelError(self._readiness.reason or "checking")
        started = self._clock()
        state = _Stream(last_emit=started)
        outcome = "aborted"
        failure: ModelError | None = None
        try:
            with anyio.fail_after(min(self._llm.call_timeout_ms, budget.remaining_wall_ms()) / 1000):
                stream = await sdk.responses.create(**fields, stream=True)
                state.opened = True
                async with stream:
                    await self._parse(stream, state, emit, deltas)
            outcome = "ok"
            return state
        except Exception as exc:
            if self._plan is not None and isinstance(exc, openai.APIStatusError) and exc.status_code == 401:
                await self._plan.reject(self._plan.sent_authorization())  # compared, never logged (G3)
            failure = _mapped(exc, state)
            if failure is None:
                raise
            outcome = failure.reason + _detail(failure)
            if failure is exc:
                raise
            raise failure from None
        finally:
            if state.usage is not None:
                tokens = state.usage
            else:
                tokens = estimate_tokens(input_chars + state.output_chars) if state.opened else 0
            tally.tokens += tokens
            tally.requests += 1
            budget.record_model(tokens, emit)
            ms = round((self._clock() - started) * 1000)
            log.debug(
                "llm call %s %s %s attempt %d: %s %dms tokens=%d deltas=%d",
                kind,
                role,
                model_id,
                attempt,
                outcome,
                ms,
                tokens,
                state.deltas,
            )
            if failure is not None:
                if self._plan is None:
                    if failure.reason == "unauthenticated":
                        self._set(self._not_ready("unauthenticated"))
                elif failure.reason in _PLAN_HOLDS:  # held: later calls are refused without a request (S04 D16)
                    self._set(self._not_ready(_READINESS[failure.reason], code=failure.code))
                if failure.reason in TRANSIENT:
                    self._last = failure
            elif outcome == "ok":
                self._last = None

    async def _parse(
        self, stream: AsyncStream[ResponseStreamEvent], state: _Stream, emit: Emit, deltas: Deltas | None
    ) -> None:
        """Typed stream events (§6.5); success is response.completed only (G7)."""
        cap = self._llm.max_output_chars
        min_chars = self._llm.answer_deltas.min_chars
        interval_s = self._llm.answer_deltas.max_interval_ms / 1000

        def count(chars: int) -> None:
            state.output_chars += chars
            if state.output_chars > cap:
                raise ModelError("output_too_long", after_output=state.shown)

        def flush() -> None:
            if deltas is not None and state.pending:
                emit(deltas(text=state.pending))
                state.pending = ""
                state.shown = True
                state.deltas += 1
                state.last_emit = self._clock()

        async for event in stream:
            if isinstance(event, ResponseTextDeltaEvent):
                count(len(event.delta))
                state.text.append(event.delta)
                if deltas is not None:
                    state.pending += event.delta
                    if len(state.pending) >= min_chars or self._clock() - state.last_emit >= interval_s:
                        flush()
            elif isinstance(event, ResponseRefusalDeltaEvent):
                count(len(event.delta))
                state.refused = True
            elif isinstance(event, ResponseRefusalDoneEvent):
                state.refused = True
            elif isinstance(event, ResponseFunctionCallArgumentsDeltaEvent):
                count(len(event.delta))
            elif isinstance(event, ResponseOutputItemDoneEvent):
                if isinstance(event.item, ResponseFunctionToolCall):
                    state.calls.append((event.item.name, event.item.arguments))
            elif isinstance(event, ResponseCompletedEvent):
                state.usage = _total_tokens(event.response)
                if state.refused or _has_refusal(event.response):
                    raise ModelError("refused", after_output=state.shown)
                flush()
                return
            elif isinstance(event, ResponseIncompleteEvent):
                state.usage = _total_tokens(event.response)
                raise ModelError("incomplete", after_output=state.shown)
            elif isinstance(event, ResponseFailedEvent):
                state.usage = _total_tokens(event.response)
                error = event.response.error
                code = safe_code(error.code) if error else ""
                raise ModelError(_stream_reason(code), code=code, after_output=state.shown)
            elif isinstance(event, ResponseErrorEvent):
                code = safe_code(event.code)
                raise ModelError(_stream_reason(code), code=code, after_output=state.shown)
        raise ModelError("stream_failed", after_output=state.shown)

    def clear_pause(self) -> bool:
        """Release a held plan_limit (S08's ResumeTurn, H1); False, with no change, for any other state."""
        if self._readiness.reason != "plan_limit":
            return False
        self._readiness = Readiness(self._provider, True, None, self._models, (), self._listed)
        log.info("llm pause cleared")
        return True

    def status(self) -> pb.ProviderStatus:
        """The provider status S08 serves as GetProviderStatus (S04 D20)."""
        expires = self._plan.sign_in_expires_at if self._plan is not None else 0
        return provider_status(self._readiness, self._last, expires)

    async def aclose(self) -> None:
        if self._sdk is not None:
            await self._sdk.close()
        if self._plan is not None:
            await self._plan.aclose()


def build_llm(
    agent: AgentConfig,
    provider: ProviderName,
    credentials: ApiKey | PlanSession | KeyProblem | PlanProblem,
    *,
    http_client: httpx2.AsyncClient | None = None,
    sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
    rng: random.Random | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> LLMClient:
    """The client for `provider`. The SDK client exists only with usable credentials, since construction raises
    without a key (G2); its key and base URL are explicit, so no OPENAI_* variable is read (G1). Credentials of the
    other provider raise ValueError, so the plan can never fall back to the API key (S04 D17)."""
    sdk: openai.AsyncOpenAI | None = None
    plan: PlanSession | None = None
    api_key: str | Callable[[], Awaitable[str]] | None = None
    reason: ReadinessReason
    if provider == "openai_api_key" and isinstance(credentials, ApiKey):
        api_key = credentials.value
    elif provider == "chatgpt_plan" and isinstance(credentials, PlanSession):
        plan = credentials
        if credentials.problem is None:
            api_key = credentials.access_token  # the bound method, awaited before every request (S04 G1; F15)
    elif not isinstance(credentials, str) or credentials not in (
        _KEY_PROBLEMS if provider == "openai_api_key" else _PLAN_PROBLEMS
    ):
        raise ValueError("credentials do not match the provider")
    if api_key is not None:
        sdk = openai.AsyncOpenAI(
            api_key=api_key,
            base_url=API_BASE_URL,
            max_retries=0,
            timeout=httpx2.Timeout(agent.llm.call_timeout_ms / 1000, connect=CONNECT_TIMEOUT_S),
            http_client=http_client,
        )
        reason = "checking"
    elif plan is not None and plan.problem is not None:
        reason = plan.problem
    else:
        reason = _READINESS[str(credentials)]
    rng = rng or random.Random()  # noqa: S311 - jitter, not a secret
    return LLMClient(agent, provider, sdk, reason, sleep=sleep, rng=rng, clock=clock, plan=plan)
