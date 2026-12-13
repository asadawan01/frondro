"""A fake of OpenAI's Responses API (spec L2-M3-S03 §6.11; D12), served in-process through httpx2.MockTransport (no
sockets). `POST /v1/responses` answers with scripted SSE streams, fully buffered so event order holds (G13), and
`GET /v1/models` with scripted lists; every request is recorded. Later cards script it the same way ("with the fake
model"). Keys are built at runtime, never a realistic literal (G11). With `plan=True` it answers the ChatGPT plan's
`models[]` listing (spec L2-M3-S04 §6.13).
"""

import json
import random
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Final

import anyio
import httpx2

from sre_agent.config.models import AgentConfig
from sre_agent.llm.client import LLMClient, build_llm
from sre_agent.llm.key import ApiKey, KeyProblem
from sre_agent.llm.plan.session import PlanSession
from sre_agent.llm.provider import PlanProblem, ProviderName

Json = dict[str, Any]
Reply = Callable[[httpx2.Request], Awaitable[httpx2.Response]]
MSG_ID: Final = "msg_fake_1"
CALL_ID: Final = "fc_fake_1"


def make_key(fill: str = "t") -> str:
    return "sk-" + fill * 40  # built at runtime (G11)


@dataclass(frozen=True)
class Recorded:
    method: str
    path: str
    headers: Mapping[str, str]
    json: Json | None


class Sleeps(list[float]):
    """An injectable sleep that records instead of sleeping; `on_sleep` runs first, if set."""

    def __init__(self, on_sleep: Callable[[], None] | None = None) -> None:
        super().__init__()
        self._on_sleep = on_sleep

    async def __call__(self, seconds: float) -> None:
        if self._on_sleep is not None:
            self._on_sleep()
        self.append(seconds)


def _usage(tokens: tuple[int, int]) -> Json:
    inp, out = tokens
    return {
        "input_tokens": inp,
        "input_tokens_details": {"cached_tokens": 0},
        "output_tokens": out,
        "output_tokens_details": {"reasoning_tokens": 0},
        "total_tokens": inp + out,
    }


def _response(status: str, output: list[Json], usage: Json | None, **extra: Any) -> Json:
    return {
        "id": "resp_fake",
        "object": "response",
        "created_at": 0,
        "model": "fake-model",
        "status": status,
        "output": output,
        "usage": usage,
        "parallel_tool_calls": False,
        "tool_choice": "auto",
        "tools": [],
        "error": None,
        "incomplete_details": None,
        **extra,
    }


class _Sse:
    def __init__(self) -> None:
        self.seq = 0
        self.chunks: list[bytes] = []
        self.add("response.created", response=_response("in_progress", [], None))
        self.add("response.in_progress", response=_response("in_progress", [], None))

    def add(self, kind: str, **data: Any) -> None:
        payload = {"type": kind, "sequence_number": self.seq, **data}
        self.seq += 1
        self.chunks.append(f"event: {kind}\ndata: {json.dumps(payload)}\n\n".encode())

    def message(self, *chunks: str) -> Json:
        """A message item streaming `chunks` as output_text deltas; returns the done item."""
        text = "".join(chunks)
        self.add("response.output_item.added", output_index=0, item=_message([], "in_progress"))
        part = {"type": "output_text", "text": "", "annotations": []}
        self.add("response.content_part.added", item_id=MSG_ID, output_index=0, content_index=0, part=part)
        for chunk in chunks:
            self.add(
                "response.output_text.delta",
                item_id=MSG_ID,
                output_index=0,
                content_index=0,
                delta=chunk,
                logprobs=[],
            )
        return _message([{"type": "output_text", "text": text, "annotations": []}], "completed")

    def finish(self, done: Json) -> None:
        if done.get("type") == "message":
            text = "".join(p.get("text", "") for p in done["content"])
            self.add(
                "response.output_text.done", item_id=MSG_ID, output_index=0, content_index=0, text=text, logprobs=[]
            )
            self.add(
                "response.content_part.done", item_id=MSG_ID, output_index=0, content_index=0, part=done["content"][0]
            )
        self.add("response.output_item.done", output_index=0, item=done)

    def reply(self) -> Reply:
        body = b"".join(self.chunks)

        async def respond(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(200, headers={"content-type": "text/event-stream"}, content=body)

        return respond


def _message(content: list[Json], status: str) -> Json:
    return {"type": "message", "id": MSG_ID, "role": "assistant", "status": status, "content": content}


def text(*chunks: str, usage: tuple[int, int] = (10, 5)) -> Reply:
    """A completed answer streamed as one output_text delta per chunk."""
    sse = _Sse()
    done = sse.message(*chunks)
    sse.finish(done)
    sse.add("response.completed", response=_response("completed", [done], _usage(usage)))
    return sse.reply()


def call(name: str, arguments: str | Mapping[str, Any], *, usage: tuple[int, int] = (10, 5)) -> Reply:
    """A completed response holding one function call."""
    args = arguments if isinstance(arguments, str) else json.dumps(arguments)
    sse = _Sse()
    item = {"type": "function_call", "id": CALL_ID, "call_id": "call_1", "name": name, "arguments": "", "status": ""}
    sse.add("response.output_item.added", output_index=0, item={**item, "status": "in_progress"})
    sse.add("response.function_call_arguments.delta", item_id=CALL_ID, output_index=0, delta=args)
    sse.add("response.function_call_arguments.done", item_id=CALL_ID, output_index=0, arguments=args, name=name)
    done = {**item, "arguments": args, "status": "completed"}
    sse.finish(done)
    sse.add("response.completed", response=_response("completed", [done], _usage(usage)))
    return sse.reply()


def computed(build: Callable[[Json], Reply]) -> Reply:
    """A reply built at request time from the recorded request body (spec L2-M3-S07 §6.14): for content, such as
    evidence ids, that only exists once the run has assigned it."""

    async def respond(request: httpx2.Request) -> httpx2.Response:
        body: Json = json.loads(request.content)
        return await build(body)(request)

    return respond


def refusal(reason: str) -> Reply:
    sse = _Sse()
    sse.add("response.output_item.added", output_index=0, item=_message([], "in_progress"))
    sse.add("response.refusal.delta", item_id=MSG_ID, output_index=0, content_index=0, delta=reason)
    sse.add("response.refusal.done", item_id=MSG_ID, output_index=0, content_index=0, refusal=reason)
    done = _message([{"type": "refusal", "refusal": reason}], "completed")
    sse.add("response.output_item.done", output_index=0, item=done)
    sse.add("response.completed", response=_response("completed", [done], _usage((10, 1))))
    return sse.reply()


def incomplete(reason: str) -> Reply:
    sse = _Sse()
    details = {"reason": reason}
    sse.add("response.incomplete", response=_response("incomplete", [], _usage((10, 0)), incomplete_details=details))
    return sse.reply()


def failed(*chunks_before: str, code: str) -> Reply:
    sse = _Sse()
    if chunks_before:
        sse.message(*chunks_before)
    error = {"code": code, "message": "the fake failed the response"}
    sse.add("response.failed", response=_response("failed", [], None, error=error))
    return sse.reply()


def error_event(*chunks_before: str, code: str) -> Reply:
    sse = _Sse()
    if chunks_before:
        sse.message(*chunks_before)
    sse.add("error", code=code, message="the fake's stream error", param=None)
    return sse.reply()


def cut(*chunks_before: str) -> Reply:
    """The body ends with no terminal event."""
    sse = _Sse()
    sse.message(*chunks_before)
    return sse.reply()


def status(
    code: int, *, error_code: str | None = None, param: str | None = None, message: str = "the fake refused the request"
) -> Reply:
    payload = {"error": {"message": message, "type": "invalid_request_error", "code": error_code, "param": param}}

    async def respond(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(code, json=payload)

    return respond


def hang() -> Reply:
    """Never answers; the client's deadline must end it."""

    async def respond(request: httpx2.Request) -> httpx2.Response:
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    return respond


def detail_status(code: int, detail: str = "the fake's admission refusal") -> Reply:
    """A pre-stream refusal with a `{"detail": ...}` body, which carries no stable code (F13; G16)."""

    async def respond(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(code, json={"detail": detail})

    return respond


def plan_models(slugs: Iterable[str], hidden: Iterable[str] = ()) -> Reply:
    """The ChatGPT plan's GET /v1/models: a `models` array of slug, display_name and visibility (F12)."""
    entries = [{"slug": s, "display_name": s.upper(), "visibility": "list"} for s in slugs]
    entries += [{"slug": s, "display_name": s.upper(), "visibility": "hide"} for s in hidden]

    async def respond(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"models": entries})

    return respond


def models(ids: Iterable[str]) -> Reply:
    data = [{"id": i, "object": "model", "created": 0, "owned_by": "openai"} for i in ids]

    async def respond(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"object": "list", "data": data})

    return respond


class FakeOpenAI:
    def __init__(self, listed: Iterable[str] = (), *, plan: bool = False) -> None:
        self.listed = list(listed)
        self.plan = plan
        self.requests: list[Recorded] = []
        self._responses: deque[Reply] = deque()
        self._lists: deque[Reply] = deque()

    def script(self, *replies: Reply) -> None:
        """Replies for POST /v1/responses, in order; running out fails the test."""
        self._responses.extend(replies)

    def list_models(self, *replies: Reply) -> None:
        """Replies for GET /v1/models, in order; then `listed`."""
        self._lists.extend(replies)

    def posts(self) -> list[Recorded]:
        return [r for r in self.requests if r.method == "POST"]

    def gets(self) -> list[Recorded]:
        return [r for r in self.requests if r.method == "GET"]

    async def __call__(self, request: httpx2.Request) -> httpx2.Response:
        raw = await request.aread()
        body = json.loads(raw) if raw else None
        self.requests.append(Recorded(request.method, request.url.path, dict(request.headers), body))
        if (request.method, request.url.path) == ("POST", "/v1/responses"):
            if not self._responses:
                raise AssertionError("FakeOpenAI: no scripted reply left for POST /v1/responses")
            return await self._responses.popleft()(request)
        if (request.method, request.url.path) == ("GET", "/v1/models"):
            default = plan_models(self.listed) if self.plan else models(self.listed)
            reply = self._lists.popleft() if self._lists else default
            return await reply(request)
        return httpx2.Response(404, json={"error": {"message": "not found", "type": "invalid_request_error"}})

    def transport(self) -> httpx2.MockTransport:
        return httpx2.MockTransport(self)

    def client(
        self,
        agent: AgentConfig,
        *,
        provider: ProviderName = "openai_api_key",
        credentials: ApiKey | PlanSession | KeyProblem | PlanProblem | None = None,
        **kw: Any,
    ) -> LLMClient:
        if credentials is None:
            if provider != "openai_api_key":
                raise AssertionError("FakeOpenAI.client: the plan needs credentials (a PlanSession or a problem)")
            credentials = ApiKey(make_key(), "environment")
        http = httpx2.AsyncClient(transport=self.transport())
        kw.setdefault("rng", random.Random(0))  # noqa: S311 - seeded jitter, not a secret
        return build_llm(agent, provider, credentials, http_client=http, **kw)
