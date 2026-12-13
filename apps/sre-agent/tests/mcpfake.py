"""A fake of the backend's `POST /mcp` (spec L2-M3-S02 §6.13): go-sdk v1.8.0 in stateless, JSON-response mode,
served in-process through httpx2.ASGITransport (no sockets). It replies with the authored fixtures (D17), counts calls
in flight per **oracle key** (the test's own literal table, never the gateway's `classify`) and records every request.
"""

import json
from collections import Counter, deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, MutableMapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

import anyio
import httpx2
from google.protobuf.message import Message

from sre_agent.config.models import McpConfig
from sre_agent.gateway import Gateway

FIXTURES: Final = Path(__file__).parent / "fixtures" / "mcp"
PROTOCOL: Final = "2026-07-28"
ALL_TOOLS: Final = (
    "list_hosts",
    "get_host",
    "list_containers",
    "get_container",
    "get_container_logs",
    "search_container_logs",
    "get_container_stats",
    "get_container_stats_history",
    "get_log_context",
    "get_log_histogram",
    "search_logs",
)
CID1: Final = "14c2529eb4498c5d1ffd6915d05bf58a91bdda796af59f41d480d11c099d0479"  # fixtures' api container
CID2: Final = "87eba76e7f3164534045ba922e7770fb58bbd14ad732bbf5ba6f11cc56989e6e"  # fixtures' worker container

Json = dict[str, Any]
Oracle = Callable[[str, Mapping[str, Any]], tuple[str, ...]]
Receive = Callable[[], Awaitable[MutableMapping[str, Any]]]
Send = Callable[[MutableMapping[str, Any]], Awaitable[None]]


def fixture(name: str) -> Json:
    result: Json = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))["result"]
    return result


def error_text(code: str) -> str:
    """The backend's tool-error text, `<code>: <message>` (errors.go)."""
    messages: dict[str, str] = json.loads((FIXTURES / "errors.json").read_text(encoding="utf-8"))["errors"]
    return f"{code}: {messages[code]}"


def make_token(fill: str = "T") -> str:
    return "obs_mcp_" + fill * 43  # built at runtime, never a realistic token (G7)


@dataclass
class Reply:
    result: Json | None = None
    error: str | None = None
    hold: anyio.Event | None = None
    delay: float = 0.0


@dataclass
class FakeMcp:
    token: str
    tools: Iterable[str] = ALL_TOOLS
    enabled: bool = True
    oracle: Oracle | None = None
    hold_s: float = 0.0
    requests: Counter[str] = field(default_factory=Counter)  # per JSON-RPC method
    seen: list[tuple[dict[str, str], Json]] = field(default_factory=list)  # (headers, body) of each authorised POST
    header_errors: int = 0
    in_flight: Counter[str] = field(default_factory=Counter)
    max_in_flight: dict[str, int] = field(default_factory=dict)
    _scripts: list[tuple[str, Json, deque[Reply]]] = field(default_factory=list)

    def script(self, tool: str, *replies: Reply, when: Json | None = None) -> None:
        """Replies for calls of `tool` whose arguments include `when`, in order; the last one repeats."""
        self._scripts.append((tool, when or {}, deque(replies)))

    def calls(self) -> int:
        return self.requests["tools/call"]

    async def __call__(self, scope: MutableMapping[str, Any], receive: Receive, send: Send) -> None:
        body = b""
        while True:
            message = await receive()
            body += message.get("body", b"")
            if not message.get("more_body"):
                break
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
        if not self.enabled:  # the Go mux with no /mcp route
            return await _respond(send, 404, b"404 page not found\n", "text/plain; charset=utf-8")
        if scope["method"] != "POST":
            return await _respond(send, 405, b"", "text/plain")
        msg: Json = json.loads(body)
        method = str(msg.get("method"))
        self.requests[method] += 1
        if headers.get("authorization") != f"Bearer {self.token}":  # bearer.go:42-47
            payload = b'{"version":1,"error":"unauthenticated"}'
            return await _respond(send, 401, payload, "application/json", [(b"www-authenticate", b"Bearer")])
        self.seen.append((headers, msg))
        if "id" not in msg:
            return await _respond(send, 202, b"", "text/plain")
        params: Json = msg.get("params") or {}
        if (
            headers.get("mcp-protocol-version") != PROTOCOL
            or headers.get("mcp-method") != method
            or (method == "tools/call" and headers.get("mcp-name") != params.get("name"))
        ):
            self.header_errors += 1
            return await _rpc(send, 400, msg["id"], error={"code": -32020, "message": "header mismatch"})
        if method == "tools/list":
            tools = [{"name": n, "description": f"the {n} tool", "inputSchema": {"type": "object"}} for n in self.tools]
            return await _rpc(
                send, 200, msg["id"], {"resultType": "complete", "ttlMs": 0, "cacheScope": "public", "tools": tools}
            )
        if method == "tools/call":
            result = await self._call(str(params.get("name")), params.get("arguments") or {})
            return await _rpc(send, 200, msg["id"], result)
        return await _rpc(send, 404, msg["id"], error={"code": -32601, "message": "method not found"})

    async def _call(self, tool: str, arguments: Json) -> Json:
        reply = Reply(result={})
        for name, when, replies in self._scripts:
            if name == tool and all(arguments.get(k) == v for k, v in when.items()):
                reply = replies.popleft() if len(replies) > 1 else replies[0]
                break
        keys = self.oracle(tool, arguments) if self.oracle else ()
        for key in keys:
            self.in_flight[key] += 1
            self.max_in_flight[key] = max(self.max_in_flight.get(key, 0), self.in_flight[key])
        try:
            if reply.hold is not None:
                await reply.hold.wait()
            if reply.delay or self.hold_s:
                await anyio.sleep(reply.delay or self.hold_s)
        finally:
            for key in keys:
                self.in_flight[key] -= 1
        if reply.error is not None:
            return {"resultType": "complete", "content": [{"type": "text", "text": reply.error}], "isError": True}
        result = reply.result if reply.result is not None else {}
        text = json.dumps(result)
        return {"resultType": "complete", "content": [{"type": "text", "text": text}], "structuredContent": result}


async def _respond(
    send: Send, status: int, body: bytes, content_type: str, extra: list[tuple[bytes, bytes]] | None = None
) -> None:
    headers = [(b"content-type", content_type.encode()), *(extra or [])]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


async def _rpc(send: Send, status: int, rid: Any, result: Json | None = None, error: Json | None = None) -> None:
    payload: Json = {"jsonrpc": "2.0", "id": rid, **({"error": error} if error else {"result": result})}
    await _respond(send, status, json.dumps(payload).encode(), "application/json")


class Clock:
    """An injectable clock: tests move `now` by hand."""

    def __init__(self, now: float = 1_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class Events(list[Message]):
    """An Emit that keeps what it receives."""

    def __call__(self, message: Message) -> None:
        self.append(message)

    def kinds(self) -> list[str]:
        return [type(m).__name__ for m in self]


@asynccontextmanager
async def serving(mcp: McpConfig, fake: FakeMcp, token_file: Path | None, **kwargs: Any) -> AsyncIterator[Gateway]:
    """A gateway over `fake`, its owner task running for the block."""
    gateway = Gateway(mcp, token_file=token_file, transport=httpx2.ASGITransport(app=fake), **kwargs)
    async with anyio.create_task_group() as tg:
        tg.start_soon(gateway.run)
        yield gateway
        tg.cancel_scope.cancel()


@asynccontextmanager
async def ready(mcp: McpConfig, fake: FakeMcp, tmp_path: Path, **kwargs: Any) -> AsyncIterator[Gateway]:
    token_file = tmp_path / "mcp-token"
    token_file.write_text(fake.token, encoding="ascii")
    async with serving(mcp, fake, token_file, **kwargs) as gateway:
        readiness = await gateway.wait_ready(5)
        assert readiness.ready, readiness
        yield gateway
