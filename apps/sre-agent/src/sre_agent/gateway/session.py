"""The gateway's MCP session and its owner task (spec L2-M3-S02 §6.6 steps 1-7; D1, D3, D21).

One long-lived session, opened and closed by one owner task (G3): the official `mcp` SDK's `Client`, pinned to
protocol 2026-07-28 (no probe, no handshake), over streamable HTTP on our own `httpx2.AsyncClient` with the bearer.
Readiness never gates `serve` or `health` (D-238): the owner probes at start and every `readiness_retry_ms` while not
ready, and a response hook flips it on a 401 or the MCP-off 404 (D21). Reasons come from a closed set and are logged
only on a change; no log line carries a token, an argument or a server message.
"""

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal

import anyio
import httpx2
from mcp import Client, MCPError
from mcp.client.streamable_http import streamable_http_client
from mcp.types import Implementation

from sre_agent.config.models import McpConfig
from sre_agent.gateway.token import TokenError, read_token

PROTOCOL: Final = "2026-07-28"
MAX_LIST_PAGES: Final = 10
_REQUEST_TIMEOUT: Final = -32001  # the SDK's own read timeout (§7 F6)

Reason = Literal[
    "ready",
    "starting",
    "token_missing",
    "token_malformed",
    "unauthenticated",
    "mcp_disabled",
    "unreachable",
    "timeout",
    "server_error",
    "tools_missing",
]

log = logging.getLogger("sre_agent")


@dataclass(frozen=True)
class Readiness:
    ready: bool
    reason: Reason
    listed: int = 0  # tools the server listed
    missing: tuple[str, ...] = ()  # configured tools it did not list


class GatewayNotReady(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(f"MCP is not ready: {reason}")
        self.reason = reason


def failure_reason(exc: BaseException) -> Reason:
    """The closed reason of a failure; a group yields its first member's (G4)."""
    if isinstance(exc, BaseExceptionGroup):
        return failure_reason(exc.exceptions[0]) if exc.exceptions else "server_error"
    if isinstance(exc, TimeoutError | httpx2.TimeoutException):
        return "timeout"
    if isinstance(exc, MCPError):
        return "timeout" if exc.code == _REQUEST_TIMEOUT else "server_error"
    if isinstance(exc, httpx2.TransportError | OSError | anyio.ClosedResourceError | anyio.BrokenResourceError):
        return "unreachable"
    return "server_error"


class McpSession:
    def __init__(self, mcp: McpConfig, token_file: Path | None, transport: httpx2.AsyncBaseTransport | None) -> None:
        self._mcp = mcp
        self._token_file = token_file
        self._transport = transport
        self._readiness = Readiness(False, "starting")
        self._client: Client | None = None
        self._broken = anyio.Event()
        self._broken_reason: Reason | None = None
        self._wake = anyio.Event()
        self._probing = False
        self._probes = 0
        self._probed = anyio.Event()

    @property
    def readiness(self) -> Readiness:
        return self._readiness

    @property
    def client(self) -> Client | None:
        """The published client, only while ready."""
        return self._client if self._readiness.ready else None

    @property
    def broken_reason(self) -> Reason | None:
        """Why the hook broke the current session (401 or the MCP-off 404), if it did."""
        return self._broken_reason

    def _set(self, readiness: Readiness) -> None:
        if readiness == self._readiness:
            return
        self._readiness = readiness
        if readiness.ready:
            log.info("mcp ready: %d tools listed, %d configured", readiness.listed, len(self._mcp.tools))
        elif readiness.missing:
            names = ", ".join(readiness.missing)
            log.warning("mcp not ready: %s (%d): %s", readiness.reason, len(readiness.missing), names)
        else:
            log.warning("mcp not ready: %s", readiness.reason)

    def _conclude(self, readiness: Readiness) -> None:
        self._set(readiness)
        self._probing = False
        self._probes += 1
        done, self._probed = self._probed, anyio.Event()
        done.set()

    async def _on_response(self, response: httpx2.Response) -> None:
        """D21: classify by HTTP status, independent of how the SDK surfaces it; 401 and 404 break the session."""
        reason: Reason | None = None
        if response.status_code == 401:
            reason = "unauthenticated"
        elif response.status_code == 404 and not response.headers.get("content-type", "").startswith(
            "application/json"
        ):
            reason = "mcp_disabled"  # the backend's plain "404 page not found": MCP_ENABLED is off
        if reason is not None:
            self._broken_reason = reason
            self._set(Readiness(False, reason))
            self._broken.set()

    async def wait_ready(self, timeout_s: float) -> Readiness:
        """Return once ready, or once a probe that started after this call has concluded, or at the timeout."""
        with anyio.move_on_after(timeout_s):
            if not self._readiness.ready:
                need = self._probes + (2 if self._probing else 1)
                self._wake.set()
                while self._probes < need and not self._readiness.ready:
                    await self._probed.wait()
        return self._readiness

    async def run(self) -> None:
        """The owner task: probe, hold the session while ready, reconnect; until cancelled."""
        try:
            while True:
                self._wake = anyio.Event()
                await self._probe_and_hold()
                with anyio.move_on_after(self._mcp.readiness_retry_ms / 1000):
                    await self._wake.wait()
        finally:
            self._client = None

    async def _probe_and_hold(self) -> None:
        self._probing = True
        self._broken = anyio.Event()
        self._broken_reason = None
        try:
            token = read_token(self._token_file)
        except TokenError as exc:
            self._conclude(Readiness(False, exc.reason))
            return
        timeout_s = self._mcp.call_timeout_ms / 1000
        try:
            async with httpx2.AsyncClient(
                headers={"Authorization": f"Bearer {token}"},
                timeout=httpx2.Timeout(connect=5, read=timeout_s, write=5, pool=timeout_s),
                limits=httpx2.Limits(max_connections=16, max_keepalive_connections=8),
                event_hooks={"response": [self._on_response]},
                transport=self._transport,
            ) as http:
                transport = streamable_http_client(self._mcp.endpoint, http_client=http, terminate_on_close=False)
                async with Client(
                    transport,
                    mode=PROTOCOL,
                    read_timeout_seconds=timeout_s,
                    client_info=Implementation(name="sre-agent", version="0.1.0"),
                    cache=None,
                ) as client:
                    with anyio.fail_after(timeout_s):
                        listed = await self._list_tools(client)
                    if self._broken.is_set():
                        self._conclude(Readiness(False, self._broken_reason or "server_error"))
                        return
                    missing = tuple(name for name in self._mcp.tools if name not in listed)
                    if missing:
                        self._conclude(Readiness(False, "tools_missing", len(listed), missing))
                        return
                    self._client = client
                    self._conclude(Readiness(True, "ready", len(listed)))
                    try:
                        await self._broken.wait()
                    finally:
                        self._client = None
                    self._conclude(Readiness(False, self._broken_reason or "unreachable"))
        except Exception as exc:  # every failure is a readiness reason; cancellation is not an Exception
            self._client = None
            self._conclude(Readiness(False, self._broken_reason or failure_reason(exc)))

    async def _list_tools(self, client: Client) -> set[str]:
        """tools/list through the client the calls use, so its output-schema cache is filled (G2); ≤ 10 pages."""
        names: set[str] = set()
        cursor: str | None = None
        for _ in range(MAX_LIST_PAGES):
            page = await client.list_tools(cursor=cursor, cache_mode="refresh")
            names.update(tool.name for tool in page.tools)
            cursor = page.next_cursor
            if not cursor:
                break
        return names
