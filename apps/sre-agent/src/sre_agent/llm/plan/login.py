"""`sre-agent auth login` on the operator's PC (spec L2-M3-S04 §6.7; D4-D7, D12, D28).

OIDC with PKCE S256, `state` and `nonce` through a `127.0.0.1` loopback callback: the listener is bound and serving
before the browser is asked to open the URL (F2), every connection is bounded (head size, read deadline, count), and
a reply never echoes a query value. The first registration uses `dynamic_agent_client` and keeps the issued id the
callback returns; a reauthorization reuses the saved id. The ID token is validated before anything is written, and a
missing plan scope still writes the record (the registration is kept) but fails the command. This module logs
nothing; it prints through `out`, and only the authorize URL carries attempt values.
"""

import contextlib
import hmac
import os
import re
import time
import webbrowser
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Literal
from urllib.parse import parse_qs, urlsplit

import anyio
import anyio.to_thread
import httpx2
from anyio.abc import SocketAttribute, SocketStream
from anyio.streams.stapled import MultiListener

from sre_agent.llm.plan.credential import (
    CLIENT_ID_PATTERN,
    CredentialError,
    PlanCredential,
    PlanTokens,
    ensure_host_id,
    host_id_path,
    read_credential,
    write_credential,
)
from sre_agent.llm.plan.endpoints import (
    AUTH_ISSUER,
    CALLBACK_PATH,
    CALLBACK_READ_S,
    LOOPBACK_HOST,
    MAX_CALLBACK_CONNECTIONS,
    MAX_CALLBACK_HEAD_BYTES,
    PLAN_SCOPE,
    REFRESH_LIFETIME_S,
    REGISTRATION_CLIENT_ID,
)
from sre_agent.llm.plan.idtoken import IdTokenError, Jwks, validate_id_token
from sre_agent.llm.plan.oauth import (
    Attempt,
    TokenError,
    authorize_url,
    code_form,
    new_attempt,
    parse_scopes,
    redirect_uri,
    token_request,
)

LoginProblem = Literal[
    "path_in_repository",
    "credential_malformed",
    "host_id_malformed",
    "discovery_invalid",
    "unreachable",
    "timeout",
    "access_denied",
    "registration_incomplete",
    "registration_mismatch",
    "code_rejected",
    "client_invalid",
    "exchange_failed",
    "id_token_invalid",
    "identity_mismatch",
    "scope_missing",
]
MAX_CODE_CHARS: Final = 4096
_CLIENT_ID: Final = re.compile(CLIENT_ID_PATTERN)
_NOT_FOUND: Final = "Not found."
_NOT_CURRENT: Final = "This sign-in link is not the current one."
_NOT_COMPLETED: Final = "Sign-in was not completed."
_SIGNED_IN: Final = "Signed in. You can close this tab and return to the terminal."
_REASONS: Final = {200: "OK", 400: "Bad Request", 404: "Not Found"}
_EXCHANGE: Final[Mapping[str, LoginProblem]] = {"terminal": "code_rejected", "client_invalid": "client_invalid"}


class LoginError(Exception):
    """The sign-in failed; the message is the reason only."""

    def __init__(self, reason: LoginProblem) -> None:
        super().__init__(reason)
        self.reason: LoginProblem = reason


@dataclass(frozen=True)
class _Callback:
    code: str = field(repr=False)
    client_id: str | None  # "" when repeated (never a valid id)
    scope: str | None


async def open_in_browser(url: str) -> None:
    """The production opener: the system browser, off the event loop."""
    await anyio.to_thread.run_sync(webbrowser.open, url)


def _in_repository(path: Path) -> bool:
    return any(os.path.lexists(parent / ".git") for parent in path.parents)


def _reply(status: int, message: str) -> bytes:
    body = f"<!doctype html><meta charset=utf-8><title>frondro</title><p>{message}</p>\n".encode()
    head = (
        f"HTTP/1.1 {status} {_REASONS[status]}\r\nContent-Type: text/html; charset=utf-8\r\n"
        f"Cache-Control: no-store\r\nConnection: close\r\nContent-Length: {len(body)}\r\n\r\n"
    )
    return head.encode("ascii") + body


def _single(query: dict[str, list[str]], name: str) -> str | None:
    values = query.get(name, [])
    return values[0] if len(values) == 1 else (None if not values else "")


def _route(head: bytes, attempt: Attempt) -> tuple[int, str, _Callback | LoginProblem | None]:
    """The reply to one callback request, and the attempt's result when it ends the wait (§6.7 step 7)."""
    parts = head.split(b"\r\n", 1)[0].decode("latin-1").split(" ")
    if len(parts) != 3 or parts[0] != "GET" or not parts[2].startswith("HTTP/1."):
        return 400, _NOT_CURRENT, None
    target = urlsplit(parts[1])
    if target.path != CALLBACK_PATH:
        return 404, _NOT_FOUND, None
    try:
        query = parse_qs(target.query, keep_blank_values=True, max_num_fields=16, strict_parsing=False)
    except ValueError:
        return 400, _NOT_CURRENT, None
    state = _single(query, "state")
    if not state or not hmac.compare_digest(state.encode("utf-8"), attempt.state.encode("utf-8")):
        return 400, _NOT_CURRENT, None
    code = _single(query, "code")
    if "error" in query or not code or len(code) > MAX_CODE_CHARS:
        return 200, _NOT_COMPLETED, "access_denied"  # stop the attempt; no code is exchanged (F1)
    return 200, _SIGNED_IN, _Callback(code, _single(query, "client_id"), _single(query, "scope"))


async def _read_head(stream: SocketStream) -> bytes | None:
    buf = bytearray()
    while (end := buf.find(b"\r\n\r\n")) < 0:
        if len(buf) >= MAX_CALLBACK_HEAD_BYTES:
            return None
        buf += await stream.receive(MAX_CALLBACK_HEAD_BYTES)
    return bytes(buf[:end]) if end <= MAX_CALLBACK_HEAD_BYTES else None


async def _wait_for_callback(
    listener: MultiListener[SocketStream],
    attempt: Attempt,
    url: str,
    timeout_s: float,
    open_browser: Callable[[str], Awaitable[None]],
    out: Callable[[str], None],
) -> _Callback:
    found: list[_Callback | LoginProblem] = []
    done = anyio.Event()
    count = 0

    def finish(result: _Callback | LoginProblem) -> None:
        if not found:
            found.append(result)
            done.set()

    async def handle(stream: SocketStream) -> None:
        nonlocal count
        async with stream:
            count += 1
            if count > MAX_CALLBACK_CONNECTIONS:
                finish("timeout")
                return
            with contextlib.suppress(anyio.EndOfStream, anyio.BrokenResourceError, anyio.ClosedResourceError, OSError):
                head: bytes | None = None
                with anyio.move_on_after(CALLBACK_READ_S):
                    head = await _read_head(stream)
                if head is None:
                    return
                status, message, result = _route(head, attempt)
                with anyio.move_on_after(CALLBACK_READ_S):
                    await stream.send(_reply(status, message))
                if result is not None:
                    finish(result)

    async with listener:  # closed when the wait ends, whatever the outcome
        try:
            with anyio.fail_after(timeout_s):
                async with anyio.create_task_group() as tg:
                    tg.start_soon(listener.serve, handle, tg)  # serving before the browser opens (F2, G8)
                    out(f"sre-agent auth login: open this URL to sign in: {url}")
                    out(f"sre-agent auth login: waiting up to {timeout_s:g} s on {attempt.redirect_uri}")
                    with contextlib.suppress(Exception):  # a failed launch leaves the printed URL (D28)
                        await open_browser(url)
                    await done.wait()
                    tg.cancel_scope.cancel()
        except TimeoutError:
            raise LoginError("timeout") from None
    result = found[0]
    if isinstance(result, str):
        raise LoginError(result)
    return result


async def run_login(
    path: Path,
    *,
    new: bool,
    port: int,
    timeout_s: float,
    open_browser: Callable[[str], Awaitable[None]],
    out: Callable[[str], None],
    http: httpx2.AsyncClient,
    now: Callable[[], float] = time.time,
) -> PlanCredential:
    """§6.7's twelve steps; each failure raises LoginError and writes nothing unless the step says otherwise."""
    path = path.resolve(strict=False)
    if _in_repository(path):  # 1: outside any repository (D5)
        raise LoginError("path_in_repository")
    try:
        host_id = ensure_host_id(host_id_path(path))  # 2: this host's id, before the first sign-in (D9)
    except CredentialError:
        raise LoginError("host_id_malformed") from None
    existed = path.exists()
    existing: PlanCredential | None = None
    if not new:  # 3: a record means reauthorization with its issued id (D4)
        got = read_credential(path)
        if got == "malformed":
            raise LoginError("credential_malformed")
        if got != "missing":
            existing = got
    jwks = Jwks(http)
    try:
        await jwks.load()  # 4: a broken endpoint fails before the user signs in
    except IdTokenError as exc:
        raise LoginError("unreachable" if exc.reason == "unreachable" else "discovery_invalid") from None
    listener = await anyio.create_tcp_listener(local_host=LOOPBACK_HOST, local_port=port)  # 5
    bound = listener.listeners[0].extra(SocketAttribute.local_port)  # noqa: S610 - anyio, not Django
    attempt = new_attempt(redirect_uri(bound))
    url = authorize_url(
        attempt,
        client_id=existing.client_id if existing is not None else REGISTRATION_CLIENT_ID,
        host_id=host_id,
        first_registration=existing is None,
    )
    callback = await _wait_for_callback(listener, attempt, url, timeout_s, open_browser, out)  # 6-7
    if existing is None:  # 8: the issued id (D4; F3)
        client_id = callback.client_id or ""
        if client_id == REGISTRATION_CLIENT_ID or _CLIENT_ID.fullmatch(client_id) is None:
            raise LoginError("registration_incomplete")
    else:
        client_id = existing.client_id
        if callback.client_id is not None and callback.client_id != client_id:
            raise LoginError("registration_mismatch")
    outcome = await token_request(http, code_form(attempt, client_id=client_id, code=callback.code))  # 9
    refresh = outcome.refresh_token if not isinstance(outcome, TokenError) else None
    id_token = outcome.id_token if not isinstance(outcome, TokenError) else None
    if isinstance(outcome, TokenError) or refresh is None or id_token is None:
        if existing is None and not existed:  # keep the issued id so the next login reauthorizes (D12)
            registration = PlanCredential(
                version=1,
                issuer=AUTH_ISSUER,
                client_id=client_id,
                ext_agent_host_id=host_id,
                tokens=None,
                saved_at=int(now()),
            )
            write_credential(path, registration)
        reason = _EXCHANGE.get(outcome.reason, "exchange_failed") if isinstance(outcome, TokenError) else None
        raise LoginError(reason or "exchange_failed")
    try:  # 10
        claims = await validate_id_token(id_token, client_id=client_id, nonce=attempt.nonce, jwks=jwks, now=now())
    except IdTokenError:
        raise LoginError("id_token_invalid") from None
    if existing is not None and existing.subject is not None:
        if not hmac.compare_digest(claims.subject.encode("utf-8"), existing.subject.encode("utf-8")):
            raise LoginError("identity_mismatch")
    granted = outcome.scope if outcome.scope is not None else callback.scope  # 11: the token response's first (D7)
    scopes = parse_scopes(granted) or []
    issued = int(now())
    tokens = PlanTokens(
        access_token=outcome.access_token,
        refresh_token=refresh,
        token_type="Bearer",  # noqa: S106 - the token type, not a password
        scopes=scopes,
        issued_at=issued,
        expires_at=issued + outcome.expires_in,
        refresh_expires_at=issued + REFRESH_LIFETIME_S,
    )
    record = PlanCredential(
        version=1,
        issuer=AUTH_ISSUER,
        client_id=client_id,
        ext_agent_host_id=host_id,
        subject=claims.subject,
        email=claims.email,
        id_token=id_token,
        tokens=tokens,
        saved_at=issued,
    )
    write_credential(path, record)
    if PLAN_SCOPE not in scopes:  # 12: written, so the registration is kept, but plan use is refused
        raise LoginError("scope_missing")
    return record
