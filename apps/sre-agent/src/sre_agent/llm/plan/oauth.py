"""OAuth requests to auth.openai.com (spec L2-M3-S04 §6.5; D3, D4, D7, D12).

PKCE S256, `state` and `nonce` per attempt; the authorize URL with exactly D4's parameters (never a token or a hint);
form-encoded token requests with no secret; a bounded body read; and closed outcomes that keep only a safe code, never
the server's text. Every request goes through `http_client()`, an httpx2 client that never follows redirects, so the
test network guard sees it and a redirect cannot move a token request to another host.
"""

import base64
import hashlib
import json
import re
import secrets
from dataclasses import dataclass, field
from typing import Final, Literal
from urllib.parse import quote, urlencode

import httpx2
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from sre_agent.llm.errors import safe_code
from sre_agent.llm.plan.credential import MAX_SCOPES, SCOPE_PATTERN, Token
from sre_agent.llm.plan.endpoints import (
    AGENT_NAME_HINT,
    AUTH_CONNECT_TIMEOUT_S,
    AUTH_TIMEOUT_S,
    AUTHORIZE_URL,
    CALLBACK_PATH,
    LOOPBACK_HOST,
    MAX_AUTH_RESPONSE_BYTES,
    REGISTRATION_CLIENT_ID,
    RESOURCE,
    SCOPES,
    TERMINAL_REFRESH_ERRORS,
    TOKEN_URL,
)

_SCOPE: Final = re.compile(SCOPE_PATTERN)

TokenProblem = Literal["terminal", "client_invalid", "rate_limited", "server_error", "timeout", "unreachable"]


@dataclass(frozen=True)
class Attempt:
    """One authorization attempt's values; the verifier, state and nonce never appear in a repr."""

    verifier: str = field(repr=False)
    state: str = field(repr=False)
    nonce: str = field(repr=False)
    challenge: str
    redirect_uri: str


def redirect_uri(port: int) -> str:
    return f"http://{LOOPBACK_HOST}:{port}{CALLBACK_PATH}"  # the literal loopback address, never localhost (F2)


def challenge_of(verifier: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).decode("ascii").rstrip("=")


def new_attempt(redirect: str) -> Attempt:
    verifier = secrets.token_urlsafe(64)  # 86 characters, inside RFC 7636's 43-128 (F21)
    return Attempt(verifier, secrets.token_urlsafe(32), secrets.token_urlsafe(32), challenge_of(verifier), redirect)


def authorize_url(attempt: Attempt, *, client_id: str, host_id: str, first_registration: bool) -> str:
    """D4: dynamic_agent_client and agent_name_hint on a first registration, else the saved issued id and no hint."""
    params = [
        ("response_type", "code"),
        ("client_id", REGISTRATION_CLIENT_ID if first_registration else client_id),
        ("redirect_uri", attempt.redirect_uri),
        ("scope", " ".join(SCOPES)),
        ("resource", RESOURCE),
        ("state", attempt.state),
        ("nonce", attempt.nonce),
        ("code_challenge", attempt.challenge),
        ("code_challenge_method", "S256"),
        ("ext_agent_host_id", host_id),
    ]
    if first_registration:
        params.append(("agent_name_hint", AGENT_NAME_HINT))
    return AUTHORIZE_URL + "?" + urlencode(params, quote_via=quote)  # %20, and / : encoded (G9)


def code_form(attempt: Attempt, *, client_id: str, code: str) -> dict[str, str]:
    return {
        "grant_type": "authorization_code",
        "client_id": client_id,
        "code": code,
        "code_verifier": attempt.verifier,
        "redirect_uri": attempt.redirect_uri,
        "resource": RESOURCE,
    }


def refresh_form(*, client_id: str, refresh_token: str) -> dict[str, str]:
    """No `scope`: omitting it retains the grant (F7)."""
    return {"grant_type": "refresh_token", "client_id": client_id, "refresh_token": refresh_token, "resource": RESOURCE}


def parse_scopes(text: str | None) -> list[str] | None:
    """Space-separated granted scopes; None when absent or not a bounded list of printable tokens."""
    if text is None:
        return None
    scopes = text.split()
    if len(scopes) > MAX_SCOPES or not all(_SCOPE.fullmatch(s) for s in scopes):
        return None
    return scopes


class TokenResponse(BaseModel):
    """A token endpoint's 200 body: an external body, so not strict, and unknown fields ignored."""

    model_config = ConfigDict(extra="ignore", frozen=True)
    access_token: Token = Field(repr=False)
    refresh_token: Token | None = Field(default=None, repr=False)
    id_token: Token | None = Field(default=None, repr=False)
    token_type: str
    expires_in: int = Field(ge=1, le=86_400)
    scope: str | None = Field(default=None, max_length=8_192)

    @field_validator("token_type")
    @classmethod
    def _bearer(cls, value: str) -> str:
        if value.lower() != "bearer":
            raise ValueError("not a bearer token")
        return value

    @field_validator("scope")
    @classmethod
    def _scopes(cls, value: str | None) -> str | None:
        if value is not None and parse_scopes(value) is None:
            raise ValueError("not a scope list")
        return value


@dataclass(frozen=True)
class TokenError:
    """A refused or failed token request: a closed reason, the HTTP status and a safe code only."""

    reason: TokenProblem
    status: int = 0
    code: str = ""


def http_client() -> httpx2.AsyncClient:
    """The one factory for auth.openai.com requests (D3): bounded timeouts, TLS verified, no redirects (G10)."""
    return httpx2.AsyncClient(
        timeout=httpx2.Timeout(AUTH_TIMEOUT_S, connect=AUTH_CONNECT_TIMEOUT_S), follow_redirects=False
    )


async def read_bounded(response: httpx2.Response, limit: int = MAX_AUTH_RESPONSE_BYTES) -> bytes | None:
    """The body, or None once it passes `limit` bytes (invariant 5)."""
    chunks: list[bytes] = []
    size = 0
    async for chunk in response.aiter_bytes():
        size += len(chunk)
        if size > limit:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


def _error_code(body: bytes) -> str:
    try:
        payload = json.loads(body)
    except (ValueError, RecursionError):
        return ""
    return safe_code(payload.get("error")) if isinstance(payload, dict) else ""


async def token_request(client: httpx2.AsyncClient, form: dict[str, str]) -> TokenResponse | TokenError:
    """One POST to the token endpoint, mapped to a closed outcome (§6.5)."""
    try:
        async with client.stream("POST", TOKEN_URL, data=form, headers={"Accept": "application/json"}) as response:
            status = response.status_code
            body = await read_bounded(response)
    except httpx2.TimeoutException:
        return TokenError("timeout")
    except httpx2.HTTPError:
        return TokenError("unreachable")
    if body is None:
        return TokenError("server_error", status)
    if status == 200:
        try:
            return TokenResponse.model_validate_json(body)
        except ValidationError:
            return TokenError("server_error", status)
    code = _error_code(body)
    if status in (400, 401) and code in TERMINAL_REFRESH_ERRORS:
        return TokenError("terminal", status, code)
    if status in (400, 401) and code == "invalid_client":
        return TokenError("client_invalid", status, code)
    if status == 429:
        return TokenError("rate_limited", status, code)
    return TokenError("server_error", status, code)  # 5xx, 3xx, an unknown 4xx or an unreadable body
