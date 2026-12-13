"""A fake of auth.openai.com (spec L2-M3-S04 §6.13; D22), served in-process through httpx2.MockTransport, and a fake
browser that visits the loopback callback over raw sockets (never httpx2, so no client library logs a callback URL).

"Recorded responses" are bodies written here to the documented shapes (§7 F1-F13). Every key and token is minted at
runtime: the RSA key lives in memory for the session, ID tokens are signed per call, and access and refresh tokens are
random non-JWT strings, so nothing a credential scanner matches is ever committed.
"""

import functools
import json
import secrets
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit

import anyio
import httpx2
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from sre_agent.llm.plan.credential import (
    PlanCredential,
    PlanTokens,
    ensure_host_id,
    host_id_path,
    write_credential,
)
from sre_agent.llm.plan.endpoints import AUTH_ISSUER, REFRESH_LIFETIME_S, REGISTRATION_CLIENT_ID, SCOPES

AuthReply = Callable[[httpx2.Request], Awaitable[httpx2.Response]]


@functools.cache
def signing_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)  # runtime, never written


@dataclass(frozen=True)
class AuthRecorded:
    method: str
    path: str
    form: dict[str, str] | None


@dataclass(frozen=True)
class Visit:
    path: str = "/auth/callback"
    state: str = "ok"  # "ok" | "wrong" | "missing"
    code: bool = True
    client_id: str | None = "issued"  # "issued" | "dynamic" | None | a literal id
    error: str | None = None
    scope: str | None = None


def mint(prefix: str) -> str:
    return f"{prefix}-{secrets.token_hex(16)}"


class FakeAuth:
    def __init__(self) -> None:
        self.client_id = "oaiapp_" + secrets.token_hex(8)
        self.subject = "user-" + secrets.token_hex(6)
        self.email = f"{secrets.token_hex(4)}@example.test"
        self.kid = "fake-kid-1"
        self.requests: list[AuthRecorded] = []
        self.issued: list[tuple[str, str]] = []  # every (access, refresh) minted, in order
        self.id_tokens: list[str] = []
        self.codes: list[str] = []
        self.authorize_url = ""  # the last authorize URL the browser was given, and its parsed query
        self.authorize: dict[str, str] = {}
        self.statuses: list[int] = []  # the browser's callback status codes, in order
        self._script: deque[AuthReply] = deque()

    def id_token(
        self,
        *,
        nonce: str | None,
        aud: str | None = None,
        sub: str | None = None,
        iss: str = AUTH_ISSUER,
        exp_in: int = 3600,
        key: rsa.RSAPrivateKey | None = None,
    ) -> str:
        now = int(time.time())  # pyjwt checks the real clock (G6)
        claims: dict[str, Any] = {
            "iss": iss,
            "sub": sub or self.subject,
            "aud": aud or self.client_id,
            "iat": now,
            "exp": now + exp_in,
            "email": self.email,
            "jti": secrets.token_hex(8),  # every minted token is distinct, as the real ones are (F6)
        }
        if nonce is not None:
            claims["nonce"] = nonce
        token = jwt.encode(claims, key or signing_key(), algorithm="RS256", headers={"kid": self.kid})
        self.id_tokens.append(token)
        return token

    def tokens(
        self,
        *,
        scope: str | None = " ".join(SCOPES),
        refresh: bool = True,
        id_token: bool = True,
        expires_in: int = 3600,
        **id_overrides: Any,
    ) -> AuthReply:
        """A 200 token response, minted at reply time (so every refresh rotates)."""

        async def reply(request: httpx2.Request) -> httpx2.Response:
            access, rotated = mint("fake-at"), mint("fake-rt")
            self.issued.append((access, rotated))
            body: dict[str, Any] = {"access_token": access, "token_type": "bearer", "expires_in": expires_in}
            if refresh:
                body["refresh_token"] = rotated
            if scope is not None:
                body["scope"] = scope
            if id_token:
                overrides = dict(id_overrides)
                nonce = overrides.pop("nonce", self.authorize.get("nonce"))
                body["id_token"] = self.id_token(nonce=nonce, **overrides)
            return httpx2.Response(200, json=body)

        return reply

    def error(self, status: int, code: str) -> AuthReply:
        async def reply(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status, json={"error": code, "error_description": "the fake refused"})

        return reply

    def held(self, seconds: float, reply: AuthReply) -> AuthReply:
        async def slow(request: httpx2.Request) -> httpx2.Response:
            await anyio.sleep(seconds)
            return await reply(request)

        return slow

    def script(self, *replies: AuthReply) -> None:
        """Replies for POST /api/accounts/oauth/token, in order; then tokens()."""
        self._script.extend(replies)

    def token_posts(self) -> list[dict[str, str]]:
        return [r.form or {} for r in self.requests if r.method == "POST"]

    async def __call__(self, request: httpx2.Request) -> httpx2.Response:
        raw = await request.aread()
        form = dict(parse_qsl(raw.decode())) if request.method == "POST" else None
        self.requests.append(AuthRecorded(request.method, request.url.path, form))
        route = (request.method, request.url.host, request.url.path)
        if route == ("GET", "auth.openai.com", "/.well-known/openid-configuration"):
            return httpx2.Response(
                200,
                json={
                    "issuer": AUTH_ISSUER,
                    "authorization_endpoint": f"{AUTH_ISSUER}/api/accounts/authorize",
                    "token_endpoint": f"{AUTH_ISSUER}/api/accounts/oauth/token",
                    "jwks_uri": f"{AUTH_ISSUER}/.well-known/jwks.json",
                    "revocation_endpoint": f"{AUTH_ISSUER}/api/accounts/oauth/revoke",
                },
            )
        if route == ("GET", "auth.openai.com", "/.well-known/jwks.json"):
            public = json.loads(RSAAlgorithm.to_jwk(signing_key().public_key()))
            return httpx2.Response(200, json={"keys": [{**public, "kid": self.kid, "alg": "RS256", "use": "sig"}]})
        if route == ("POST", "auth.openai.com", "/api/accounts/oauth/token"):
            reply = self._script.popleft() if self._script else self.tokens()
            return await reply(request)
        return httpx2.Response(404, json={"error": "not_found"})

    def client(self) -> httpx2.AsyncClient:
        return httpx2.AsyncClient(transport=httpx2.MockTransport(self))

    def browser(self, *visits: Visit) -> Callable[[str], Awaitable[None]]:
        """An opener that parses the authorize URL, then makes each visit to the loopback callback in order."""

        async def open_(url: str) -> None:
            self.authorize_url = url
            self.authorize = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
            port = urlsplit(self.authorize["redirect_uri"]).port
            for visit in visits:
                query: dict[str, str] = {}
                if visit.state != "missing":
                    query["state"] = self.authorize["state"] if visit.state == "ok" else "wrong-" + secrets.token_hex(4)
                if visit.error is not None:
                    query["error"] = visit.error
                if visit.code:
                    self.codes.append(mint("fake-code"))
                    query["code"] = self.codes[-1]
                ids = {"issued": self.client_id, "dynamic": REGISTRATION_CLIENT_ID}
                if visit.client_id is not None:
                    query["client_id"] = ids.get(visit.client_id, visit.client_id)
                if visit.scope is not None:
                    query["scope"] = visit.scope
                self.statuses.append(await raw_get(port or 0, f"{visit.path}?{urlencode(query)}"))

        return open_


async def raw_get(port: int, target: str) -> int:
    """One HTTP/1.1 GET over a raw loopback socket; the reply's status code."""
    async with await anyio.connect_tcp("127.0.0.1", port) as stream:
        await stream.send(f"GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode())
        data = b""
        try:
            while True:
                data += await stream.receive()
        except anyio.EndOfStream:
            pass
    return int(data.split(b" ", 2)[1])


def credential_file(
    path: Path, fake: FakeAuth, *, expires_in: int = 3600, scopes: Sequence[str] = SCOPES, now: float | None = None
) -> PlanCredential:
    """A valid signed-in record with fresh runtime tokens, written as auth login would."""
    issued = int(now if now is not None else time.time())
    access, refresh = mint("fake-at"), mint("fake-rt")
    fake.issued.append((access, refresh))
    cred = PlanCredential(
        version=1,
        issuer=AUTH_ISSUER,
        client_id=fake.client_id,
        ext_agent_host_id=ensure_host_id(host_id_path(path)),
        subject=fake.subject,
        email=fake.email,
        id_token=fake.id_token(nonce=None),
        tokens=PlanTokens(
            access_token=access,
            refresh_token=refresh,
            token_type="Bearer",  # noqa: S106 - the token type, not a password
            scopes=list(scopes),
            issued_at=issued,
            expires_at=issued + expires_in,
            refresh_expires_at=issued + REFRESH_LIFETIME_S,
        ),
        saved_at=issued,
    )
    write_credential(path, cred)
    return cred
