"""ID-token validation against OpenAI's JWKS (spec L2-M3-S04 §6.6; D1, D6).

Discovery and keys are fetched through the auth httpx2 client (never `jwt.PyJWKClient`, which uses urllib and would
bypass the test network guard: F18), bounded, cached for the process and fetched again once on an unknown `kid`. The
header's `alg` must be RS256 or ES256; `iss`, `aud` (the issued client id), `exp`, `iat` and `sub` are required, and
the login's `nonce` is compared in constant time. The access token is opaque and never parsed. No pyjwt error text is
kept.
"""

import hmac
import json
from dataclasses import dataclass, field
from typing import Any, Literal

import httpx2
import jwt

from sre_agent.llm.plan.endpoints import (
    AUTH_ISSUER,
    DISCOVERY_URL,
    ID_TOKEN_ALGORITHMS,
    JWKS_PREFIX,
    JWT_LEEWAY_S,
    MAX_JWKS_KEYS,
)
from sre_agent.llm.plan.oauth import read_bounded

IdTokenProblem = Literal["discovery_invalid", "unreachable", "id_token_invalid"]


class IdTokenError(Exception):
    def __init__(self, reason: IdTokenProblem) -> None:
        super().__init__(reason)
        self.reason: IdTokenProblem = reason


@dataclass(frozen=True)
class IdClaims:
    subject: str = field(repr=False)
    email: str | None = field(repr=False)


class Jwks:
    """Discovery then keys, cached for the process; one re-fetch on an unknown kid."""

    def __init__(self, client: httpx2.AsyncClient) -> None:
        self._client = client
        self._keys: jwt.PyJWKSet | None = None

    async def _get_json(self, url: str) -> Any:
        try:
            async with self._client.stream("GET", url, headers={"Accept": "application/json"}) as response:
                status = response.status_code
                body = await read_bounded(response)
        except httpx2.TimeoutException:
            raise IdTokenError("unreachable") from None
        except httpx2.HTTPError:
            raise IdTokenError("unreachable") from None
        if status != 200 or body is None:
            raise IdTokenError("discovery_invalid")
        try:
            return json.loads(body)
        except (ValueError, RecursionError):
            raise IdTokenError("discovery_invalid") from None

    async def load(self) -> None:
        """Fetch discovery and the keys now (login step 4), replacing the cache."""
        doc = await self._get_json(DISCOVERY_URL)
        uri = doc.get("jwks_uri") if isinstance(doc, dict) else None
        if not isinstance(doc, dict) or doc.get("issuer") != AUTH_ISSUER or not isinstance(uri, str):
            raise IdTokenError("discovery_invalid")
        if not uri.startswith(JWKS_PREFIX):
            raise IdTokenError("discovery_invalid")
        body = await self._get_json(uri)
        keys = body.get("keys") if isinstance(body, dict) else None
        if not isinstance(keys, list) or not 1 <= len(keys) <= MAX_JWKS_KEYS:
            raise IdTokenError("discovery_invalid")
        try:
            self._keys = jwt.PyJWKSet.from_dict(body)
        except (jwt.PyJWTError, KeyError, ValueError, TypeError):
            raise IdTokenError("discovery_invalid") from None  # an empty or unusable key set (G14)

    async def key(self, kid: str) -> jwt.PyJWK:
        if self._keys is None:
            await self.load()
        for attempt in (1, 2):
            keys = self._keys
            if keys is not None:
                try:
                    return keys[kid]
                except KeyError:
                    pass
            if attempt == 1:
                await self.load()
        raise IdTokenError("id_token_invalid")


async def validate_id_token(token: str, *, client_id: str, nonce: str | None, jwks: Jwks, now: float) -> IdClaims:
    """The validated identity (D6). `now` is for the caller's logs only: pyjwt reads the wall clock itself (G6)."""
    try:
        header = jwt.get_unverified_header(token)
        alg, kid = header.get("alg"), header.get("kid")
        if alg not in ID_TOKEN_ALGORITHMS or not isinstance(kid, str):
            raise IdTokenError("id_token_invalid")
        key = await jwks.key(kid)
        claims = jwt.decode(
            token,
            key,
            algorithms=[alg],
            audience=client_id,
            issuer=AUTH_ISSUER,
            leeway=JWT_LEEWAY_S,
            options={"require": ["exp", "iat", "iss", "aud", "sub"]},
        )
    except IdTokenError:
        raise
    except (jwt.PyJWTError, KeyError, ValueError, TypeError):
        raise IdTokenError("id_token_invalid") from None
    if nonce is not None:
        got = claims.get("nonce")
        if not isinstance(got, str) or not hmac.compare_digest(got.encode("utf-8"), nonce.encode("utf-8")):
            raise IdTokenError("id_token_invalid")
    subject = claims.get("sub")
    if not isinstance(subject, str) or not 1 <= len(subject) <= 256:
        raise IdTokenError("id_token_invalid")
    email = claims.get("email")
    return IdClaims(subject, email if isinstance(email, str) and len(email) <= 320 else None)
