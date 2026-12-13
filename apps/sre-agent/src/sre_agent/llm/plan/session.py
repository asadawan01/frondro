"""The plan session: the access token the SDK awaits before every request, refreshed lazily, one at a time, rotating
(spec L2-M3-S04 §6.8; D11-D13, D33).

`access_token()` is the SDK's async `api_key` (F15). Inside the 300 s margin, or after a 401 marked the token stale, it
refreshes under two locks: an `anyio.Lock` for this process's tasks and an OS file lock for other processes. Under the
file lock the file is read again and a newer rotation is adopted, so exactly one refresh request is made per rotation.
Terminal refresh codes clear the tokens and keep the registration; transient failures keep everything and serve a
still-valid token (F8). It raises only ModelError, built from a reason (G2), and logs no token, identity or provider
text.
"""

import hmac
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from pathlib import Path
from typing import Final

import anyio
import httpx2

from sre_agent.llm.errors import ModelError, ModelErrorReason
from sre_agent.llm.plan import oauth
from sre_agent.llm.plan.credential import PlanCredential, PlanTokens, lock_path, read_credential, write_credential
from sre_agent.llm.plan.endpoints import LOCK_WAIT_S, PLAN_SCOPE, REFRESH_LIFETIME_S, REFRESH_MARGIN_S
from sre_agent.llm.plan.filelock import LockTimeout, exclusive
from sre_agent.llm.plan.idtoken import IdTokenError, Jwks, validate_id_token
from sre_agent.llm.provider import PlanProblem

log = logging.getLogger("sre_agent")
# (session id, access token) handed to the current task by access_token(): what its request's bearer was (D13).
_SENT: ContextVar[tuple[int, str]] = ContextVar("sre_agent_plan_sent", default=(0, ""))
_TRANSIENT: Final[Mapping[str, ModelErrorReason]] = {
    "rate_limited": "rate_limited",
    "server_error": "server_error",
    "timeout": "timeout",
    "unreachable": "unreachable",
}


def _problem_without_tokens(cred: PlanCredential) -> PlanProblem:
    return "signed_out" if cred.subject is None else "sign_in_required"


class PlanSession:
    def __init__(
        self,
        path: Path,
        credential: PlanCredential,
        *,
        http: httpx2.AsyncClient | None = None,
        now: Callable[[], float] = time.time,
        lock_wait_s: float = LOCK_WAIT_S,
        sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
    ) -> None:
        self._path = path
        self._cred = credential
        self._http = http
        self._owns_http = http is None
        self._now = now
        self._lock_wait_s = lock_wait_s
        self._sleep = sleep
        self._lock = anyio.Lock()  # one refresh per process (D11)
        self._stale = False  # a 401 rejected the current access token (D13)
        self._problem: PlanProblem | None = None
        self._jwks: Jwks | None = None

    def __repr__(self) -> str:
        return f"PlanSession(problem={self._problem!r}, stale={self._stale})"

    @property
    def problem(self) -> PlanProblem | None:
        return self._problem

    @property
    def sign_in_expires_at(self) -> int:
        tokens = self._cred.tokens
        return tokens.refresh_expires_at if tokens is not None else 0

    def _client(self) -> httpx2.AsyncClient:
        if self._http is None:
            self._http = oauth.http_client()
        return self._http

    def _fail(self, problem: PlanProblem) -> ModelError:
        self._problem = problem
        return ModelError(problem)

    async def access_token(self) -> str:
        """The current access token, refreshed first when inside the margin or rejected; raises ModelError(reason)."""
        token = await self._current()
        _SENT.set((id(self), token))  # the SDK awaits this in the calling task, so the task sees what it sent
        return token

    def sent_authorization(self) -> str:
        """The Authorization header the SDK built from this task's last access_token() ("Bearer <token>"), for
        reject(). The SDK strips that header from the request on its errors (openai 3.60.0 `_error_request`), so the
        session remembers it instead; the value stays in memory and is never logged."""
        owner, token = _SENT.get()
        return f"Bearer {token}" if owner == id(self) and token else ""

    async def _current(self) -> str:
        async with self._lock:
            if self._problem is not None:
                raise ModelError(self._problem)
            tokens = self._cred.tokens
            if tokens is None:
                raise self._fail(_problem_without_tokens(self._cred))
            if not self._stale and self._now() < tokens.expires_at - REFRESH_MARGIN_S:
                return tokens.access_token
            return await self._refresh(tokens)

    async def _refresh(self, tokens: PlanTokens) -> str:
        failure: oauth.TokenError
        try:
            async with exclusive(lock_path(self._path), wait_s=self._lock_wait_s, sleep=self._sleep):
                disk = read_credential(self._path)
                if disk == "missing":
                    raise self._fail("signed_out")
                if disk == "malformed":
                    raise self._fail("credential_malformed")
                if disk.tokens is None:
                    self._cred = disk
                    raise self._fail(_problem_without_tokens(disk))
                if disk.tokens.refresh_token != tokens.refresh_token:  # another process rotated: the latest wins
                    self._cred, self._stale, tokens = disk, False, disk.tokens
                    log.info("chatgpt plan: adopted the credential file's newer tokens")
                    if PLAN_SCOPE not in tokens.scopes:
                        raise self._fail("scope_missing")
                    if self._now() < tokens.expires_at - REFRESH_MARGIN_S:
                        return tokens.access_token
                form = oauth.refresh_form(client_id=self._cred.client_id, refresh_token=tokens.refresh_token)
                outcome = await oauth.token_request(self._client(), form)
                if isinstance(outcome, oauth.TokenResponse):
                    return await self._replace(outcome, tokens)
                if outcome.reason == "terminal":
                    log.warning("chatgpt plan: sign in again: %s", outcome.code)
                    raise self._clear()
                if outcome.reason == "client_invalid":
                    log.warning("chatgpt plan: the registration was refused: invalid_client")
                    raise self._fail("client_invalid")
                failure = outcome
        except LockTimeout:
            failure = oauth.TokenError("timeout")
        status = f" (HTTP {failure.status})" if failure.status else ""
        code = f" code={failure.code}" if failure.code else ""
        log.warning("chatgpt plan: refresh failed: %s%s%s", failure.reason, status, code)
        if not self._stale and self._now() < tokens.expires_at:
            return tokens.access_token  # still valid: the credentials are kept and used (F8)
        raise ModelError(_TRANSIENT.get(failure.reason, "server_error"))

    async def _replace(self, response: oauth.TokenResponse, old: PlanTokens) -> str:
        """A 200: validate any new ID token against the saved identity, then replace the set together (F7)."""
        cred = self._cred
        id_token, email, subject = cred.id_token, cred.email, cred.subject
        if response.id_token is not None:
            try:
                if self._jwks is None:
                    self._jwks = Jwks(self._client())
                claims = await validate_id_token(
                    response.id_token, client_id=cred.client_id, nonce=None, jwks=self._jwks, now=self._now()
                )
            except IdTokenError:
                claims = None
            same = subject is None or (
                claims is not None and hmac.compare_digest(claims.subject.encode("utf-8"), subject.encode("utf-8"))
            )
            if claims is None or not same:
                log.warning("chatgpt plan: sign in again: identity_mismatch")
                raise self._clear()
            id_token, email, subject = response.id_token, claims.email or email, claims.subject
        now = int(self._now())
        scopes = oauth.parse_scopes(response.scope)
        rotated = response.refresh_token is not None
        tokens = PlanTokens(
            access_token=response.access_token,
            refresh_token=response.refresh_token if response.refresh_token is not None else old.refresh_token,
            token_type="Bearer",  # noqa: S106 - the token type, not a password
            scopes=scopes if scopes is not None else list(old.scopes),  # absent: the grant is retained (D7)
            issued_at=now,
            expires_at=now + response.expires_in,
            refresh_expires_at=now + REFRESH_LIFETIME_S if rotated else old.refresh_expires_at,
        )
        self._cred = cred.model_copy(
            update={"tokens": tokens, "id_token": id_token, "email": email, "subject": subject, "saved_at": now}
        )
        self._write()
        self._stale = False
        if PLAN_SCOPE not in tokens.scopes:
            log.warning("chatgpt plan: sign in again: scope_missing")
            raise self._fail("scope_missing")
        log.info("chatgpt plan: sign-in refreshed, access token valid %d s", response.expires_in)
        return tokens.access_token

    def _clear(self) -> ModelError:
        """A terminal refresh error or an identity mismatch: tokens cleared, the registration kept (D12)."""
        self._cred = self._cred.model_copy(update={"tokens": None, "saved_at": int(self._now())})
        self._write()
        return self._fail("sign_in_required")

    def _write(self) -> None:
        try:
            write_credential(self._path, self._cred)
        except OSError:
            raise self._fail("credential_malformed") from None  # the file cannot be kept current

    async def reject(self, authorization: str) -> None:
        """A 401's Authorization header (from sent_authorization()): mark the token stale only if it is still the
        current one, so concurrent 401s cause one refresh (D13). It is compared in memory and never logged."""
        async with self._lock:
            tokens = self._cred.tokens
            current = f"Bearer {tokens.access_token}" if tokens is not None else ""
            if current and hmac.compare_digest(authorization.encode("utf-8"), current.encode("utf-8")):
                self._stale = True

    async def aclose(self) -> None:
        if self._owns_http and self._http is not None:
            await self._http.aclose()
            self._http = None


def load_plan(
    path: Path | None,
    *,
    http: httpx2.AsyncClient | None = None,
    now: Callable[[], float] = time.time,
) -> PlanSession | PlanProblem:
    """The session over the file at `path`, or why there is none (§6.8). The file is read once here, and again only
    under the refresh lock (D33)."""
    if path is None:
        return "signed_out"
    cred = read_credential(path)
    if cred == "missing":
        return "signed_out"
    if cred == "malformed":
        return "credential_malformed"
    if cred.tokens is None:
        return _problem_without_tokens(cred)
    if PLAN_SCOPE not in cred.tokens.scopes:
        return "scope_missing"
    return PlanSession(path, cred, http=http, now=now)
