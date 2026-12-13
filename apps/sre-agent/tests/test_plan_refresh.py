"""The plan session's refresh: ahead of expiry, rotating, one at a time, and its failure outcomes (spec L2-M3-S04
T6-T9; AC4, AC8). Sessions talk to the in-process fake authorization server; tokens are minted at runtime (D22)."""

import logging
import os
import time
from collections.abc import Callable
from pathlib import Path

import anyio
import pytest
from authfake import FakeAuth, credential_file

from sre_agent.llm.errors import ModelError
from sre_agent.llm.plan.credential import PlanCredential, lock_path, read_credential
from sre_agent.llm.plan.endpoints import REFRESH_LIFETIME_S, RESOURCE, SCOPES, TERMINAL_REFRESH_ERRORS
from sre_agent.llm.plan.filelock import exclusive
from sre_agent.llm.plan.session import PlanSession, load_plan

pytestmark = pytest.mark.anyio
EXPIRED_S = 4000  # written this long ago, so the hour-long access token has expired


def record(path: Path) -> PlanCredential:
    got = read_credential(path)
    assert isinstance(got, PlanCredential), got
    return got


def session_over(path: Path, fake: FakeAuth, now: Callable[[], float] = time.time) -> PlanSession:
    session = load_plan(path, http=fake.client(), now=now)
    assert isinstance(session, PlanSession), session
    return session


async def refused(session: PlanSession) -> str:
    with pytest.raises(ModelError) as err:
        await session.access_token()
    return err.value.reason


async def test_refresh_ahead_of_expiry_rotating(tmp_path: Path) -> None:
    """T6 (AC4): no refresh outside the margin; inside it one refresh with the issued id, the saved refresh token and
    resource but no scope; the rotated set replaces the old one together; scope and ID-token replacement rules."""
    fake = FakeAuth()
    issued = int(time.time())
    path = tmp_path / "volume" / "chatgpt-credentials.json"
    credential_file(path, fake, now=issued)
    original_access, original_refresh = fake.issued[0]
    clock = [issued + 3000.0]
    session = session_over(path, fake, lambda: clock[0])

    assert await session.access_token() == original_access and fake.token_posts() == []

    clock[0] = issued + 3301
    assert await session.access_token() == fake.issued[-1][0]
    (form,) = fake.token_posts()
    assert form == {
        "grant_type": "refresh_token",
        "client_id": fake.client_id,
        "refresh_token": original_refresh,
        "resource": RESOURCE,
    }
    tokens = record(path).tokens
    assert tokens is not None and (tokens.access_token, tokens.refresh_token) == fake.issued[-1]
    now = issued + 3301
    assert (tokens.issued_at, tokens.expires_at, tokens.refresh_expires_at) == (
        now,
        now + 3600,
        now + REFRESH_LIFETIME_S,
    )
    assert os.name != "posix" or path.stat().st_mode & 0o777 == 0o600

    rotated = fake.issued[-1][1]
    clock[0] = tokens.expires_at + 1.0
    await session.access_token()
    sent = [f["refresh_token"] for f in fake.token_posts()]
    assert sent[-1] == rotated and sent.count(original_refresh) == 1

    current = record(path)
    assert current.tokens is not None
    fake.script(fake.tokens(scope=None))  # no scope: the grant is kept; a same-subject ID token replaces the old one
    clock[0] = current.tokens.expires_at + 1.0
    await session.access_token()
    after = record(path)
    assert after.tokens is not None and after.tokens.scopes == list(SCOPES)
    assert after.id_token == fake.id_tokens[-1] and after.id_token != current.id_token

    fake.script(fake.tokens(scope="openid profile email offline_access resource.invoke"))
    clock[0] = after.tokens.expires_at + 1.0
    assert await refused(session) == "scope_missing" and session.problem == "scope_missing"


async def test_one_refresh_in_one_process(tmp_path: Path) -> None:
    """T7 (AC4): five concurrent callers on one expired session make exactly one token request."""
    fake = FakeAuth()
    path = tmp_path / "volume" / "chatgpt-credentials.json"
    credential_file(path, fake, now=time.time() - EXPIRED_S)
    session = session_over(path, fake)
    fake.script(fake.held(0.05, fake.tokens()))
    got: list[str] = []

    async def take() -> None:
        got.append(await session.access_token())

    async with anyio.create_task_group() as tg:
        for _ in range(5):
            tg.start_soon(take)
    assert len(fake.token_posts()) == 1 and got == [fake.issued[-1][0]] * 5


async def test_one_refresh_across_processes(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T8 (AC4): two sessions over one file (separate locks and descriptors) make one request; the waiter adopts the
    file's rotation. The lock wait is bounded, and a still-valid token is served when it runs out."""
    caplog.set_level(logging.INFO, logger="sre_agent")
    fake = FakeAuth()
    path = tmp_path / "volume" / "chatgpt-credentials.json"
    credential_file(path, fake, now=time.time() - EXPIRED_S)
    first, second = session_over(path, fake), session_over(path, fake)
    fake.script(fake.held(0.05, fake.tokens()))
    got: dict[str, str] = {}

    async def take(name: str, session: PlanSession) -> None:
        got[name] = await session.access_token()

    async with anyio.create_task_group() as tg:
        tg.start_soon(take, "first", first)
        tg.start_soon(take, "second", second)
    posts = fake.token_posts()
    assert len(posts) == 1 and got["first"] == got["second"] == fake.issued[-1][0]
    assert "chatgpt plan: adopted the credential file's newer tokens" in [r.getMessage() for r in caplog.records]
    tokens = record(path).tokens
    assert tokens is not None and tokens.refresh_token == fake.issued[-1][1]

    expired_path = tmp_path / "expired" / "chatgpt-credentials.json"
    expired = PlanSession(
        expired_path,
        credential_file(expired_path, fake, now=time.time() - EXPIRED_S),
        http=fake.client(),
        lock_wait_s=0.2,
    )
    margin_path = tmp_path / "margin" / "chatgpt-credentials.json"
    margin_cred = credential_file(margin_path, fake, now=time.time() - 3500)  # 100 s left: inside the margin
    margin = PlanSession(margin_path, margin_cred, http=fake.client(), lock_wait_s=0.2)
    async with exclusive(lock_path(expired_path), wait_s=1):
        started = time.monotonic()
        assert await refused(expired) == "timeout" and time.monotonic() - started >= 0.2
    async with exclusive(lock_path(margin_path), wait_s=1):
        assert margin_cred.tokens is not None and await margin.access_token() == margin_cred.tokens.access_token
    assert len(fake.token_posts()) == 1


async def test_refresh_failures(tmp_path: Path, blocked_requests: list[str]) -> None:
    """T9 (AC4, AC8): terminal codes and an identity mismatch clear the tokens and keep the registration;
    invalid_client and transient failures keep the file; the unpatched auth client is refused by the network guard."""
    fake = FakeAuth()
    n = 0

    def expired_file() -> tuple[Path, PlanCredential]:
        nonlocal n
        n += 1
        path = tmp_path / f"v{n}" / "chatgpt-credentials.json"
        return path, credential_file(path, fake, now=time.time() - EXPIRED_S)

    for code in sorted(TERMINAL_REFRESH_ERRORS):
        path, before = expired_file()
        session = session_over(path, fake)
        fake.script(fake.error(400, code))
        assert await refused(session) == "sign_in_required", code
        after = record(path)
        assert after == before.model_copy(update={"tokens": None, "saved_at": after.saved_at}), code
        posts = len(fake.token_posts())
        assert await refused(session) == "sign_in_required" and len(fake.token_posts()) == posts

    path, _ = expired_file()
    raw = path.read_bytes()
    fake.script(fake.error(401, "invalid_client"))
    assert await refused(session_over(path, fake)) == "client_invalid" and path.read_bytes() == raw

    path, before = expired_file()
    fake.script(fake.tokens(sub="user-other"))
    assert await refused(session_over(path, fake)) == "sign_in_required" and record(path).tokens is None

    path, _ = expired_file()
    raw = path.read_bytes()
    session = session_over(path, fake)
    fake.script(fake.error(503, "temporarily_unavailable"))
    assert await refused(session) == "server_error" and path.read_bytes() == raw and session.problem is None
    margin_path = tmp_path / "margin" / "chatgpt-credentials.json"
    margin_cred = credential_file(margin_path, fake, now=time.time() - 3500)
    fake.script(fake.error(503, "temporarily_unavailable"))
    assert margin_cred.tokens is not None
    assert await session_over(margin_path, fake).access_token() == margin_cred.tokens.access_token

    path, _ = expired_file()
    fake.script(fake.error(429, "slow_down"))
    assert await refused(session_over(path, fake)) == "rate_limited"

    path, _ = expired_file()
    raw = path.read_bytes()
    guarded = load_plan(path)  # no injected client: the production factory, which the guard refuses
    assert isinstance(guarded, PlanSession)
    try:
        assert await refused(guarded) == "unreachable"
    finally:
        await guarded.aclose()
    assert blocked_requests == ["POST auth.openai.com/api/accounts/oauth/token"] and path.read_bytes() == raw
