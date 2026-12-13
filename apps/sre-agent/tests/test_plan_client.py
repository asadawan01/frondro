"""The ChatGPT plan behind LLMClient: its start check, error map, pause, 401 refresh, status, log hygiene and the
no-fallback wiring (spec L2-M3-S04 T10-T16; AC1, AC5-AC8). Every plan client talks to FakeOpenAI(plan=True) with a
session over a runtime credential file served by FakeAuth (D22)."""

import itertools
import logging
import secrets
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import anyio
import pytest
from authfake import FakeAuth, Visit, credential_file
from llmfake import FakeOpenAI, Sleeps, detail_status, failed, make_key, models, plan_models, status, text
from mcpfake import Clock, Events
from pydantic import BaseModel

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent import cli
from sre_agent.config.models import AgentConfig
from sre_agent.gateway import BudgetMeter, Emit
from sre_agent.gateway.values import discard
from sre_agent.llm import (
    ApiKey,
    InputMessage,
    Instructions,
    LLMClient,
    ModelError,
    ModelRequest,
    PlanSession,
    build_llm,
    configured_provider,
    load_plan,
    paused,
)
from sre_agent.llm.plan.credential import (
    CredentialError,
    PlanCredential,
    host_id_path,
    import_credential,
    read_credential,
)
from sre_agent.llm.plan.endpoints import LIMIT_CODE
from sre_agent.llm.plan.login import LoginError, run_login
from sre_agent.llm.provider import ProviderName, Readiness, ReadinessReason
from sre_agent.llm.status import provider_status

ASK = ModelRequest(Instructions("Answer."), (InputMessage("user", "Why?"),))
USAGE = "subscription_sharing_usage_unavailable"
READY, PAUSED, SIGN_IN = pb.PROVIDER_STATE_READY, pb.PROVIDER_STATE_PAUSED, pb.PROVIDER_STATE_SIGN_IN_REQUIRED
FORBIDDEN, UNAVAILABLE = pb.PROVIDER_STATE_FORBIDDEN, pb.PROVIDER_STATE_UNAVAILABLE


class Ack(BaseModel):
    word: str


@dataclass
class Plan:
    client: LLMClient
    fake: FakeOpenAI
    auth: FakeAuth
    path: Path

    def bearer(self) -> str:
        return f"Bearer {self.auth.issued[-1][0]}"


def meter(agent: AgentConfig) -> BudgetMeter:
    m = BudgetMeter(agent.budgets, clock=Clock())
    m.begin_turn()
    return m


def plan_session(tmp_path: Path, auth: FakeAuth, *, age_s: float = 0.0) -> tuple[PlanSession, Path]:
    path = tmp_path / f"volume-{secrets.token_hex(3)}" / "chatgpt-credentials.json"
    credential_file(path, auth, now=time.time() - age_s)
    session = load_plan(path, http=auth.client())
    assert isinstance(session, PlanSession), session
    return session, path


async def ready_plan(agent: AgentConfig, tmp_path: Path, **kw: Any) -> Plan:
    auth = FakeAuth()
    fake = FakeOpenAI(agent.providers.chatgpt_plan.models.values(), plan=True)
    session, path = plan_session(tmp_path, auth)
    client = fake.client(agent, provider="chatgpt_plan", credentials=session, clock=Clock(), **kw)
    assert (await client.check()).ready
    return Plan(client, fake, auth, path)


async def refused(client: LLMClient, agent: AgentConfig, emit: Emit = discard) -> ModelError:
    with pytest.raises(ModelError) as err:
        await client.text("writer", ASK, budget=meter(agent), emit=emit)
    return err.value


def with_min_chars(agent: AgentConfig) -> AgentConfig:
    deltas = agent.llm.answer_deltas.model_copy(update={"min_chars": 1})
    return agent.model_copy(update={"llm": agent.llm.model_copy(update={"answer_deltas": deltas})})


@pytest.mark.anyio
async def test_plan_start_check(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T10 (AC5): the plan lists `models[]` with visibility "list" through the session's bearer; a token due for
    refresh is refreshed first; S03's data[] shape is a transient server_error; a 401 refreshes once."""
    agent = committed_agent
    ids = sorted(set(agent.providers.chatgpt_plan.models.values()))

    def over(fake: FakeOpenAI, session: PlanSession, sleeps: Sleeps | None = None) -> LLMClient:
        return fake.client(
            agent, provider="chatgpt_plan", credentials=session, sleep=sleeps if sleeps is not None else Sleeps()
        )

    auth = FakeAuth()
    fake = FakeOpenAI(plan=True)
    fake.list_models(plan_models(["gpt-6.2-astra", "other-1"], hidden=["gpt-6.2-sol"]))
    client = over(fake, plan_session(tmp_path, auth)[0])
    await client.run()
    assert (client.readiness.reason, client.readiness.missing) == ("models_missing", ("analyst", "writer"))

    fake = FakeOpenAI([*ids, "other-1"], plan=True)
    client = over(fake, plan_session(tmp_path, auth)[0])
    await client.run()
    (get,) = fake.gets()
    assert client.readiness.ready and client.readiness.listed == 3
    assert get.headers["authorization"] == f"Bearer {auth.issued[-1][0]}"

    due = FakeAuth()
    fake = FakeOpenAI(ids, plan=True)
    client = over(fake, plan_session(tmp_path, due, age_s=4000)[0])
    await client.run()
    (get,) = fake.gets()
    assert client.readiness.ready and len(due.token_posts()) == 1 and len(due.issued) == 2
    assert get.headers["authorization"] == f"Bearer {due.issued[-1][0]}"  # refreshed before the GET

    fake = FakeOpenAI(ids, plan=True)
    fake.list_models(models(ids))
    reasons: list[str | None] = []
    sleeps = Sleeps(on_sleep=lambda: reasons.append(client.readiness.reason))
    client = over(fake, plan_session(tmp_path, auth)[0], sleeps)
    await client.run()
    assert reasons == ["server_error"] and sleeps == [60.0] and client.readiness.ready

    rejected = FakeAuth()
    fake = FakeOpenAI(ids, plan=True)
    fake.list_models(status(401))
    client = over(fake, plan_session(tmp_path, rejected)[0])
    old = f"Bearer {rejected.issued[-1][0]}"
    await client.run()
    first, second = fake.gets()
    assert client.readiness.ready and len(rejected.token_posts()) == 1
    assert (first.headers["authorization"], second.headers["authorization"]) == (
        old,
        f"Bearer {rejected.issued[-1][0]}",
    )

    gone = FakeAuth()
    session, _ = plan_session(tmp_path, gone, age_s=4000)
    gone.script(gone.error(400, "invalid_grant"))
    fake = FakeOpenAI(ids, plan=True)
    client = over(fake, session)
    await client.run()
    assert client.readiness.reason == "sign_in_required" and fake.gets() == []


@pytest.mark.anyio
async def test_plan_failures_are_reported(
    committed_agent: AgentConfig, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """T11 (AC6, AC7): the limit pauses and holds; 403 holds FORBIDDEN with its code; 503 is retried and reported
    UNAVAILABLE until a success; a 400 keeps its param and is sent once; another 429 is retried."""
    agent = committed_agent
    caplog.set_level(logging.WARNING, logger="sre_agent")
    sleeps = Sleeps()
    p = await ready_plan(agent, tmp_path, sleep=sleeps)
    p.fake.script(status(429, error_code=LIMIT_CODE))
    err = await refused(p.client, agent)
    assert (err.reason, err.pauses, len(p.fake.posts()), sleeps) == ("plan_limit", True, 1, [])
    assert p.client.readiness.reason == "plan_limit" and p.client.status().state == PAUSED
    assert (await refused(p.client, agent)).reason == "plan_limit" and len(p.fake.posts()) == 1

    p = await ready_plan(agent, tmp_path, sleep=sleeps)
    p.fake.script(status(403, error_code="subscription_sharing_user_not_eligible"))
    err = await refused(p.client, agent)
    assert (err.reason, err.code, len(p.fake.posts())) == ("forbidden", "subscription_sharing_user_not_eligible", 1)
    shown = p.client.status()
    assert (p.client.readiness.reason, shown.state, shown.detail) == (
        "forbidden",
        FORBIDDEN,
        "forbidden: subscription_sharing_user_not_eligible",
    )
    assert (await refused(p.client, agent)).reason == "forbidden" and len(p.fake.posts()) == 1

    p = await ready_plan(agent, tmp_path, sleep=sleeps)
    p.fake.script(detail_status(403))
    err = await refused(p.client, agent)
    assert (err.reason, err.code, p.client.status().state, p.client.status().detail) == (
        "forbidden",
        "",
        FORBIDDEN,
        "forbidden",
    )

    sleeps = Sleeps()
    p = await ready_plan(agent, tmp_path, sleep=sleeps)
    p.fake.script(*[status(503, error_code=USAGE)] * 3)
    err = await refused(p.client, agent)
    assert (err.reason, len(p.fake.posts()), len(sleeps), p.client.readiness.ready) == ("server_error", 3, 2, True)
    assert (p.client.status().state, p.client.status().detail) == (UNAVAILABLE, f"server_error: {USAGE}")
    p.fake.script(text("ok"))
    assert (await p.client.text("writer", ASK, budget=meter(agent))).text == "ok"
    assert p.client.status().state == READY

    p = await ready_plan(agent, tmp_path, sleep=Sleeps())
    p.fake.script(status(400, error_code="subscription_sharing_unsupported_capability", param="tool_choice"))
    with pytest.raises(ModelError) as bad:
        await p.client.structured("writer", ASK, Ack, name="ack", description="Ack.", budget=meter(agent))
    assert (bad.value.reason, bad.value.code, bad.value.param, len(p.fake.posts())) == (
        "bad_request",
        "subscription_sharing_unsupported_capability",
        "tool_choice",
        1,
    )
    assert any(r.levelno == logging.WARNING and "param=tool_choice" in r.getMessage() for r in caplog.records)

    p = await ready_plan(agent, tmp_path, sleep=Sleeps())
    p.fake.script(*[status(429, error_code="rate_limit_exceeded")] * 3)
    assert ((await refused(p.client, agent)).reason, len(p.fake.posts())) == ("rate_limited", 3)


@pytest.mark.anyio
async def test_plan_stream_failures_pause(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T12 (AC6): a failed plan stream is retried before output and pauses once it cannot be; the limit mid-stream
    pauses and holds; the API key keeps S03's stream_failed."""
    agent = with_min_chars(committed_agent)
    sleeps = Sleeps()
    p = await ready_plan(agent, tmp_path, sleep=sleeps)
    p.fake.script(failed(code=USAGE), text("ok"))
    assert (await p.client.text("writer", ASK, budget=meter(agent))).text == "ok"
    assert (len(p.fake.posts()), len(sleeps)) == (2, 1)

    events = Events()
    p.fake.script(failed("Hel", "lo", code=USAGE))
    err = await refused(p.client, agent, events)
    assert (err.reason, err.after_output, err.pauses, len(p.fake.posts())) == ("plan_stream_failed", True, True, 3)
    assert "".join(m.text for m in events if isinstance(m, pb.AnswerDelta)) == "Hello" and p.client.readiness.ready

    p.fake.script(*[failed(code="server_error")] * 3)
    assert ((await refused(p.client, agent)).reason, len(p.fake.posts())) == ("plan_stream_failed", 6)

    p.fake.script(failed("Hel", "lo", code=LIMIT_CODE))
    err = await refused(p.client, agent)
    assert (err.reason, err.after_output, p.client.readiness.reason) == ("plan_limit", True, "plan_limit")

    api = FakeOpenAI(agent.providers.openai_api_key.models.values())
    key_client = api.client(agent, sleep=Sleeps(), clock=Clock())
    assert (await key_client.check()).ready
    api.script(failed("Hel", "lo", code=USAGE))
    err = await refused(key_client, agent)
    assert (err.reason, err.pauses) == ("stream_failed", False)


@pytest.mark.anyio
async def test_a_plan_401_refreshes_once(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T13 (AC5, AC7): one forced refresh and one retry; a second 401 holds unauthenticated; a terminal refresh is
    SIGN_IN_REQUIRED; the API key keeps S03's single request."""
    agent = committed_agent
    p = await ready_plan(agent, tmp_path, sleep=Sleeps())
    old = p.bearer()
    p.fake.script(status(401), text("ok"))
    assert (await p.client.text("writer", ASK, budget=meter(agent))).text == "ok"
    first, second = p.fake.posts()
    assert (first.headers["authorization"], second.headers["authorization"]) == (old, p.bearer()) and old != p.bearer()
    assert len(p.auth.token_posts()) == 1 and p.client.readiness.ready

    p = await ready_plan(agent, tmp_path, sleep=Sleeps())
    p.fake.script(status(401), status(401))
    err = await refused(p.client, agent)
    assert (err.reason, len(p.fake.posts()), len(p.auth.token_posts())) == ("unauthenticated", 2, 1)
    assert (p.client.readiness.reason, p.client.status().state, p.client.status().detail) == (
        "unauthenticated",
        UNAVAILABLE,
        "unauthenticated",
    )

    p = await ready_plan(agent, tmp_path, sleep=Sleeps())
    p.auth.script(p.auth.error(400, "invalid_grant"))
    p.fake.script(status(401))
    assert (await refused(p.client, agent)).reason == "sign_in_required"
    cleared = read_credential(p.path)
    assert isinstance(cleared, PlanCredential) and cleared.tokens is None and p.client.status().state == SIGN_IN
    assert (await refused(p.client, agent)).reason == "sign_in_required" and len(p.fake.posts()) == 1

    api = FakeOpenAI(agent.providers.openai_api_key.models.values())
    key_client = api.client(agent, sleep=Sleeps(), clock=Clock())
    assert (await key_client.check()).ready
    api.script(status(401))
    assert ((await refused(key_client, agent)).reason, len(api.posts())) == ("unauthenticated", 1)


def test_provider_status_mapping() -> None:
    """T14 (AC7): §6.10's table for both providers; the plan's sign-in expiry; never a reset time; paused()."""
    models = {"writer": "m-2", "reasoner": "m-1"}
    rows: list[tuple[ProviderName, ReadinessReason | None, ModelError | None, int, str]] = [
        ("chatgpt_plan", None, None, READY, ""),
        (
            "chatgpt_plan",
            None,
            ModelError("server_error", status=503, code=USAGE),
            UNAVAILABLE,
            f"server_error: {USAGE}",
        ),
        ("openai_api_key", None, ModelError("timeout"), UNAVAILABLE, "timeout"),
        ("chatgpt_plan", "plan_limit", None, PAUSED, "plan_limit"),
        ("chatgpt_plan", "forbidden", None, FORBIDDEN, "forbidden: subscription_sharing_user_not_eligible"),
        ("openai_api_key", "forbidden", None, FORBIDDEN, "forbidden"),
        ("chatgpt_plan", "models_missing", None, UNAVAILABLE, "models_missing: reasoner, writer"),
    ]
    rows += [("chatgpt_plan", r, None, SIGN_IN, r) for r in ("sign_in_required", "signed_out", "credential_malformed")]
    rows += [("chatgpt_plan", "scope_missing", None, SIGN_IN, "scope_missing")]
    rows += [
        (provider, r, None, UNAVAILABLE, r)
        for provider in ("chatgpt_plan", "openai_api_key")
        for r in ("rate_limited", "unreachable", "server_error", "timeout", "checking", "unauthenticated")
    ]
    rows += [("openai_api_key", r, None, UNAVAILABLE, r) for r in ("key_missing", "key_malformed")]
    rows += [("chatgpt_plan", "client_invalid", None, UNAVAILABLE, "client_invalid")]
    for provider, reason, last, state, detail in rows:
        code = "subscription_sharing_user_not_eligible" if (provider, reason) == ("chatgpt_plan", "forbidden") else ""
        missing = ("reasoner", "writer") if reason == "models_missing" else ()
        readiness = Readiness(provider, reason is None, reason, models, missing, 3, code)
        got = provider_status(readiness, last, 1_800_000_000)
        assert (got.state, got.detail, got.resume_after_unix_nano) == (state, detail, 0), (provider, reason, last)
        plan = provider == "chatgpt_plan"
        assert got.provider == (pb.PROVIDER_CHATGPT_PLAN if plan else pb.PROVIDER_OPENAI_API_KEY)
        assert got.sign_in_expires_unix_nano == (1_800_000_000 * 10**9 if plan else 0)
        assert [(m.role, m.model_id) for m in got.models] == [("reasoner", "m-1"), ("writer", "m-2")]
    assert paused(ModelError("server_error")) is None
    assert paused(ModelError("plan_limit", status=429, code=LIMIT_CODE)) == pb.Paused(
        reason=pb.PAUSE_REASON_PLAN, detail=f"plan_limit: {LIMIT_CODE}", resume_after_unix_nano=0
    )
    assert paused(ModelError("plan_stream_failed")) == pb.Paused(
        reason=pb.PAUSE_REASON_PLAN, detail="plan_stream_failed", resume_after_unix_nano=0
    )


def test_secrets_never_logged(
    committed_agent: AgentConfig,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """T15 (AC8): across a CLI login, a refused login, a refresh, the 401 path, the limit, a terminal refresh and an
    import refusal, no token, code, verifier, state, nonce, identity or host id reaches a log record, an error, a repr
    or CLI output, beyond the authorize URL line and the signed-in line on the operator's own terminal."""
    agent = committed_agent
    caplog.set_level(logging.DEBUG)
    auth = FakeAuth()
    path = tmp_path / "pc" / "chatgpt-credentials.json"
    monkeypatch.setattr("sre_agent.llm.plan.oauth.http_client", auth.client)
    monkeypatch.setattr("sre_agent.llm.plan.login.open_in_browser", auth.browser(Visit()))
    assert cli.main(["auth", "login", "--port", "0", "--credentials", str(path)]) == 0
    out, err = capsys.readouterr()
    attempts = [dict(auth.authorize)]
    raised: list[Exception] = []
    sessions: list[PlanSession] = []

    async def calls() -> None:
        auth.script(auth.tokens(sub="user-other"))
        with pytest.raises(LoginError) as mismatch:
            await run_login(
                path,
                new=False,
                port=0,
                timeout_s=10,
                open_browser=auth.browser(Visit(client_id=None)),
                out=lambda _: None,
                http=auth.client(),
            )
        raised.append(mismatch.value)
        attempts.append(dict(auth.authorize))
        session = load_plan(path, http=auth.client(), now=lambda: time.time() + 4000)  # due: check() refreshes
        assert isinstance(session, PlanSession)
        fake = FakeOpenAI(agent.providers.chatgpt_plan.models.values(), plan=True)
        client = fake.client(agent, provider="chatgpt_plan", credentials=session, sleep=Sleeps(), clock=Clock())
        assert (await client.check()).ready
        fake.script(status(401), text("ok"))
        await client.text("writer", ASK, budget=meter(agent))
        fake.script(status(429, error_code=LIMIT_CODE))
        raised.append(await refused(client, agent))
        terminal = load_plan(path, http=auth.client(), now=lambda: time.time() + 9000)
        assert isinstance(terminal, PlanSession)
        auth.script(auth.error(400, "invalid_grant"))
        with pytest.raises(ModelError) as gone:
            await terminal.access_token()
        raised.append(gone.value)
        sessions.extend([session, terminal])

    anyio.run(calls)
    with pytest.raises(CredentialError) as refused_import:
        import_credential(tmp_path / "vps" / "chatgpt-credentials.json", path.read_bytes(), now=0)
    raised.append(refused_import.value)
    assert [getattr(e, "reason", "") for e in raised] == [
        "identity_mismatch",
        "plan_limit",
        "sign_in_required",
        "no_tokens",
    ]

    verifiers = [f["code_verifier"] for f in auth.token_posts() if f.get("grant_type") == "authorization_code"]
    secret = [*itertools.chain.from_iterable(auth.issued), *auth.id_tokens, *auth.codes, *verifiers]
    per_attempt = [a[k] for a in attempts for k in ("state", "nonce")]
    host_id = host_id_path(path).read_text(encoding="ascii")
    canaries = [*secret, *per_attempt, auth.subject, auth.email, host_id]
    assert len(verifiers) == 2 and len(auth.codes) == 2
    shown = [r.getMessage() for r in caplog.records]
    shown += [s for e in raised for s in (str(e), repr(e))]
    shown += [repr(read_credential(path)), *(repr(s) for s in sessions)]
    for line in shown:
        assert not [c for c in canaries if c in line], line
    for line in (out + err).splitlines():
        assert not [c for c in [*secret, auth.subject] if c in line], line
        if not line.startswith("sre-agent auth login: open this URL"):
            assert not [c for c in [*per_attempt, host_id] if c in line], line
        if "signed in as" not in line:
            assert auth.email not in line, line


@pytest.mark.anyio
async def test_the_default_and_no_fallback(
    committed_agent: AgentConfig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T16 (AC1, AC5): the API key is the default; each provider reads only its own credentials; mismatched
    credentials are refused; a plan client sends only the plan's bearer, never the API key."""
    agent = committed_agent
    assert configured_provider() == "openai_api_key"
    auth = FakeAuth()
    path = tmp_path / "volume" / "chatgpt-credentials.json"
    credential_file(path, auth)
    key = make_key("p")
    monkeypatch.setenv("OPENAI_API_KEY", key)
    monkeypatch.setenv("SRE_AGENT_CHATGPT_CREDENTIALS_FILE", str(path))

    def other_provider(*args: object, **kwargs: object) -> None:
        raise AssertionError("the other provider's credentials were read")

    with monkeypatch.context() as patched:
        patched.setattr("sre_agent.llm.plan.session.load_plan", other_provider)
        assert cli._credentials("openai_api_key") == ApiKey(key, "environment")
    monkeypatch.setattr("sre_agent.llm.key.resolve_key", other_provider)
    assert isinstance(cli._credentials("chatgpt_plan"), PlanSession)
    monkeypatch.delenv("SRE_AGENT_CHATGPT_CREDENTIALS_FILE")
    assert cli._credentials("chatgpt_plan") == "signed_out"

    session = load_plan(path, http=auth.client())
    assert isinstance(session, PlanSession)
    mismatched: list[tuple[ProviderName, Any]] = [
        ("chatgpt_plan", ApiKey(key, "environment")),
        ("chatgpt_plan", "key_missing"),
        ("openai_api_key", session),
    ]
    for provider, credentials in mismatched:
        with pytest.raises(ValueError, match="do not match"):
            build_llm(agent, provider, credentials)

    fake = FakeOpenAI(agent.providers.chatgpt_plan.models.values(), plan=True)
    client = fake.client(agent, provider="chatgpt_plan", credentials=session, sleep=Sleeps(), clock=Clock())
    assert (await client.check()).ready
    fake.script(text("ok"))
    await client.text("writer", ASK, budget=meter(agent))
    assert {r.headers["authorization"] for r in fake.requests} == {f"Bearer {auth.issued[-1][0]}"}
    assert not [r for r in fake.requests if key in str(r.headers)]
