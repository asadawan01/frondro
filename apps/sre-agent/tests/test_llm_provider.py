"""The provider, the key and the start-up check (spec L2-M3-S03 T9-T12, T14; AC5, AC6).

T14 is the one negative control of the autouse network guard (D13), which this task builds. Keys are built at
runtime (G11).
"""

import io
import os
from pathlib import Path
from typing import Any

import pytest
from llmfake import FakeOpenAI, Sleeps, make_key, status
from mcpfake import Clock, Events
from pydantic import BaseModel

from sre_agent import cli, heartbeat
from sre_agent.config.models import AgentConfig
from sre_agent.gateway import BudgetMeter
from sre_agent.llm import (
    ApiKey,
    InputMessage,
    Instructions,
    ModelError,
    ModelRequest,
    ProviderConfigError,
    build_llm,
    configured_provider,
    resolve_key,
)

COMMITTED_CONFIG = Path(__file__).resolve().parents[1] / "config"
ASK = ModelRequest(Instructions("Answer."), (InputMessage("user", "Why?"),))


class Ack(BaseModel):
    word: str


@pytest.mark.parametrize("case", ["transient_then_ready", "models_missing", "local_reasons"])
@pytest.mark.anyio
async def test_start_check(case: str, committed_agent: AgentConfig) -> None:
    """T9-T11 (AC5, D7): role ids checked against GET /v1/models; transient reasons re-checked; local reasons and
    missing models refuse every call without a request."""
    models = committed_agent.providers.openai_api_key.models
    budget = BudgetMeter(committed_agent.budgets, clock=Clock())
    budget.begin_turn()
    if case == "transient_then_ready":
        fake = FakeOpenAI([*models.values(), "other-1"])
        fake.list_models(status(503))
        reasons: list[str | None] = []
        sleeps = Sleeps(on_sleep=lambda: reasons.append(client.readiness.reason))
        client = fake.client(committed_agent, sleep=sleeps)
        reasons.append(client.readiness.reason)
        await client.run()
        assert [*reasons, client.readiness.reason] == ["checking", "server_error", None] and client.readiness.ready
        assert sleeps == [60.0] and client.readiness.listed == 5 and fake.posts() == []
        gets = fake.gets()
        assert len(gets) == 2 and all(g.headers["authorization"] == f"Bearer {make_key()}" for g in gets)
        return
    if case == "models_missing":
        fake = FakeOpenAI(m for m in models.values() if m != "gpt-6.2-sol")
        sleeps = Sleeps()
        client = fake.client(committed_agent, sleep=sleeps)
        await client.run()
        readiness = client.readiness
        assert (readiness.reason, readiness.missing, len(fake.gets()), sleeps) == (
            "models_missing",
            ("analyst", "writer"),
            1,
            [],
        )
        with pytest.raises(ModelError) as refused:
            await client.text("writer", ASK, budget=budget)
        assert (refused.value.reason, fake.posts()) == ("models_missing", [])
        return
    builds: list[tuple[dict[str, Any], str]] = [
        ({"credentials": "key_missing"}, "key_missing"),
        ({"credentials": "key_malformed"}, "key_malformed"),
        ({"provider": "chatgpt_plan", "credentials": "signed_out"}, "signed_out"),
    ]
    for kw, reason in builds:
        fake = FakeOpenAI(models.values())
        client = fake.client(committed_agent, sleep=Sleeps(), **kw)
        await client.run()
        events = Events()
        with pytest.raises(ModelError) as refused:
            await client.structured("writer", ASK, Ack, name="ack", description="Ack.", budget=budget, emit=events)
        assert (client.readiness.reason, refused.value.reason, fake.requests, list(events)) == (reason, reason, [], [])


def test_configuration_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T12 (AC5, D7-D9): the provider default and refusal; the key file written by set-key wins over the environment;
    serve stops on an unknown provider before its first heartbeat."""
    assert configured_provider() == "openai_api_key"
    for value, want in (("", "openai_api_key"), ("chatgpt_plan", "chatgpt_plan")):
        monkeypatch.setenv("SRE_LLM_PROVIDER", value)
        assert configured_provider() == want
    monkeypatch.setenv("SRE_LLM_PROVIDER", "bogus")
    with pytest.raises(ProviderConfigError, match="SRE_LLM_PROVIDER"):
        configured_provider()

    assert resolve_key() == "key_missing"
    env_key, file_key = make_key("e"), make_key("f")
    monkeypatch.setenv("OPENAI_API_KEY", "a b")
    assert resolve_key() == "key_malformed"
    monkeypatch.setenv("OPENAI_API_KEY", env_key)
    assert resolve_key() == ApiKey(env_key, "environment")

    key_file = tmp_path / "volume" / "openai-api-key"
    monkeypatch.setenv("OPENAI_API_KEY_FILE", str(key_file))
    monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(f"{file_key}\n".encode())))
    assert cli.main(["llm", "set-key"]) == 0
    assert key_file.read_bytes() == file_key.encode()
    if os.name == "posix":
        assert key_file.stat().st_mode & 0o777 == 0o600
    got = resolve_key()
    assert isinstance(got, ApiKey) and (got.value, got.source) == (file_key, "file")
    capsys.readouterr()
    monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(b"short\n")))
    assert cli.main(["llm", "set-key"]) == 1
    out, err = capsys.readouterr()
    assert key_file.read_bytes() == file_key.encode() and "short" not in out + err

    state = tmp_path / "state"
    state.mkdir()
    code = cli.main(["serve", "--config-dir", str(COMMITTED_CONFIG), "--state-dir", str(state)])
    assert code == 1 and "SRE_LLM_PROVIDER" in capsys.readouterr().err
    assert not (state / heartbeat.HEARTBEAT_NAME).exists()


@pytest.mark.anyio
async def test_the_network_guard_fires(committed_agent: AgentConfig, blocked_requests: list[str]) -> None:
    """T14 (AC6, D13, D15): a real client, with no injected transport, reaches nothing outside the loopback; the
    refusal also shows the production base URL is fixed in code."""
    client = build_llm(committed_agent, "openai_api_key", ApiKey(make_key(), "environment"))
    try:
        readiness = await client.check()
    finally:
        await client.aclose()
    assert readiness.reason == "unreachable"
    assert blocked_requests == ["GET api.openai.com/v1/models"]
