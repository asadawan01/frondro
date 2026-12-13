"""Readiness and the token (spec L2-M3-S02 T19-T23; AC7; D2, D3, D21).

Readiness is ready only when tools/list covers every key of agent.yaml `mcp.tools`; the closed reasons are proven
against the fake, and `mcp set-token` writes the 0600 file without ever echoing its input.
"""

import io
import os
import stat
import sys
from pathlib import Path

import pytest
from mcpfake import ALL_TOOLS, CID1, PROTOCOL, FakeMcp, make_token, ready, serving

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.cli import main
from sre_agent.config.models import AgentConfig
from sre_agent.gateway import ConversationScope, GatewayNotReady


def scope_of(agent: AgentConfig) -> ConversationScope:
    scope = ConversationScope("conv-1", agent.budgets, agent.mcp.cache)
    scope.begin_turn("t1")
    return scope


@pytest.mark.anyio
async def test_missing_token_then_ready(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T19: no token → token_missing and no request; the token → ready, with the bearer, the 2026-07-28 headers and
    exactly one tools/list for three calls (G2)."""
    fake = FakeMcp(make_token())
    token_file = tmp_path / "state" / "mcp-token"
    async with serving(committed_agent.mcp, fake, token_file) as gateway:
        assert (await gateway.wait_ready(5)).reason == "token_missing"
        with pytest.raises(GatewayNotReady) as refused:
            await gateway.call(scope_of(committed_agent), "list_hosts", {}, node_id="n")
        assert refused.value.reason == "token_missing" and sum(fake.requests.values()) == 0

        token_file.parent.mkdir()
        token_file.write_text(fake.token + "\n", encoding="ascii")
        readiness = await gateway.wait_ready(5)
        assert (readiness.ready, readiness.reason, readiness.listed) == (True, "ready", 11)
        scope = scope_of(committed_agent)
        for tool, args in (("list_hosts", {}), ("get_container", {"container": CID1}), ("get_host", {"host": "h"})):
            assert (await gateway.call(scope, tool, args, node_id="n")).outcome == pb.TOOL_OUTCOME_OK

    assert (fake.requests["tools/list"], fake.calls(), fake.header_errors) == (1, 3, 0)
    for headers, body in fake.seen:
        assert headers["authorization"] == f"Bearer {fake.token}"
        assert headers["mcp-protocol-version"] == PROTOCOL and headers["mcp-method"] == body["method"]
        if body["method"] == "tools/call":
            assert headers["mcp-name"] == body["params"]["name"]


@pytest.mark.anyio
async def test_a_401_flips_readiness(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T20 (D21): a call meeting 401 ends ERROR unauthenticated, and readiness becomes unauthenticated."""
    fake = FakeMcp(make_token())
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        fake.token = make_token("R")  # the token was deleted or expired
        reply = await gateway.call(scope_of(committed_agent), "list_hosts", {}, node_id="n")
        assert (reply.outcome, reply.error) == (pb.TOOL_OUTCOME_ERROR, "unauthenticated")
        assert (gateway.readiness.ready, gateway.readiness.reason) == (False, "unauthenticated")


@pytest.mark.anyio
async def test_mcp_off_is_not_ready(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T21: the backend's plain 404 (MCP_ENABLED=false) → mcp_disabled."""
    fake = FakeMcp(make_token(), enabled=False)
    token_file = tmp_path / "mcp-token"
    token_file.write_text(fake.token, encoding="ascii")
    async with serving(committed_agent.mcp, fake, token_file) as gateway:
        assert (await gateway.wait_ready(5)).reason == "mcp_disabled"


@pytest.mark.anyio
async def test_a_missing_tool_is_not_ready(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T22 (D4): a server without search_logs → tools_missing, naming it; calls are refused without a request."""
    fake = FakeMcp(make_token(), tools=[t for t in ALL_TOOLS if t != "search_logs"])
    token_file = tmp_path / "mcp-token"
    token_file.write_text(fake.token, encoding="ascii")
    async with serving(committed_agent.mcp, fake, token_file) as gateway:
        readiness = await gateway.wait_ready(5)
        assert (readiness.reason, readiness.listed, readiness.missing) == ("tools_missing", 10, ("search_logs",))
        with pytest.raises(GatewayNotReady):
            await gateway.call(scope_of(committed_agent), "list_hosts", {}, node_id="n")
    assert fake.calls() == 0


def test_set_token_writes_0600_and_never_echoes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T23 (D2, §6.10): a valid token is written byte-exact at 0600; a malformed one exits 1, file untouched."""
    path = tmp_path / "sre-agent" / "mcp-token"
    monkeypatch.setenv("SRE_AGENT_MCP_TOKEN_FILE", str(path))
    token = make_token("k")

    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(f"{token}\n".encode())))
    assert main(["mcp", "set-token"]) == 0
    assert path.read_bytes() == token.encode()
    if os.name == "posix":
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    capsys.readouterr()

    bad = "obs_mcp_not-a-token-but-a-guess"
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(bad.encode())))
    assert main(["mcp", "set-token"]) == 1
    out, err = capsys.readouterr()
    assert path.read_bytes() == token.encode()
    assert bad not in out + err and "not an MCP token" in err
