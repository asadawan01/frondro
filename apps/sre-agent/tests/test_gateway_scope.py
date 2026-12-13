"""The conversation scope: cache, budgets, redaction and log hygiene (spec L2-M3-S02 T13-T18; AC1 leg 3, AC4-AC6, AC9).

Secret-shaped values are built at runtime, never committed (G7).
"""

import json
import logging
import re
from pathlib import Path
from typing import Any

import anyio
import pytest
from google.protobuf.json_format import MessageToJson
from mcpfake import CID1, Clock, Events, FakeMcp, Reply, error_text, fixture, make_token, ready
from pydantic import ValidationError

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import AgentConfig, Budgets
from sre_agent.gateway import BudgetExhausted, ConversationScope, ToolReply

pytestmark = pytest.mark.anyio
OK = pb.TOOL_OUTCOME_OK
AT = {"host": "host_01", "container": CID1}
HISTORY_UNTIL = {**AT, "since": "2026-11-19T10:00:00Z", "until": "2026-11-26T10:00:00Z"}


def budgets(agent: AgentConfig, turn: int, conversation: int) -> Budgets:
    b = agent.budgets
    return b.model_copy(
        update={
            "turn": b.turn.model_copy(update={"tool_calls": turn}),
            "conversation": b.conversation.model_copy(update={"tool_calls": conversation}),
        }
    )


def open_scope(agent: AgentConfig, clock: Clock, name: str = "conv-1", **kw: Any) -> ConversationScope:
    scope = ConversationScope(name, kw.pop("budgets", agent.budgets), kw.pop("cache", agent.mcp.cache), clock=clock)
    scope.begin_turn("t1")
    return scope


async def test_a_repeated_call_is_served_from_the_cache(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T13 (AC1 leg 3, AC4): key order ignored; identical in-flight calls make one request; a hit is free."""
    fake = FakeMcp(make_token(), hold_s=0.02)
    fake.script("get_container_stats_history", Reply(fixture("get_container_stats_history.complete")))
    fake.script("get_log_context", Reply(fixture("get_log_context")))
    clock = Clock()
    async with ready(committed_agent.mcp, fake, tmp_path, clock=clock) as gateway:
        scope = open_scope(committed_agent, clock)
        first = await gateway.call(scope, "get_container_stats_history", HISTORY_UNTIL, node_id="n")
        repeat_events = Events()
        reversed_args = dict(reversed(HISTORY_UNTIL.items()))
        repeat = await gateway.call(
            scope, "get_container_stats_history", reversed_args, node_id="n", emit=repeat_events
        )
        assert fake.calls() == 1

        pair: list[tuple[ToolReply, Events]] = []

        async def context() -> None:
            events = Events()
            pair.append(
                (
                    await gateway.call(
                        scope, "get_log_context", {**AT, "cursor": "eyJjIjoxfQ"}, node_id="n", emit=events
                    ),
                    events,
                )
            )

        async with anyio.create_task_group() as tg:
            tg.start_soon(context)
            tg.start_soon(context)
    assert fake.calls() == 2

    assert (repeat.cached, [e.evidence_id for e in repeat.evidence]) == (True, [e.evidence_id for e in first.evidence])
    (follower, follower_events), (leader, _) = sorted(pair, key=lambda p: not p[0].cached)
    assert (leader.cached, follower.cached) == (False, True) and follower.evidence == leader.evidence
    for events in (repeat_events, follower_events):
        assert events.kinds() == ["ToolCall", "ToolResult"]
        result = events[1]
        assert isinstance(result, pb.ToolResult) and (result.cached, result.duration_ms, result.outcome) == (
            True,
            0,
            OK,
        )
    assert scope.budget.tick().turn.tool_calls.used == 2
    assert list(scope.ledger) == ["e1", "e2"]


async def test_cache_is_per_conversation_expires_live_entries_and_evicts(
    committed_agent: AgentConfig, tmp_path: Path
) -> None:
    """T14 (AC4, D9): another conversation re-reads; a live entry expires and an absolute one does not; LRU eviction."""
    fake = FakeMcp(make_token())
    clock = Clock()
    ttl_s = committed_agent.mcp.cache.live_ttl_ms / 1000
    async with ready(committed_agent.mcp, fake, tmp_path, clock=clock) as gateway:
        one, two = open_scope(committed_agent, clock, "conv-1"), open_scope(committed_agent, clock, "conv-2")
        await gateway.call(one, "get_container_stats", AT, node_id="n")
        await gateway.call(one, "get_container_stats_history", HISTORY_UNTIL, node_id="n")
        assert (await gateway.call(two, "get_container_stats", AT, node_id="n")).cached is False
        assert fake.calls() == 3

        one.end_turn()
        clock.now += ttl_s
        one.begin_turn("t2")
        assert (await gateway.call(one, "get_container_stats", AT, node_id="n")).cached is False
        assert (await gateway.call(one, "get_container_stats_history", HISTORY_UNTIL, node_id="n")).cached is True
        assert fake.calls() == 4

        small = open_scope(
            committed_agent, clock, "conv-3", cache=committed_agent.mcp.cache.model_copy(update={"max_entries": 2})
        )
        for name in ("a", "b", "c"):
            await gateway.call(small, "get_container", {"container": name}, node_id="n")
        assert (await gateway.call(small, "get_container", {"container": "a"}, node_id="n")).cached is False
    assert fake.calls() == 8


async def test_tool_call_budget_is_refused_before_any_request(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T15 (AC5, D11): turn 2 / conversation 3; a hit is free; a refusal names metric and scope, with no request or
    event."""
    fake = FakeMcp(make_token())
    clock = Clock()
    async with ready(committed_agent.mcp, fake, tmp_path, clock=clock) as gateway:
        scope = open_scope(committed_agent, clock, budgets=budgets(committed_agent, 2, 3))
        events = Events()
        for name in ("a", "b", "a"):
            await gateway.call(scope, "get_container", {"container": name}, node_id="n", emit=events)
        before = (fake.calls(), len(events))
        with pytest.raises(BudgetExhausted) as turn:
            await gateway.call(scope, "get_container", {"container": "c"}, node_id="n", emit=events)
        assert (turn.value.metric, turn.value.scope) == ("tool_calls", "turn")
        assert (fake.calls(), len(events)) == before

        scope.end_turn()
        scope.begin_turn("t2")
        await gateway.call(scope, "get_container", {"container": "d"}, node_id="n", emit=events)
        with pytest.raises(BudgetExhausted) as conversation:
            await gateway.call(scope, "get_container", {"container": "e"}, node_id="n", emit=events)
        assert (conversation.value.metric, conversation.value.scope) == ("tool_calls", "conversation")

    ticks = [m for m in events if isinstance(m, pb.BudgetTick)]
    assert [(t.turn.tool_calls.used, t.conversation.tool_calls.used) for t in ticks] == [(1, 1), (2, 2), (1, 3)]
    assert all((t.turn.tool_calls.limit, t.conversation.tool_calls.limit) == (2, 3) for t in ticks)
    assert all(t.turn.wall_time_ms.limit == 300_000 and t.conversation.tokens.limit == 2_000_000 for t in ticks)
    assert fake.calls() == 3


async def test_wall_time_and_the_model_seam(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T16 (AC5, D11): the turn's wall time refuses a call; model calls and tokens go through the same meter."""
    fake = FakeMcp(make_token())
    clock = Clock()
    async with ready(committed_agent.mcp, fake, tmp_path, clock=clock) as gateway:
        scope = open_scope(committed_agent, clock)
        clock.now += committed_agent.budgets.turn.wall_time_ms / 1000 + 1
        with pytest.raises(BudgetExhausted) as late:
            await gateway.call(scope, "list_hosts", {}, node_id="n")
    assert (late.value.metric, late.value.scope, fake.calls()) == ("wall_time_ms", "turn", 0)

    model = open_scope(committed_agent, clock, "conv-2")
    ticks = Events()
    model.budget.record_model(150_000, ticks)
    model.budget.record_model(60_000, ticks)
    last = ticks[-1]
    assert isinstance(last, pb.BudgetTick) and len(ticks) == 2
    assert (last.turn.model_calls.used, last.turn.tokens.used, last.conversation.tokens.used) == (2, 210_000, 210_000)
    with pytest.raises(BudgetExhausted) as spent:
        model.budget.ensure_model_call()
    assert (spent.value.metric, spent.value.scope) == ("tokens", "turn")

    limits = committed_agent.budgets.model_dump()
    limits["turn"]["tokens"] = limits["conversation"]["tokens"] + 1
    with pytest.raises(ValidationError, match=r"turn.tokens must not exceed conversation.tokens"):
        Budgets.model_validate(limits)  # the YAML refuses a turn limit above its conversation's


async def test_no_secret_shape_survives(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T17 (AC6, D13): the committed patterns strip all six shapes from events, data, excerpts and arguments_json."""
    jwt = "eyJ" + "a" * 10 + ".eyJ" + "b" * 10 + "." + "c" * 10
    mcp_token = make_token("Z")
    secrets = ["abcdefgh12345678", "hunter2x", "sid=zz9", "S3CRET1", jwt, mcp_token, "S3CRET2"]
    reply = fixture("get_container_logs.archived")
    lines = reply.pop("lines")
    texts = [
        "Authorization: Bearer abcdefgh12345678",
        "login password=hunter2x accepted",
        "Cookie: sid=zz9",
        "GET https://cb.example/x?code=S3CRET1",
        f"session {jwt} refreshed",
        f"token {mcp_token} rejected",
    ]
    reply["matches"] = [{**line, "message": text} for line, text in zip(lines, texts, strict=False)]
    reply["totalScannedTo"] = "2026-11-26T09:00:00Z password=hunter2x"  # a server string that lands in a gap detail
    fake = FakeMcp(make_token())
    fake.script("search_container_logs", Reply(reply))
    events = Events()
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        scope = open_scope(committed_agent, Clock())
        args = {**AT, "query": "https://a.example/p?token=S3CRET2"}
        got = await gateway.call(scope, "search_container_logs", args, node_id="n", emit=events)

    assert got.outcome == OK and "[redacted]" in got.evidence[0].excerpt
    assert [g.detail for g in got.gaps] == ["counted only to 2026-11-26T09:00:00Z password=[redacted]"]
    surfaces = [MessageToJson(m) for m in events] + [json.dumps(got.data)]
    for secret in secrets:
        assert not [s for s in surfaces if secret in s], secret
    call = events[0]
    assert isinstance(call, pb.ToolCall) and "S3CRET2" not in call.arguments_json
    assert (
        isinstance(got.data, dict) and got.data["olderCursor"] == fixture("get_container_logs.archived")["olderCursor"]
    )
    assert got.evidence[0].cursor == got.data["olderCursor"]


GATEWAY_LINES = [
    re.compile(
        r"mcp call \S+ c\d+ [a-z_-]+ (ok|error|busy) \d+ms busy_retries=\d+ cached=(True|False) evidence=\d+ gaps=\d+"
    ),
    re.compile(r"mcp call c\d+ [a-z_]+ busy after \d+ retries"),
    re.compile(r"mcp call c\d+ [a-z_-]+ error [a-z_]+"),
    re.compile(r"mcp ready: \d+ tools listed, \d+ configured"),
    re.compile(r"mcp not ready: [a-z_]+"),
]


async def test_gateway_logs_carry_no_content(
    committed_agent: AgentConfig, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """T18 (AC9, D14): OK, busy, error and cached calls log ids, tool names, codes and counts only."""
    canary = "CANARY-5e1f"
    reply = fixture("get_container_logs.archived")
    reply["matches"] = [{**line, "message": f"{canary} {line['message']}"} for line in reply.pop("lines")]
    fake = FakeMcp(make_token())
    fake.script("search_container_logs", Reply(reply), when={"container": CID1})
    fake.script("get_log_histogram", Reply(error=f"busy: {canary}"))
    fake.script("search_logs", Reply(error=f"{error_text('archive_unavailable')} {canary}"))

    async def no_sleep(seconds: float) -> None:
        pass

    caplog.set_level(logging.DEBUG)
    async with ready(committed_agent.mcp, fake, tmp_path, sleep=no_sleep) as gateway:
        scope = open_scope(committed_agent, Clock())
        query = {**AT, "query": canary}
        outcomes = [
            (await gateway.call(scope, "search_container_logs", query, node_id="n")).outcome,
            (await gateway.call(scope, "get_log_histogram", AT, node_id="n")).outcome,
            (await gateway.call(scope, "search_logs", {"query": canary}, node_id="n")).outcome,
            (await gateway.call(scope, "search_container_logs", query, node_id="n")).outcome,
        ]
    assert outcomes == [OK, pb.TOOL_OUTCOME_BUSY, pb.TOOL_OUTCOME_ERROR, OK]

    records = [r for r in caplog.records if r.name == "sre_agent"]
    assert len(records) >= 7
    for record in records:
        message = record.getMessage()
        assert canary not in message, message
        assert any(p.fullmatch(message) for p in GATEWAY_LINES), message


def derived_record(signal: str = "memory.rise", tool: str = "", derived_from: tuple[str, ...] = ("e1",)) -> pb.Evidence:
    ev = pb.Evidence(signal=signal, tool=tool, arguments_digest="sha256:" + "ab" * 32, excerpt="memory rose")
    ev.derived_from.extend(derived_from)
    return ev


@pytest.mark.parametrize("case", ["assign_and_dedupe", "refuses_bad_provenance"])
def test_record_derived(case: str, committed_agent: AgentConfig) -> None:
    """L2-M3-S05 T24-T25 (AC4, D26): derived evidence gets the next id once per digest, across a rebuild; bad
    provenance is refused and leaves the ledger unchanged."""
    source = pb.Evidence(evidence_id="e1", tool="get_container_stats_history", arguments_digest="sha256:" + "cd" * 32)
    scope = ConversationScope("conv-1", committed_agent.budgets, committed_agent.mcp.cache, evidence=[source])
    if case == "refuses_bad_provenance":
        for bad in (derived_record(derived_from=("e1", "e9")), derived_record(signal=""), derived_record(tool="x")):
            with pytest.raises(ValueError):
                scope.record_derived(bad)
        assert list(scope.ledger) == ["e1"]
        return

    record, created = scope.record_derived(derived_record())
    assert (record.evidence_id, created, list(scope.ledger)) == ("e2", True, ["e1", "e2"])
    again, created = scope.record_derived(derived_record())
    assert (again.evidence_id, created, list(scope.ledger)) == ("e2", False, ["e1", "e2"])
    rebuilt = ConversationScope(
        "conv-1", committed_agent.budgets, committed_agent.mcp.cache, evidence=list(scope.ledger.values())
    )
    assert rebuilt.record_derived(derived_record()) == (scope.ledger["e2"], False)
