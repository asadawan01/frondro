"""The gateway's calls against the fake MCP server (spec L2-M3-S02 T1-T12; AC1 legs 1-2, AC2, AC3).

The class bounds are checked by the fake's in-flight count per oracle key, from the literal table below (§6.3's
membership, written independently of `classify`); gaps and evidence against the authored replies (D17).
"""

import random
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcpfake import CID1, CID2, Events, FakeMcp, Reply, error_text, fixture, make_token, ready

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import AgentConfig
from sre_agent.gateway import ConversationScope, Gateway, ToolReply

pytestmark = pytest.mark.anyio
OK, ERROR, BUSY = pb.TOOL_OUTCOME_OK, pb.TOOL_OUTCOME_ERROR, pb.TOOL_OUTCOME_BUSY


def oracle(tool: str, args: Mapping[str, Any]) -> tuple[str, ...]:
    """§6.3's membership table, literally."""
    agent = f"agent:{args.get('host') or '*'}"
    if tool in ("get_container_stats_history", "get_log_context", "get_log_histogram", "search_logs"):
        return ("store",)
    if tool == "get_container_logs":
        return ("store",) if any(args.get(a) for a in ("before", "after", "since")) else (agent,)
    if tool == "search_container_logs":
        return ("store",) if any(args.get(a) for a in ("before", "since")) else ("store", agent)
    return (agent,)


def scope_of(agent: AgentConfig, name: str = "conv-1") -> ConversationScope:
    scope = ConversationScope(name, agent.budgets, agent.mcp.cache)
    scope.begin_turn("t1")
    return scope


def ms(day: int, hour: int) -> int:
    return int(datetime(2026, 11, day, hour, tzinfo=UTC).timestamp() * 1000)


async def test_no_class_exceeds_its_bound(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T1: every class reaches its bound of 2 and never exceeds it, across 19 concurrent calls."""
    fake = FakeMcp(make_token(), oracle=oracle, hold_s=0.02)
    on = {"container": "api"}
    calls: list[tuple[str, dict[str, Any]]] = [
        ("get_container_stats_history", {**on, "since": "2026-11-19T00:00:00Z"}),
        ("get_container_stats_history", {**on, "since": "2026-10-27T00:00:00Z"}),
        ("get_log_histogram", dict(on)),
        ("search_logs", {"query": "timeout"}),
        ("get_container_logs", {**on, "host": "host_01", "before": "eyJjIjoxfQ"}),
        ("search_container_logs", {**on, "host": "host_01", "query": "error", "since": "2026-11-25T00:00:00Z"}),
        *[
            (tool, {**on, "host": host})
            for host in ("host_01", "host_02")
            for tool in ("get_container_stats", "get_container_logs", "get_container", "get_host")
        ],
        ("list_hosts", {}),
        ("list_containers", {}),
        ("list_containers", {"state": "running"}),
        ("search_container_logs", {**on, "host": "host_01", "query": "panic"}),
        ("search_container_logs", {**on, "host": "host_01", "query": "fatal"}),
    ]
    replies: list[ToolReply] = []
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        scope = scope_of(committed_agent)

        async def one(tool: str, args: dict[str, Any]) -> None:
            replies.append(await gateway.call(scope, tool, args, node_id="t1"))

        async with anyio.create_task_group() as tg:
            for tool, args in calls:
                tg.start_soon(one, tool, args)

    assert fake.max_in_flight == {"store": 2, "agent:host_01": 2, "agent:host_02": 2, "agent:*": 2}
    assert len(replies) == 19 and all(r.outcome == OK for r in replies)
    assert fake.calls() == 19


async def test_a_held_host_never_delays_another(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T2 (invariant 9): host_02's reads complete while host_01's are held."""
    fake = FakeMcp(make_token(), oracle=oracle)
    release = anyio.Event()
    fake.script(
        "get_container_stats", Reply(fixture("get_container_stats.sampled"), hold=release), when={"host": "host_01"}
    )
    fake.script("get_container_stats", Reply(fixture("get_container_stats.sampled")), when={"host": "host_02"})
    done: dict[str, ToolReply] = {}
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        scope = scope_of(committed_agent)

        async def one(host: str, container: str) -> None:
            args = {"host": host, "container": container}
            done[container] = await gateway.call(scope, "get_container_stats", args, node_id="t2")

        async with anyio.create_task_group() as held:
            for c in ("a", "b", "c"):
                held.start_soon(one, "host_01", c)
            with anyio.fail_after(5):
                while fake.in_flight["agent:host_01"] < 2:
                    await anyio.sleep(0.001)
                async with anyio.create_task_group() as free:
                    for c in ("d", "e"):
                        free.start_soon(one, "host_02", c)
            assert sorted(done) == ["d", "e"]
            assert gateway.in_flight() == {("agent", "host_01"): 2}
            release.set()
    assert sorted(done) == ["a", "b", "c", "d", "e"] and all(r.outcome == OK for r in done.values())


async def test_busy_is_retried_with_bounded_jitter(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T3 (D6): busy, busy, ok → OK after 2 retries; busy x4 → BUSY after 3, with its Gap; slots free while asleep."""
    fake = FakeMcp(make_token())
    busy = Reply(error=error_text("busy"))
    ok = Reply(fixture("get_container_stats_history.complete"))
    fake.script("get_container_stats_history", busy, busy, ok, when={"container": "a"})
    fake.script("get_container_stats_history", busy, when={"container": "b"})
    sleeps: list[tuple[float, Mapping[Any, int]]] = []
    holder: list[Gateway] = []

    async def sleep(seconds: float) -> None:
        sleeps.append((seconds, dict(holder[0].in_flight())))

    async with ready(committed_agent.mcp, fake, tmp_path, sleep=sleep, rng=random.Random(7)) as gateway:  # noqa: S311
        holder.append(gateway)
        scope = scope_of(committed_agent)
        since = {"since": "2026-11-19T00:00:00Z"}
        a = await gateway.call(scope, "get_container_stats_history", {"container": "a", **since}, node_id="t3")
        events = Events()
        b = await gateway.call(
            scope, "get_container_stats_history", {"container": "b", **since}, node_id="t3", emit=events
        )
        stats = gateway.stats

    assert (a.outcome, a.busy_retries) == (OK, 2)
    assert (b.outcome, b.busy_retries, b.error) == (BUSY, 3, "")
    assert [(g.kind, g.detail) for g in b.gaps] == [("unavailable", "busy after 3 retries")]
    result = events[-1]
    assert isinstance(result, pb.ToolResult) and (result.outcome, result.busy_retries) == (BUSY, 3)
    bounds = [(0.25, 0.5), (0.5, 1.0), (0.25, 0.5), (0.5, 1.0), (1.0, 2.0)]
    assert len(sleeps) == 5 and all(lo <= s <= hi for (s, _), (lo, hi) in zip(sleeps, bounds, strict=True)), sleeps
    assert all(held == {} for _, held in sleeps)
    assert (stats.busy_retries, stats.busy_outcomes, stats.requests) == (5, 1, 7)


HISTORY = {"host": "host_01", "container": CID1, "since": "2026-11-19T10:00:00Z"}
LOGS = {"host": "host_01", "container": CID1}
RECENT = {**HISTORY, "since": "2026-11-26T09:00:00Z"}
GAP_ROWS: list[tuple[str, list[tuple[str, dict[str, Any], str, int, list[tuple[str, str]]]]]] = [
    (
        "T4-history-partial",
        [
            (
                "get_container_stats_history",
                HISTORY,
                "get_container_stats_history.partial",
                OK,
                [
                    ("coverage", "coverage 0.75 over 4 points"),
                    ("unavailable", "raw tier unavailable from "),
                    ("null_points", "memoryBytes has no point in the range"),
                    ("unsearched", "1 host(s) not searched: host_02"),
                ],
            )
        ],
    ),
    (
        "T5-tail-not-archived",
        [
            (
                "get_container_logs",
                LOGS,
                "get_container_logs.tail_not_archived",
                OK,
                [
                    ("not_archived", "not archived: the newest lines"),
                    ("omitted", "40 lines left out by the 64 KiB reply cap"),
                    ("truncated", "2 lines cut at 2 KiB"),
                ],
            )
        ],
    ),
    (
        "T6-archive-unavailable",
        [
            (
                "get_container_logs",
                LOGS,
                "get_container_logs.archive_unavailable",
                OK,
                [("unavailable", "archive unavail")],
            )
        ],
    ),
    (
        "T7-search-inventory-note",
        [
            (
                "search_logs",
                {"query": "timeout"},
                "search_logs",
                OK,
                [("unsearched", "1 host(s) not searched: host_02"), ("containers_not_searched", "3 containers")],
            ),
            (
                "list_containers",
                {"include_removed": True},
                "list_containers.degraded",
                OK,
                [
                    ("omitted", "host host_01: 2 removed containers"),
                    ("unavailable", "host host_02: host_unavailable"),
                    ("unavailable", "host host_03: archive archive_unavailable"),
                ],
            ),
            (
                "get_container_stats_history",
                HISTORY,
                "get_container_stats_history.note",
                OK,
                [("coverage", "no settled point in the range")],
            ),
        ],
    ),
    (
        "T8-errors",
        [
            (
                "get_container_stats_history",
                HISTORY,
                "!metrics_disabled",
                ERROR,
                [("metrics_disabled", "metrics_disabled")],
            ),
            ("get_log_histogram", LOGS, "!archive_disabled", ERROR, [("archive_disabled", "archive_disabled")]),
            ("get_container_stats", LOGS, "!host_unavailable", ERROR, [("unavailable", "host_unavailable")]),
            (
                "get_container_stats_history",
                RECENT,
                "!metrics_unavailable",
                ERROR,
                [("unavailable", "metrics_unavail")],
            ),
            ("search_logs", {"query": "x"}, "!archive_unavailable", ERROR, [("unavailable", "archive_unavailable")]),
            ("get_container", LOGS, "!container_not_found", ERROR, []),
        ],
    ),
    (
        "T9-complete-replies",
        [
            ("get_container_logs", LOGS, "get_container_logs.archived", OK, []),
            ("get_container_stats_history", HISTORY, "get_container_stats_history.complete", OK, []),
            ("get_container_stats", LOGS, "get_container_stats.sampled", OK, []),
        ],
    ),
]


@pytest.mark.parametrize("calls", [row[1] for row in GAP_ROWS], ids=[row[0] for row in GAP_ROWS])
async def test_every_missing_data_field_yields_a_gap(
    calls: list[tuple[str, dict[str, Any], str, int, list[tuple[str, str]]]],
    committed_agent: AgentConfig,
    tmp_path: Path,
) -> None:
    """T4-T9 (AC1 leg 2, D7): each field maps to its kind, in table order; errors that are no missing data give none."""
    fake = FakeMcp(make_token())
    for tool, args, reply, _, _ in calls:
        code = reply.removeprefix("!")
        fake.script(tool, Reply(error=error_text(code)) if reply.startswith("!") else Reply(fixture(reply)), when=args)
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        scope = scope_of(committed_agent)
        for tool, args, reply, outcome, expected in calls:
            events = Events()
            got = await gateway.call(scope, tool, args, node_id="gaps", emit=events)
            assert got.outcome == outcome, (tool, got.error)
            assert [(g.kind, g.detail[: len(p)]) for g, (_, p) in zip(got.gaps, expected, strict=False)] == expected
            assert len(got.gaps) == len(expected), [(g.kind, g.detail) for g in got.gaps]
            assert [m.gap for m in events if isinstance(m, pb.GapFound)] == list(got.gaps)
            if outcome == ERROR:
                assert got.error.startswith(reply.removeprefix("!") + ": ") and not got.evidence


async def test_logs_evidence_keeps_the_newest_end(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T10 (AC3): one record with its container, ns range, cursor, a capped excerpt from the newest end, and logsAt."""
    mcp = committed_agent.mcp.model_copy(
        update={"evidence": committed_agent.mcp.evidence.model_copy(update={"excerpt_max_chars": 256})}
    )
    fake = FakeMcp(make_token())
    reply = fixture("get_container_logs.archived")
    fake.script("get_container_logs", Reply(reply))
    async with ready(mcp, fake, tmp_path) as gateway:
        events = Events()
        got = await gateway.call(scope_of(committed_agent), "get_container_logs", LOGS, node_id="t10", emit=events)

    (ev,) = got.evidence
    start = int(datetime(2026, 11, 26, 9, 59, 50, tzinfo=UTC).timestamp()) * 10**9 + 100_000_001
    end = int(datetime(2026, 11, 26, 10, 0, 0, tzinfo=UTC).timestamp()) * 10**9 + 123_456_789
    assert (ev.container.host_id, ev.container.container_id) == ("host_01", CID1)
    assert (ev.range.start_unix_nano, ev.range.end_unix_nano) == (start, end)
    assert ev.cursor == reply["olderCursor"]
    assert ev.link == f"/hosts/host_01/containers/{CID1}?logsAt=2026-11-26T10:00:00.123456789Z"
    assert len(ev.excerpt) <= 256 and ev.excerpt.startswith("[")
    assert "newest line" in ev.excerpt and "oldest line" not in ev.excerpt
    assert ev.arguments_digest.startswith("sha256:") and len(ev.arguments_digest) == 71
    assert events.kinds() == ["ToolCall", "BudgetTick", "EvidenceAdded", "ToolResult"]
    result = events[-1]
    assert isinstance(result, pb.ToolResult) and list(result.evidence_ids) == ["e1"]


async def test_stats_links_are_custom_ranges_of_at_least_a_minute(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T11 (AC3, D8): metrics link to ?tab=stats&statsRange=<fromMs>_<toMs>, widened to 60 s."""
    fake = FakeMcp(make_token())
    fake.script("get_container_stats_history", Reply(fixture("get_container_stats_history.complete")))
    fake.script("get_container_stats", Reply(fixture("get_container_stats.short_window")))
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        scope = scope_of(committed_agent)
        (history,) = (await gateway.call(scope, "get_container_stats_history", HISTORY, node_id="t11")).evidence
        (live,) = (await gateway.call(scope, "get_container_stats", LOGS, node_id="t11")).evidence

    page = f"/hosts/host_01/containers/{CID1}?tab=stats&statsRange="
    assert history.link == f"{page}{ms(19, 10)}_{ms(26, 10)}"
    last = ms(26, 10)
    assert live.link == f"{page}{last - 60_000}_{last}"


async def test_search_logs_yields_one_record_per_group(committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T12 (AC3, D8): search_logs → one record per container group; list_hosts → one record about no container."""
    fake = FakeMcp(make_token())
    fake.script("search_logs", Reply(fixture("search_logs")))
    fake.script("list_hosts", Reply(fixture("list_hosts")))
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        scope = scope_of(committed_agent)
        groups = (await gateway.call(scope, "search_logs", {"query": "timeout"}, node_id="t12")).evidence
        (hosts,) = (await gateway.call(scope, "list_hosts", {}, node_id="t12")).evidence

    assert [(e.container.container_id, e.link) for e in groups] == [
        (CID1, f"/hosts/host_01/containers/{CID1}?logsAt=2026-11-26T09:59:59.900000009Z"),
        (CID2, f"/hosts/host_01/containers/{CID2}?logsAt=2026-11-26T09:58:00.000000001Z"),
    ]
    assert [e.evidence_id for e in groups] == ["e1", "e2"]
    assert not hosts.HasField("container") and hosts.link == "/" and hosts.excerpt.startswith('{"hosts":')
