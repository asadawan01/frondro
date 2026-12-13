"""The diagnostic tests through the real gateway over the fake MCP, with no graph (spec L2-M3-S06 T17-T25; AC5; D3,
D13, D22, D23; invariants 5, 11).

Each case runs `run_test` on a planned test for the worked example's subject (W = 08:45-09:45Z, the first baseline 24 h
earlier) with authored replies. A failed read is `blind`, never `none`; a computed finding is recorded once as derived
evidence; budget and readiness errors propagate; a diagnostic cannot make one call more than it declared.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from mcpfake import CID1, CID2, Events, FakeMcp, Reply, error_text, make_token, ready, serving
from reconkit import INCIDENT, MIB, NOW, ns, subject_of

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import AgentConfig
from sre_agent.gateway import BudgetExhausted, ConversationScope, GatewayNotReady
from sre_agent.gateway.normalize import format_time_ns
from sre_agent.graph.context import NodeContext
from sre_agent.investigation import recon
from sre_agent.investigation.analysts import run_test
from sre_agent.investigation.diagnostics import DIAGNOSTICS, Reads
from sre_agent.investigation.planning import recon_windows
from sre_agent.investigation.state import PlannedTest

pytestmark = pytest.mark.anyio
SUBJECT = subject_of(*INCIDENT)
W, B = recon_windows(recon.plan_recon(SUBJECT, ns(NOW)))[:2]
W_SINCE, B_SINCE = format_time_ns(W.start_unix_nano), format_time_ns(B.start_unix_nano)
OLD = "d399067903e5fe9b002728c17a49bb31c57d01405748ecbbd4b7d3564f6e3d8c"


def planned(use: str) -> PlannedTest:
    windows = recon_windows(recon.plan_recon(SUBJECT, ns(NOW)))
    return PlannedTest(
        use=use, cost=1, calls=DIAGNOSTICS[use].calls, hypotheses=["h"], subject=SUBJECT, windows=windows
    )


@asynccontextmanager
async def analyst(
    agent: AgentConfig, fake: FakeMcp, tmp_path: Path, *, tool_calls: int = 0
) -> AsyncIterator[NodeContext]:
    budgets = agent.budgets
    if tool_calls:
        budgets = budgets.model_copy(update={"turn": budgets.turn.model_copy(update={"tool_calls": tool_calls})})
    async with ready(agent.mcp, fake, tmp_path) as gateway:
        scope = ConversationScope("conv-t", budgets, agent.mcp.cache)
        scope.begin_turn("t1")
        yield NodeContext(gateway, scope)


def search(total: int) -> dict[str, Any]:
    match = {
        "timestamp": "2026-11-26T09:20:00Z",
        "stream": "stderr",
        "message": "fatal: out of memory",
        "cursor": "c-1",
    }
    return {"hostId": "host_01", "containerId": CID1, "containerName": "api", "matches": [match] if total else [],
            "omitted": 0, "scanned": 40, "truncated": False, "unsearched": [], "source": "archive",
            "archive": "archived", "totalMatches": total}  # fmt: skip


def histogram(since: str, total: int) -> dict[str, Any]:
    return {"hostId": "host_01", "containerId": CID1, "containerName": "api", "from": since, "to": since,
            "stepSeconds": 30, "buckets": [{"start": since, "stdout": total, "stderr": 0}], "total": total,
            "unsearched": []}  # fmt: skip


def containers(removed_at: str) -> dict[str, Any]:
    running = [
        {"containerId": CID1, "name": "api", "image": "api:1.2", "state": "running"},
        {"containerId": CID2, "name": "worker", "image": "worker:1.2", "state": "running"},
    ]
    removed = [{"containerId": OLD, "name": "api", "image": "api:1.1", "removedAt": removed_at}]
    return {"hosts": [{"hostId": "host_01", "status": "online", "containers": running, "removed": removed}]}


def worker_stats(memory: list[float]) -> dict[str, Any]:
    points = [
        {"time": format_time_ns(W.start_unix_nano + 60 * (i + 1) * 10**9), "cpuPercent": 3.0, "memoryBytes": m}
        for i, m in enumerate(memory)
    ]
    return {"hostId": "host_01", "containerId": CID2, "containerName": "worker", "from": W_SINCE,
            "to": format_time_ns(W.end_unix_nano), "stepSeconds": 60, "memoryLimitBytes": 536870912,
            "points": points}  # fmt: skip


def tool_calls(fake: FakeMcp) -> list[tuple[str, dict[str, Any]]]:
    return [(b["params"]["name"], b["params"]["arguments"]) for _, b in fake.seen if b.get("method") == "tools/call"]


def records(ctx: NodeContext, tool: str) -> list[str]:
    return [i for i, e in ctx.scope.ledger.items() if e.tool == tool]


@pytest.mark.parametrize(
    "row", ["oom_found", "oom_unreadable", "timeouts_rise", "image_change", "neighbour_rise", "static_blind"]
)
async def test_diagnostic_outcome(row: str, committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T17-T22 (AC5): found, none or blind, citing ledger ids, within the declared calls."""
    fake = FakeMcp(make_token())
    events = Events()
    if row == "oom_found":
        fake.script("search_container_logs", Reply(search(2)), when={"query": "out of memory"})
        fake.script("search_container_logs", Reply(search(0)), when={"query": "outofmemory"})
        async with analyst(committed_agent, fake, tmp_path) as ctx:
            result = await run_test(planned("logs.oom_messages"), ctx, node_id="analyst", emit=events)
            assert (result.status, result.evidence_ids, result.calls) == (
                "found",
                records(ctx, "search_container_logs")[:1],
                2,
            )
    elif row == "oom_unreadable":
        fake.script("search_container_logs", Reply(error=error_text("archive_unavailable")))
        async with analyst(committed_agent, fake, tmp_path) as ctx:
            result = await run_test(planned("logs.oom_messages"), ctx, node_id="analyst", emit=events)
        assert (result.status, result.blind_spot, result.evidence_ids) == (
            "blind",
            "search_container_logs.unavailable",
            [],
        )
    elif row == "timeouts_rise":
        fake.script("get_log_histogram", Reply(histogram(W_SINCE, 30)), when={"since": W_SINCE})
        fake.script("get_log_histogram", Reply(histogram(B_SINCE, 2)), when={"since": B_SINCE})
        async with analyst(committed_agent, fake, tmp_path) as ctx:
            result = await run_test(planned("logs.timeouts"), ctx, node_id="analyst", emit=events)
            w_record = records(ctx, "get_log_histogram")[0]
        assert (result.status, result.evidence_ids) == ("found", [w_record])
        sent = [args for _, args in tool_calls(fake)]
        assert [a["since"] for a in sent] == [W_SINCE, B_SINCE]
        assert all((a["level"], a["query"], a["buckets"]) == ("warn", "timeout", recon.HISTOGRAM_BUCKETS) for a in sent)
    elif row == "image_change":
        fake.script("list_containers", Reply(containers("2026-11-26T09:10:00Z")))
        async with analyst(committed_agent, fake, tmp_path) as ctx:
            new = await run_test(planned("lifecycle.new_image"), ctx, node_id="analyst", emit=events)
            same = await run_test(planned("lifecycle.same_image"), ctx, node_id="analyst", emit=events)
            (listed,) = records(ctx, "list_containers")
        assert (new.status, same.status, new.evidence_ids, same.evidence_ids) == ("found", "none", [listed], [listed])
        assert fake.calls() == 1  # the second read was a cache hit
    elif row == "neighbour_rise":
        fake.script("list_containers", Reply(containers("2026-11-20T07:59:00Z")))
        fake.script("get_container_stats_history", Reply(worker_stats([120.0 * MIB] * 30 + [300.0 * MIB] * 30)))
        async with analyst(committed_agent, fake, tmp_path) as ctx:
            result = await run_test(planned("neighbours.concurrent_rise"), ctx, node_id="analyst", emit=events)
            again = await run_test(planned("neighbours.concurrent_rise"), ctx, node_id="analyst", emit=events)
            (derived_id,) = result.evidence_ids
            ev = ctx.scope.ledger[derived_id]
            sources = [*records(ctx, "list_containers"), *records(ctx, "get_container_stats_history")]
        assert (result.status, ev.tool, ev.signal, list(ev.derived_from)) == (
            "found",
            "",
            "neighbours.concurrent_rise",
            sources,
        )
        assert ev.container.container_id == CID2 and W.start_unix_nano <= ev.range.start_unix_nano < W.end_unix_nano
        derived = [m for m in events if isinstance(m, pb.EvidenceAdded) and m.evidence.signal]
        assert [m.evidence.evidence_id for m in derived] == [derived_id] and again.evidence_ids == [derived_id]
        assert [t for t, _ in tool_calls(fake)] == ["list_containers", "get_container_stats_history"]
    else:
        async with analyst(committed_agent, fake, tmp_path) as ctx:
            oom = await run_test(planned("lifecycle.oom_events"), ctx, node_id="analyst", emit=events)
            cpu = await run_test(planned("metrics.cpu_throttling"), ctx, node_id="analyst", emit=events)
        assert [(r.status, r.blind_spot, r.calls) for r in (oom, cpu)] == [
            ("blind", "lifecycle.oom_event", 0),
            ("blind", "cpu.throttled_periods", 0),
        ]
        assert fake.calls() == 0


@pytest.mark.parametrize("row", ["over_budget", "not_ready", "over_cap"])
async def test_run_test_does_not_swallow(row: str, committed_agent: AgentConfig, tmp_path: Path) -> None:
    """T23-T25 (AC5; D13, D22): budget and readiness errors propagate; one call over the declared cap is refused
    before any request."""
    fake = FakeMcp(make_token())
    fake.script("search_container_logs", Reply(search(0)))
    if row == "over_budget":
        async with analyst(committed_agent, fake, tmp_path, tool_calls=1) as ctx:
            ctx.scope.budget.charge_tool_call(Events())
            with pytest.raises(BudgetExhausted):
                await run_test(planned("logs.oom_messages"), ctx, node_id="analyst", emit=Events())
        assert fake.calls() == 0
    elif row == "not_ready":
        fake.enabled = False
        async with serving(committed_agent.mcp, fake, None) as gateway:
            scope = ConversationScope("conv-t", committed_agent.budgets, committed_agent.mcp.cache)
            scope.begin_turn("t1")
            with pytest.raises(GatewayNotReady):
                await run_test(
                    planned("logs.oom_messages"), NodeContext(gateway, scope), node_id="analyst", emit=Events()
                )
        assert fake.calls() == 0
    else:
        async with analyst(committed_agent, fake, tmp_path) as ctx:
            reads = Reads(ctx, name="logs.oom_messages", limit=1, node_id="analyst", emit=Events())
            await reads.call("search_container_logs", {"container": CID1, "query": "x"})
            with pytest.raises(ValueError, match=r"'logs\.oom_messages' declared 1 calls"):
                await reads.call("search_container_logs", {"container": CID1, "query": "y"})
        assert fake.calls() == 1
