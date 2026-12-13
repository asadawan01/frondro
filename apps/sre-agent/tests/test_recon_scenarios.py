"""The recon and the signals over three recorded scenarios (spec L2-M3-S05 T1-T6; AC1-AC5, AC7; invariants 5, 11).

The investigation subgraph of the recon fixture graph runs with the real S05 nodes, a gateway over the fake MCP and a
NodeContext; every reply is authored (tests/fixtures/scenarios). The *Done when*: exactly the expected derived
evidence, at the right times, within budget.
"""

import logging
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from mcpfake import CID1, FakeMcp, make_token, ready
from reconkit import Scenario, load_scenario, ns, recon_subgraph, run, script

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import AgentConfig
from sre_agent.gateway import BudgetExhausted, ConversationScope
from sre_agent.gateway.normalize import format_time_ns, logs_link, stats_link
from sre_agent.gateway.values import canonical_json
from sre_agent.graph.context import NodeContext
from sre_agent.investigation.recon import plan_recon
from sre_agent.registry import Registries

pytestmark = pytest.mark.anyio
SIGNAL_NAMES = (
    "lifecycle.started",
    "lifecycle.exited",
    "lifecycle.killed",
    "memory.rise",
    "memory.fall",
    "memory.near_limit",
    "cpu.rise",
    "cpu.fall",
    "logs.error_burst",
    "logs.new_template",
    "correlation.errors_memory",
    "correlation.errors_cpu",
)
STATS, HIST, LINES = "get_container_stats_history", "get_log_histogram", "get_container_logs"
MIN, HALF = 60 * 10**9, 30 * 10**9
# signal -> (start, end, tolerance in ns, the tools derived_from resolves to, in order): spec §6.16, D17
TRUTH: dict[str, dict[str, tuple[str, str, int, tuple[str, ...]]]] = {
    "memory_to_limit": {
        "memory.rise": ("2026-11-26T09:05:00Z", "2026-11-26T09:25:00Z", 2 * MIN, (STATS, STATS, STATS)),
        "memory.near_limit": ("2026-11-26T09:22:00Z", "2026-11-26T09:23:00Z", 2 * MIN, (STATS,)),
    },
    "error_burst_new_template": {
        "logs.new_template": ("2026-11-26T09:20:03.25Z", "2026-11-26T09:20:03.25Z", 0, (LINES, LINES)),
        "logs.error_burst": ("2026-11-26T09:25:00Z", "2026-11-26T09:25:30Z", 2 * HALF, (HIST, HIST)),
    },
    "flat_baseline": {},
}
REF = pb.ContainerRef(host_id="host_01", container_id=CID1)
W_STATS_RANGE = "statsRange=1795682700000_1795686300000"  # W = 2026-11-26T08:45:00Z-09:45:00Z


class Run:
    """One scenario: its scripted fake, a scope with an open turn, and (after `go`) the final state and events."""

    def __init__(self, name: str, agent: AgentConfig, *, tool_calls: int | None = None, errors: Any = None) -> None:
        self.agent = agent
        self.scenario: Scenario = load_scenario(name)
        self.fake = FakeMcp(make_token())
        script(self.fake, self.scenario, errors=errors)
        budgets = agent.budgets
        if tool_calls is not None:
            budgets = budgets.model_copy(update={"turn": budgets.turn.model_copy(update={"tool_calls": tool_calls})})
        self.scope = ConversationScope("conv-s05", budgets, agent.mcp.cache)
        self.scope.begin_turn("t1")
        self.final: dict[str, Any] = {}
        self.events: list[Any] = []

    async def go(self, tmp_path: Path, stub_registries: Callable[..., Registries]) -> "Run":
        subgraph, limit = recon_subgraph(tmp_path, stub_registries)
        failure: Exception | None = None
        async with ready(self.agent.mcp, self.fake, tmp_path) as gateway:
            ctx = NodeContext(gateway, self.scope, lambda: self.scenario.now_ns)
            try:
                self.final, self.events = await run(subgraph, limit, self.scenario.subject, ctx)
            except Exception as exc:  # raised outside the gateway's task group, so it is not wrapped in a group
                failure = exc
        if failure is not None:
            raise failure
        return self

    def derived(self) -> list[pb.Evidence]:
        return [e for e in self.scope.ledger.values() if e.signal]


@pytest.mark.parametrize("name", list(TRUTH))
async def test_scenario_signals(
    name: str, committed_agent: AgentConfig, tmp_path: Path, stub_registries: Callable[..., Registries]
) -> None:
    """T1-T3 (AC1-AC4): exactly the expected derived evidence, at the right times, from 9 reads within budget."""
    r = await Run(name, committed_agent).go(tmp_path, stub_registries)

    planned = Counter((c.tool, canonical_json(c.arguments)) for c in plan_recon(r.scenario.subject, r.scenario.now_ns))
    asked = Counter(
        (body["params"]["name"], canonical_json(body["params"]["arguments"]))
        for _, body in r.fake.seen
        if body.get("method") == "tools/call"
    )
    assert r.fake.calls() == 9 and asked == planned

    kinds = Counter(type(m).__name__ for m in r.events)
    assert (kinds["ToolCall"], kinds["ToolResult"], kinds["BudgetTick"]) == (9, 9, 9)
    assert not any(m.cached for m in r.events if isinstance(m, pb.ToolResult))
    last_result = max(i for i, m in enumerate(r.events) if isinstance(m, pb.ToolResult))
    emitted = [i for i, m in enumerate(r.events) if isinstance(m, pb.EvidenceAdded) and m.evidence.signal]
    assert all(i > last_result for i in emitted) and len(emitted) == len(r.derived())

    truth = TRUTH[name]
    assert sorted(e.signal for e in r.derived()) == sorted(truth)
    for ev in r.derived():
        start, end, tolerance, tools = truth[ev.signal]
        got = (format_time_ns(ev.range.start_unix_nano), format_time_ns(ev.range.end_unix_nano))
        assert abs(ev.range.start_unix_nano - ns(start)) <= tolerance, (ev.signal, got)
        assert abs(ev.range.end_unix_nano - ns(end)) <= tolerance, (ev.signal, got)
        assert tuple(r.scope.ledger[i].tool for i in ev.derived_from) == tools, ev.signal
        assert (ev.tool, ev.container) == ("", REF)
        if ev.signal == "logs.new_template":
            assert ev.link == f"/hosts/host_01/containers/{CID1}?logsAt=2026-11-26T09:20:03.25Z"
        elif ev.signal == "logs.error_burst":
            assert ev.link == logs_link(REF, format_time_ns(ev.range.start_unix_nano))
        else:
            assert ev.link == stats_link(REF, r.scope.ledger[ev.derived_from[0]].range)
            assert ev.link.endswith(W_STATS_RANGE)

    assert r.final["signal_status"] == {n: ("found" if n in truth else "none") for n in SIGNAL_NAMES}
    assert sorted(h.name for h in r.final["signals"]) == sorted(truth)
    turn = r.scope.budget.tick().turn
    assert (turn.tool_calls.used, turn.model_calls.used, turn.tokens.used) == (9, 0, 0)


@pytest.mark.parametrize("case", ["archive_disabled", "over_budget"])
async def test_recon_degrades(
    case: str, committed_agent: AgentConfig, tmp_path: Path, stub_registries: Callable[..., Registries]
) -> None:
    """T4-T5 (AC5): a failed source makes only its signals no_data; a spent budget propagates and records nothing."""
    if case == "over_budget":
        r = Run("memory_to_limit", committed_agent, tool_calls=5)
        with pytest.raises(BudgetExhausted):
            await r.go(tmp_path, stub_registries)
        assert r.fake.calls() <= 5 and not r.derived()
        return

    r = await Run("memory_to_limit", committed_agent, errors={HIST: "archive_disabled", LINES: "archive_disabled"}).go(
        tmp_path, stub_registries
    )
    status = r.final["signal_status"]
    assert {n for n, s in status.items() if s == "found"} == {"memory.rise", "memory.near_limit"}
    no_data = {"logs.error_burst", "logs.new_template", "correlation.errors_memory", "correlation.errors_cpu"}
    assert {n for n, s in status.items() if s == "no_data"} == no_data
    assert [g.kind for g in r.scope.gaps] == ["archive_disabled"] * 5
    for ev in r.derived():
        assert not {r.scope.ledger[i].tool for i in ev.derived_from} & {HIST, LINES}


async def test_recon_logs_carry_no_content(
    committed_agent: AgentConfig,
    tmp_path: Path,
    stub_registries: Callable[..., Registries],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """T6 (AC7): no record from S05, the gateway or Drain3 carries a line or a template; the summary has counts."""
    caplog.set_level(logging.DEBUG)
    await Run("error_burst_new_template", committed_agent).go(tmp_path, stub_registries)

    for record in caplog.records:
        message = record.getMessage()
        for content in ("upstream returned", "payment gateway", "<*>", "<NUM>"):
            assert content not in message, (record.name, message)
    assert not [r for r in caplog.records if r.name.startswith("drain3") and r.levelno <= logging.INFO]
    summaries = [r.getMessage() for r in caplog.records if r.getMessage().startswith("signals ")]
    assert summaries == ["signals conv-s05: 2 found, 10 none, 0 no data, 2 new evidence"]
