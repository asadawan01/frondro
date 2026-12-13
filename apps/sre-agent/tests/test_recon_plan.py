"""The recon plan and its guards (spec L2-M3-S05 T7-T11; AC2, AC6): nine fixed calls over the margin-widened window and
its baselines, and no MCP request without a NodeContext, a subject or a long enough window."""

from collections.abc import Callable
from pathlib import Path

import pytest
from mcpfake import CID1, FakeMcp, make_token, ready
from reconkit import NOW, ns, recon_subgraph, run, subject_of

from sre_agent.config.models import AgentConfig
from sre_agent.gateway import ConversationScope
from sre_agent.graph.context import MissingNodeContext, NodeContext
from sre_agent.investigation.recon import ReconInputError, plan_recon
from sre_agent.registry import Registries

pytestmark = pytest.mark.anyio
AT = {"container": CID1, "host": "host_01"}

# row -> (range, the incident window, the 24 h baseline, the 7 d baseline): spec §6.4 items 3 and 4
WINDOWS = {
    "worked_example": (
        ("2026-11-26T09:00:00Z", "2026-11-26T09:30:00Z"),
        ("2026-11-26T08:45:00Z", "2026-11-26T09:45:00Z"),
        ("2026-11-25T08:45:00Z", "2026-11-25T09:45:00Z"),
        ("2026-11-19T08:45:00Z", "2026-11-19T09:45:00Z"),
    ),
    "clipped_to_now": (
        ("2026-11-26T11:30:00Z", "2026-11-26T11:58:00Z"),
        ("2026-11-26T11:16:00Z", "2026-11-26T11:59:30Z"),
        ("2026-11-25T11:16:00Z", "2026-11-25T11:59:30Z"),
        ("2026-11-19T11:16:00Z", "2026-11-19T11:59:30Z"),
    ),
}


@pytest.mark.parametrize("row", list(WINDOWS))
def test_plan_recon(row: str) -> None:
    """T7-T8 (AC2): §6.4's nine calls in order: keys, tools, arguments and windows."""
    span, w, d1, d7 = WINDOWS[row]
    histogram = {"buckets": 120, "include_removed": True}
    lines = {"level": "error", "lines": 300, "include_removed": True}
    expected = [
        ("detail@incident", w, "get_container", AT),
        ("stats@incident", w, "get_container_stats_history", {**AT, "since": w[0], "until": w[1], "points": 60}),
        ("stats@24h", d1, "get_container_stats_history", {**AT, "since": d1[0], "until": d1[1], "points": 60}),
        ("stats@7d", d7, "get_container_stats_history", {**AT, "since": d7[0], "until": d7[1], "points": 60}),
        ("histogram@incident", w, "get_log_histogram", {**AT, "since": w[0], "until": w[1], **histogram}),
        (
            "errors_histogram@incident",
            w,
            "get_log_histogram",
            {**AT, "since": w[0], "until": w[1], **histogram, "level": "error"},
        ),
        (
            "errors_histogram@24h",
            d1,
            "get_log_histogram",
            {**AT, "since": d1[0], "until": d1[1], **histogram, "level": "error"},
        ),
        ("error_lines@incident", w, "get_container_logs", {**AT, "since": w[0], **lines}),
        ("error_lines@24h", d1, "get_container_logs", {**AT, "since": d1[0], **lines}),
    ]

    plan = plan_recon(subject_of(*span), ns(NOW))
    got = [(c.key, (c.start_unix_nano, c.end_unix_nano), c.tool, c.arguments) for c in plan]
    assert got == [(key, (ns(a), ns(b)), tool, args) for key, (a, b), tool, args in expected]


@pytest.mark.parametrize("case", ["no_context", "no_subject", "too_short"])
async def test_recon_guards(
    case: str, committed_agent: AgentConfig, tmp_path: Path, stub_registries: Callable[..., Registries]
) -> None:
    """T9-T11 (AC2, AC6): each guard fires before any MCP request."""
    if case == "too_short":
        with pytest.raises(ReconInputError, match="shorter than 120 s"):
            plan_recon(subject_of("2026-11-26T13:00:00Z", "2026-11-26T14:00:00Z"), ns(NOW))
        return

    fake = FakeMcp(make_token())
    subgraph, limit = recon_subgraph(tmp_path, stub_registries)
    scope = ConversationScope("conv-s05", committed_agent.budgets, committed_agent.mcp.cache)
    scope.begin_turn("t1")
    failure: Exception | None = None
    async with ready(committed_agent.mcp, fake, tmp_path) as gateway:
        try:
            if case == "no_context":
                await run(subgraph, limit, subject_of("2026-11-26T09:00:00Z", "2026-11-26T09:30:00Z"), None)
            else:
                await run(subgraph, limit, None, NodeContext(gateway, scope, lambda: ns(NOW)))
        except Exception as exc:  # outside the gateway's task group, so it is not wrapped in a group
            failure = exc
    expected = MissingNodeContext if case == "no_context" else ReconInputError
    assert isinstance(failure, expected), repr(failure)
    assert fake.calls() == 0 and not scope.ledger
