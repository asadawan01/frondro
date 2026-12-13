"""`sre-agent mcp check` (spec L2-M3-S02 §6.10; D16): readiness, and an optional drill at the full class bounds.

The drill is the manual M2's load: rounds of six concurrent store and agent reads on one container, while an operator
opens the dashboard's history views. It prints counts and ids only.
"""

import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import anyio

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import AgentConfig
from sre_agent.gateway.budget import BudgetExhausted
from sre_agent.gateway.gateway import Gateway
from sre_agent.gateway.scope import ConversationScope
from sre_agent.gateway.session import GatewayNotReady, Readiness
from sre_agent.gateway.values import JsonValue

PREFIX = "sre-agent mcp check:"


def readiness_line(readiness: Readiness, configured: int) -> str:
    if readiness.ready:
        return f"{PREFIX} ready, {readiness.listed} tools listed, {configured} of {configured} configured"
    names = f" ({len(readiness.missing)}): {', '.join(readiness.missing)}" if readiness.missing else ""
    return f"{PREFIX} not ready: {readiness.reason}{names}"


def _rfc3339(t: float) -> str:
    return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def drill_calls(host: str, container: str, now: float) -> list[tuple[str, dict[str, JsonValue]]]:
    at: dict[str, JsonValue] = {"host": host, "container": container}
    day = 86_400
    return [
        ("get_container_stats_history", {**at, "since": _rfc3339(now - 7 * day)}),
        ("get_container_stats_history", {**at, "since": _rfc3339(now - 30 * day)}),
        ("get_log_histogram", dict(at)),
        ("search_container_logs", {**at, "query": "error", "since": _rfc3339(now - day)}),
        ("get_container_stats", dict(at)),
        ("get_container_logs", dict(at)),
    ]


async def run_check(
    agent: AgentConfig,
    token_file: Path | None,
    *,
    host: str | None,
    container: str | None,
    rounds: int,
    out: Callable[[str], None],
    now: Callable[[], float] = time.time,
) -> int:
    gateway = Gateway(agent.mcp, token_file=token_file)
    code = 0
    async with anyio.create_task_group() as tg:
        tg.start_soon(gateway.run)
        readiness = await gateway.wait_ready(agent.mcp.call_timeout_ms / 1000)
        out(readiness_line(readiness, len(agent.mcp.tools)))
        if not readiness.ready:
            code = 1
        elif host is not None and container is not None:
            code = await _drill(gateway, agent, host, container, rounds, out, now)
        tg.cancel_scope.cancel()
    return code


async def _drill(
    gateway: Gateway,
    agent: AgentConfig,
    host: str,
    container: str,
    rounds: int,
    out: Callable[[str], None],
    now: Callable[[], float],
) -> int:
    counts = {"ok": 0, "busy": 0, "error": 0}

    async def one(scope: ConversationScope, tool: str, arguments: dict[str, JsonValue]) -> None:
        try:
            reply = await gateway.call(scope, tool, arguments, node_id="mcp_check")
        except (GatewayNotReady, BudgetExhausted):
            counts["error"] += 1
            return
        if reply.outcome == pb.TOOL_OUTCOME_OK:
            counts["ok"] += 1
        elif reply.outcome == pb.TOOL_OUTCOME_BUSY:
            counts["busy"] += 1
        else:
            counts["error"] += 1

    calls = 0
    for r in range(1, rounds + 1):
        scope = ConversationScope(f"mcp-check-{r}", agent.budgets, agent.mcp.cache)
        scope.begin_turn(f"round-{r}")
        async with anyio.create_task_group() as tg:
            for tool, arguments in drill_calls(host, container, now()):
                calls += 1
                tg.start_soon(one, scope, tool, arguments)
        scope.end_turn()
    stats = gateway.stats
    store = max((n for (name, _), n in stats.max_in_flight.items() if name == "store"), default=0)
    agent_max = max((n for (name, _), n in stats.max_in_flight.items() if name == "agent"), default=0)
    out(
        f"{PREFIX} {rounds} rounds, {calls} calls: {counts['ok']} ok, {counts['busy']} busy, {counts['error']} errors, "
        f"{stats.busy_retries} busy retries, max in flight store {store}, agent {agent_max}"
    )
    return 1 if counts["error"] else 0
