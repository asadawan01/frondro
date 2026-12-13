"""The MCP tool gateway, the evidence ledger and the budget meter (spec L2-M3-S02).

Named `gateway` so it never shadows the third-party `mcp` package (D24). S05, S06, S07 and S09 call `Gateway.call`
with a `ConversationScope`; S08 persists what it emits.
"""

from sre_agent.gateway.budget import BudgetExhausted, BudgetMeter
from sre_agent.gateway.gateway import Gateway, GatewayStats, ToolReply
from sre_agent.gateway.scope import ConversationScope
from sre_agent.gateway.session import GatewayNotReady, Readiness
from sre_agent.gateway.values import Emit, JsonValue

__all__ = [
    "BudgetExhausted",
    "BudgetMeter",
    "ConversationScope",
    "Emit",
    "Gateway",
    "GatewayNotReady",
    "GatewayStats",
    "JsonValue",
    "Readiness",
    "ToolReply",
]
