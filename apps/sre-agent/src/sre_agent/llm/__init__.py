"""The LLM client, the API-key provider (spec L2-M3-S03) and the ChatGPT plan provider (spec L2-M3-S04).

Named `llm` so it never shadows the `openai` SDK (D20). A model-calling node (S05, S06, S07, S09) reads its role with
`node_model_role(config)`, builds `Instructions.from_prompt(...)`, passes MCP-derived text only as `DataBlock`s, and
calls `LLMClient.text` or `LLMClient.structured` with its budget and `get_stream_writer()` (H2). A ModelError whose
`pauses` is set propagates to the turn, which S08 pauses with `paused(exc)` (S04 H1, H2).
"""

from sre_agent.llm.client import (
    LLMClient,
    StructuredResult,
    TextResult,
    Usage,
    build_llm,
    node_model_role,
    node_prompt,
    retryable,
)
from sre_agent.llm.errors import ModelError
from sre_agent.llm.key import ApiKey, resolve_key
from sre_agent.llm.plan.session import PlanSession, load_plan
from sre_agent.llm.provider import ProviderConfigError, Readiness, configured_provider
from sre_agent.llm.request import DataBlock, DataMessage, InputMessage, Instructions, ModelRequest
from sre_agent.llm.status import paused

__all__ = [
    "ApiKey",
    "DataBlock",
    "DataMessage",
    "InputMessage",
    "Instructions",
    "LLMClient",
    "ModelError",
    "ModelRequest",
    "PlanSession",
    "ProviderConfigError",
    "Readiness",
    "StructuredResult",
    "TextResult",
    "Usage",
    "build_llm",
    "configured_provider",
    "load_plan",
    "node_model_role",
    "node_prompt",
    "paused",
    "resolve_key",
    "retryable",
]
