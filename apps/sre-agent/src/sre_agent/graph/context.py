"""The node runtime context (spec L2-M3-S05 §6.2, D6; L2-M3-S06 §6.7, D15): what a graph node needs from the run, as
LangGraph's run context.

The invoker passes `context=NodeContext(...)` to `ainvoke`/`astream`; it reaches every node, `Send` targets and nested
subgraphs included, with no `context_schema` on the compiled graph. A node reads it with `node_context()` and emits
through `langgraph.config.get_stream_writer()`. S06 adds the LLM client and the loaded configuration (catalog,
playbooks, prompts); S09 builds them per turn. Both are annotated under TYPE_CHECKING, so importing this module loads
neither openai nor the loader.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from sre_agent.gateway import ConversationScope, Gateway

if TYPE_CHECKING:
    from sre_agent.config.loader import LoadedConfig
    from sre_agent.llm.client import LLMClient


class MissingNodeContext(RuntimeError):
    """A node ran in a run that has no NodeContext, or one without the field it needs."""


@dataclass(frozen=True)
class NodeContext:
    """What a graph node needs from the run (spec L2-M3-S05 D6; L2-M3-S06 D15)."""

    gateway: Gateway
    scope: ConversationScope  # its turn is open (Gateway.call raises otherwise)
    now_ns: Callable[[], int] = time.time_ns
    llm: "LLMClient | None" = None  # S06: the differential's client (S09 builds it per turn)
    config: "LoadedConfig | None" = None  # S06: the catalog, the playbooks and the prompts

    def require_llm(self) -> "LLMClient":
        if self.llm is None:
            raise MissingNodeContext("the run's NodeContext has no llm: pass NodeContext(..., llm=client)")
        return self.llm

    def require_config(self) -> "LoadedConfig":
        if self.config is None:
            raise MissingNodeContext("the run's NodeContext has no config: pass NodeContext(..., config=loaded)")
        return self.config


def node_context() -> NodeContext:
    """The run's NodeContext; raises MissingNodeContext naming the remedy when the run has none."""
    from langgraph.runtime import get_runtime  # LangGraph is imported only by what runs a graph (D-238)

    try:
        context = getattr(get_runtime(), "context", None)
    except RuntimeError as exc:  # outside any run
        raise MissingNodeContext("no graph run: invoke the graph with context=NodeContext(...)") from exc
    if not isinstance(context, NodeContext):
        raise MissingNodeContext("the run has no NodeContext: invoke the graph with context=NodeContext(...)")
    return context
