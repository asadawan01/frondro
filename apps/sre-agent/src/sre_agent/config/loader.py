"""Loading the configuration directory: the staged startup checks and the config digest (spec L2-M3-S01 §6.1, §6.5,
D7, D16, D25).

Stage 1 reads every document; only if all are clean does stage 2 run the semantic checks, and only if those are clean
does stage 3 compile. `load_and_compile` is exactly what `serve` runs at start and what `config validate` (the gate
sre-config-valid) runs; only the network checks (live MCP tools/list, model ids) are L2-M3-S02's and S03's, at start.
"""

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sre_agent.config.checks import run_checks
from sre_agent.config.documents import Doc, read_document
from sre_agent.config.errors import ConfigError, ConfigInvalid
from sre_agent.config.models import API_VERSION, AgentConfig, Graph, Hypothesis, Playbook
from sre_agent.config.prompts import Prompts

if TYPE_CHECKING:
    from langgraph.checkpoint.base import BaseCheckpointSaver

    from sre_agent.graph.compiler import CompiledGraph
    from sre_agent.registry import Registries


@dataclass(frozen=True)
class LoadedConfig:
    root: Path
    agent: AgentConfig
    graph: Graph
    hypotheses: Mapping[str, Hypothesis]  # by metadata.name
    playbooks: Mapping[str, Playbook]  # by metadata.name
    prompts: Prompts  # the prompts a node references
    digest: str  # D7


def config_digest(
    agent: AgentConfig,
    graph: Graph,
    hypotheses: Sequence[Hypothesis],
    playbooks: Sequence[Playbook],
    prompt_hashes: Mapping[str, str],
) -> str:
    """`sha256:<hex>` over the canonical JSON of the parsed models and the referenced prompts' hashes (D7): blind to
    comments, formatting, line endings and mapping order; changed by any value, list order or prompt text."""

    def dump(model: AgentConfig | Graph | Hypothesis | Playbook) -> dict[str, Any]:
        return model.model_dump(mode="json", by_alias=True)

    doc = {
        "apiVersion": API_VERSION,
        "agent": dump(agent),
        "graph": dump(graph),
        "hypotheses": [dump(h) for h in sorted(hypotheses, key=lambda h: h.metadata.name)],
        "playbooks": [dump(p) for p in sorted(playbooks, key=lambda p: p.metadata.name)],
        "prompts": dict(prompt_hashes),
    }
    canonical = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _discover(directory: Path) -> list[Path]:
    return sorted(directory.glob("*.yaml")) if directory.is_dir() else []


def load_config(root: Path, registries: "Registries") -> LoadedConfig:
    """Stages 1 and 2 over `root`; raises ConfigInvalid with every error of the first stage that has any."""
    errors: list[ConfigError] = []
    agent, found = read_document(root / "agent.yaml", "AgentConfig", AgentConfig)
    errors += found
    graph, found = read_document(root / "graph.yaml", "Graph", Graph)
    errors += found
    hypotheses: list[Doc[Hypothesis]] = []
    for path in _discover(root / "hypotheses"):
        hyp, found = read_document(path, "Hypothesis", Hypothesis)
        errors += found
        hypotheses += [hyp] if hyp is not None else []
    playbooks: list[Doc[Playbook]] = []
    for path in _discover(root / "playbooks"):
        book, found = read_document(path, "Playbook", Playbook)
        errors += found
        playbooks += [book] if book is not None else []
    if errors or agent is None or graph is None:
        raise ConfigInvalid(errors)

    errors, sources = run_checks(agent, graph, hypotheses, playbooks, registries, root)
    if errors:
        raise ConfigInvalid(errors)

    prompts = Prompts.from_sources(sources)
    hyp_models = [doc.model for doc in hypotheses]
    book_models = [doc.model for doc in playbooks]
    digest = config_digest(
        agent.model, graph.model, hyp_models, book_models, {name: prompts.hash(name) for name in sorted(sources)}
    )
    return LoadedConfig(
        root=root,
        agent=agent.model,
        graph=graph.model,
        hypotheses={h.metadata.name: h for h in hyp_models},
        playbooks={p.metadata.name: p for p in book_models},
        prompts=prompts,
        digest=digest,
    )


def load_and_compile(
    root: Path, registries: "Registries", *, checkpointer: "BaseCheckpointSaver[Any] | None" = None
) -> tuple[LoadedConfig, "CompiledGraph"]:
    """Stages 1-3: the startup checks `serve` runs and `config validate` gates on (D16, D28)."""
    from sre_agent.graph.compiler import compile_graph  # LangGraph is imported only by what compiles (D-238)

    config = load_config(root, registries)
    try:
        compiled = compile_graph(config, registries, checkpointer=checkpointer)
    except Exception as exc:  # stage 3: whatever LangGraph refuses is a configuration error, not a crash
        message = f"LangGraph refused the graph: {type(exc).__name__}: {exc}"
        raise ConfigInvalid([ConfigError((root / "graph.yaml").as_posix(), None, "", "compile", message)]) from exc
    return config, compiled
