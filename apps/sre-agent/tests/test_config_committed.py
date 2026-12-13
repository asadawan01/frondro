"""The committed configuration and schemas (spec L2-M3-S01 T15-T17; AC1 legs 1 and 3, AC3, AC7).

T15 compares two projections of the conversation graph in one neutral form (D4): `declared_shape` walks the YAML's
model; `compiled_shape` walks what the compiler told LangGraph (the builders, recursing into each compiled subgraph).
"""

import json
from pathlib import Path
from typing import Any

import pytest
from langgraph.graph.state import CompiledStateGraph

from sre_agent.cli import main
from sre_agent.config import load_and_compile, load_config
from sre_agent.config.schemas import SCHEMA_FILES, schema_documents
from sre_agent.graph.shape import GraphShape, declared_shape, terminal_ids
from sre_agent.graph.turn import ROUTE_OUTCOMES
from sre_agent.registry import production_registries

APP = Path(__file__).resolve().parents[1]
COMMITTED_CONFIG = APP / "config"
SCHEMAS = APP / "schemas"


def compiled_shape(compiled: CompiledStateGraph[Any, Any, Any, Any]) -> GraphShape:
    nodes: set[tuple[str, str]] = set()
    edges: set[tuple[str, str, str]] = set()

    def walk(graph: CompiledStateGraph[Any, Any, Any, Any], owner: str) -> None:
        start, end = terminal_ids(owner)
        rename = {"__start__": start, "__end__": end}
        nodes.update({(start, owner), (end, owner)})
        for name, spec in graph.builder.nodes.items():
            nodes.add((name, owner))
            if isinstance(spec.runnable, CompiledStateGraph):
                walk(spec.runnable, name)
        for a, b in graph.builder.edges:
            edges.add((rename.get(a, a), rename.get(b, b), ""))
        for source, branches in graph.builder.branches.items():
            for kind, branch in branches.items():
                assert kind in ("route", "send"), kind
                assert branch.ends is not None
                for outcome, target in branch.ends.items():
                    edges.add((source, rename.get(target, target), str(outcome) if kind == "route" else ""))

    walk(compiled, "")
    return GraphShape(frozenset(nodes), frozenset(edges))


def test_committed_graph_compiles_to_exactly_its_yaml() -> None:
    config, compiled = load_and_compile(COMMITTED_CONFIG, production_registries())

    investigate = compiled.graph.builder.nodes["investigate"].runnable
    assert isinstance(investigate, CompiledStateGraph), "the investigation must be a real subgraph, not flattened"
    assert compiled_shape(compiled.graph) == declared_shape(config.graph)
    turn = compiled.graph.builder.branches[config.graph.entry]["route"].ends
    assert turn is not None and set(turn) == set(ROUTE_OUTCOMES) == {"answer", "lookup", "investigate"}


def test_committed_config_validates(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["config", "validate", "--config-dir", str(COMMITTED_CONFIG)])
    out, err = capsys.readouterr()

    assert (code, err) == (0, "")
    digest = load_config(COMMITTED_CONFIG, production_registries()).digest
    assert out == f"sre-agent config validate: {COMMITTED_CONFIG.as_posix()} is valid, config digest {digest}\n"


def test_committed_schemas_are_fresh() -> None:
    hint = "regenerate: uv --directory apps/sre-agent run sre-agent config schemas --out schemas"
    assert sorted(p.name for p in SCHEMAS.iterdir()) == sorted(SCHEMA_FILES), hint
    expected = schema_documents()
    for name in SCHEMA_FILES:
        assert json.loads((SCHEMAS / name).read_text(encoding="utf-8")) == expected[name], f"{name} is stale; {hint}"
