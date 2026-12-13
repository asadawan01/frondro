"""The declared shape of a `Graph` document (spec L2-M3-S01 §6.6, D4): what the compiled graph must equal, and what
L2-M3-S08's GetGraph maps onto GraphNode and GraphEdge.

START and END are `__start__` and `__end__` at the root and `<owner>:__start__` / `<owner>:__end__` inside a subgraph,
where `<owner>` is the node that runs it (a node id cannot hold ':'). A graph node is a node of its parent body, and
its body's nodes carry that node's id as their subgraph.
"""

import itertools
from dataclasses import dataclass

from sre_agent.config.models import END, Body, Graph

START_ID = "__start__"
END_ID = "__end__"


@dataclass(frozen=True)
class GraphShape:
    nodes: frozenset[tuple[str, str]]  # (node_id, containing subgraph node_id or "" at the root) -> GraphNode
    edges: frozenset[tuple[str, str, str]]  # (from, to, outcome or "" for a plain or send edge) -> GraphEdge


def terminal_ids(owner: str) -> tuple[str, str]:
    """The START and END ids of the body run by `owner` ("" for the root)."""
    if not owner:
        return START_ID, END_ID
    return f"{owner}:{START_ID}", f"{owner}:{END_ID}"


def declared_shape(graph: Graph) -> GraphShape:
    nodes: set[tuple[str, str]] = set()
    edges: set[tuple[str, str, str]] = set()

    def walk(body: Body, owner: str) -> None:
        start, end = terminal_ids(owner)

        def ref(name: str) -> str:
            return end if name == END else name

        nodes.update({(start, owner), (end, owner)})
        edges.add((start, body.entry, ""))
        for node in body.nodes:
            nodes.add((node.id, owner))
            if node.send is not None:
                edges.add((node.id, node.send.to, ""))
            if node.graph is not None:
                walk(graph.subgraphs[node.graph], node.id)
        for path in body.edges:
            for a, b in itertools.pairwise(path):
                edges.add((a, ref(b), ""))
        for node_id, route in body.routes.items():
            for outcome, target in route.outcomes.items():
                edges.add((node_id, ref(target), outcome))

    walk(graph, "")
    return GraphShape(frozenset(nodes), frozenset(edges))
