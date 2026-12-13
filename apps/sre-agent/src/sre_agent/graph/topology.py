"""A body's edges and the walks over them (spec L2-M3-S01 §6.5, D12, D17, D26), shared by the checks and the compiler.

A body's edges are its plain edges (consecutive pairs of each path), its route outcomes and its sends. Each edge
remembers where the YAML spells its source and its target, relative to the body, so a check can name the key at fault.
"""

from collections import deque
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Literal

from sre_agent.config.documents import Loc
from sre_agent.config.models import END, Body


@dataclass(frozen=True)
class Edge:
    source: str
    target: str  # a node id of the body, or END
    kind: Literal["plain", "route", "send"]
    outcome: str  # the route outcome; "" for a plain or send edge
    source_loc: Loc  # the source's exit: edges[j][k], routes.<node> or nodes[i].send
    target_loc: Loc  # where the target is named: edges[j][k+1], routes.<node>.outcomes.<o> or nodes[i].send.to


def body_edges(body: Body) -> list[Edge]:
    edges: list[Edge] = []
    for j, path in enumerate(body.edges):
        for k in range(len(path) - 1):
            edges.append(Edge(path[k], path[k + 1], "plain", "", ("edges", j, k), ("edges", j, k + 1)))
    for i, node in enumerate(body.nodes):
        if node.send is not None:
            loc: Loc = ("nodes", i, "send")
            edges.append(Edge(node.id, node.send.to, "send", "", loc, (*loc, "to")))
    for node_id, route in body.routes.items():
        for outcome, target in route.outcomes.items():
            loc = ("routes", node_id)
            edges.append(Edge(node_id, target, "route", outcome, loc, (*loc, "outcomes", outcome)))
    return edges


def successors(edges: Iterable[Edge]) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for edge in edges:
        out.setdefault(edge.source, set()).add(edge.target)
    return out


def predecessors(edges: Iterable[Edge]) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for edge in edges:
        out.setdefault(edge.target, set()).add(edge.source)
    return out


def reach(adjacency: Mapping[str, set[str]], start: Iterable[str]) -> set[str]:
    """Every node reachable from `start` (inclusive) over `adjacency`."""
    seen = set(start)
    queue = deque(seen)
    while queue:
        for nxt in adjacency.get(queue.popleft(), ()):
            if nxt not in seen:
                seen.add(nxt)
                queue.append(nxt)
    return seen


def looping_outcomes(body: Body, node_id: str) -> frozenset[str]:
    """The outcomes of `node_id`'s route whose target can reach `node_id` again within the body (D17, D26)."""
    route = body.routes.get(node_id)
    if route is None:
        return frozenset()
    succ = successors(body_edges(body))
    return frozenset(
        outcome for outcome, target in route.outcomes.items() if target != END and node_id in reach(succ, [target])
    )
