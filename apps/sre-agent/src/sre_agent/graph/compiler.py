"""The `Graph` document compiled to a LangGraph StateGraph (spec L2-M3-S01 §6.6, D2, D13, D17, D29).

Subgraphs compile first and are added to their parent as the compiled object, so LangGraph treats them as subgraphs.
The compiled graph enforces its own bounds: a bounded route's node counts its runs in `GraphState.loops` (reset by the
body's entry), the route function forces `on_max_loops` once the count passes `max_loops`, and `recursion_limit` is a
proven upper bound on supersteps for the invoker to pass. A router returning an undeclared outcome raises.
"""

import functools
import inspect
import itertools
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END as LG_END
from langgraph.graph import START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Send

from sre_agent.config.models import END, Body, Graph
from sre_agent.config.models import Route as RouteSpec
from sre_agent.graph.state import GraphState
from sre_agent.graph.topology import looping_outcomes

if TYPE_CHECKING:
    from sre_agent.config.loader import LoadedConfig
    from sre_agent.registry import Registries, RouterEntry

Compiled = CompiledStateGraph[Any, Any, Any, Any]


@dataclass(frozen=True)
class CompiledGraph:
    graph: Compiled
    recursion_limit: int  # D17; the invoker passes it as config["recursion_limit"]
    digest: str  # the LoadedConfig.digest it was built from


class UndeclaredOutcomeError(RuntimeError):
    """A router returned an outcome its route does not declare."""

    def __init__(self, node_id: str, router: str, outcome: object) -> None:
        super().__init__(f"router {router!r} at node {node_id!r} returned undeclared outcome {outcome!r}")
        self.node_id, self.router, self.outcome = node_id, router, outcome


def recursion_limit(graph: Graph) -> int:
    """1 + the largest per-body bound (sum of max_loops + 1) x (nodes + 1) (D17; spec §6.6 gives the proof)."""

    def bound(body: Body) -> int:
        loops = sum(route.max_loops or 0 for route in body.routes.values())
        return (loops + 1) * (len(body.nodes) + 1)

    return 1 + max(bound(body) for body in (graph, *graph.subgraphs.values()))


def _target(name: str) -> str:
    return LG_END if name == END else name


def _with_loops(node_id: str, update: object, loops: Mapping[str, int]) -> dict[str, Any]:
    if update is None:
        update = {}
    if not isinstance(update, dict):
        raise TypeError(f"node {node_id!r} counts loops, so it must return a dict or None, not {type(update).__name__}")
    return {**update, "loops": {**update.get("loops", {}), **loops}}


def _counting(
    fn: Callable[..., Any], node_id: str, count: Callable[[GraphState], dict[str, int]]
) -> Callable[..., Any]:
    """`fn`, adding `count(state)` to its update; keeps its signature (LangGraph's config injection) and its
    coroutine-ness (async nodes need ainvoke, spec §7 gotcha 2)."""
    if inspect.iscoroutinefunction(fn):

        @functools.wraps(fn)
        async def counting_async(*args: Any, **kwargs: Any) -> dict[str, Any]:
            return _with_loops(node_id, await fn(*args, **kwargs), count(args[0]))

        return counting_async

    @functools.wraps(fn)
    def counting(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return _with_loops(node_id, fn(*args, **kwargs), count(args[0]))

    return counting


def _route_function(
    node_id: str, spec: RouteSpec, router: "RouterEntry", looping: frozenset[str]
) -> Callable[[Any], str]:
    declared = frozenset(spec.outcomes)

    def route(state: Any) -> str:
        outcome = router.fn(state)
        if outcome not in declared:
            raise UndeclaredOutcomeError(node_id, router.name, outcome)
        if spec.max_loops is not None and spec.on_max_loops is not None and outcome in looping:
            if state.loops.get(node_id, 0) > spec.max_loops:
                return spec.on_max_loops
        return outcome

    return route


def _send_function(over: str, to: str) -> Callable[[Any], list[Send]]:
    def send(state: Any) -> list[Send]:
        return [Send(to, item) for item in getattr(state, over)]

    return send


def _compile_body(body: Body, reg: "Registries", subgraphs: Mapping[str, Compiled]) -> StateGraph[Any, Any, Any, Any]:
    state = reg.states.get(body.state)
    if state is None:
        raise LookupError(f"state model {body.state!r} is not registered")
    builder: StateGraph[Any, Any, Any, Any] = StateGraph(state)
    bounded = [node_id for node_id, route in body.routes.items() if route.max_loops is not None]

    def reset(_: GraphState) -> dict[str, int]:
        return dict.fromkeys(bounded, 0)

    def bump(node_id: str) -> Callable[[GraphState], dict[str, int]]:
        return lambda state: {node_id: state.loops.get(node_id, 0) + 1}

    for node in body.nodes:
        if node.graph is not None:
            builder.add_node(node.id, subgraphs[node.graph])
            continue
        entry = reg.nodes.get(node.uses or "")
        if entry is None:
            raise LookupError(f"node function {node.uses!r} is not registered")
        fn = entry.fn
        if node.id == body.entry and bounded:
            fn = _counting(fn, node.id, reset)
        elif node.id in bounded:
            fn = _counting(fn, node.id, bump(node.id))
        # The node's YAML model role and prompt reach it as config["metadata"] (spec L2-M3-S03 D11).
        meta = {k: v for k, v in (("model_role", node.model), ("prompt", node.prompt)) if v is not None}
        builder.add_node(node.id, cast(Any, fn), metadata=meta or None)

    builder.add_edge(START, body.entry)
    for path in body.edges:
        for a, b in itertools.pairwise(path):
            builder.add_edge(a, _target(b))
    for node_id, spec in body.routes.items():
        router = reg.routers.get(spec.router)
        if router is None:
            raise LookupError(f"router {spec.router!r} is not registered")
        path_map: dict[Any, str] = {outcome: _target(t) for outcome, t in spec.outcomes.items()}
        route_fn = _route_function(node_id, spec, router, looping_outcomes(body, node_id))
        builder.add_conditional_edges(node_id, route_fn, path_map)
    for node in body.nodes:
        if node.send is not None:
            builder.add_conditional_edges(node.id, _send_function(node.send.over, node.send.to), [node.send.to])
    return builder


def _subgraph_order(graph: Graph) -> list[str]:
    """Subgraph names so that each comes after every subgraph its body runs (post-order from the root)."""
    order: list[str] = []

    def visit(names: Iterable[str]) -> None:
        for name in names:
            if name not in order:
                visit(n.graph for n in graph.subgraphs[name].nodes if n.graph is not None)
                order.append(name)

    visit(n.graph for n in graph.nodes if n.graph is not None)
    return order


def compile_graph(
    config: "LoadedConfig", reg: "Registries", *, checkpointer: BaseCheckpointSaver[Any] | None = None
) -> CompiledGraph:
    """Compile a configuration that passed stages 1 and 2 (load_config)."""
    graph = config.graph
    subgraphs: dict[str, Compiled] = {}
    for name in _subgraph_order(graph):
        subgraphs[name] = _compile_body(graph.subgraphs[name], reg, subgraphs).compile(name=name)
    root = _compile_body(graph, reg, subgraphs).compile(checkpointer=checkpointer, name=graph.metadata.name)
    return CompiledGraph(root, recursion_limit(graph), config.digest)
