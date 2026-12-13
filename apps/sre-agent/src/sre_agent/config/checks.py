"""Stage 2, the semantic startup checks (spec L2-M3-S01 §6.5, D8, D12, D14, D17, D25, D26).

One function per check class. They run only when every document passed stage 1, and within the stage every check runs
and every error is collected. Per body, `outcomes`, `reachability` and `loops` run only when `edges` found nothing in
that body, so one defect reports once rather than cascading.
"""

from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from sre_agent.config.documents import Doc, Loc
from sre_agent.config.errors import ConfigError
from sre_agent.config.models import END, AgentConfig, Body, Graph, Hypothesis, Playbook
from sre_agent.config.prompts import PromptSourceError, parse_prompt, prompt_environment
from sre_agent.graph.topology import body_edges, looping_outcomes, predecessors, reach, successors

if TYPE_CHECKING:
    from sre_agent.registry import Registries


def bodies(graph: Graph) -> Iterator[tuple[Loc, Body]]:
    """The root body at `()` and each subgraph at `("subgraphs", name)`, in file order."""
    yield (), graph
    for name, body in graph.subgraphs.items():
        yield ("subgraphs", name), body


def check_names(
    graph: Doc[Graph], hypotheses: Sequence[Doc[Hypothesis]], playbooks: Sequence[Doc[Playbook]], reg: "Registries"
) -> list[ConfigError]:
    errors: list[ConfigError] = []
    for prefix, body in bodies(graph.model):
        state = reg.states.get(body.state)
        if state is None:
            errors.append(graph.error((*prefix, "state"), "name", f"no state model {body.state!r} is registered"))
        for i, node in enumerate(body.nodes):
            if node.uses is not None and reg.nodes.get(node.uses) is None:
                errors.append(
                    graph.error((*prefix, "nodes", i, "uses"), "name", f"no node function {node.uses!r} is registered")
                )
            if node.send is not None and state is not None and node.send.over not in state.model_fields:
                message = f"{node.send.over!r} is not a field of state model {body.state!r}"
                errors.append(graph.error((*prefix, "nodes", i, "send", "over"), "name", message))
        for node_id, route in body.routes.items():
            if reg.routers.get(route.router) is None:
                message = f"no router {route.router!r} is registered"
                errors.append(graph.error((*prefix, "routes", node_id, "router"), "name", message))

    first: dict[str, str] = {}
    for hyp in hypotheses:
        name = hyp.model.metadata.name
        if name in first:
            message = f"hypothesis {name!r} is already defined in {first[name]}"
            errors.append(hyp.error(("metadata", "name"), "name", message))
        first.setdefault(name, hyp.path)
        for field, names in (("predicts", hyp.model.predicts), ("refuted_by", hyp.model.refuted_by)):
            for j, signal in enumerate(names):
                if reg.signals.get(signal) is None:
                    errors.append(hyp.error((field, j), "name", f"no signal {signal!r} is registered"))
        for j, test in enumerate(hyp.model.tests):
            if reg.tests.get(test.use) is None:
                errors.append(hyp.error(("tests", j, "use"), "name", f"no diagnostic test {test.use!r} is registered"))

    seen: dict[str, str] = {}
    for book in playbooks:
        name = book.model.metadata.name
        if name in seen:
            errors.append(
                book.error(("metadata", "name"), "name", f"playbook {name!r} is already defined in {seen[name]}")
            )
        seen.setdefault(name, book.path)
        for j, seed in enumerate(book.model.seed):
            if seed not in first:
                errors.append(book.error(("seed", j), "name", f"no hypothesis named {seed!r} is loaded"))
    return errors


def check_edges(graph: Doc[Graph]) -> tuple[list[ConfigError], set[Loc]]:
    """The `edges` class; also returns the bodies it found nothing in."""
    model = graph.model
    errors: list[ConfigError] = []
    dirty: set[Loc] = set()

    def fail(prefix: Loc, loc: Loc, message: str) -> None:
        errors.append(graph.error((*prefix, *loc), "edges", message))
        dirty.add(prefix)

    seen: dict[str, str] = {}
    for prefix, body in bodies(model):
        for i, node in enumerate(body.nodes):
            loc: Loc = (*prefix, "nodes", i, "id")
            if node.id in seen:
                fail(prefix, ("nodes", i, "id"), f"node id {node.id!r} is already used at {seen[node.id]}")
            seen.setdefault(node.id, graph.locate(loc).key)

    # Each subgraph is run by exactly one node, and no subgraph runs itself through others (D2).
    runners: dict[str, list[tuple[Loc, int]]] = {name: [] for name in model.subgraphs}
    unresolved = False
    for prefix, body in bodies(model):
        for i, node in enumerate(body.nodes):
            if node.graph is None:
                continue
            if node.graph not in model.subgraphs:
                unresolved = True
                fail(prefix, ("nodes", i, "graph"), f"no subgraph {node.graph!r} is declared under subgraphs")
            else:
                runners[node.graph].append((prefix, i))
    calls: dict[str, set[str]] = {name: set() for name in model.subgraphs}
    for name, users in runners.items():
        if not users and not unresolved:  # a mistyped `graph:` already reports once
            fail(("subgraphs", name), (), f"subgraph {name!r} is run by no node")
        for prefix, i in users[1:]:
            fail(prefix, ("nodes", i, "graph"), f"subgraph {name!r} is already run by another node")
        if users and users[0][0]:  # its one runner sits in another subgraph: a call edge for the cycle walk
            calls[str(users[0][0][1])].add(name)
    reported: set[str] = set()
    for name in model.subgraphs:
        if name in reported or name not in reach(calls, calls[name]):
            continue
        cycle = {other for other in reach(calls, [name]) if name in reach(calls, [other])}
        reported |= cycle
        at = ("subgraphs", name)
        i = min(users[0][1] for other, users in runners.items() if other in cycle and users and users[0][0] == at)
        fail(("subgraphs", name), ("nodes", i, "graph"), f"subgraphs run each other in a cycle: {sorted(cycle)}")

    for prefix, body in bodies(model):
        ids = {node.id for node in body.nodes}
        if body.entry not in ids:
            fail(prefix, ("entry",), f"entry {body.entry!r} is not a node of this body")
        for j, path in enumerate(body.edges):
            for k, item in enumerate(path):
                if item == END and k != len(path) - 1:
                    fail(prefix, ("edges", j, k), "END may only end a path")
                elif item != END and item not in ids:
                    fail(prefix, ("edges", j, k), f"{item!r} is not a node of this body")
        for node_id, route in body.routes.items():
            if node_id not in ids:
                fail(prefix, ("routes", node_id), f"{node_id!r} is not a node of this body")
            for outcome, target in route.outcomes.items():
                if target != END and target not in ids:
                    message = f"outcome target {target!r} is not a node of this body or END"
                    fail(prefix, ("routes", node_id, "outcomes", outcome), message)
            if route.on_max_loops is not None and route.on_max_loops not in route.outcomes:
                message = f"on_max_loops {route.on_max_loops!r} is not one of the route's outcomes"
                fail(prefix, ("routes", node_id, "on_max_loops"), message)
        for i, node in enumerate(body.nodes):
            if node.send is not None and node.send.to not in ids:
                fail(prefix, ("nodes", i, "send", "to"), f"send target {node.send.to!r} is not a node of this body")

        # One exit per node (D26): one plain out-edge, one route or one send.
        edges = [edge for edge in body_edges(body) if edge.source in ids]
        exits: dict[str, list[Loc]] = {node.id: [] for node in body.nodes}
        for kind in ("send", "plain", "route"):
            for edge in edges:
                if edge.kind == kind and edge.source_loc not in exits[edge.source]:
                    exits[edge.source].append(edge.source_loc)
        for node_id, locs in exits.items():
            for loc in locs[1:]:
                fail(
                    prefix,
                    loc,
                    f"node {node_id!r} has more than one exit; a node leaves by one plain edge, route or send",
                )

        # A send target is entered only by its send and leaves by one plain edge (D26).
        index = {node.id: i for i, node in reversed(list(enumerate(body.nodes)))}
        targets: set[str] = set()
        for edge in edges:
            if edge.kind == "send" and edge.target in ids:
                if edge.target in targets:
                    fail(prefix, edge.target_loc, f"{edge.target!r} is already the target of another send")
                targets.add(edge.target)
        for target in sorted(targets, key=index.__getitem__):
            if target == body.entry:
                fail(
                    prefix, ("entry",), f"entry {target!r} is a send target; a send target is entered only by its send"
                )
            for edge in edges:
                if edge.kind != "send" and edge.target == target:
                    fail(prefix, edge.target_loc, f"{target!r} is a send target; it is entered only by its send")
            out = exits[target]
            if not out:
                fail(
                    prefix,
                    ("nodes", index[target], "id"),
                    f"send target {target!r} has no exit; it needs one plain edge",
                )
            elif len(out) == 1 and out[0][0] != "edges":
                fail(prefix, out[0], f"send target {target!r} must leave by one plain edge")
    return errors, dirty


def check_outcomes(graph: Doc[Graph], reg: "Registries", clean: set[Loc]) -> list[ConfigError]:
    errors: list[ConfigError] = []
    for prefix, body in bodies(graph.model):
        if prefix not in clean:
            continue
        for node_id, route in body.routes.items():
            router = reg.routers.get(route.router)
            if router is None:
                continue
            declared = set(route.outcomes)
            for outcome in route.outcomes:
                if outcome not in router.outcomes:
                    message = (
                        f"router {route.router!r} never returns {outcome!r} (it returns {sorted(router.outcomes)})"
                    )
                    errors.append(graph.error((*prefix, "routes", node_id, "outcomes", outcome), "outcomes", message))
            missing = sorted(router.outcomes - declared)
            if missing:
                message = f"router {route.router!r} can return {missing}, which have no target"
                errors.append(graph.error((*prefix, "routes", node_id, "outcomes"), "outcomes", message))
    return errors


def check_reachability(graph: Doc[Graph], clean: set[Loc]) -> list[ConfigError]:
    errors: list[ConfigError] = []
    for prefix, body in bodies(graph.model):
        if prefix not in clean:
            continue
        edges = body_edges(body)
        succ = successors(edges)
        forward = reach(succ, [body.entry])
        backward = reach(predecessors(edges), [END])
        for i, node in enumerate(body.nodes):
            problems: list[str] = []
            if node.id not in forward:
                problems.append(f"it is not reachable from entry {body.entry!r}")
            if node.id not in backward:
                problems.append("END is not reachable from it" + ("" if succ.get(node.id) else " (it has no exit)"))
            if problems:
                message = f"node {node.id!r}: " + "; ".join(problems)
                errors.append(graph.error((*prefix, "nodes", i, "id"), "reachability", message))
    return errors


def check_loops(graph: Doc[Graph], clean: set[Loc]) -> list[ConfigError]:
    """Every cycle is broken by a bounded route (invariant 5; D17, D26)."""
    errors: list[ConfigError] = []
    for prefix, body in bodies(graph.model):
        if prefix not in clean:
            continue
        edges = body_edges(body)
        index = {node.id: i for i, node in enumerate(body.nodes)}
        entered = [edge for edge in edges if edge.target == body.entry]
        for edge in entered:
            message = f"entry {body.entry!r} has an incoming edge; a body's entry is entered only from START"
            errors.append(graph.error((*prefix, *edge.target_loc), "loops", message))

        bounded: dict[str, frozenset[str]] = {}
        for node_id, route in body.routes.items():
            if route.max_loops is None:
                continue
            looping = looping_outcomes(body, node_id)
            bounded[node_id] = looping
            if not looping:
                message = f"max_loops is set but no outcome of this route leads back to {node_id!r}"
                errors.append(graph.error((*prefix, "routes", node_id, "max_loops"), "loops", message))
            elif route.on_max_loops in looping:
                message = f"on_max_loops {route.on_max_loops!r} leads back to {node_id!r}; it must leave the loop"
                errors.append(graph.error((*prefix, "routes", node_id, "on_max_loops"), "loops", message))
        if bounded:  # the loop counters wrap these nodes' functions (D17), so they must be uses nodes
            for i, node in enumerate(body.nodes):
                if node.graph is not None and (node.id == body.entry or node.id in bounded):
                    message = f"node {node.id!r} counts loops (D17), so it must be a uses node, not a subgraph"
                    errors.append(graph.error((*prefix, "nodes", i, "graph"), "loops", message))
        if entered:
            continue

        kept = [e for e in edges if not (e.kind == "route" and e.outcome in bounded.get(e.source, frozenset()))]
        succ = successors(kept)
        cyclic = [node.id for node in body.nodes if node.id in reach(succ, succ.get(node.id, set()))]
        done: set[str] = set()
        for node_id in cyclic:
            if node_id in done:
                continue
            ahead = reach(succ, [node_id])
            cycle = sorted((n for n in cyclic if n in ahead and node_id in reach(succ, [n])), key=index.__getitem__)
            done.update(cycle)
            on_cycle = [n for n in body.routes if n in cycle]
            if on_cycle:
                loc: Loc = ("routes", on_cycle[0])
            else:
                loc = next(e.source_loc for e in kept if e.source == cycle[0])
            message = (
                f"an unbounded loop through {', '.join(cycle)}: bound a route on it with max_loops and on_max_loops"
            )
            errors.append(graph.error((*prefix, *loc), "loops", message))
    return errors


def check_provider(agent: Doc[AgentConfig], graph: Doc[Graph], reg: "Registries") -> list[ConfigError]:
    """Each node's model role and needs against every declared provider (D8)."""
    errors: list[ConfigError] = []
    providers = (
        ("openai_api_key", agent.model.providers.openai_api_key),
        ("chatgpt_plan", agent.model.providers.chatgpt_plan),
    )
    for prefix, body in bodies(graph.model):
        for i, node in enumerate(body.nodes):
            entry = None if node.uses is None else reg.nodes.get(node.uses)
            needs = frozenset() if entry is None else entry.needs
            if node.model is None:
                if needs:
                    message = f"{node.uses!r} needs {sorted(needs)}, so the node must name a model role"
                    errors.append(graph.error((*prefix, "nodes", i, "uses"), "provider", message))
                continue
            for name, provider in providers:
                if node.model not in provider.models:
                    message = f"provider {name} has no model for role {node.model!r} ({agent.path})"
                    errors.append(graph.error((*prefix, "nodes", i, "model"), "provider", message))
                lacking = sorted(needs - set(provider.flags))
                if lacking:
                    message = f"provider {name} lacks {lacking}, which {node.uses!r} needs ({agent.path})"
                    errors.append(graph.error((*prefix, "nodes", i, "model"), "provider", message))
    return errors


def check_prompts(graph: Doc[Graph], root: Path) -> tuple[list[ConfigError], dict[str, str]]:
    """Each named prompt exists, is UTF-8 and parses with no reference to another template (D23). Also returns the
    referenced prompts' LF text by file name."""
    env = prompt_environment()
    sources: dict[str, str] = {}
    failed: dict[str, str] = {}
    errors: list[ConfigError] = []
    for prefix, body in bodies(graph.model):
        for i, node in enumerate(body.nodes):
            name = node.prompt
            if name is None:
                continue
            if name not in sources and name not in failed:
                path = root / "prompts" / name
                try:
                    if not path.is_file():
                        raise PromptSourceError(
                            f"prompts/{name} " + ("is not a regular file" if path.exists() else "not found")
                        )
                    try:
                        text = path.read_bytes().decode("utf-8-sig")
                    except UnicodeDecodeError as exc:
                        raise PromptSourceError(f"prompts/{name} is not UTF-8") from exc
                    text = text.replace("\r\n", "\n").replace("\r", "\n")
                    parse_prompt(env, text)
                    sources[name] = text
                except PromptSourceError as exc:
                    failed[name] = str(exc)
            if name in failed:
                errors.append(graph.error((*prefix, "nodes", i, "prompt"), "prompt", failed[name]))
    return errors, sources


def check_turn_router(graph: Doc[Graph], reg: "Registries") -> list[ConfigError]:
    """Exactly one turn route, at the root, whose `investigate` outcome runs a subgraph (D14; L2 decision 10)."""
    model = graph.model
    errors: list[ConfigError] = []
    unresolved = False
    turn_routes: list[str] = []
    for node_id, route in model.routes.items():
        router = reg.routers.get(route.router)
        if router is None:
            unresolved = True
        elif router.turn:
            turn_routes.append(node_id)
    if not turn_routes and not unresolved:
        message = "the root body has no route whose router is a turn router (registered with turn=True)"
        errors.append(graph.error(("routes",), "turn_router", message))
    for node_id in turn_routes[1:]:
        message = f"the root body already has a turn route, at {turn_routes[0]!r}; it has exactly one"
        errors.append(graph.error(("routes", node_id), "turn_router", message))
    for name, body in model.subgraphs.items():
        for node_id, route in body.routes.items():
            router = reg.routers.get(route.router)
            if router is not None and router.turn:
                message = f"turn router {route.router!r} is used inside subgraph {name!r}; it belongs to the root"
                errors.append(graph.error(("subgraphs", name, "routes", node_id), "turn_router", message))
    if turn_routes:
        route = model.routes[turn_routes[0]]
        target = route.outcomes.get("investigate")
        kinds = {node.id: node.graph for node in model.nodes}
        if target is not None and target in kinds and kinds[target] is None:
            message = f"the investigate outcome leads to {target!r}, which runs no subgraph"
            errors.append(graph.error(("routes", turn_routes[0], "outcomes", "investigate"), "turn_router", message))
    return errors


def check_mcp_tools(agent: Doc[AgentConfig], playbooks: Sequence[Doc[Playbook]]) -> list[ConfigError]:
    """Every `gather_first` tool is a key of agent.yaml `mcp.tools`, so the live tools/list check covers the playbooks
    transitively (spec L2-M3-S02 D4)."""
    errors: list[ConfigError] = []
    for book in playbooks:
        for i, tool in enumerate(book.model.gather_first):
            if tool not in agent.model.mcp.tools:
                message = f"names tool {tool!r}, which agent.yaml mcp.tools does not configure"
                errors.append(book.error(("gather_first", i), "mcp_tool", message))
    return errors


def run_checks(
    agent: Doc[AgentConfig],
    graph: Doc[Graph],
    hypotheses: Sequence[Doc[Hypothesis]],
    playbooks: Sequence[Doc[Playbook]],
    reg: "Registries",
    root: Path,
) -> tuple[list[ConfigError], dict[str, str]]:
    """Stage 2: every check's errors, and the referenced prompts' text."""
    errors = check_names(graph, hypotheses, playbooks, reg)
    errors += check_mcp_tools(agent, playbooks)
    edge_errors, dirty = check_edges(graph)
    errors += edge_errors
    clean = {prefix for prefix, _ in bodies(graph.model)} - dirty
    errors += check_outcomes(graph, reg, clean)
    errors += check_reachability(graph, clean)
    errors += check_loops(graph, clean)
    errors += check_provider(agent, graph, reg)
    prompt_errors, sources = check_prompts(graph, root)
    errors += prompt_errors
    errors += check_turn_router(graph, reg)
    return errors, sources
