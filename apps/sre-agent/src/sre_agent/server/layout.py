"""GetGraph: the configured graph laid out from its UI hints (spec L2-M3-S08 §6.12; D6, D25; S01 D1).

Pure. Every node and edge of `declared_shape` (START and END included). A node's x is its column within its body, in
the order columns first appear in the file (START is column 0, END the last + 1, a node with no `ui.column` its own
column); its y is its index in that column plus the body's row offset. The root body is first; each subgraph body sits
below the previous one's tallest column + 1. Units are grid steps. `lane` is "" for every node: parallel runs share a
node id and differ by `run_id` (D6). Nodes and edges are sorted, so the bytes are deterministic.
"""

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import Body, Graph
from sre_agent.graph.shape import declared_shape, terminal_ids


def graph_layout(graph: Graph, digest: str) -> pb.Graph:
    shape = declared_shape(graph)
    place: dict[str, tuple[int, int, int, str]] = {}  # node id -> (body index, x, y, label)
    offset = 0

    def lay(body: Body, owner: str) -> None:
        nonlocal offset
        index = len({p[0] for p in place.values()})
        columns: list[str] = []
        heights: dict[str, int] = {}
        cells: list[tuple[str, str, str]] = []  # (node id, column key, label)
        for node in body.nodes:
            key = node.ui.column if node.ui is not None and node.ui.column is not None else f"#{node.id}"
            if key not in columns:
                columns.append(key)
            label = node.ui.label if node.ui is not None and node.ui.label is not None else node.id
            cells.append((node.id, key, label))
        start, end = terminal_ids(owner)
        place[start] = (index, 0, offset, "Start")
        for node_id, key, label in cells:
            y = heights.get(key, 0)
            heights[key] = y + 1
            place[node_id] = (index, columns.index(key) + 1, offset + y, label)
        place[end] = (index, len(columns) + 1, offset, "End")
        offset += max(heights.values(), default=1) + 1
        for node in body.nodes:
            if node.graph is not None:
                lay(graph.subgraphs[node.graph], node.id)

    lay(graph, "")
    nodes = sorted(shape.nodes, key=lambda n: place[n[0]][:3])
    return pb.Graph(
        config_digest=digest,
        nodes=[
            pb.GraphNode(
                node_id=node_id,
                label=place[node_id][3],
                subgraph=owner,
                lane="",
                x=float(place[node_id][1]),
                y=float(place[node_id][2]),
            )
            for node_id, owner in nodes
        ],
        edges=[pb.GraphEdge(from_node_id=a, to_node_id=b, outcome=o) for a, b, o in sorted(shape.edges)],
    )
