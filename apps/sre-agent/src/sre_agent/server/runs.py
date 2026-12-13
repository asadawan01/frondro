"""Node runs: LangGraph's `tasks` stream to NodeStarted and NodeFinished (spec L2-M3-S08 §6.7; D1, D2, D26, D30).

`run_id` is LangGraph's task id, stable across a resume (§7 F3). A start appends NodeStarted unless that id was
already started in the turn (a restored task re-emits a start with no result); a successful result appends
NodeFinished; an error result appends nothing, and the first one in the segment names `Failed.node_id`. Tokens and
the model id come from the `Usage` of the calls the run made, reported through `llm.client.USAGE_SINK` and attributed
to the running task by its checkpoint namespace (§7 F9); `prompt_hash` is the node's prompt's hash from the task's
metadata. `loop` follows D26. The registry folds the turn's logged events, so it rebuilds after a restart.
"""

from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from google.protobuf.message import Message

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import Body, Graph
from sre_agent.config.prompts import Prompts
from sre_agent.graph.state import GraphState
from sre_agent.llm.client import Usage


def current_task_id() -> str | None:
    """The running LangGraph task's id: the last `|` segment of metadata["langgraph_checkpoint_ns"], after ':' (§7 F9);
    None outside a run."""
    from langgraph.config import get_config

    try:
        config = get_config()
    except RuntimeError:
        return None
    namespace = str(config.get("metadata", {}).get("langgraph_checkpoint_ns", ""))
    _, _, task_id = namespace.rpartition("|")[2].partition(":")
    return task_id or None


def _bodies(graph: Graph) -> dict[str, Body]:
    """Each body by the node id that runs it ("" for the root)."""
    found: dict[str, Body] = {"": graph}

    def walk(body: Body) -> None:
        for node in body.nodes:
            if node.graph is not None:
                found[node.id] = graph.subgraphs[node.graph]
                walk(graph.subgraphs[node.graph])

    walk(graph)
    return found


class NodeRuns:
    def __init__(
        self,
        graph: Graph,
        prompts: Prompts,
        events: Iterable[pb.ConversationEvent],
        *,
        emit: Callable[[Message], None],
        monotonic_ns: Callable[[], int],
    ) -> None:
        self._prompts = prompts
        self._emit = emit
        self._monotonic_ns = monotonic_ns
        self._bodies = _bodies(graph)
        self._bounded = {
            owner: tuple(n for n, route in body.routes.items() if route.max_loops is not None)
            for owner, body in self._bodies.items()
        }
        self._started: set[str] = set()
        self._finished: set[str] = set()
        for event in events:
            if event.HasField("node_started"):
                self._started.add(event.node_started.run_id)
            elif event.HasField("node_finished"):
                self._finished.add(event.node_finished.run_id)
        self._t0: dict[str, int] = {}
        self._meta: dict[str, Mapping[str, Any]] = {}
        self._tokens: defaultdict[str, int] = defaultdict(int)
        self._model: dict[str, str] = {}
        self._last_loop: dict[tuple[str, ...], int] = {}
        self._first_error = ""

    def first_error(self) -> str:
        return self._first_error

    def record_usage(self, usage: Usage) -> None:
        """The USAGE_SINK value: the call's tokens and model id, on the run that made it."""
        task_id = current_task_id()
        if task_id is not None:
            self._tokens[task_id] += max(usage.tokens, 0)
            self._model[task_id] = usage.model_id

    def observe(self, namespace: tuple[str, ...], mode: str, chunk: Any) -> None:
        """run_turn's observe: each `tasks` chunk (§7 F1)."""
        if mode != "tasks" or not isinstance(chunk, Mapping):
            return
        task_id, name = str(chunk["id"]), str(chunk["name"])
        if "result" not in chunk and "error" not in chunk:
            loop = self._loop(namespace, name, chunk.get("input"))
            if task_id not in self._started:
                self._started.add(task_id)
                self._emit(pb.NodeStarted(node_id=name, run_id=task_id, loop=loop))
            self._t0[task_id] = self._monotonic_ns()
            self._meta[task_id] = chunk.get("metadata") or {}
            return
        if chunk.get("error") is not None:
            self._first_error = self._first_error or name
            return
        if task_id in self._finished or task_id not in self._started:
            return
        self._finished.add(task_id)
        now = self._monotonic_ns()
        prompt = self._meta.get(task_id, {}).get("prompt")
        self._emit(
            pb.NodeFinished(
                node_id=name,
                run_id=task_id,
                duration_ms=(now - self._t0.get(task_id, now)) // 1_000_000,
                tokens=self._tokens.get(task_id, 0),
                model_id=self._model.get(task_id, ""),
                prompt_hash=self._prompts.hash(str(prompt)) if prompt else "",
            )
        )

    def _loop(self, namespace: tuple[str, ...], name: str, inp: object) -> int:
        """D26: the body's bounded counters for a state input (its entry is 0); a Send task, its namespace's last."""
        if not isinstance(inp, GraphState):
            return self._last_loop.get(namespace, 0)
        owner = namespace[-1].partition(":")[0] if namespace else ""
        body = self._bodies.get(owner)
        if body is None or name == body.entry:
            loop = 0
        else:
            loop = max((inp.loops.get(b, 0) for b in self._bounded.get(owner, ())), default=0)
        self._last_loop[namespace] = loop
        return loop
