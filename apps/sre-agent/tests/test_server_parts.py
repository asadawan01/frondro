"""The server's pure parts (spec L2-M3-S08 T9, T13, T15, T16, T19; AC6-AC9): the secret file and `serve`'s refusal,
node runs, the ordering rules, the `server:` configuration and the store's schema version."""

import secrets
import sqlite3
from pathlib import Path
from typing import Any, TypedDict

import pytest
from google.protobuf.message import Message
from pydantic import ValidationError

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.cli import main
from sre_agent.config import load_config
from sre_agent.config.models import AgentConfig
from sre_agent.conversation.state import ConversationState
from sre_agent.investigation.state import InvestigationState
from sre_agent.llm.client import Usage
from sre_agent.registry import production_registries
from sre_agent.server import runs as runs_module
from sre_agent.server.order import EventOrderError, TurnOrder, kind_of
from sre_agent.server.runs import NodeRuns, current_task_id
from sre_agent.server.secret import MAX_SECRET_BYTES, SecretError, read_secret
from sre_agent.server.store import MIGRATIONS, Store, StoreError

APP = Path(__file__).resolve().parents[1]
COMMITTED = APP / "config"


def test_shared_secret_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T9 (AC6; D19): every unusable secret file is refused by name, never echoed; `serve` exits 1 without one."""
    rows: dict[str, tuple[bytes | None, str]] = {
        "missing": (None, "secret_missing"),
        "empty": (b"", "secret_malformed"),
        "31 characters": (b"k" * 31, "secret_malformed"),
        "a space inside": (b"k" * 20 + b" " + b"k" * 20, "secret_malformed"),
        "non-ASCII": ("é".encode() * 20, "secret_malformed"),
        "oversized": (b"k" * (MAX_SECRET_BYTES + 1), "secret_malformed"),
    }
    with pytest.raises(SecretError) as unset:
        read_secret(None)
    assert unset.value.reason == "secret_unset"
    for name, (content, reason) in rows.items():
        path = tmp_path / f"secret-{name.replace(' ', '-')}"
        if content is not None:
            path.write_bytes(content)
        with pytest.raises(SecretError) as err:
            read_secret(path)
        assert err.value.reason == reason == str(err.value), name
    good = secrets.token_hex(32)
    (tmp_path / "good").write_bytes(good.encode() + b"\n")
    assert read_secret(tmp_path / "good") == good.encode()

    args = ["serve", "--config-dir", str(COMMITTED), "--state-dir", str(tmp_path / "state")]
    monkeypatch.delenv("SRE_AGENT_SHARED_SECRET_FILE", raising=False)
    assert main(args) == 1
    assert capsys.readouterr().err == "sre-agent serve: SRE_AGENT_SHARED_SECRET_FILE: secret_unset\n"
    planted = "p" * 20 + " " + good
    (tmp_path / "planted").write_text(planted, encoding="ascii")
    monkeypatch.setenv("SRE_AGENT_SHARED_SECRET_FILE", str(tmp_path / "planted"))
    assert main(args) == 1
    stderr = capsys.readouterr().err
    assert stderr == "sre-agent serve: SRE_AGENT_SHARED_SECRET_FILE: secret_malformed\n" and good not in stderr


def test_node_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    """T13 (AC8; D2, D26, D30): starts, finishes, errors, restored and re-run tasks, loops, the fold, and the task
    id a node sees."""
    loaded = load_config(COMMITTED, production_registries())
    out: list[Message] = []
    now = [0]
    running = ["r1"]
    monkeypatch.setattr(runs_module, "current_task_id", lambda: running[0])

    def make(events: list[pb.ConversationEvent]) -> NodeRuns:
        return NodeRuns(loaded.graph, loaded.prompts, events, emit=out.append, monotonic_ns=lambda: now[0])

    def start(task: str, name: str, inp: Any = None, ns: tuple[str, ...] = (), **meta: str) -> dict[str, Any]:
        return {"id": task, "name": name, "input": inp, "triggers": (), **({"metadata": meta} if meta else {})}

    def result(task: str, name: str, error: str | None = None) -> dict[str, Any]:
        return {"id": task, "name": name, "error": error, "interrupts": [], "result": None}

    runs = make([])
    runs.observe((), "tasks", start("r1", "route", ConversationState(), model_role="analyst", prompt="route.j2"))
    runs.record_usage(Usage("m-1", 10, 1, "h"))
    runs.record_usage(Usage("m-2", 5, 1, "h"))
    now[0] = 3_000_000
    runs.observe((), "tasks", result("r1", "route"))
    runs.observe((), "tasks", start("r2", "answer", ConversationState(), model_role="writer", prompt="answer.j2"))
    runs.observe((), "tasks", result("r2", "answer", "ModelError()"))
    runs.observe((), "tasks", start("r2", "answer", ConversationState()))  # an open id: skipped
    runs.observe((), "tasks", start("r1", "route", ConversationState()))  # a finished (restored) id: skipped
    sub = ("investigate:abc",)
    runs.observe(sub, "tasks", start("f1", "frame", InvestigationState(loops={"verify": 3})))
    runs.observe(sub, "tasks", start("p1", "plan_tests", InvestigationState(loops={"verify": 1})))
    runs.observe(sub, "tasks", start("a1", "analyst", "a Send argument"))
    runs.observe((), "tasks", start("b1", "brief", ConversationState(loops={"verify": 2})))
    assert out == [
        pb.NodeStarted(node_id="route", run_id="r1", loop=0),
        pb.NodeFinished(
            node_id="route",
            run_id="r1",
            duration_ms=3,
            tokens=15,
            model_id="m-2",
            prompt_hash=loaded.prompts.hash("route.j2"),
        ),
        pb.NodeStarted(node_id="answer", run_id="r2", loop=0),
        pb.NodeStarted(node_id="frame", run_id="f1", loop=0),
        pb.NodeStarted(node_id="plan_tests", run_id="p1", loop=1),
        pb.NodeStarted(node_id="analyst", run_id="a1", loop=1),
        pb.NodeStarted(node_id="brief", run_id="b1", loop=0),
    ]
    assert runs.first_error() == "answer"

    logged = [pb.ConversationEvent(seq=i, **{kind_of(m): m}) for i, m in enumerate(out, 1)]  # type: ignore[arg-type]
    out.clear()
    folded = make(logged)
    folded.observe((), "tasks", start("r1", "route", ConversationState()))
    folded.observe((), "tasks", result("r1", "route"))
    folded.observe((), "tasks", start("r2", "answer", ConversationState()))
    running[0] = "r2"
    folded.observe((), "tasks", result("r2", "answer"))  # the re-run closes the run it started before
    assert [type(m).__name__ for m in out] == ["NodeFinished"] and out[0].run_id == "r2"  # type: ignore[attr-defined]

    from langgraph.graph import END, START, StateGraph

    class One(TypedDict):
        x: int

    seen: list[str | None] = []

    def node(state: One) -> One:
        seen.append(current_task_id())
        return {"x": 1}

    builder: StateGraph[One, Any, One, One] = StateGraph(One)
    builder.add_node("one", node)
    builder.add_edge(START, "one")
    builder.add_edge("one", END)
    chunks = list(builder.compile().stream({"x": 0}, stream_mode="tasks"))
    assert current_task_id() is None and seen == [chunks[0]["id"]]


def _turn(*messages: Message) -> list[tuple[str, Message]]:
    head: list[Message] = [pb.TurnStarted(number=1), pb.UserMessage(text="q")]
    return [(kind_of(m), m) for m in (*head, *messages)]


def test_turn_order() -> None:
    """T15 (AC8; D18; P02 §6.2 rules 1-6): the producers' real orders are accepted; each violation names its rule."""
    done, failed = pb.TurnFinished(state=pb.TURN_STATE_COMPLETED), pb.TurnFinished(state=pb.TURN_STATE_FAILED)
    route, ready, paused = pb.RouteChosen(route=pb.ROUTE_ANSWER), pb.AnswerReady(), pb.Paused()
    accepted = {
        "answer": _turn(pb.NodeStarted(), route, pb.BudgetTick(), pb.NodeFinished(), pb.AnswerDelta(), ready, done),
        "investigate": _turn(route, pb.EvidenceAdded(), pb.CaseFileReady(), pb.Finished(), ready, done),
        "over budget": _turn(route, pb.ToolCall(), ready, pb.TurnFinished(state=pb.TURN_STATE_OVER_BUDGET)),
        "failed before routing": _turn(pb.BudgetTick(), pb.Failed(), failed),
        "paused before routing": _turn(paused, route, ready, done),
        "paused twice": _turn(route, paused, paused, pb.TurnFinished(state=pb.TURN_STATE_CANCELLED)),
    }
    for name, events in accepted.items():
        order = TurnOrder()
        for kind, message in events:
            order.check(kind, message)
        assert order.finished, name
    rejected: dict[str, tuple[list[tuple[str, Message]], int]] = {
        "route first": ([(kind_of(route), route)], 1),
        "user message twice": (_turn(pb.UserMessage()), 1),
        "delta after answer": (_turn(route, ready, pb.AnswerDelta()), 3),
        "two answers": (_turn(route, ready, ready), 4),
        "completed unanswered": (_turn(route, done), 4),
        "failed after answer": (_turn(route, ready, failed), 4),
        "after the end": (_turn(route, ready, done, pb.BudgetTick()), 5),
        "running is not terminal": (_turn(route, pb.TurnFinished(state=pb.TURN_STATE_RUNNING)), 5),
    }
    for name, (events, rule) in rejected.items():
        order = TurnOrder()
        for kind, message in events[:-1]:
            order.check(kind, message)
        with pytest.raises(EventOrderError) as refused:
            order.check(*events[-1])
        assert (refused.value.rule, str(refused.value)) == (rule, f"event order: rule {rule} ({events[-1][0]})"), name


def test_server_config(committed_agent: AgentConfig) -> None:
    """T16 (AC7; D14): the `server:` validators, and the committed block validates (through the fixture)."""
    base = committed_agent.model_dump(by_alias=True)
    rows = {
        "message beyond history": {"message_chars": base["conversation"]["history"]["turn_chars"] + 1},
        "running beyond held": {"max_running_turns": base["server"]["scopes_held"] + 1},
        "default beyond max": {"list": {"default_page": 10, "max_page": 5}},
    }
    for name, change in rows.items():
        data = {**base, "server": {**base["server"], **change}}
        with pytest.raises(ValidationError):
            AgentConfig.model_validate(data)
        assert name
    assert AgentConfig.model_validate(base) == committed_agent


def test_store_schema(tmp_path: Path) -> None:
    """T19 (AC9; D27): a fresh store is at the newest version, a reopen changes nothing, a newer database is refused
    naming both versions, and a delete cascades turns and events."""
    path = tmp_path / "conversations.sqlite"
    store = Store.open(path, now_ns=lambda: 1)
    conv = store.create(None)
    store.append(conv.conversation_id, "t1", pb.TurnStarted(number=1))
    store.close()
    store = Store.open(path, now_ns=lambda: 2)
    assert [e.seq for e in store.all_events(conv.conversation_id)] == [1]
    store.delete(conv.conversation_id)
    store.close()
    conn = sqlite3.connect(path)
    counts = [conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("turns", "events")]  # noqa: S608
    version = conn.execute("PRAGMA user_version").fetchone()[0]
    conn.execute(f"PRAGMA user_version = {len(MIGRATIONS) + 1}")
    conn.commit()
    conn.close()
    with pytest.raises(StoreError) as err:
        Store.open(path, now_ns=lambda: 3)
    assert counts == [0, 0] and version == len(MIGRATIONS)
    assert f"schema version {len(MIGRATIONS) + 1} is newer than this agent's {len(MIGRATIONS)}" in str(err.value)
