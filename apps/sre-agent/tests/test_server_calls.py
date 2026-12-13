"""The calls (spec L2-M3-S08 T6-T8, T11, T12, T14, T17, T18; AC1, AC5-AC9; invariants 5, 10, 11): refusals and their
codes, detach and cancel, the secret on every call, delete and retention, paging and titles, the error mapping, the
scope cache, GetGraph and GetProviderStatus. The host's logic runs under `ScriptedRunner` (D34); delete and retention
run the real graph so a LangGraph thread exists."""

import logging
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any

import anyio
import grpc
import pytest
from conftest import Mutate
from conversationkit import route_reply
from grpc import aio
from llmfake import text
from serverkit import (
    AUTH,
    SECRET,
    Agent,
    ScriptedRunner,
    answered,
    emit,
    finished,
    gate,
    kinds,
    of,
    raise_,
    task,
    until,
)
from test_server_resume import values

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import Body
from sre_agent.gateway import GatewayNotReady
from sre_agent.graph.shape import declared_shape
from sre_agent.llm import ModelError
from sre_agent.server.host import INTERRUPTED_DETAIL
from sre_agent.server.secret import DENIED
from sre_agent.server.store import TITLE_CHARS, title_of

pytestmark = pytest.mark.anyio
UNKNOWN = "0" * 32
FORGED = "Zm9yZ2Vk"  # base64url of "forged": no "<time>:<id>" inside
CID = "a" * 64


async def code(call: Any) -> grpc.StatusCode:
    """A call's status: a stream is read to its end, a unary call awaited."""
    try:
        if hasattr(call, "__aiter__"):
            async for _ in call:
                pass
        else:
            await call
    except aio.AioRpcError as err:
        return err.code()
    return grpc.StatusCode.OK


def edits(mutate: Mutate, *pairs: tuple[str, str]) -> Callable[[Path], None]:
    def edit(config: Path) -> None:
        for old, new in pairs:
            mutate(config, "agent.yaml", old, new)

    return edit


async def until_running(call: Any) -> None:
    async for reply in call:
        if reply.event.HasField("user_message"):
            return


def send(agent: Agent, conversation_id: str, message: str = "go") -> Any:
    return agent.stub.SendMessage(pb.SendMessageRequest(conversation_id=conversation_id, text=message), metadata=AUTH)


def turn_call(agent: Agent, rpc: str, conversation_id: str, turn_id: str = "t1") -> Any:
    if rpc == "cancel":
        return agent.stub.CancelTurn(
            pb.CancelTurnRequest(conversation_id=conversation_id, turn_id=turn_id), metadata=AUTH
        )
    return agent.stub.ResumeTurn(pb.ResumeTurnRequest(conversation_id=conversation_id, turn_id=turn_id), metadata=AUTH)


def delete(agent: Agent, conversation_id: str) -> Any:
    return agent.stub.DeleteConversation(pb.DeleteConversationRequest(conversation_id=conversation_id), metadata=AUTH)


async def test_refusals(tmp_path: Path, mutate: Mutate) -> None:
    """T6, the *Done when*'s fourth leg (AC1, AC5; D4, D5; invariant 5): every refusal and its code."""
    runner = ScriptedRunner()
    edit = edits(mutate, ("max_running_turns: 4", "max_running_turns: 2"))
    async with Agent(tmp_path, edit=edit, runner=runner) as agent:
        got: dict[str, grpc.StatusCode] = {}
        paused = await agent.create()
        runner.script(raise_(ModelError("plan_limit")))
        assert (await agent.send(paused, "pause"))[-1].HasField("paused")
        got["send while paused"] = await code(send(agent, paused))
        a, b, c = await agent.create(), await agent.create(), await agent.create()
        release = anyio.Event()
        runner.script(gate(release), *answered())
        runner.script(gate(release), *answered())
        sa, sb = send(agent, a), send(agent, b)
        await until_running(sa)
        await until_running(sb)
        got["send while running"] = await code(send(agent, a))
        got["third running"] = await code(send(agent, c))
        got["resume at the cap"] = await code(turn_call(agent, "resume", paused))
        got["resume running"] = await code(turn_call(agent, "resume", a))
        got["delete running"] = await code(delete(agent, a))
        release.set()
        await code(sa)
        await code(sb)
        got["cancel finished"] = await code(turn_call(agent, "cancel", a))
        bound = agent.runtime.host.bounds.message_chars
        for i, message in enumerate(("", "  \n", "x" * (bound + 1))):
            got[f"text {i}"] = await code(send(agent, c, message))
        rng = pb.TimeRange(start_unix_nano=1, end_unix_nano=2)
        contexts = {
            "range only": pb.ConversationContext(range=rng),
            "container only": pb.ConversationContext(container=pb.ContainerRef(host_id="h", container_id=CID)),
            "empty context": pb.ConversationContext(),
            "short container id": pb.ConversationContext(
                container=pb.ContainerRef(host_id="h", container_id="abc"), range=rng
            ),
        }
        for name, context in contexts.items():
            request = pb.CreateConversationRequest(context=context)
            got[name] = await code(agent.stub.CreateConversation(request, metadata=AUTH))
        unknown = {
            "send": send(agent, UNKNOWN),
            "attach": agent.attach(UNKNOWN),
            "cancel": turn_call(agent, "cancel", UNKNOWN),
            "resume": turn_call(agent, "resume", UNKNOWN),
            "cancel turn": turn_call(agent, "cancel", a, "t9"),
            "resume turn": turn_call(agent, "resume", a, "t9"),
            "get": agent.stub.GetConversation(pb.GetConversationRequest(conversation_id=UNKNOWN), metadata=AUTH),
            "delete": delete(agent, UNKNOWN),
        }
        for name, call in unknown.items():
            got[f"unknown {name}"] = await code(call)
        got["delete paused"] = await code(delete(agent, paused))
        logs = [agent.log(x) for x in (a, b)]
        listed = await agent.stub.ListConversations(pb.ListConversationsRequest(), metadata=AUTH)

    expected = {
        "send while paused": grpc.StatusCode.FAILED_PRECONDITION,
        "send while running": grpc.StatusCode.FAILED_PRECONDITION,
        "third running": grpc.StatusCode.RESOURCE_EXHAUSTED,
        "resume at the cap": grpc.StatusCode.RESOURCE_EXHAUSTED,
        "resume running": grpc.StatusCode.FAILED_PRECONDITION,
        "delete running": grpc.StatusCode.FAILED_PRECONDITION,
        "cancel finished": grpc.StatusCode.FAILED_PRECONDITION,
        **{f"text {i}": grpc.StatusCode.INVALID_ARGUMENT for i in range(3)},
        **dict.fromkeys(contexts, grpc.StatusCode.INVALID_ARGUMENT),
        **{f"unknown {name}": grpc.StatusCode.NOT_FOUND for name in unknown},
        "delete paused": grpc.StatusCode.OK,
    }
    assert got == expected
    for log in logs:
        assert [e.seq for e in log] == list(range(1, len(log) + 1))
        assert kinds(log)[-1] == "turn_finished"
    assert paused not in {conv.conversation_id for conv in listed.conversations}


async def test_detach_and_cancel(tmp_path: Path) -> None:
    """T7 (AC5; D24): closing SendMessage never stops the turn; CancelTurn ends a running and a paused turn CANCELLED
    with one TurnFinished, and the conversation takes the next message."""
    runner = ScriptedRunner()
    async with Agent(tmp_path, runner=runner) as agent:
        cid = await agent.create()
        release = anyio.Event()
        runner.script(gate(release), *answered())
        stream = send(agent, cid)
        await until_running(stream)
        stream.cancel()
        await anyio.sleep(0.05)
        release.set()
        detached = await until(agent.attach(cid), finished("t1"))
        runner.script(gate(anyio.Event()), *answered())
        stream = send(agent, cid)
        await until_running(stream)
        cancelled = (await turn_call(agent, "cancel", cid, "t2")).turn
        tail = [r.event async for r in stream]
        accepted = await agent.send(cid, "next")
        runner.script(raise_(ModelError("plan_limit")))
        await agent.send(cid, "pause")
        paused = (await turn_call(agent, "cancel", cid, "t4")).turn
        log = agent.log(cid)

    assert detached[-1].turn_finished.state == pb.TURN_STATE_COMPLETED
    assert cancelled.state == pb.TURN_STATE_CANCELLED and paused.state == pb.TURN_STATE_CANCELLED
    assert tail[-1].turn_finished.state == pb.TURN_STATE_CANCELLED
    for turn_id in ("t2", "t4"):
        events = [e for e in log if e.turn_id == turn_id]
        assert [f.state for f in of(events, "turn_finished")] == [pb.TURN_STATE_CANCELLED]
        assert "answer_ready" not in kinds(events)
    assert accepted[-1].turn_finished.state == pb.TURN_STATE_COMPLETED


async def test_secret_on_every_call(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T8, the *Done when*'s fifth leg (AC1, AC6; D-241; invariant 10): all ten RPCs refuse a missing, wrong,
    non-Bearer or doubled secret with UNAUTHENTICATED and no effect; with the secret each passes the check."""
    caplog.set_level(logging.DEBUG)
    wrong = "W" + SECRET[1:]
    presented = {
        "none": (),
        "wrong": (("authorization", "Bearer " + wrong),),
        "no bearer": (("authorization", SECRET),),
        "doubled": AUTH + AUTH,
    }
    async with Agent(tmp_path, runner=ScriptedRunner()) as agent:
        cid = await agent.create()

        def calls(metadata: Any) -> dict[str, Callable[[], Any]]:
            s = agent.stub
            return {
                "CreateConversation": lambda: s.CreateConversation(pb.CreateConversationRequest(), metadata=metadata),
                "SendMessage": lambda: s.SendMessage(
                    pb.SendMessageRequest(conversation_id=cid, text="hi"), metadata=metadata
                ),
                "Attach": lambda: s.Attach(pb.AttachRequest(conversation_id=cid), metadata=metadata),
                "CancelTurn": lambda: s.CancelTurn(
                    pb.CancelTurnRequest(conversation_id=cid, turn_id="t1"), metadata=metadata
                ),
                "ResumeTurn": lambda: s.ResumeTurn(
                    pb.ResumeTurnRequest(conversation_id=cid, turn_id="t1"), metadata=metadata
                ),
                "GetConversation": lambda: s.GetConversation(
                    pb.GetConversationRequest(conversation_id=cid), metadata=metadata
                ),
                "ListConversations": lambda: s.ListConversations(pb.ListConversationsRequest(), metadata=metadata),
                "DeleteConversation": lambda: s.DeleteConversation(
                    pb.DeleteConversationRequest(conversation_id=cid), metadata=metadata
                ),
                "GetGraph": lambda: s.GetGraph(pb.GetGraphRequest(), metadata=metadata),
                "GetProviderStatus": lambda: s.GetProviderStatus(pb.GetProviderStatusRequest(), metadata=metadata),
            }

        refused: dict[tuple[str, str], grpc.StatusCode] = {}
        details: set[str] = set()
        for name, metadata in presented.items():
            for rpc, make in calls(metadata).items():
                call = make()
                try:
                    if rpc in ("SendMessage", "Attach"):
                        await call.read()  # a refused stream raises at its first read
                        call.cancel()
                    else:
                        await call
                except aio.AioRpcError as err:
                    refused[name, rpc] = err.code()
                    details.add(err.details() or "")
        listed = await agent.stub.ListConversations(pb.ListConversationsRequest(), metadata=AUTH)
        untouched = (await agent.conversation(cid)).conversation
        passed: dict[str, grpc.StatusCode] = {}
        for rpc, make in calls(AUTH).items():
            if rpc == "Attach":
                await until(make(), finished("t1"))
                passed[rpc] = grpc.StatusCode.OK
            else:
                passed[rpc] = await code(make())

    assert refused == {(n, rpc): grpc.StatusCode.UNAUTHENTICATED for n in presented for rpc in calls(AUTH)}
    assert details == {DENIED}
    assert [c.conversation_id for c in listed.conversations] == [cid] and untouched.last_seq == 0
    assert grpc.StatusCode.UNAUTHENTICATED not in passed.values()
    assert passed["SendMessage"] == passed["DeleteConversation"] == grpc.StatusCode.OK
    for record in caplog.records:
        assert SECRET not in record.getMessage() and wrong not in record.getMessage()


async def test_delete_and_retention(tmp_path: Path, mutate: Mutate) -> None:
    """T11 (AC7; D21): delete and retention remove the rows, the events and the LangGraph thread, and end Attach
    NOT_FOUND; a pending thread delete is finished at start; retention spares a conversation with an open turn."""
    hello = [route_reply("answer", "general"), text("Hello [general].")]
    edit = edits(mutate, ("max_conversations: 500", "max_conversations: 2"))
    async with Agent(tmp_path, edit=edit) as agent:
        x, y, old = await agent.create(), await agent.create(), await agent.create()
        for conversation_id in (x, y, old):
            agent.llm.script(*hello)
            await agent.send(conversation_id, "Hello?")
        assert all([await values(agent, c) for c in (x, y, old)])
        attach = agent.attach(x)
        await until_running(attach)
        await delete(agent, x)
        with pytest.raises(aio.AioRpcError) as err:
            async for _ in attach:
                pass
        gone = await code(agent.stub.GetConversation(pb.GetConversationRequest(conversation_id=x), metadata=AUTH))
        x_thread = await values(agent, x)
        held = await agent.create()
        digest = agent.runtime.compiled.digest

        def surgery(conn: sqlite3.Connection) -> None:
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("DELETE FROM conversations WHERE conversation_id = ?", (y,))
            conn.execute("INSERT INTO pending_thread_deletes VALUES (?)", (y,))
            agent.append(held, "t1", pb.TurnStarted(number=1, config_digest=digest))
            agent.append(held, "t1", pb.UserMessage(text="Hold on."))
            agent.append(held, "t1", pb.Paused(reason=pb.PAUSE_REASON_INTERRUPTED, detail=INTERRUPTED_DETAIL))

        await agent.restart(surgery)
        agent.clock.now += 31 * 86_400 * 10**9
        newer = [await agent.create() for _ in range(3)]
        await agent.restart()
        left = await agent.stub.ListConversations(pb.ListConversationsRequest(), metadata=AUTH)
        threads = {c: await values(agent, c) for c in (y, old)}
        pending = agent.runtime.store.pending_thread_deletes()

    assert (err.value.code(), gone, x_thread) == (grpc.StatusCode.NOT_FOUND, grpc.StatusCode.NOT_FOUND, {})
    assert {c.conversation_id for c in left.conversations} == {held, *newer[1:]}
    assert threads == {y: {}, old: {}} and pending == []


async def test_list_and_titles(tmp_path: Path, mutate: Mutate) -> None:
    """T12 (AC9, AC7; D23, D37; invariant 11): newest event first, the default and capped page sizes, a token walk
    with no duplicate or gap, a forged token refused, and the title rule."""
    edit = edits(mutate, ("default_page: 50, max_page: 200", "default_page: 2, max_page: 3"))
    async with Agent(tmp_path, edit=edit, runner=ScriptedRunner()) as agent:
        made = [await agent.create() for _ in range(5)]
        await agent.send(made[1], "  \n  Why is   the api\tcontainer slow?  \nsecond line")

        async def page(size: int, token: str = "") -> pb.ListConversationsResponse:
            request = pb.ListConversationsRequest(page_size=size, page_token=token)
            return await agent.stub.ListConversations(request, metadata=AUTH)

        default, capped = await page(0), await page(10)
        walked: list[str] = []
        token = ""
        while True:
            reply = await page(2, token)
            walked += [c.conversation_id for c in reply.conversations]
            token = reply.next_page_token
            if not token:
                break
        forged = await code(agent.stub.ListConversations(pb.ListConversationsRequest(page_token=FORGED), metadata=AUTH))
        title = default.conversations[0].title

    bounds = agent.loaded.agent.server.list
    newest_first = [made[1], made[4], made[3], made[2], made[0]]
    assert [c.conversation_id for c in default.conversations] == newest_first[: bounds.default_page]
    assert len(capped.conversations) == bounds.max_page
    assert walked == newest_first and forged == grpc.StatusCode.INVALID_ARGUMENT
    assert title == "Why is the api container slow?"
    long_words, no_space = "word " * 30, "x" * 100
    rows = {
        "short": ("Short one", "Short one"),
        "multi-line": ("first\nsecond", "first"),
        "leading blank": ("\n \nthird", "third"),
        "collapse": ("a \t b", "a b"),
        "long, spaces": (long_words, "word " * 14 + "word…"),
        "long, no space": (no_space, "x" * (TITLE_CHARS - 1) + "…"),
    }
    for name, (message, expected) in rows.items():
        got = title_of(message)
        assert (got, len(got) <= TITLE_CHARS) == (expected, True), name


async def test_terminal_mapping(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T14 (AC5, AC8; D18, D31; D-281): what the runner raises becomes Failed and TurnFinished{FAILED}, Paused for
    a plan pause, and an out-of-order event is never written; after an internal error the server keeps serving."""
    caplog.set_level(logging.INFO)
    start: dict[str, Any] = {"id": "x1", "name": "answer", "input": None, "triggers": ()}
    error: dict[str, Any] = {"id": "x1", "name": "answer", "error": "ModelError()", "interrupts": [], "result": None}
    rows: dict[str, list[Any]] = {
        "model": [task(start), task(error), raise_(ModelError("server_error"))],
        "plan": [raise_(ModelError("plan_limit"))],
        "gateway": [raise_(GatewayNotReady("unreachable"))],
        "order": [emit(pb.UserMessage(text="again"))],
        "internal": [raise_(KeyError("private-key-text"))],
    }
    runner = ScriptedRunner()
    async with Agent(tmp_path, runner=runner) as agent:
        ends: dict[str, list[pb.ConversationEvent]] = {}
        for name, steps in rows.items():
            runner.script(*steps)
            cid = await agent.create()
            await agent.send(cid, "go")  # read to the turn's end, the done callback's included
            ends[name] = [e for e in agent.log(cid) if e.WhichOneof("kind") not in ("turn_started", "user_message")]
        after = await agent.send(cid, "next")

    def failed(node_id: str, message: str) -> list[str]:
        return [f"{node_id}|{message}", "turn_finished:6"]

    def shown(events: list[pb.ConversationEvent]) -> list[str]:
        out = []
        for e in events:
            if e.HasField("failed"):
                out.append(f"{e.failed.node_id}|{e.failed.message}")
            elif e.HasField("turn_finished"):
                out.append(f"turn_finished:{e.turn_finished.state}")
            elif e.HasField("paused"):
                out.append(f"paused:{e.paused.reason}")
        return out

    assert shown(ends["model"]) == failed("answer", "model call failed: server_error")
    assert kinds(ends["model"])[0] == "node_started" and "node_finished" not in kinds(ends["model"])
    assert shown(ends["plan"]) == [f"paused:{pb.PAUSE_REASON_PLAN}"]
    assert shown(ends["gateway"]) == failed("", "MCP is not ready: unreachable")
    assert shown(ends["order"]) == failed("", "event order: rule 1 (user_message)")
    assert "user_message" not in kinds(ends["order"])
    assert shown(ends["internal"]) == failed("", "internal error: KeyError")
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert errors == [f"turn {cid} 1: internal error KeyError"]
    assert not any("private-key-text" in r.getMessage() for r in caplog.records)
    assert after[-1].turn_finished.state == pb.TURN_STATE_COMPLETED


async def test_scope_cache(tmp_path: Path, mutate: Mutate) -> None:
    """T17 (AC7; D29; invariant 5): scopes beyond `scopes_held` are evicted and rebuilt from the log with the ledger
    intact; a running turn's scope is never evicted."""
    edit = edits(mutate, ("max_running_turns: 4", "max_running_turns: 2"), ("scopes_held: 16", "scopes_held: 2"))
    evidence = [
        emit(pb.EvidenceAdded(evidence=pb.Evidence(evidence_id=f"e{i}", tool="get_container", excerpt="x")))
        for i in (1, 2)
    ]
    runner = ScriptedRunner()
    async with Agent(tmp_path, edit=edit, runner=runner) as agent:
        a, b, c = await agent.create(), await agent.create(), await agent.create()
        runner.script(*answered(*evidence))
        for conversation_id in (a, b, c, a):
            await agent.send(conversation_id, "go")
        rebuilt = runner.calls[-1]
        release = anyio.Event()
        runner.script(gate(release), *answered())
        held = send(agent, a)
        await until_running(held)
        await agent.send(b, "go")
        await agent.send(c, "go")
        kept = a in agent.runtime.host.scopes
        release.set()
        await code(held)
        await agent.send(a, "go")

    assert rebuilt.ledger == ["e1", "e2"] and rebuilt.scope is not runner.calls[0].scope
    assert kept and runner.calls[-1].scope is runner.calls[-4].scope


async def test_graph_and_provider(tmp_path: Path) -> None:
    """T18 (AC9; D6, D25): GetGraph is the declared shape laid out on a collision-free grid from the UI hints, lane
    "" everywhere, deterministic; GetProviderStatus is the client's status."""
    async with Agent(tmp_path, runner=ScriptedRunner()) as agent:
        first = (await agent.stub.GetGraph(pb.GetGraphRequest(), metadata=AUTH)).graph
        second = (await agent.stub.GetGraph(pb.GetGraphRequest(), metadata=AUTH)).graph
        status = (await agent.stub.GetProviderStatus(pb.GetProviderStatusRequest(), metadata=AUTH)).status
        expected_status = agent.client.status()
        graph, digest = agent.runtime.loaded.graph, agent.runtime.loaded.digest

    shape = declared_shape(graph)
    assert {(n.node_id, n.subgraph) for n in first.nodes} == shape.nodes
    assert {(e.from_node_id, e.to_node_id, e.outcome) for e in first.edges} == shape.edges
    bodies: list[tuple[str, Body]] = [("", graph)] + [
        (n.id, graph.subgraphs[n.graph]) for n in graph.nodes if n.graph is not None
    ]
    labels = {n.id: (n.ui.label if n.ui and n.ui.label else n.id) for _, body in bodies for n in body.nodes}
    at = {n.node_id: n for n in first.nodes}
    for node in first.nodes:
        terminal = node.node_id.rpartition(":")[2]
        want = {"__start__": "Start", "__end__": "End"}.get(terminal) or labels[node.node_id]
        assert (node.label, node.lane) == (want, ""), node.node_id
    for owner, _ in bodies:
        cells = [(n.x, n.y) for n in first.nodes if n.subgraph == owner]
        assert len(cells) == len(set(cells)), owner
    assert at["route"].x < at["answer"].x == at["investigate"].x < at["check_answer"].x
    assert at["frame"].x == 1 and at["frame"].y > max(n.y for n in first.nodes if n.subgraph == "")
    assert first.config_digest == digest
    assert first.SerializeToString() == second.SerializeToString()
    assert status == expected_status
