"""Resume (spec L2-M3-S08 T3-T5; AC1, AC3, AC4; D11, D17, D20, D22, D36): a turn stopped inside a node comes back
PAUSED with one Paused{INTERRUPTED} and resumes from its last checkpoint; each crash window ends with one AnswerReady
and one history record; a plan pause resumes the same way. All on the real graph, with the SQLite checkpointer."""

import logging
import sqlite3
from pathlib import Path
from typing import Any

import anyio
import grpc
import pytest
from conversationkit import case_file_writer, route_reply
from grpc import aio
from llmfake import call, failed, text
from mcpfake import FakeMcp, make_token
from mcpfake import Reply as McpReply
from reconkit import load_scenario
from serverkit import AUTH, Agent, finished, kinds, of, until
from test_server_stream import context

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.conversation.state import ConversationState, RouteDecision, TurnRecord
from sre_agent.investigation.state import HypothesisEntry, Subject
from sre_agent.llm.plan.endpoints import LIMIT_CODE
from sre_agent.server.host import INTERRUPTED_DETAIL

pytestmark = pytest.mark.anyio
INTERRUPTED = pb.Paused(reason=pb.PAUSE_REASON_INTERRUPTED, detail=INTERRUPTED_DETAIL, resume_after_unix_nano=0)


async def values(agent: Agent, conversation_id: str) -> dict[str, Any]:
    cfg: Any = {"configurable": {"thread_id": conversation_id}}
    found: dict[str, Any] = (await agent.runtime.compiled.graph.aget_state(cfg)).values
    return found


async def resume(agent: Agent, conversation_id: str, turn_id: str = "t1") -> pb.Turn:
    request = pb.ResumeTurnRequest(conversation_id=conversation_id, turn_id=turn_id)
    return (await agent.stub.ResumeTurn(request, metadata=AUTH)).turn


def fetches(events: list[pb.ConversationEvent]) -> tuple[set[str], set[str]]:
    calls = {c.call_id for c in of(events, "tool_call") if c.node_id == "fetch"}
    return calls, {r.call_id for r in of(events, "tool_result") if r.call_id in calls}


async def test_killed_turn_resumes(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T3, the *Done when*'s second leg (AC1, AC3): stopped while one recon fetch is held, the turn is PAUSED
    (interrupted) at the next start, and ResumeTurn re-runs only that fetch and completes it."""
    caplog.set_level(logging.WARNING)
    detail = load_scenario("memory_to_limit").replies[0]
    assert detail["tool"] == "get_container"
    mcp = FakeMcp(make_token())
    mcp.script("get_container", McpReply(detail["result"], hold=anyio.Event()), McpReply(detail["result"]))
    async with Agent(tmp_path, scenario="memory_to_limit", mcp=mcp) as agent:
        agent.llm.script(
            route_reply("investigate", "needs_investigation"),
            call("differential", {"ranked": ["memory-leak", "oom-kill"], "added": []}),
            call("critique", {"refutations": [{"rival": "memory-leak", "test": ""}]}),
            call("critique", {"refutations": []}),
            case_file_writer(),
        )
        cid = await agent.create(context())
        stream = agent.stub.SendMessage(pb.SendMessageRequest(conversation_id=cid, text="Why?"), metadata=AUTH)
        live: list[pb.ConversationEvent] = []
        async for reply in stream:
            live.append(reply.event)
            done = [f for f in of(live, "node_finished") if f.node_id == "fetch"]
            if len(fetches(live)[0]) == 9 and len(done) == 8:
                break
        stream.cancel()
        await anyio.sleep(0.3)  # the finished fetches' pending writes reach the checkpointer
        before = agent.log(cid)
        await agent.restart()
        paused = agent.log(cid)
        got = await agent.conversation(cid)
        await agent.restart()
        again = agent.log(cid)
        turn = await resume(agent, cid)
        after = await until(agent.attach(cid, len(paused) + 1), finished("t1"))
        state = await values(agent, cid)

    assert paused == [*before, paused[-1]] and paused[-1].paused == INTERRUPTED
    assert (got.conversation.open_turn_state, got.turns[0].state) == (pb.TURN_STATE_PAUSED, pb.TURN_STATE_PAUSED)
    assert again == paused
    assert turn.state == pb.TURN_STATE_RUNNING
    assert kinds(after).count("answer_ready") == 1
    assert after[-1].turn_finished.state == pb.TURN_STATE_COMPLETED
    assert "route_chosen" not in kinds(after)
    assert not {s.node_id for s in of(after, "node_started")} & {"route", "frame", "gather"}
    assert len(fetches(after)[0]) == 1
    runs = [s.run_id for s in of(paused + after, "node_started")]
    assert len(runs) == len(set(runs))
    assert of(after, "budget_tick")[0].turn.tool_calls.used >= of(before, "budget_tick")[-1].turn.tool_calls.used
    assert isinstance(state["route"], RouteDecision) and isinstance(state["subject"], Subject)
    assert state["hypotheses"] and all(isinstance(h, HypothesisEntry) for h in state["hypotheses"])
    assert [r.number for r in state["turns"]] == [1] and isinstance(state["turns"][0], TurnRecord)
    assert not [r for r in caplog.records if "unregistered type" in r.getMessage()]


async def test_crash_windows(tmp_path: Path) -> None:
    """T4 (AC3; D11, D36; S09 R7): (a) no checkpoint yet: resume runs the turn fresh; (b) the close is on the thread
    but the log has no AnswerReady: resume sends one and folds no second record; (c) only TurnFinished is missing:
    recovery closes the turn with no Paused."""
    hello = [route_reply("answer", "general"), text("Hello [general].")]
    async with Agent(tmp_path) as agent:
        a, b, c = await agent.create(), await agent.create(), await agent.create()
        for conversation_id in (b, c):
            agent.llm.script(*hello)
            assert (await agent.send(conversation_id, "Hello?"))[-1].turn_finished.state == pb.TURN_STATE_COMPLETED
        digest = agent.runtime.compiled.digest

        def surgery(conn: sqlite3.Connection) -> None:
            agent.append(a, "t1", pb.TurnStarted(number=1, config_digest=digest))
            agent.append(a, "t1", pb.UserMessage(text="Hello?"))
            for conversation_id, removed in ((b, "'answer_ready', 'turn_finished'"), (c, "'turn_finished'")):
                key = (conversation_id,)
                conn.execute(f"DELETE FROM events WHERE conversation_id = ? AND kind IN ({removed})", key)  # noqa: S608
                conn.execute("UPDATE turns SET state = 1, finished_unix_nano = 0 WHERE conversation_id = ?", key)
                conn.execute(
                    "UPDATE conversations SET last_seq = "
                    "(SELECT MAX(seq) FROM events WHERE conversation_id = ?) WHERE conversation_id = ?",
                    (conversation_id, conversation_id),
                )

        await agent.restart(surgery)
        recovered = {x: kinds(agent.log(x))[-1] for x in (a, b, c)}
        posts = len(agent.llm.posts())
        for conversation_id in (a, b):
            agent.llm.script(*hello)
            mark = len(agent.log(conversation_id))
            await resume(agent, conversation_id)
            await until(agent.attach(conversation_id, mark + 1), finished("t1"))
        logs = {x: agent.log(x) for x in (a, b, c)}
        states = {x: ConversationState.model_validate(await values(agent, x)) for x in (a, b, c)}
        new_posts = len(agent.llm.posts()) - posts

    assert recovered == {a: "paused", b: "paused", c: "turn_finished"}
    assert new_posts == 2  # (a)'s fresh run; (b) made no model call
    for conversation_id, log in logs.items():
        assert kinds(log).count("answer_ready") == 1, conversation_id
        assert log[-1].turn_finished.state == pb.TURN_STATE_COMPLETED, conversation_id
        assert [r.number for r in states[conversation_id].turns] == [1], conversation_id
    assert "paused" not in kinds(logs[c])


async def test_plan_pause_resumes(tmp_path: Path) -> None:
    """T5, the *Done when*'s third leg (AC1, AC4; D17; D-268): a plan limit pauses the turn with no TurnFinished; the
    held provider pauses a turn elsewhere at its first model call; ResumeTurn clears the hold and re-runs only the
    interrupted node."""
    async with Agent(tmp_path, plan=True) as agent:
        agent.llm.script(route_reply("answer", "general"), failed(code=LIMIT_CODE))
        first = await agent.create()
        stopped = await agent.send(first, "Hello?")
        status = (await agent.stub.GetProviderStatus(pb.GetProviderStatusRequest(), metadata=AUTH)).status
        with pytest.raises(aio.AioRpcError) as err:
            await agent.send(first, "Again?")
        second = await agent.create()
        elsewhere = await agent.send(second, "Hi?")
        posts = len(agent.llm.posts())
        agent.llm.script(text("Hello [general]."))
        turn = await resume(agent, first)
        after = await until(agent.attach(first, len(stopped) + 1), finished("t1"))
        new = agent.llm.posts()[posts:]

    assert stopped[-1].paused.reason == pb.PAUSE_REASON_PLAN and "turn_finished" not in kinds(stopped)
    assert status.state == pb.PROVIDER_STATE_PAUSED
    assert err.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert elsewhere[-1].paused.reason == pb.PAUSE_REASON_PLAN and "route_chosen" not in kinds(elsewhere)
    assert turn.state == pb.TURN_STATE_RUNNING
    assert after[-1].turn_finished.state == pb.TURN_STATE_COMPLETED and "route_chosen" not in kinds(after)
    assert len(new) == 1 and new[0].json is not None and not new[0].json.get("tools")
