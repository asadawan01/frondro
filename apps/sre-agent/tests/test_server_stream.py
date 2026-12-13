"""The event stream (spec L2-M3-S08 T1, T2, T10; AC1, AC2, AC7, AC8): a live SendMessage, a live Attach, a later
Attach and the stored log are one sequence; Attach replays from any seq; a stream that falls behind its bounded buffer
ends RESOURCE_EXHAUSTED naming the seq to re-attach from, and the turn is unaffected. Expected numbers come from the
loaded YAML or module constants (gotcha 16)."""

import logging
import time
from pathlib import Path

import anyio
import grpc
import pytest
from conftest import Mutate
from conversationkit import block_id, case_file_writer, route_reply
from grpc import aio
from llmfake import Json, Reply, call, computed, text
from reconkit import load_scenario
from serverkit import AUTH, Agent, ScriptedRunner, answered, emit, finished, gate, kinds, of, until

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent import heartbeat
from sre_agent.server.order import TurnOrder
from sre_agent.server.store import title_of

pytestmark = pytest.mark.anyio
Q1 = "Why did the api container's memory climb to its limit?\nCANARY-Q1 second line"
Q2 = "Why was the memory leak ruled out? CANARY-Q2"


def context() -> pb.ConversationContext:
    s = load_scenario("memory_to_limit").subject
    return pb.ConversationContext(
        container=pb.ContainerRef(host_id=s.host_id, container_id=s.container_id),
        range=pb.TimeRange(start_unix_nano=s.start_unix_nano, end_unix_nano=s.end_unix_nano),
    )


async def refused(call: object) -> tuple[grpc.StatusCode, str]:
    with pytest.raises(aio.AioRpcError) as err:
        async for _ in call:  # type: ignore[attr-defined]
            pass
    return err.value.code(), err.value.details() or ""


async def test_replay_equals_live(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T1, the *Done when*'s first leg (AC1, AC2, AC8): an investigation then an answer follow-up, on the real graph."""
    caplog.set_level(logging.INFO)

    def cite_near_limit(body: Json) -> Reply:
        return text(f"Memory neared its limit [{block_id(body, 'memory.near_limit |')}].")

    async with Agent(tmp_path, scenario="memory_to_limit") as agent:
        agent.llm.script(
            route_reply("investigate", "needs_investigation"),
            call("differential", {"ranked": ["memory-leak", "oom-kill"], "added": []}),
            call("critique", {"refutations": [{"rival": "memory-leak", "test": ""}]}),
            call("critique", {"refutations": []}),
            case_file_writer(),
            route_reply("answer", "held"),
            computed(cite_near_limit),
        )
        cid = await agent.create(context())
        attached: list[pb.ConversationEvent] = []

        async def follow() -> None:
            attached.extend(await until(agent.attach(cid), finished("t2")))

        async with anyio.create_task_group() as tg:
            tg.start_soon(follow)
            sent = await agent.send(cid, Q1)
            sent += await agent.send(cid, Q2)
        later = await until(agent.attach(cid), finished("t2"))
        stored = agent.log(cid)
        got = await agent.conversation(cid)
        graph = (await agent.stub.GetGraph(pb.GetGraphRequest(), metadata=AUTH)).graph
        prompts, models = agent.runtime.loaded.prompts, agent.loaded.agent.providers.openai_api_key.models
        fresh = heartbeat.stale_reason(agent.state_dir, time.time())

    # (a) one sequence, and (b) gapless and in order per turn
    assert sent == attached == later == stored
    assert [e.seq for e in stored] == list(range(1, len(stored) + 1))
    for turn_id in ("t1", "t2"):
        TurnOrder.fold(e for e in stored if e.turn_id == turn_id)
    # (c) the rows
    conv = got.conversation
    assert (conv.last_seq, conv.updated_unix_nano, conv.title) == (len(stored), stored[-1].time_unix_nano, title_of(Q1))
    assert conv.open_turn_state == pb.TURN_STATE_UNSPECIFIED
    assert [(t.turn_id, t.route, t.state) for t in got.turns] == [
        ("t1", pb.ROUTE_INVESTIGATE, pb.TURN_STATE_COMPLETED),
        ("t2", pb.ROUTE_ANSWER, pb.TURN_STATE_COMPLETED),
    ]
    assert [t.first_seq for t in got.turns] == [e.seq for e in stored if e.HasField("turn_started")]
    # (d) node runs
    started, ended = of(stored, "node_started"), of(stored, "node_finished")
    assert {s.node_id for s in started} <= {n.node_id for n in graph.nodes}
    runs = [s.run_id for s in started]
    assert len(runs) == len(set(runs)) and len({f.run_id for f in ended}) == len(ended) <= len(runs)
    assert len([s for s in started if s.node_id == "fetch"]) == 9
    (differential,) = [f for f in ended if f.node_id == "differential"]
    assert (differential.tokens, differential.model_id) == (15, models["reasoner"])
    assert differential.prompt_hash == prompts.hash("differential.j2")
    (frame,) = [f for f in ended if f.node_id == "frame"]
    assert (frame.tokens, frame.model_id, frame.prompt_hash) == (0, "", "")
    # (e) logs carry ids and counts only; (f) the heartbeat ran on the server's loop
    excerpts = [e.evidence.excerpt for e in of(stored, "evidence_added") if len(e.evidence.excerpt) > 16]
    for record in caplog.records:
        message = record.getMessage()
        assert "CANARY-" not in message and Q1 not in message
        assert not any(x in message for x in excerpts), message
    assert fresh is None


async def test_attach_from_seq(tmp_path: Path) -> None:
    """T2 (AC2): from_seq 0 and 1 replay everything, k exactly seq >= k, last + 1 only what follows; last + 2 is
    OUT_OF_RANGE and an unknown conversation NOT_FOUND."""
    async with Agent(tmp_path, runner=ScriptedRunner()) as agent:
        cid = await agent.create()
        await agent.send(cid, "first")
        last = (await agent.conversation(cid)).conversation.last_seq
        for from_seq, first in ((0, 1), (1, 1), (3, 3)):
            got = await until(agent.attach(cid, from_seq), finished("t1"))
            assert [e.seq for e in got] == list(range(first, last + 1)), from_seq
        assert (await refused(agent.attach(cid, last + 2)))[0] == grpc.StatusCode.OUT_OF_RANGE
        assert (await refused(agent.attach("0" * 32)))[0] == grpc.StatusCode.NOT_FOUND
        tail: list[pb.ConversationEvent] = []

        async def follow() -> None:
            tail.extend(await until(agent.attach(cid, last + 1), finished("t2")))

        async with anyio.create_task_group() as tg:
            tg.start_soon(follow)
            await anyio.sleep(0.05)
            second = await agent.send(cid, "second")
        assert tail == second and tail[0].seq == last + 1


async def test_subscriber_lag(tmp_path: Path, mutate: Mutate) -> None:
    """T10 (AC7; D15; invariant 5): a burst past `subscriber_buffer` ends an Attach and a SendMessage reader
    RESOURCE_EXHAUSTED naming seq s; Attach(s) continues with no gap; each turn completes."""

    def edit(config: Path) -> None:
        mutate(config, "agent.yaml", "subscriber_buffer: 1024", "subscriber_buffer: 16")

    runner = ScriptedRunner()
    async with Agent(tmp_path, edit=edit, runner=runner) as agent:
        buffer = agent.runtime.host.bounds.subscriber_buffer
        burst = [emit(pb.BudgetTick()) for _ in range(3 * buffer)]
        cid = await agent.create()
        for row in ("attach", "send"):
            release = anyio.Event()
            runner.script(gate(release), *answered(*burst))
            turn_id = "t1" if row == "attach" else "t2"
            received: list[pb.ConversationEvent] = []
            if row == "attach":
                send = agent.stub.SendMessage(pb.SendMessageRequest(conversation_id=cid, text="go"), metadata=AUTH)
                stream = agent.attach(cid)
            else:
                stream = agent.stub.SendMessage(pb.SendMessageRequest(conversation_id=cid, text="go"), metadata=AUTH)
            with pytest.raises(aio.AioRpcError) as err:
                async for reply in stream:
                    received.append(reply.event)
                    if reply.event.HasField("user_message"):
                        release.set()
            assert err.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED, row
            s = received[-1].seq + 1
            assert f"buffer of {buffer} events; re-attach from seq {s}" in (err.value.details() or ""), row
            rest = await until(agent.attach(cid, s), finished(turn_id))
            whole = [e for e in received + rest if e.turn_id == turn_id]
            assert [e.seq for e in whole] == list(range(whole[0].seq, whole[-1].seq + 1)), row
            assert kinds(whole)[-1] == "turn_finished"
            assert (await agent.turn(cid, turn_id)).state == pb.TURN_STATE_COMPLETED
            if row == "attach":
                send.cancel()
