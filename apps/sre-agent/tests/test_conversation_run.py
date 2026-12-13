"""The conversation end to end (spec L2-M3-S09 T1-T8; AC1-AC9; invariant 5): the committed root graph through
`run_turn`, with the fake model and recorded MCP replies, turn after turn on one thread (§6.15). Expected numbers come
from the loaded YAML or module constants (S06 D27)."""

import json
import logging
import re
from pathlib import Path

import pytest
from conftest import Mutate
from conversationkit import (
    Chat,
    TurnTrace,
    block_id,
    case_file_writer,
    dispatch,
    pick,
    route_reply,
    step_reply,
    tool_calls,
)
from differentialkit import data_blocks
from llmfake import Json, Reply, call, computed, text
from mcpfake import CID1, CID2, fixture
from mcpfake import Reply as McpReply
from reconkit import load_scenario

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.conversation.answer import MAX_READ_IDS, METRIC_TEXT, OVER_BUDGET_TEXT, READ_TEXT, WHERE
from sre_agent.conversation.history import SUMMARY_PREFIX
from sre_agent.conversation.lookup import STEP_INVALID_TEXT
from sre_agent.conversation.router import REASON_TEXT
from sre_agent.investigation.state import Subject
from sre_agent.llm import ModelError

pytestmark = pytest.mark.anyio
Q1 = "Why did the api container's memory climb to its limit? CANARY-Q1"
Q2 = "Why was the memory leak ruled out? CANARY-Q2"
Q3 = "Show the incident's memory history again, and the current stats."
LOGS_STEP = "Check the logs at 2026-11-26T09:20:00Z."
INCIDENT_SINCE = "2026-11-26T08:45:00Z"
UNCITED = pb.REJECTION_REASON_UNCITED
_DATA = re.compile(r'<data id="[^"]+">\n.*?\n</data>', re.DOTALL)


def subject() -> Subject:
    return load_scenario("memory_to_limit").subject


def investigation(seen: dict[str, str]) -> list[Reply]:
    """S07 T1's model script behind a router call: one challenge loop, then a writer with one unknown id."""
    return [
        route_reply("investigate", "needs_investigation"),
        call("differential", {"ranked": ["memory-leak", "oom-kill"], "added": []}),
        call("critique", {"refutations": [{"rival": "memory-leak", "test": ""}]}),
        call("critique", {"refutations": []}),
        case_file_writer([("It was OOM-killed CANARY-C1.", ["e999"])], [LOGS_STEP], seen),
    ]


def newest(chat: Chat, tool: str) -> str:
    return [i for i, ev in chat.scope.ledger.items() if ev.tool == tool][-1]


def completed(trace: TurnTrace, route: str) -> None:
    assert trace.error is None, trace.error
    assert trace.outcome is not None
    assert (trace.outcome.state, trace.outcome.route) == (pb.TURN_STATE_COMPLETED, route)


def answer_last(trace: TurnTrace) -> pb.AnswerReady:
    kinds = trace.events.kinds()
    assert kinds.count("AnswerReady") == 1 and kinds[-1] == "AnswerReady", kinds
    return trace.of(pb.AnswerReady)[0]


async def test_three_turn_conversation(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T1, the *Done when*'s legs 1, 2 and 4 (AC1-AC3, AC5, AC6, AC9): investigate, answer and lookup as scripted;
    the follow-ups make no request for what the ledger holds; an uncited claim drops in every turn."""
    caplog.set_level(logging.INFO)
    seen: dict[str, str] = {}
    async with Chat(tmp_path, target=subject()) as chat:
        chat.llm.script(*investigation(seen))
        t1 = await chat.turn(Q1)

        def cite_near_limit(body: Json) -> Reply:
            return text(
                f"Memory neared its limit [{block_id(body, 'memory.near_limit |')}]. It restarted at 09:31 CANARY-A2."
            )

        chat.llm.script(route_reply("answer", "held"), computed(cite_near_limit))
        t2 = await chat.turn(Q2)

        history = next(
            c
            for c in tool_calls(t1.events)
            if c.tool == "get_container_stats_history" and json.loads(c.arguments_json)["since"] == INCIDENT_SINCE
        )
        (read1,) = [r for r in t1.of(pb.ToolResult) if r.call_id == history.call_id]

        def cite_stats(body: Json) -> Reply:
            return text(f"The current stats were read [{newest(chat, 'get_container_stats')}]. It peaked at 97.7%.")

        chat.llm.script(
            route_reply("lookup", "quick_lookup"),
            step_reply(
                pick("get_container_stats_history", **json.loads(history.arguments_json)),
                pick("get_container_stats", container=CID1, host="host_01"),
            ),
            step_reply(),
            computed(cite_stats),
        )
        t3 = await chat.turn(Q3)
        state = await chat.state()
        ledger = chat.scope.ledger

    # turn 1: investigate, the case file's drops before it, then CaseFileReady, Finished and AnswerReady last
    completed(t1, "investigate")
    assert t1.events[0] == pb.RouteChosen(route=pb.ROUTE_INVESTIGATE, reason=REASON_TEXT["needs_investigation"])
    assert len(t1.of(pb.RouteChosen)) == 1
    kinds = t1.events.kinds()
    drops = [i for i, k in enumerate(kinds) if k == "ClaimRejected"]
    assert {e.reason for e in t1.of(pb.ClaimRejected)} >= {pb.REJECTION_REASON_UNKNOWN_EVIDENCE, UNCITED}
    assert max(drops) < kinds.index("CaseFileReady")
    assert kinds[-3:] == ["CaseFileReady", "Finished", "AnswerReady"]
    ready1 = answer_last(t1)
    verdict = ready1.segments[0]
    assert not verdict.general and verdict.evidence_ids and set(verdict.evidence_ids) <= set(ledger)
    assert pb.AnswerSegment(text=f"{seen['t']} {seen['valid']}", evidence_ids=[seen["n"]]) in ready1.segments
    assert not any("CANARY-C1" in s.text for s in ready1.segments)
    assert t1.requests > 0

    # turn 2: answer from the thread, no MCP request; the unmarked sentence drops after the deltas
    completed(t2, "answer")
    assert t2.requests == 0
    assert t2.events[0] == pb.RouteChosen(route=pb.ROUTE_ANSWER, reason=REASON_TEXT["held"])
    kinds = t2.events.kinds()
    assert kinds.index("AnswerDelta") < kinds.index("ClaimRejected")
    assert [(e.reason, e.claim) for e in t2.of(pb.ClaimRejected)] == [(UNCITED, "It restarted at 09:31 CANARY-A2.")]
    assert list(answer_last(t2).segments) == [
        pb.AnswerSegment(text="Memory neared its limit.", evidence_ids=[seen["n"]])
    ]
    writer = t2.posts[1]
    assert {"case-1", seen["n"]} <= set(data_blocks(writer))
    user, assistant = writer["input"][:2]
    assert (user["role"], user["content"]) == ("user", Q1)
    assert assistant["role"] == "assistant" and assistant["content"].startswith(f"{verdict.text} [")

    # turn 3: lookup; the incident's history is served cached with turn 1's ids, the current stats are one request
    completed(t3, "lookup")
    assert t3.requests == 1
    (again,) = [c for c in tool_calls(t3.events) if c.tool == "get_container_stats_history"]
    (read3,) = [r for r in t3.of(pb.ToolResult) if r.call_id == again.call_id]
    assert read3.cached and list(read3.evidence_ids) == list(read1.evidence_ids)
    assert [(e.reason, e.claim) for e in t3.of(pb.ClaimRejected)] == [(UNCITED, "It peaked at 97.7%.")]
    answer_last(t3)

    # the thread, and the logs: ids, turn numbers and counts only
    assert [r.route for r in state.turns] == ["investigate", "answer", "lookup"]
    assert len(state.case_files) == 1
    messages = [rec.getMessage() for rec in caplog.records if rec.name == "sre_agent"]
    for prefix in ("route conv-s09 turn", "answer conv-s09 turn", "lookup conv-s09 turn", "brief conv-s09 turn"):
        assert any(m.startswith(prefix) for m in messages), prefix
    assert sum(m.startswith("turn conv-s09 ") for m in messages) == 3
    texts = [s.text for t in (t1, t2, t3) for s in answer_last(t).segments]
    for m in messages:
        assert "CANARY-" not in m, m
        for private in (Q2, Q3, *texts):
            assert private not in m, m


async def test_free_question_names_what_it_looked_at(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T2, the *Done when*'s third leg (AC1, AC4, AC7, AC9): a free question's lookup lists the containers, reads one,
    and ends with the cited looked-at segment; container names reach the model only inside data blocks."""
    caplog.set_level(logging.INFO)
    listing = json.loads(json.dumps(fixture("list_containers.degraded")).replace('"worker"', '"worker-canary-n"'))
    async with Chat(tmp_path, target=None, scenario=None) as chat:
        chat.mcp.script("list_containers", McpReply(listing))

        def cite_stats(body: Json) -> Reply:
            return text(f"The api container's stats were read [{newest(chat, 'get_container_stats')}].")

        chat.llm.script(
            route_reply("lookup", "quick_lookup"),
            step_reply(pick("list_containers")),
            step_reply(pick("get_container_stats", container=CID1, host="host_01")),
            step_reply(),
            computed(cite_stats),
        )
        trace = await chat.turn("Which containers run on central, and is api healthy?")
        state = await chat.state()
        inventory, stats = newest(chat, "list_containers"), newest(chat, "get_container_stats")

    completed(trace, "lookup")
    assert trace.requests == 2
    # Owner change 2026-11-29: Python's segments follow the model's text after a blank line, kept at the claim's head.
    assert answer_last(trace).segments[-1] == pb.AnswerSegment(
        text="\n\nLooked at api on central, worker-canary-n on central.", evidence_ids=[inventory, stats]
    )
    assert [(s.container_id, s.name, s.host_name) for s in state.seen] == [
        (CID1, "api", "central"),
        (CID2, "worker-canary-n", "central"),
    ]
    assert len(trace.posts) == 5
    for body in trace.posts:
        assert "worker-canary-n" not in body["instructions"]
        for item in body["input"]:
            assert "worker-canary-n" not in _DATA.sub("", item["content"])
    assert all("containers" in data_blocks(body) for body in trace.posts[2:4])
    assert not any("worker-canary-n" in r.getMessage() for r in caplog.records if r.name == "sre_agent")


async def test_history_stays_within_bound_after_20_turns(tmp_path: Path, mutate: Mutate) -> None:
    """T3, the *Done when*'s fifth leg (AC1, AC2, AC7; invariant 5): after 20 turns every request carries the bounded
    summary, the last `history.turns` turns and the new message, and nothing older."""

    def edit(config: Path) -> None:
        mutate(config, "agent.yaml", "summary_chars: 4000", "summary_chars: 400")

    traces: list[TurnTrace] = []
    async with Chat(tmp_path, target=None, scenario=None, edit=edit) as chat:
        h = chat.loaded.agent.conversation.history
        for i in range(1, 21):
            chat.llm.script(route_reply("answer", "general"), text(f"Reply {i:02} CANARY-R{i:02} [general]."))
            traces.append(await chat.turn(f"Question {i:02} CANARY-M{i:02}"))
        state = await chat.state()

    assert all(t.outcome is not None and t.outcome.state == pb.TURN_STATE_COMPLETED for t in traces)
    assert len(traces[-1].posts) == 2
    for body in traces[-1].posts:
        summary, *pairs, current = body["input"]
        assert summary["role"] == "assistant" and summary["content"].startswith(SUMMARY_PREFIX)
        assert len(summary["content"]) <= len(SUMMARY_PREFIX) + h.summary_chars
        assert f"CANARY-M{19 - h.turns:02}" in summary["content"]
        assert [p["role"] for p in pairs] == ["user", "assistant"] * h.turns
        assert all(len(p["content"]) <= h.turn_chars for p in pairs)
        assert [p["content"] for p in pairs[::2]] == [
            f"Question {i:02} CANARY-M{i:02}" for i in range(20 - h.turns, 20)
        ]
        assert (current["role"], current["content"]) == ("user", "Question 20 CANARY-M20")
        assert "CANARY-M01" not in json.dumps(body)
    assert len(state.turns) == h.turns and len(state.summary) <= h.summary_chars


async def test_follow_up_extends_the_investigation(tmp_path: Path) -> None:
    """T4 (AC5, AC2; D12): a follow-up investigation of the same container extends the first: every read it repeats is
    served from the cache, the carried challenges are not raised again, and a second case file joins the history."""
    async with Chat(tmp_path, target=subject()) as chat:
        chat.llm.script(*investigation({}))
        t1 = await chat.turn(Q1)
        follow = dispatch(
            differential=call("differential", {"ranked": ["memory-leak", "oom-kill"], "added": []}),
            critique=call("critique", {"refutations": []}),
            case_file=case_file_writer(),
        )
        chat.llm.script(route_reply("investigate", "needs_investigation"), *[follow] * 8)
        t2 = await chat.turn("Could it be the redeploy instead?")
        state = await chat.state()

    completed(t1, "investigate")
    completed(t2, "investigate")
    assert t2.events[0] == pb.RouteChosen(route=pb.ROUTE_INVESTIGATE, reason=REASON_TEXT["extends"])
    earlier = {(c.tool, c.arguments_json) for c in tool_calls(t1.events)}
    recon = {(c.tool, c.arguments_json) for c in tool_calls(t1.events) if c.node_id == "fetch"}
    results = {r.call_id: r for r in t2.of(pb.ToolResult)}
    twins = [c for c in tool_calls(t2.events) if (c.tool, c.arguments_json) in earlier]
    assert all(results[c.call_id].cached for c in twins)
    assert len(recon) == 9 and recon <= {(c.tool, c.arguments_json) for c in twins}
    assert t2.requests == len(tool_calls(t2.events)) - len(twins)
    raised = {(c.hypothesis_id, c.text) for c in t1.of(pb.SkepticChallenge)}
    assert raised and not raised & {(c.hypothesis_id, c.text) for c in t2.of(pb.SkepticChallenge)}
    assert len(state.case_files) == 2
    for t in (t1, t2):
        kinds = t.events.kinds()
        assert kinds.index("CaseFileReady") < kinds.index("AnswerReady")


@pytest.mark.parametrize("row", ["lookup_tools", "investigate_models", "router_conversation"])
async def test_over_budget(tmp_path: Path, mutate: Mutate, row: str) -> None:
    """T5-T7 (AC8, AC6): a budget reached by a lookup read, inside the investigation or by the router ends the turn
    OVER_BUDGET with one AnswerReady that says so in a general segment, recorded in history."""
    edits = {
        "lookup_tools": [("turn: {tool_calls: 40,", "turn: {tool_calls: 1,")],
        "investigate_models": [("model_calls: 20,", "model_calls: 3,")],
        "router_conversation": [("model_calls: 20,", "model_calls: 2,"), ("model_calls: 200,", "model_calls: 2,")],
    }[row]

    def edit(config: Path) -> None:
        for old, new in edits:
            mutate(config, "agent.yaml", old, new)

    async with Chat(tmp_path, target=subject(), edit=edit) as chat:
        if row == "lookup_tools":
            chat.llm.script(
                route_reply("lookup", "quick_lookup"),
                step_reply(
                    pick("get_container_stats", container=CID1, host="host_01"),
                    pick("get_container", container=CID1, host="host_01"),
                ),
                text("The reads stopped early [general]."),
            )
            limit = "turn.tool_calls"
        elif row == "investigate_models":
            writer = dispatch(
                differential=call("differential", {"ranked": ["memory-leak", "oom-kill"], "added": []}),
                critique=call("critique", {"refutations": []}),
                case_file=case_file_writer(),
            )
            chat.llm.script(route_reply("investigate", "needs_investigation"), *[writer] * 4)
            limit = "turn.model_calls"
        else:
            chat.llm.script(route_reply("answer", "general"), text("Hello [general]."))
            completed(await chat.turn("Hello?"), "answer")
            limit = "conversation.model_calls"
        trace = await chat.turn(Q1)
        state = await chat.state()
        snapshot = await chat.snapshot()
        ledger_ids = list(chat.scope.ledger)

    assert trace.error is None, trace.error
    assert trace.outcome is not None
    assert (trace.outcome.state, trace.outcome.limit) == (pb.TURN_STATE_OVER_BUDGET, limit)
    # Owner change 2026-11-29: after the model's text Python's segments open a paragraph, so a text may start with
    # the blank line; the checks below compare the texts without it.
    segments = [
        pb.AnswerSegment(text=s.text.lstrip("\n"), evidence_ids=s.evidence_ids, general=s.general)
        for s in answer_last(trace).segments
    ]
    where, _, metric = limit.partition(".")
    notice = pb.AnswerSegment(text=OVER_BUDGET_TEXT.format(where=WHERE[where], what=METRIC_TEXT[metric]), general=True)
    assert notice in segments
    assert state.turns[-1].over_budget and snapshot.next == ()
    if row == "lookup_tools":
        assert [c.tool for c in tool_calls(trace.events)] == ["get_container_stats"]
        assert segments.index(pb.AnswerSegment(text="The reads stopped early.", general=True)) < segments.index(notice)
    elif row == "investigate_models":
        assert not trace.of(pb.CaseFileReady) and not trace.of(pb.Finished)
        assert pb.AnswerSegment(text=READ_TEXT, evidence_ids=ledger_ids[:MAX_READ_IDS]) in segments
    else:
        assert trace.posts == []
        assert trace.events[0] == pb.RouteChosen(route=pb.ROUTE_ANSWER, reason=REASON_TEXT["over_budget"])


async def test_model_error_fails_the_turn(tmp_path: Path) -> None:
    """T8 (AC9; D14, D24): a router ModelError propagates out of run_turn with its ticks flushed, no RouteChosen, no
    AnswerReady and no history record; the scope's turn is closed and the next turn completes."""
    async with Chat(tmp_path, target=None, scenario=None) as chat:
        bad = route_reply("fly", "held")
        chat.llm.script(bad, bad)
        failed = await chat.turn("Take me somewhere.")
        turn_closed = chat.scope.turn_id is None
        chat.llm.script(route_reply("answer", "general"), text("Hello [general]."))
        after = await chat.turn("Hello?")
        state = await chat.state()

    assert isinstance(failed.error, ModelError) and failed.error.reason == "invalid_result"
    assert failed.events.kinds() == ["BudgetTick", "BudgetTick"]
    assert turn_closed
    completed(after, "answer")
    assert [r.number for r in state.turns] == [2]


async def test_invalid_lookup_step_answers_with_what_it_read(tmp_path: Path) -> None:
    """Owner hotfix 2026-11-29 (D-281 amended): a lookup step still invalid after its retry ends the reads, not the
    turn. The retry's note names the bad pick's own field, never its value; the model answers from what was read, told
    the reads stopped early; a general notice says so; the turn completes and joins the history."""
    extra = {**pick("get_container", container=CID1, host="host_01"), "url": "https://example.com/CANARY-U"}
    bad = call("lookup_step", {"calls": [extra]})
    async with Chat(tmp_path, target=subject()) as chat:

        def cite_stats(body: Json) -> Reply:
            return text(f"The current stats were read [{newest(chat, 'get_container_stats')}].")

        chat.llm.script(
            route_reply("lookup", "quick_lookup"),
            step_reply(pick("get_container_stats", container=CID1, host="host_01")),
            bad,
            bad,
            computed(cite_stats),
        )
        trace = await chat.turn("Look for any URLs and evaluate them.")
        state = await chat.state()
        stats = newest(chat, "get_container_stats")

    completed(trace, "lookup")
    assert [c.tool for c in tool_calls(trace.events)] == ["get_container_stats"]
    assert len(trace.posts) == 5
    note = trace.posts[3]["input"][-1]
    assert note["role"] == "developer" and "(calls.0.get_container.url: extra_forbidden)" in note["content"]
    assert "CANARY-U" not in note["content"]
    assert "The reads stopped early" in trace.posts[4]["instructions"]
    assert "The reads stopped early" not in trace.posts[2]["instructions"]
    segments = [
        pb.AnswerSegment(text=s.text.lstrip("\n"), evidence_ids=s.evidence_ids, general=s.general)
        for s in answer_last(trace).segments
    ]
    assert segments == [
        pb.AnswerSegment(text="The current stats were read.", evidence_ids=[stats]),
        pb.AnswerSegment(text=STEP_INVALID_TEXT, general=True),
    ]
    assert [r.route for r in state.turns] == ["lookup"]
