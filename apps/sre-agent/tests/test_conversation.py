"""The conversation layer's pure parts (spec L2-M3-S09 T9-T20; AC2-AC5, AC7; invariant 5): the route guards, the
bounded history and evidence, the lookup's picks, inventory and looked-at, the brief, and the scope's rebuild."""

from collections.abc import Sequence

import pytest
from conversationkit import pick
from mcpfake import CID1, CID2, fixture
from pydantic import ValidationError
from reconkit import INCIDENT, NOW, S, ns, subject_of

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.claims import Claim, check_claims, parse_answer, specifics, verify_answer
from sre_agent.config.models import AgentConfig, EvidenceItems, HistoryBounds
from sre_agent.conversation.answer import MAX_BRIEF_IDS, NEEDS_CONTAINER_NOTICE, RANGE_NOTICE, brief_draft, compose
from sre_agent.conversation.history import (
    CASE_BLOCK_CHARS,
    MAX_CASE_FILES,
    NO_ANSWER,
    SUMMARY_PREFIX,
    case_blocks,
    cited_ids,
    evidence_items,
    fold,
    history_items,
    record_of,
    render_answer,
    request_input,
    summary_line,
)
from sre_agent.conversation.inventory import (
    MAX_LOOKED_AT,
    MAX_SEEN,
    looked_at_segment,
    merge_seen,
    offered_containers,
    seen_from,
)
from sre_agent.conversation.lookup import MAX_ERROR_CHARS, LookupStep, error_block, offered_tools, sanitize_picks
from sre_agent.conversation.router import FREE_WINDOW_S, REASON_TEXT, Resolution, RouteChoice, resolve_route
from sre_agent.conversation.runner import rebuild_scope
from sre_agent.conversation.state import ConversationState, RouteDecision, Seen, TurnRecord
from sre_agent.gateway import ToolReply
from sre_agent.investigation.skeptic import support_ids
from sre_agent.investigation.state import CaseEntry, CaseFileData, CaseRejected, Contribution, Subject
from sre_agent.llm.request import DataBlock, DataMessage, InputMessage, function_tool, validation_problems

NOW_NS = ns(NOW)
TARGET = subject_of(*INCIDENT)
SEEN = [
    Seen(host_id="host_01", host_name="central", container_id=CID1, name="api", state="running"),
    Seen(host_id="host_01", host_name="central", container_id=CID2, name="worker", state="running"),
]
OFFERED = offered_containers(SEEN)  # k1: api, k2: worker
EARLIER = subject_of(*INCIDENT).model_copy(update={"container_id": CID2})
FREE = Subject(host_id="host_01", container_id=CID2, start_unix_nano=NOW_NS - FREE_WINDOW_S * S, end_unix_nano=NOW_NS)
SOON = Subject(host_id="host_01", container_id=CID1, start_unix_nano=NOW_NS + 180 * S, end_unix_nano=NOW_NS + 240 * S)


def choice(route: str, reason: str, container: str = "") -> RouteChoice:
    return RouteChoice.model_validate({"route": route, "reason": reason, "container": container})


def decided(outcome: str, reason: str, subject: Subject | None = None, *notices: str) -> Resolution:
    return Resolution(RouteDecision.model_validate({"outcome": outcome, "reason": reason}), subject, notices)


def investigate(key: str = "") -> RouteChoice:
    return choice("investigate", "needs_investigation", key)


RouteCall = tuple[RouteChoice, Subject | None, list[tuple[str, Seen]], Subject | None, int]
ROUTE_ROWS: dict[str, list[tuple[RouteCall, Resolution]]] = {
    "container_scope": [
        ((investigate("k9"), TARGET, [], None, 0), decided("investigate", "needs_investigation", TARGET)),
        ((investigate(), TARGET, [], TARGET, 1), decided("investigate", "extends", TARGET)),
    ],
    "free_seen": [
        ((investigate("k2"), None, OFFERED, None, 0), decided("investigate", "needs_investigation", FREE)),
        ((investigate("k2"), None, OFFERED, EARLIER, 0), decided("investigate", "needs_investigation", EARLIER)),
    ],
    "free_unknown": [
        ((investigate(key), None, OFFERED, None, 0), decided("lookup", "needs_container", None, NEEDS_CONTAINER_NOTICE))
        for key in ("", "k99")
    ],
    "range_too_short": [
        ((investigate(), SOON, [], None, 0), decided("answer", "range_too_short", None, RANGE_NOTICE)),
    ],
    "reason_fix": [
        ((choice("answer", "needs_investigation"), TARGET, [], None, 0), decided("answer", "held")),
        ((choice("lookup", "general"), None, OFFERED, None, 0), decided("lookup", "quick_lookup")),
    ],
}


@pytest.mark.parametrize("row", list(ROUTE_ROWS))
def test_resolve_route(row: str) -> None:
    """T9-T13 (AC3; D4, D11, D12, D29): the reason is corrected, the subject resolved or the route downgraded with a
    trusted notice, and a same-container follow-up extends; no reason text or notice holds a checkable token."""
    for (c, target, offered, previous, case_files), expected in ROUTE_ROWS[row]:
        assert resolve_route(c, target, offered, previous, case_files, NOW_NS) == expected
    for text in (*REASON_TEXT.values(), NEEDS_CONTAINER_NOTICE, RANGE_NOTICE):
        assert specifics(text).empty, text


def record(number: int, message: str, *claims: Claim, over_budget: bool = False) -> TurnRecord:
    return TurnRecord(number=number, route="answer", message=message, answer=list(claims), over_budget=over_budget)


def general(text: str) -> Claim:
    return Claim(text=text, evidence_ids=[], general=True)


@pytest.mark.parametrize("row", ["fold", "input"])
def test_history(row: str) -> None:
    """T14-T15 (AC2, AC7; D8, D9; invariant 5): the window keeps the last turns, the summary its newest folded lines
    within its bound, every message within turn_chars; a request is summary, pairs, data, then the message."""
    if row == "fold":
        records = [record(i, f"Question {i} " + "x" * 90, general(f"Reply {i}")) for i in range(1, 6)]
        line = len(summary_line(records[0]))
        h = HistoryBounds(turns=2, turn_chars=200, summary_chars=2 * line + 1)
        turns: list[TurnRecord] = []
        summary = ""
        for r in records:
            turns, summary = fold(turns, summary, r, h)
        assert turns == records[-2:]
        assert summary.splitlines() == [summary_line(records[1]), summary_line(records[2])]
        long = record(1, "q" * 500, general("a" * 500))
        assert (
            fold([long], "", records[1], HistoryBounds(turns=1, turn_chars=200, summary_chars=200))[1]
            == (summary_line(long)[:200])
        )
        state = ConversationState(
            number=3, message="m" * 250, route=RouteDecision(outcome="lookup", reason="quick_lookup")
        )
        short, long_claim = Claim(text="s" * 100, evidence_ids=["e1"]), Claim(text="l" * 150, evidence_ids=["e2"])
        kept = record_of(state, [short, long_claim], "", h)
        assert (kept.number, kept.route, kept.message, kept.answer) == (3, "lookup", "m" * 200, [short])
        cut = record_of(state, [Claim(text="c" * 300, evidence_ids=["e1"])], "turn.tool_calls", h)
        assert len(render_answer(cut.answer)) == h.turn_chars and cut.answer[0].evidence_ids == ["e1"]
        assert cut.over_budget and summary_line(cut).endswith(" (stopped at a budget)")
    else:
        h = HistoryBounds(turns=2, turn_chars=200, summary_chars=200)
        turns = [record(1, "first", general("one")), record(2, "second")]
        blocks = [DataBlock("e1", "data")]
        items = request_input(history_items(turns, "#0 line", h), blocks, "now?", h.turn_chars)
        assert [(i.role if isinstance(i, InputMessage) else "data") for i in items] == [
            "assistant",
            "user",
            "assistant",
            "user",
            "assistant",
            "data",
            "user",
        ]
        assert items[0] == InputMessage("assistant", SUMMARY_PREFIX + "#0 line")
        assert items[4] == InputMessage("assistant", NO_ANSWER) and items[-1] == InputMessage("user", "now?")
        assert isinstance(items[5], DataMessage) and list(items[5].blocks) == blocks
        bare = request_input(history_items(turns, "", h), [], "now?", h.turn_chars)
        assert bare[0] == InputMessage("user", "first") and not any(isinstance(i, DataMessage) for i in bare)


def evidence(n: int, *, container: str = "", tool: str = "get_container_stats", signal: str = "") -> pb.Evidence:
    ev = pb.Evidence(evidence_id=f"e{n}", tool="" if signal else tool, signal=signal, excerpt="x" * 300)
    if container:
        ev.container.CopyFrom(pb.ContainerRef(host_id="host_01", container_id=container))
    return ev


def case(timeline: Sequence[str], rejected: Sequence[str] = (), text: str = "t") -> CaseFileData:
    return CaseFileData(
        inconclusive=False,
        verdict="Killed at its memory limit",
        hypothesis_id="oom-kill",
        confidence=0.8,
        timeline=[CaseEntry(time_unix_nano=TARGET.start_unix_nano, text=text, evidence_ids=[i]) for i in timeline],
        rejected=[CaseRejected(hypothesis_id="memory-leak", reason="flat", evidence_ids=[i]) for i in rejected],
        blind_spot_gap_ids=[],
        next_steps=[],
        settle_with="",
    )


def test_evidence_items() -> None:
    """T16 (AC7; D8; invariant 5): at most `items` compact records, the preferred first then the newest, in ledger
    order and within `item_chars`; cited ids by priority; at most MAX_CASE_FILES case blocks of bounded size."""
    ledger = {f"e{i}": evidence(i, container=CID1 if i % 2 else "", tool="get_container_stats") for i in range(1, 30)}
    ledger["e30"] = evidence(30, signal="memory.near_limit")
    e = EvidenceItems(items=5, item_chars=100)
    blocks = evidence_items(ledger, ["e3", "e9", "e3"], e)
    assert [b.id for b in blocks] == ["e3", "e9", "e28", "e29", "e30"]
    assert all(len(b.text) <= e.item_chars for b in blocks)
    assert blocks[0].text.startswith(f"get_container_stats | {CID1[:12]} | no time | x")
    assert blocks[2].text.startswith("get_container_stats | - | ")
    assert blocks[4].text.startswith("memory.near_limit | - | ")
    turns = [
        record(1, "a", Claim(text="x", evidence_ids=["e1", "e2"])),
        record(2, "b", Claim(text="y", evidence_ids=["e5"])),
    ]
    assert cited_ids(turns, [case(["e7"]), case(["e8"], ["e9", "e5"])]) == ["e5", "e1", "e2", "e8", "e9"]
    many = [case([f"e{i}"] * 40, text="z" * 120) for i in range(1, MAX_CASE_FILES + 2)]
    kept = case_blocks(many)
    assert [b.id for b in kept] == [f"case-{k}" for k in range(1, MAX_CASE_FILES + 1)]
    assert all(len(b.text) == CASE_BLOCK_CHARS for b in kept) and "[e2]" in kept[0].text


def test_sanitize_picks() -> None:
    """T17 (AC4; D5, D6): unoffered tools and picks past the per-step cap are refused, a repeated read is dropped,
    `None` arguments are left out; a failed read becomes a data block; a pick with an extra key does not validate."""
    offered = offered_tools({"get_container": {}, "get_container_stats": {}, "list_hosts": {}})
    step = LookupStep.model_validate(
        {
            "calls": [
                pick("search_logs", query="oom"),
                pick("get_container", container=CID1, host="host_01"),
                pick("get_container", host="host_01", container=CID1),
                pick("get_container_stats", container=CID1),
                pick("list_hosts"),
                pick("get_container_stats", container=CID2),
            ]
        }
    )
    assert sanitize_picks(step.calls, offered, 3) == (
        [
            ("get_container", {"container": CID1, "host": "host_01"}),
            ("get_container_stats", {"container": CID1}),
            ("list_hosts", {}),
        ],
        2,
    )
    error = "not_found: " + "x" * 400
    reply = ToolReply("c4", pb.TOOL_OUTCOME_ERROR, False, 0, None, (), (), error)
    assert error_block(reply, "get_container") == DataBlock("c4", f"get_container error: {error[:MAX_ERROR_CHARS]}")
    with pytest.raises(ValidationError):
        LookupStep.model_validate({"calls": [{**pick("list_hosts"), "extra": 1}]})


@pytest.mark.parametrize("strict", [True, False])
def test_lookup_step_errors_name_the_pick(strict: bool) -> None:
    """Owner hotfix 2026-11-29: the pick union is discriminated on `tool` for validation only. The schema sent stays the
    plain union (`anyOf` of the eleven picks, no `oneOf` or `discriminator`), and a bad pick's problems, which the one
    retry's note carries, name its own tool's fields instead of every member's."""
    calls = function_tool(LookupStep, name="lookup_step", description="d", strict=strict)["parameters"]["properties"]
    items = calls["calls"]["items"]
    assert set(items) == {"anyOf"} and len(items["anyOf"]) == 11
    assert "oneOf" not in str(calls) and "discriminator" not in str(calls)

    def problems(*picks: dict[str, object]) -> str:
        with pytest.raises(ValidationError) as raised:
            LookupStep.model_validate({"calls": list(picks)})
        return validation_problems(raised.value)

    url = {**pick("search_container_logs", container=CID1, query="http"), "url": "https://example.com/x"}
    assert problems(url) == "calls.0.search_container_logs.url: extra_forbidden"
    assert problems({"tool": "fetch_url", "url": "https://example.com/x"}) == "calls.0: union_tag_invalid"
    assert problems({"container": CID1}) == "calls.0: union_tag_not_found"
    omitted = {k: v for k, v in pick("get_container", container=CID1).items() if k != "host"}
    assert problems(pick("list_hosts"), omitted) == "calls.1.get_container.host: missing"
    assert "example.com" not in problems(url)


def test_inventory() -> None:
    """T18 (AC4, AC2; D10, D21): what a list_containers reply lists, merged and capped; the offered keys; the three
    looked-at forms, each a cited segment the verifier keeps."""
    seen = seen_from(fixture("list_containers.degraded"))
    assert [(s.container_id, s.name, s.host_name, s.state) for s in seen] == [
        (CID1, "api", "central", "running"),
        (CID2, "worker", "central", "running"),
    ]
    exited = seen[0].model_copy(update={"state": "exited"})
    assert merge_seen(seen, [exited]) == [seen[1], exited]
    many = [s.model_copy(update={"container_id": f"{i:064x}"}) for i, s in enumerate([seen[0]] * (MAX_SEEN + 5))]
    assert merge_seen([], many) == many[5:]
    assert [k for k, _ in offered_containers(seen)] == ["k1", "k2"]
    ledger = {"e1": pb.Evidence(evidence_id="e1", tool="list_containers"), "e2": evidence(2, container=CID1)}
    named = looked_at_segment([("host_01", CID1), ("host_01", CID2)], [], seen, ["e1", "e2"])
    assert named == "Looked at api on central, worker on central. [e1, e2]"
    others = [("host_09", f"{i:064x}") for i in range(MAX_LOOKED_AT + 2)]
    more = looked_at_segment(others, [], seen, ["e1"])
    assert (
        more is not None and more.startswith(f"Looked at {0:012x} on host_09, ") and more.endswith(", and 2 more. [e1]")
    )
    hosts = looked_at_segment([], [("host_01", "central"), ("host_02", "")], [], ["e1"])
    assert hosts == "Looked at hosts central, host_02. [e1]"
    assert looked_at_segment([], [], seen, ["e1"]) is None
    for segment in (named, more, hosts):
        kept, dropped = check_claims(parse_answer(segment), ledger)
        assert len(kept) == 1 and not kept[0].general and not dropped


def test_brief() -> None:
    """T19 (AC5; D3, D25): a conclusive case file briefs as the cited verdict and its timeline and loses nothing to
    the verifier; an inconclusive one is general; free scope appends looked-at; compose closes the model's tail."""
    at = ns("2026-11-26T09:24:00Z")
    stats = pb.Evidence(evidence_id="e2", tool="get_container_stats_history", excerpt="memory max 97.7% of the limit")
    stats.range.CopyFrom(pb.TimeRange(start_unix_nano=TARGET.start_unix_nano, end_unix_nano=TARGET.end_unix_nano))
    near = pb.Evidence(evidence_id="e1", signal="memory.near_limit", excerpt="peaked at 97.7%", derived_from=["e2"])
    near.range.CopyFrom(pb.TimeRange(start_unix_nano=at, end_unix_nano=at))
    ledger = {"e1": near, "e2": stats, **{f"e{i}": evidence(i, container=CID1) for i in range(3, 9)}}
    contributions = [
        Contribution(hypothesis_id="oom-kill", line="l", evidence_id=f"e{i}", weight=1.0, stance="supports")
        for i in range(1, 9)
    ]
    contributions.append(
        Contribution(hypothesis_id="memory-leak", line="l", evidence_id="e2", weight=-1.0, stance="refutes")
    )
    conclusive = case(["e1"], text="Memory peaked at 97.7% of its limit.").model_copy(
        update={
            "timeline": [CaseEntry(time_unix_nano=at, text="Memory peaked at 97.7% of its limit.", evidence_ids=["e1"])]
        }
    )
    kept, dropped = verify_answer(brief_draft(conclusive, contributions, None), ledger)
    assert not dropped
    assert kept == [
        Claim(text=conclusive.verdict, evidence_ids=support_ids("oom-kill", contributions)[:MAX_BRIEF_IDS]),
        Claim(text="2026-11-26T09:24:00Z Memory peaked at 97.7% of its limit.", evidence_ids=["e1"]),
    ]
    assert len(kept[0].evidence_ids) == MAX_BRIEF_IDS
    inconclusive = conclusive.model_copy(
        update={"inconclusive": True, "hypothesis_id": "", "timeline": [], "settle_with": "Run the throttling test."}
    )
    looked = "Looked at api on central. [e3]"
    kept, dropped = verify_answer(brief_draft(inconclusive, contributions, looked), ledger)
    assert not dropped
    assert kept == [
        general(inconclusive.verdict),
        general("Run the throttling test."),
        Claim(text="Looked at api on central.", evidence_ids=["e3"]),
    ]
    # Owner change 2026-11-29: the Python segments follow after a blank line, which the claim keeps.
    assert [c.text for c in parse_answer(compose("Fine [e1]. Bye", ["X. [general]"]))] == ["Fine.", "Bye", "\n\nX."]
    assert compose("", ["X. [general]"]) == "X. [general]"


def test_rebuild_scope(committed_agent: AgentConfig) -> None:
    """T20 (AC2; D15; invariant 5): the ledger, the gaps, the next call id and the conversation's budget usage come
    back from the event log, so a restart neither reuses an id nor resets the conversation's budget."""
    limits = committed_agent.budgets.conversation

    def tick(used: int) -> pb.ConversationEvent:
        def b(n: int, limit: int) -> pb.Budget:
            return pb.Budget(used=n, limit=limit)

        usage = pb.BudgetUsage(
            tool_calls=b(used, limits.tool_calls),
            model_calls=b(used + 1, limits.model_calls),
            tokens=b(used * 100, limits.tokens),
            wall_time_ms=b(used * 1000, limits.wall_time_ms),
        )
        return pb.ConversationEvent(budget_tick=pb.BudgetTick(conversation=usage))

    derived = pb.Evidence(
        evidence_id="e3", signal="memory.near_limit", arguments_digest="sha256:d", derived_from=["e1"]
    )
    events = [
        pb.ConversationEvent(evidence_added=pb.EvidenceAdded(evidence=evidence(1, container=CID1))),
        *(pb.ConversationEvent(tool_call=pb.ToolCall(call_id=f"c{i}", tool="get_container")) for i in (1, 2, 4, 3)),
        tick(3),
        pb.ConversationEvent(evidence_added=pb.EvidenceAdded(evidence=evidence(2))),
        pb.ConversationEvent(evidence_added=pb.EvidenceAdded(evidence=derived)),
        pb.ConversationEvent(gap_found=pb.GapFound(gap=pb.Gap(gap_id="g1", tool="get_container"))),
        tick(7),
    ]
    scope = rebuild_scope("conv-r", committed_agent, events)

    assert list(scope.ledger) == ["e1", "e2", "e3"] and [g.gap_id for g in scope.gaps] == ["g1"]
    assert scope.next_call_id() == "c5"
    new, gap = pb.Evidence(tool="get_container"), pb.Gap(tool="get_container")
    scope.record([new], [gap])
    assert (new.evidence_id, gap.gap_id) == ("e4", "g2")
    again = pb.Evidence(signal="memory.near_limit", arguments_digest="sha256:d", derived_from=["e1"])
    assert scope.record_derived(again) == (scope.ledger["e3"], False)
    assert scope.budget.tick().conversation == events[-1].budget_tick.conversation
    scope.begin_turn("t1")
    with pytest.raises(RuntimeError):
        scope.budget.restore(events[-1].budget_tick.conversation)
