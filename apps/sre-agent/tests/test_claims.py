"""The claim verifier (spec L2-M3-S07 T2, T4-T7; AC1, AC2; D3, D14, D19): no model call.

T2 is the *Done when*'s plain-answer leg: a scripted answer runs through the production `claims.verify` in a two-node
graph over a state that inherits `AnswerFields` (§6.14). The rest is pure, over S05's fixed excerpt forms.
"""

from pathlib import Path
from typing import Any, Final, cast

import pytest
from llmfake import FakeOpenAI, Sleeps, text
from mcpfake import Clock, FakeMcp, make_token, ready
from reconkit import ns

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent import claims
from sre_agent.claims import AnswerFields, Claim, answer_segments, check_claims, parse_answer
from sre_agent.config.models import AgentConfig
from sre_agent.gateway import ConversationScope
from sre_agent.graph.context import NodeContext, node_context
from sre_agent.graph.state import GraphState
from sre_agent.llm import InputMessage, Instructions, ModelRequest

pytestmark = pytest.mark.anyio

NEAR: Final = (
    "memory peaked at 500.0 MiB of a 512.0 MiB limit (97.7%); first above 90% in the point ending 2026-11-26T09:24:00Z"
)
STATS: Final = (
    '{"hostId":"host_01","memoryLimitBytes":536870912,"from":"2026-11-26T08:45:00Z","to":"2026-11-26T09:45:00Z"}'
)


def record(excerpt: str, start: str, end: str, **fields: Any) -> pb.Evidence:
    ev = pb.Evidence(excerpt=excerpt, **fields)
    ev.range.CopyFrom(pb.TimeRange(start_unix_nano=ns(start), end_unix_nano=ns(end)))
    return ev


def ledger() -> dict[str, pb.Evidence]:
    """e1: the derived near-limit record (an instant), derived from e2: a stats-history read over 08:45-09:45."""
    e1 = record(NEAR, "2026-11-26T09:24:00Z", "2026-11-26T09:24:00Z", evidence_id="e1", signal="memory.near_limit")
    e1.derived_from.append("e2")
    e2 = record(
        STATS, "2026-11-26T08:45:00Z", "2026-11-26T09:45:00Z", evidence_id="e2", tool="get_container_stats_history"
    )
    return {"e1": e1, "e2": e2}


class AnswerState(GraphState, AnswerFields):
    """A test state that inherits AnswerFields, as S09's conversation.v1 will."""


async def answer(state: Any) -> dict[str, Any]:
    from langgraph.config import get_stream_writer

    ctx = node_context()
    request = ModelRequest(Instructions("Answer in the answer form."), (InputMessage("user", "Why did it die?"),))
    result = await ctx.require_llm().text("writer", request, budget=ctx.scope.budget, emit=get_stream_writer())
    return {"draft": result.text}


async def test_plain_answer_drops_what_does_not_verify(tmp_path: Path, committed_agent: AgentConfig) -> None:
    """T2, the *Done when*'s plain-answer leg (AC1, AC2): the missing id's sentence is dropped with a ClaimRejected
    after the answer streamed; the general explanation survives, marked; no AnswerReady (D3)."""
    from langgraph.graph import END, START, StateGraph

    builder: StateGraph[Any, Any, Any, Any] = StateGraph(AnswerState)
    builder.add_node("answer", answer)
    builder.add_node("check", claims.verify)
    builder.add_edge(START, "answer")
    builder.add_edge("answer", "check")
    builder.add_edge("check", END)
    graph = builder.compile()

    model = FakeOpenAI(list(committed_agent.providers.openai_api_key.models.values()))
    model.script(
        text(
            "Memory peaked at 500.0 MiB of its 512.0 MiB limit [e1]. ",
            "It was OOM-killed at 2026-11-26T09:26:00Z [e99]. ",
            "The kernel kills a process at its cgroup limit [general].",
        )
    )
    client = model.client(committed_agent, sleep=Sleeps(), clock=Clock())
    assert (await client.check()).ready
    scope = ConversationScope("conv-s07", committed_agent.budgets, committed_agent.mcp.cache)
    scope.begin_turn("t1")
    seeded = ledger()
    scope.record([seeded["e1"], seeded["e2"]], [])  # ids e1, e2 in order
    events: list[Any] = []
    final: dict[str, Any] = {}
    async with ready(committed_agent.mcp, FakeMcp(make_token()), tmp_path) as gateway:
        ctx = NodeContext(gateway, scope, llm=client)
        async for mode, chunk in graph.astream({}, stream_mode=["custom", "values"], context=ctx):
            if mode == "custom":
                events.append(chunk)
            else:
                final = cast(dict[str, Any], chunk)

    assert final["answer"] == [
        Claim(text="Memory peaked at 500.0 MiB of its 512.0 MiB limit.", evidence_ids=["e1"]),
        Claim(text="The kernel kills a process at its cgroup limit.", evidence_ids=[], general=True),
    ]
    deltas = [i for i, e in enumerate(events) if isinstance(e, pb.AnswerDelta)]
    rejected = [(i, e) for i, e in enumerate(events) if isinstance(e, pb.ClaimRejected)]
    assert deltas and [e for _, e in rejected] == [
        pb.ClaimRejected(
            claim="It was OOM-killed at 2026-11-26T09:26:00Z.",
            evidence_ids=["e99"],
            reason=pb.REJECTION_REASON_UNKNOWN_EVIDENCE,
        )
    ]
    assert rejected[0][0] > max(deltas)
    assert not [e for e in events if isinstance(e, pb.AnswerReady)]
    segment = answer_segments(final["answer"])[1]
    assert segment.general and not segment.evidence_ids
    with pytest.raises(ValueError, match="AnswerFields"):
        await claims.verify(GraphState())


# (text, cited ids, general candidate, expected: "kept", "general" or a rejection reason)
ROWS: Final[dict[str, list[tuple[str, list[str], bool, str]]]] = {
    "citations": [
        ("Memory peaked at 97.7%", [], False, "uncited"),
        ("x", ["e9"], False, "unknown_evidence"),
        ("Memory kept rising", ["e1"], False, "kept"),
        ("OOM kills come from the kernel", [], True, "general"),
        ("It peaked at 09:24", [], True, "uncited"),
        ("Memory kept rising", ["e1", "e9"], False, "unknown_evidence"),
    ],
    "values": [
        ("peaked at 98%", ["e1"], False, "kept"),  # rounding: 97.7 is within half a unit of 98
        ("a limit of 512 MiB", ["e2"], False, "kept"),  # unit conversion to the raw bytes
        ("peaked at 99.0%", ["e1"], False, "mismatch"),
        ("exit code 137", ["e1"], False, "kept"),  # unit-less: not checked (R3)
    ],
    "times": [
        ("first above 90% at 2026-11-26T09:24:00Z", ["e1"], False, "kept"),
        ("around 09:24 UTC", ["e1"], False, "kept"),
        ("at 08:50", ["e1"], False, "kept"),  # via derived_from: e2's range
        ("at 2026-11-26T09:45:30Z", ["e1"], False, "kept"),  # within TIME_TOLERANCE_NS of e2's end
        ("at 2026-11-26T09:46:30Z", ["e1"], False, "mismatch"),
        ("at 2026-11-26T10:30:00Z", ["e1"], False, "mismatch"),
    ],
}


@pytest.mark.parametrize("row", list(ROWS))
def test_check_claims(row: str) -> None:
    """T4-T6 (AC2): §6.3.1 per claim, kept and dropped each in input order."""
    cases = ROWS[row]
    given = [Claim(text=t, evidence_ids=ids, general=g) for t, ids, g, _ in cases]
    kept, dropped = check_claims(given, ledger())
    assert kept == [
        Claim(text=c.text, evidence_ids=c.evidence_ids, general=want == "general")
        for c, (*_, want) in zip(given, cases, strict=True)
        if want in ("kept", "general")
    ]
    assert [(r.claim, r.reason) for r in dropped] == [
        (c, want) for c, (*_, want) in zip(given, cases, strict=True) if want not in ("kept", "general")
    ]


def test_parse_answer() -> None:
    """T7 (AC2): the answer form (§6.3.2)."""
    draft = (
        "Memory rose to 500.0 MiB [e1]. It hit 97.7% [e1, e2]; see below [e3][e4]. A [link] is text. "
        "Kernels kill at the limit [general]. Ask me more."
    )
    assert parse_answer(draft) == [
        Claim(text="Memory rose to 500.0 MiB.", evidence_ids=["e1"]),
        Claim(text="It hit 97.7%;", evidence_ids=["e1", "e2"]),
        Claim(text="see below.", evidence_ids=["e3", "e4"]),
        Claim(text="A [link] is text. Kernels kill at the limit.", evidence_ids=[], general=True),
        Claim(text="Ask me more.", evidence_ids=[], general=True),
    ]
    assert parse_answer("No marker at all.") == [Claim(text="No marker at all.", evidence_ids=[], general=True)]
    assert parse_answer("") == []


def test_parse_answer_keeps_line_breaks() -> None:
    """Owner change 2026-11-29: a segment keeps the line breaks before it (none, one, or a blank line), so a table's
    rows and the paragraph before a table survive the cut at citation markers; spaces around a segment are trimmed."""
    draft = "Two rows. [e1]\n\n\n| Name | CPU |\n|---|---:|\n| a | 6.4% [e1] |\n| b | 4.1% [e2] |\n  Done [general]"
    assert [c.text for c in parse_answer(draft)] == [
        "Two rows.",
        "\n\n| Name | CPU |\n|---|---:|\n| a | 6.4%",
        "|\n| b | 4.1%",
        "|\n  Done",
    ]
    assert [c.text for c in parse_answer("First [e1].\nSecond [e2]. Third")] == ["First.", "\nSecond.", "Third"]
