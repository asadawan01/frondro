"""The case file's assembly and its Markdown export (spec L2-M3-S07 T13, T14; AC4, AC5; D4, D5, D6, D19), both pure.

`assemble` keeps only verified, cited timeline entries, renders the verdict and "what would settle it" from trusted
values, and screens the model's next steps; `case_markdown` escapes every untrusted string and links only app paths.
"""

import math
import re
from collections.abc import Sequence
from typing import Final, Literal

from mcpfake import CID1, CID2
from reconkit import INCIDENT, ns, subject_of

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.claims import Claim, Rejection
from sre_agent.investigation import casefile
from sre_agent.investigation.beliefs import confidence
from sre_agent.investigation.casefile import WHY_TEXT, CaseFileDraft, DraftEntry, assemble, case_markdown, md
from sre_agent.investigation.state import (
    CaseEntry,
    CaseFileData,
    CaseRejected,
    Challenge,
    Contribution,
    DiagnosticLine,
    DiagnosticResult,
    DiagnosticStatus,
    HypothesisEntry,
    HypothesisStatusName,
    Outcome,
    Standing,
    Why,
)

SUBJECT: Final = subject_of(*INCIDENT)
NEAR: Final = (
    "memory peaked at 500.0 MiB of a 512.0 MiB limit (97.7%); first above 90% in the point ending 2026-11-26T09:24:00Z"
)


def record(
    eid: str, excerpt: str, start: str = "", end: str = "", *, link: str = "/", signal: str = "", tool: str = ""
) -> pb.Evidence:
    ev = pb.Evidence(evidence_id=eid, excerpt=excerpt, link=link, signal=signal, tool=tool)
    if start:
        ev.range.CopyFrom(pb.TimeRange(start_unix_nano=ns(start), end_unix_nano=ns(end or start)))
    return ev


LEDGER: Final = {
    "e1": record("e1", NEAR, "2026-11-26T09:24:00Z", signal="memory.near_limit"),
    "e2": record("e2", '{"memoryLimitBytes":536870912}', "2026-11-26T08:45:00Z", "2026-11-26T09:45:00Z", tool="t"),
    "e3": record("e3", "memory fell from 400.0 MiB to 100.0 MiB", "2026-11-26T09:20:00Z", signal="memory.fall"),
    "e4": record("e4", "totalMatches≈0\n(no lines)", tool="search_container_logs"),
}


def h(
    hid: str,
    log_odds: float,
    status: HypothesisStatusName = "live",
    *,
    tests: Sequence[str] = (),
    blind_spots: Sequence[str] = (),
) -> HypothesisEntry:
    return HypothesisEntry(
        id=hid,
        title=f"Title of {hid}",
        origin="catalog",
        predicts=[],
        refuted_by=[],
        tests=[DiagnosticLine(use=u, cost=1, weight=1.0) for u in tests],
        absent=0.4,
        blind_spots=list(blind_spots),
        status=status,
        log_odds=log_odds,
        confidence=confidence(log_odds),
    )


def line(hid: str, name: str, eid: str, weight: float) -> Contribution:
    stance: Literal["supports", "refutes"] = "supports" if weight > 0 else "refutes"
    return Contribution(hypothesis_id=hid, line=name, evidence_id=eid, weight=weight, stance=stance)


def result(use: str, status: DiagnosticStatus, blind_spot: str = "", ids: Sequence[str] = ()) -> DiagnosticResult:
    return DiagnosticResult(use=use, status=status, evidence_ids=list(ids), blind_spot=blind_spot, calls=1)


OOM: Final = h("oom-kill", 1.6, tests=["lifecycle.oom_events"], blind_spots=["lifecycle.oom_event"])
TRAFFIC: Final = h("traffic-burst", 0.4, tests=["logs.timeouts"], blind_spots=["traffic.request_rate"])
HYPOTHESES: Final = [
    OOM,
    TRAFFIC,
    h("memory-leak", -2.4, "refuted"),
    h("cpu-throttling", 0.0, "untestable", blind_spots=["cpu.throttled_periods"]),
]
CONTRIBUTIONS: Final = [
    line("oom-kill", "memory.near_limit", "e1", 2.0),
    line("oom-kill", "memory.rise", "e2", 0.4),
    line("memory-leak", "memory.fall", "e3", -2.0),
    line("memory-leak", "logs.oom_messages", "e4", -0.4),
]
RESULTS: Final = {
    r.use: r
    for r in (
        result("lifecycle.oom_events", "blind", "lifecycle.oom_event"),
        result("logs.timeouts", "blind", "get_log_histogram.unavailable"),
        result("logs.oom_messages", "none", ids=["e4"]),
        result("lifecycle.new_image", "found", ids=["e2"]),
    )
}
UPHELD: Final = Challenge(
    kind="redeploy", hypothesis_id="oom-kill", test="lifecycle.new_image", disposition="test", text="redeploy"
)


def gap(gid: str, container: str, start: str, end: str, detail: str = "coverage 0.5") -> pb.Gap:
    g = pb.Gap(gap_id=gid, kind="coverage", tool="get_container_stats_history", detail=detail)
    g.container.CopyFrom(pb.ContainerRef(host_id="host_01", container_id=container))
    g.range.CopyFrom(pb.TimeRange(start_unix_nano=ns(start), end_unix_nano=ns(end)))
    return g


GAPS: Final = [
    gap("g1", CID1, "2026-11-26T09:10:00Z", "2026-11-26T09:20:00Z"),
    gap("g2", CID2, "2026-11-26T09:10:00Z", "2026-11-26T09:20:00Z"),
]


def standing(outcome: Outcome, why: Why, leader: str = "oom-kill", next_tests: Sequence[str] = ()) -> Standing:
    runner = "traffic-burst" if leader else ""
    return Standing(outcome=outcome, why=why, leader=leader, runner_up=runner, runs=2, next_tests=list(next_tests))


def assembled(
    draft: CaseFileDraft, st: Standing, hypotheses: Sequence[HypothesisEntry] = HYPOTHESES
) -> tuple[CaseFileData, list[Rejection], int]:
    return assemble(
        draft,
        standing=st,
        hypotheses=hypotheses,
        contributions=CONTRIBUTIONS,
        challenges=[UPHELD],
        results=RESULTS,
        gaps=GAPS,
        subject=SUBJECT,
        ledger=LEDGER,
    )


def test_assemble() -> None:
    """T13 (AC4, AC5; D1, D4, D5, D19): verified timeline, rejected hypotheses, blind spots and screened steps; the
    verdict and what would settle it rendered from trusted values."""
    long_text = "x" * casefile.MAX_ENTRY_CHARS + " and it peaked at 99.9%"  # the cut drops the wrong value
    draft = CaseFileDraft(
        timeline=[
            DraftEntry(time="2026-11-26T09:24:00Z", text=" Memory peaked at 97.7% of its limit. ", evidence_ids=["e1"]),
            DraftEntry(time="2026-11-26T09:00:00Z", text="Memory began to rise.", evidence_ids=["e2"]),
            DraftEntry(time="yesterday", text="Memory rose.", evidence_ids=["e2"]),
            DraftEntry(time="2026-11-26T09:10:00Z", text="Memory rose.", evidence_ids=[]),
            DraftEntry(time="2026-11-26T09:24:00Z", text=long_text, evidence_ids=["e1"]),
        ],
        next_steps=[
            "Scale the service up.",
            "Check the logs at 2026-11-26T09:20:00Z.",
            "Compare heap profiles.",
            *(f"Review panel {c}." for c in "abcdefghij"),
        ],
    )
    data, rejections, refused = assembled(draft, standing("conclude", "confident"))

    at = ns("2026-11-26T09:24:00Z")
    assert data.timeline == [
        CaseEntry(time_unix_nano=ns("2026-11-26T09:00:00Z"), text="Memory began to rise.", evidence_ids=["e2"]),
        CaseEntry(time_unix_nano=at, text="Memory peaked at 97.7% of its limit.", evidence_ids=["e1"]),
        CaseEntry(time_unix_nano=at, text="x" * casefile.MAX_ENTRY_CHARS, evidence_ids=["e1"]),
    ]
    assert data.rejected == [
        CaseRejected(
            hypothesis_id="memory-leak", reason="refuted by memory.fall, logs.oom_messages", evidence_ids=["e3", "e4"]
        )
    ]
    assert data.blind_spot_gap_ids == ["g1"]
    assert data.next_steps == [
        "Check cpu.throttled_periods outside the agent: it cannot read it through MCP.",
        "Retry get_log_histogram later: it failed during the investigation.",
        "Check lifecycle.oom_event outside the agent: it cannot read it through MCP.",
        "Compare heap profiles.",
        "Review panel a.",
        "Review panel b.",
        "Review panel c.",
        "Review panel d.",
    ]
    assert len(data.next_steps) == casefile.MAX_NEXT_STEPS and refused == 1
    assert [(r.claim, r.reason) for r in rejections] == [
        (Claim(text="yesterday Memory rose.", evidence_ids=["e2"]), "mismatch"),
        (Claim(text="2026-11-26T09:10:00Z Memory rose.", evidence_ids=[]), "uncited"),
        (Claim(text="Check the logs at 2026-11-26T09:20:00Z.", evidence_ids=[], general=True), "uncited"),
    ]
    assert (data.inconclusive, data.verdict, data.hypothesis_id, data.settle_with) == (
        False,
        "Title of oom-kill",
        "oom-kill",
        "",
    )
    assert math.isclose(data.confidence, OOM.confidence)

    settle = (
        "Run logs.retries; rule out what lifecycle.new_image found; observe lifecycle.oom_event, traffic.request_rate, "
        "which the agent cannot read."
    )
    variants: list[tuple[Outcome, Why, str]] = [
        ("inconclusive", "low_confidence", "low_confidence"),
        ("inconclusive", "small_margin", "small_margin"),
        ("inconclusive", "challenge_open", "challenge_open"),
        ("inconclusive", "challenge_upheld", "challenge_upheld"),
        ("test_more", "challenge_open", "loop_limit"),  # a recorded test_more: the compiler forced the end
    ]
    for outcome, why, key in variants:
        data, _, _ = assembled(draft, standing(outcome, why, next_tests=["logs.retries"]))
        verdict = WHY_TEXT[key].format(leader="Title of oom-kill", runner="Title of traffic-burst")
        assert (data.inconclusive, data.hypothesis_id, data.verdict, data.settle_with) == (True, "", verdict, settle)
        assert math.isclose(data.confidence, OOM.confidence)
    nobody = standing("inconclusive", "no_live_hypothesis", leader="")
    data, _, _ = assembled(draft, nobody, [h("gone", -3.0, "refuted")])
    assert (data.verdict, data.confidence) == (WHY_TEXT["no_live_hypothesis"], 0.0)
    assert data.settle_with == "Nothing the agent can read would settle it."


EVIL: Final = "[x](https://evil) <script>alert(1)</script> | *bold* \\ line\nbreak `code`"
UNESCAPED: Final = re.compile(r"(?<!\\)[\[\]()<>|*`]")


def test_markdown_escapes_everything() -> None:
    """T14 (AC5; D6): every untrusted string is escaped, only app links are rendered, the sections keep §6.7's order,
    and the output is LF with one trailing newline."""
    app_link = "/hosts/h/containers/c?logsAt=2026-11-26T09:24:00Z"
    ledger = {
        "e2": record("e2", "x", "2026-11-26T09:24:00Z", link="https://evil/", signal="memory.near_limit"),
        "e10": record("e10", "y", "2026-11-26T09:00:00Z", "2026-11-26T09:30:00Z", link=app_link, tool="get_container"),
    }
    case = pb.CaseFile(
        inconclusive=False,
        verdict=EVIL,
        hypothesis_id="oom-kill",
        confidence=0.832,
        timeline=[pb.CaseFileEntry(time_unix_nano=ns("2026-11-26T09:24:00Z"), text=EVIL, evidence_ids=["e10", "e2"])],
        rejected=[pb.RejectedHypothesis(hypothesis_id="memory-leak", reason=EVIL, evidence_ids=["e10"])],
        blind_spot_gap_ids=["g1"],
        next_steps=[EVIL],
    )
    out = case_markdown(case, ledger, [gap("g1", CID1, "2026-11-26T09:10:00Z", "2026-11-26T09:20:00Z", EVIL)])

    escaped = md(EVIL)
    assert UNESCAPED.search(escaped) is None and "\n" not in escaped
    assert out.count(escaped) == 5  # verdict, timeline, rejected reason, gap detail, next step
    assert "https://" not in out and "<script>" not in out
    cite = f"[e10]({app_link})"
    lines = out.splitlines()
    assert f"- 2026-11-26T09:24:00Z — {escaped} ({cite}, e2)" in lines
    assert lines[lines.index("## Evidence") + 1 : lines.index("## Rejected hypotheses")] == [
        "- e2: memory\\.near\\_limit, 2026-11-26T09:24:00Z",  # by number: e2 before e10
        f"- {cite}: get\\_container, 2026-11-26T09:00:00Z to 2026-11-26T09:30:00Z",
    ]
    headings = [x for x in out.splitlines() if x.startswith("#")]
    sections = ["## Timeline", "## Evidence", "## Rejected hypotheses", "## Blind spots", "## Next steps"]
    assert headings == ["# Case file", *sections] and "**Confidence:** 83%" in out
    assert "\r" not in out and out.endswith("\n") and not out.endswith("\n\n")

    inconclusive = pb.CaseFile(inconclusive=True, verdict="Inconclusive.", confidence=0.5, settle_with=EVIL)
    out = case_markdown(inconclusive, {}, [])
    assert [x for x in out.splitlines() if x.startswith("#")] == ["# Case file", *sections, "## What would settle it"]
    assert out.endswith(f"## What would settle it\n{escaped}\n") and out.count("- none") == len(sections)
    assert "**Inconclusive.** Leading confidence: 50%" in out
