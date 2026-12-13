"""The committed investigation end to end (spec L2-M3-S07 T1, T3, T15; AC1, AC3-AC6; invariant 5).

Every node of the committed `investigate` subgraph is real: S05's scenario with S06's overlay over the fake MCP, and
the fake model. The writer's reply is computed from its request's data blocks, because evidence ids are assigned at run
time (D23). Expected numbers come from the loaded YAML or module constants, never literals (S06 D27).
"""

import logging
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from differentialkit import QUESTION, Investigation, data_blocks
from llmfake import Json, Reply, call, computed

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.claims import Claim, check_claims, specifics
from sre_agent.gateway.normalize import format_time_ns, parse_time_ns
from sre_agent.investigation import skeptic
from sre_agent.investigation.casefile import WHY_TEXT, case_pb
from sre_agent.investigation.skeptic import overlapping_gaps
from sre_agent.investigation.state import CaseEntry, CaseFileData, DiagnosticResult
from sre_agent.llm import ModelError
from sre_agent.registry import Registries

pytestmark = pytest.mark.anyio
CANARY_QUESTION = f"{QUESTION} CANARY-Q-7"
HEAP_STEP = "Compare the api service's heap profiles before and after the rise."
LOGS_STEP = "Check the logs at 2026-11-26T09:20:00Z."


def of(events: list[Any], kind: type[Any]) -> list[Any]:
    return [e for e in events if isinstance(e, kind)]


def analyst_rounds(steps: list[tuple[str, Any, int]]) -> list[list[str]]:
    """The tests each round ran: round 1 before the first `verify`, then one round after each."""
    rounds: list[list[str]] = [[]]
    for node, update, _ in steps:
        if node == "verify":
            rounds.append([])
        elif node == "analyst":
            result: DiagnosticResult = update["test_results"][0]
            rounds[-1].append(result.use)
    return rounds


async def test_case_file_drops_what_does_not_verify(
    tmp_path: Path, stub_registries: Callable[..., Registries], caplog: pytest.LogCaptureFixture
) -> None:
    """T1, the *Done when*'s case-file leg (AC1, AC3-AC6): a missing id, a wrong value and an uncited specific are
    dropped with ClaimRejected; a mutating step is refused silently; every system claim left cites verified evidence."""
    caplog.set_level(logging.INFO)
    seen: dict[str, str] = {}

    def writer(body: Json) -> Reply:
        (n, text), *more = [(i, t) for i, t in data_blocks(body).items() if t.startswith("memory.near_limit |")]
        assert not more
        _, span, excerpt = text.split(" | ", 2)
        when = span.split(" to ")[0]  # the record's range is the point's window, not an instant
        pct = re.search(r"\((\d+(?:\.\d+)?)%\)", excerpt)
        assert pct is not None and parse_time_ns(when) is not None, text
        seen.update(n=n, t=when, valid=f"Memory passed 90% of its limit and peaked at {pct.group(1)}%.")
        timeline = [
            {"time": when, "text": seen["valid"], "evidence_ids": [n]},
            {"time": when, "text": "It was OOM-killed CANARY-C-7.", "evidence_ids": ["e999"]},
            {"time": when, "text": "Memory peaked at 99.9%.", "evidence_ids": [n]},
        ]
        steps = [HEAP_STEP, "Restart the api container to free its memory.", LOGS_STEP]
        return call("case_file", {"timeline": timeline, "next_steps": steps})

    model = [
        call("differential", {"ranked": ["memory-leak", "oom-kill"], "added": []}),
        call("critique", {"refutations": [{"rival": "memory-leak", "test": ""}]}),
        call("critique", {"refutations": []}),
        computed(writer),
    ]
    r = await Investigation(tmp_path, stub_registries, model, question=CANARY_QUESTION, graph="committed").go()
    final, events, ledger = r.trace.final, r.trace.events, r.scope.ledger
    case: CaseFileData = final["case_file"]
    n, t = seen["n"], seen["t"]

    # (1) the redeploy confounder and the critic's rival, both against the leader, emitted once with the state's text
    challenges = of(events, pb.SkepticChallenge)
    assert [(c.hypothesis_id, c.disposition) for c in challenges] == [
        ("oom-kill", pb.CHALLENGE_DISPOSITION_TEST),
        ("oom-kill", pb.CHALLENGE_DISPOSITION_FLAG),
    ]
    assert [c.text for c in challenges] == [c.text for c in final["challenges"]]
    assert [(c.kind, c.test, c.rival) for c in final["challenges"]] == [
        ("redeploy", skeptic.REDEPLOY_TEST, ""),
        ("refutation", "", "memory-leak"),
    ]
    # (2) one loop: the requested test ran in round 2, once
    assert r.trace.visits.count("verify") == 2
    assert analyst_rounds(r.trace.steps)[1:] == [[skeptic.REDEPLOY_TEST], []]
    # (3) the drops, timeline first, then next steps; the "Restart" step raised none
    assert [(e.reason, e.claim, list(e.evidence_ids)) for e in of(events, pb.ClaimRejected)] == [
        (pb.REJECTION_REASON_UNKNOWN_EVIDENCE, f"{t} It was OOM-killed CANARY-C-7.", ["e999"]),
        (pb.REJECTION_REASON_MISMATCH, f"{t} Memory peaked at 99.9%.", [n]),
        (pb.REJECTION_REASON_UNCITED, LOGS_STEP, []),
    ]
    # (4) state equals wire; conclusive on the loaded title and the final entry's confidence
    (ready,) = of(events, pb.CaseFileReady)
    assert ready.case_file == case_pb(case)
    (oom,) = [h for h in final["hypotheses"] if h.id == "oom-kill"]
    assert (case.inconclusive, case.hypothesis_id, case.settle_with) == (False, "oom-kill", "")
    assert (case.verdict, case.confidence) == (r.loaded.hypotheses["oom-kill"].metadata.title, oom.confidence)
    assert case.timeline == [CaseEntry(time_unix_nano=parse_time_ns(t) or 0, text=seen["valid"], evidence_ids=[n])]
    # (5) the blind spots as read-only steps, then the model's surviving step
    blind = sorted({x.blind_spot for x in final["test_results"] if x.status == "blind"})
    assert "lifecycle.oom_event" in blind
    assert case.next_steps == [f"Check {b} outside the agent: it cannot read it through MCP." for b in blind] + [
        HEAP_STEP
    ]
    # (6) the overlapping gaps
    assert case.blind_spot_gap_ids == overlapping_gaps(r.scope.gaps, final["subject"])
    # (7) every claim about the system carries a verified id; the id-less fields claim nothing checkable
    for entry in case.timeline:
        claim = Claim(text=f"{format_time_ns(entry.time_unix_nano)} {entry.text}", evidence_ids=entry.evidence_ids)
        assert entry.evidence_ids and check_claims([claim], ledger)[1] == []
    for rejected in case.rejected:
        claim = Claim(text=rejected.reason, evidence_ids=rejected.evidence_ids)
        assert rejected.evidence_ids and check_claims([claim], ledger)[1] == []
    for text in (case.verdict, case.settle_with, *case.next_steps):
        assert specifics(text).empty, text
    # (8) the subgraph's last events
    assert [type(e).__name__ for e in events[-5:]] == [*["ClaimRejected"] * 3, "CaseFileReady", "Finished"]
    assert events[-1] == pb.Finished(inconclusive=False, loops=1)
    # (9) four model calls in their roles; the round-2 read was a cache hit
    models = r.loaded.agent.providers.openai_api_key.models
    posts = [p.json for p in r.llm.posts()]
    assert [(p["tools"][0]["name"], p["model"]) for p in posts if p is not None] == [
        ("differential", models["reasoner"]),
        ("critique", models["critic"]),
        ("critique", models["critic"]),
        ("case_file", models["writer"]),
    ]
    turn = r.scope.budget.tick().turn
    assert (turn.model_calls.used, turn.tool_calls.used, r.mcp.calls()) == (4, 13, 13)
    # (10) S07's nodes log ids and counts only
    messages = [rec.getMessage() for rec in caplog.records if rec.name == "sre_agent"]
    for prefix in ("skeptic conv-s06:", "standing conv-s06:", "case file conv-s06:"):
        assert any(m.startswith(prefix) for m in messages), prefix
    excerpts = [e.excerpt for e in ledger.values() if len(e.excerpt) >= 8]
    private = ["CANARY-Q-7", "CANARY-C-7", case.verdict, *(c.text for c in final["challenges"]), *excerpts]
    for m in messages:
        for content in private:
            assert content not in m, m


async def test_loop_stops_at_max_loops(tmp_path: Path, stub_registries: Callable[..., Registries]) -> None:
    """T3 (AC1, AC3, AC4): a leader challenged on every pass loops `max_loops` times, each requested test running in
    the next round, then the compiler forces an inconclusive case file that names what would settle it."""
    asked = ["logs.timeouts", "logs.retries", "lifecycle.same_image", "metrics.cpu_throttling"]
    model = [
        call("differential", {"ranked": ["oom-kill"], "added": []}),
        call("critique", {"refutations": []}),
        *(call("critique", {"refutations": [{"rival": "", "test": test}]}) for test in asked),
        call("case_file", {"timeline": [], "next_steps": []}),
    ]
    r = await Investigation(tmp_path, stub_registries, model, graph="committed").go()
    final, events = r.trace.final, r.trace.events
    m = r.loaded.graph.subgraphs["investigation"].routes["verify"].max_loops
    assert m is not None

    assert r.trace.visits.count("verify") == final["loops"]["verify"] == m + 1
    assert final["standing"].outcome == "test_more" and r.trace.visits[-1] == "case_file"
    assert of(events, pb.Finished) == [pb.Finished(inconclusive=True, loops=m)]
    case: CaseFileData = final["case_file"]
    title = r.loaded.hypotheses["oom-kill"].metadata.title
    assert (case.inconclusive, case.hypothesis_id) == (True, "")
    assert case.verdict == WHY_TEXT["loop_limit"].format(leader=title)
    assert "metrics.cpu_throttling" in case.settle_with
    assert analyst_rounds(r.trace.steps)[1:] == [[skeptic.REDEPLOY_TEST], *([test] for test in asked[:-1]), []]
    uses = [x.use for x in final["test_results"]]
    assert len(uses) == len(set(uses))
    assert len(r.llm.posts()) == 1 + (m + 1) + 1


async def test_model_error_is_not_swallowed(tmp_path: Path, stub_registries: Callable[..., Registries]) -> None:
    """T15 (AC6): two invalid critiques raise ModelError out of the run; no challenge and no case file is left."""
    bad = call("critique", {"refutations": "x"})
    model = [call("differential", {"ranked": ["oom-kill"], "added": []}), bad, bad]
    r = Investigation(tmp_path, stub_registries, model, graph="committed")
    with pytest.raises(ModelError) as raised:
        await r.go()

    assert raised.value.reason == "invalid_result"
    events = r.trace.events
    assert of(events, pb.HypothesisChanged)
    assert not of(events, pb.SkepticChallenge) + of(events, pb.CaseFileReady) + of(events, pb.Finished)
    assert not r.trace.final.get("challenges") and r.trace.final.get("case_file") is None
