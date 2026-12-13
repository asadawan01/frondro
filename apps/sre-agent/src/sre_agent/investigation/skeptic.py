"""`skeptic` (spec L2-M3-S07 §6.4; D7, D10, D12, D18, D22): challenge the leading hypothesis, deterministic signals
first (L2 🔶9 choice 11 (a)), then one critic call over a closed vocabulary.

The confounders are computed in Python from data the investigation already holds: a coincident redeploy (a TEST of
`REDEPLOY_TEST`), a coverage gap (`scope.gaps`), an archive lag (the window ends within `ARCHIVE_LAG_NS` of now) and
clock skew (the leader's evidence spans hosts). The critic returns only `{rival, test}` pairs drawn from the offered
lists; Python renders every challenge's text from trusted values (catalog titles, a model-added hypothesis's id,
diagnostic names), so no model prose reaches the wire. A TEST challenge is fed to the planner (`requested_tests`, D20).
Each new challenge is emitted once. Every `ModelError` propagates (D10). `planning` imports this module, never the
reverse. The log carries ids and counts only.
"""

import logging
from collections.abc import Collection, Mapping, Sequence
from typing import Any, Final, Literal

from langchain_core.runnables import RunnableConfig
from pydantic import BaseModel

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.prompts import Prompts
from sre_agent.graph.context import node_context
from sre_agent.investigation.beliefs import by_confidence
from sre_agent.investigation.diagnostics import DIAGNOSTICS
from sre_agent.investigation.state import (
    Challenge,
    Contribution,
    DiagnosticResult,
    HypothesisEntry,
    InvestigationState,
    Subject,
)
from sre_agent.llm.client import node_model_role, node_prompt
from sre_agent.llm.request import DataBlock, DataMessage, InputMessage, Instructions, ModelRequest
from sre_agent.registry import REGISTRIES

REDEPLOY_TEST: Final = "lifecycle.new_image"
ARCHIVE_LAG_NS: Final = 60_000_000_000  # docs/mcp.md §7: the archive lag and the stats history ~30 s lag
MAX_REFUTATIONS: Final = 2  # per pass
MAX_SKEPTIC_BLOCKS: Final = 12
SKEPTIC_ASK: Final = "Challenge the leading hypothesis."

Resolution = Literal["open", "upheld", "answered", "untestable", "noted"]

log = logging.getLogger("sre_agent")


class Refutation(BaseModel):
    rival: str
    test: str


class Critique(BaseModel):
    """Name rivals and tests that could prove the leading hypothesis wrong."""

    refutations: list[Refutation]


DESCRIPTION: Final = "Name rivals and tests that could prove the leading hypothesis wrong."


def trusted_title(h: HypothesisEntry) -> str:
    """A catalog title, or a model-added hypothesis's id: never model-written text (D12)."""
    return h.title if h.origin == "catalog" else h.id


def support_ids(leader_id: str, contributions: Sequence[Contribution]) -> list[str]:
    """The ids of the leader's supporting contributions, distinct, in order."""
    return list(
        dict.fromkeys(c.evidence_id for c in contributions if c.hypothesis_id == leader_id and c.stance == "supports")
    )


def overlapping_gaps(gaps: Sequence[pb.Gap], subject: Subject) -> list[str]:
    """The gaps on the subject's container (or on none) whose range is unset or meets the subject's window."""
    out: list[str] = []
    for g in gaps:
        if g.container.container_id and g.container.container_id != subject.container_id:
            continue
        if g.HasField("range"):
            start = g.range.start_unix_nano or None
            end = g.range.end_unix_nano or None
            if (start is not None and start > subject.end_unix_nano) or (
                end is not None and end < subject.start_unix_nano
            ):
                continue
        out.append(g.gap_id)
    return out


def confounders(
    leader: HypothesisEntry,
    hypotheses: Sequence[HypothesisEntry],
    results: Mapping[str, DiagnosticResult],
    gaps: Sequence[pb.Gap],
    ledger: Mapping[str, pb.Evidence],
    subject: Subject,
    now_ns: int,
    support: Sequence[str],
    existing: Sequence[Challenge],
) -> list[Challenge]:
    """Pure: §6.4's four confounders against the leader, each skipped when its identity already exists."""
    t = trusted_title(leader)
    known = {c.identity for c in existing}
    found: list[Challenge] = []

    def add(c: Challenge) -> None:
        if c.identity not in known:
            known.add(c.identity)
            found.append(c)

    listed = any(d.use == REDEPLOY_TEST for h in hypotheses for d in h.tests)
    if REDEPLOY_TEST in DIAGNOSTICS and not listed and REDEPLOY_TEST not in results:
        text = f"A new image may have started in the window; {REDEPLOY_TEST} would show it."
        add(Challenge(kind="redeploy", hypothesis_id=leader.id, test=REDEPLOY_TEST, disposition="test", text=text))
    gap_ids = overlapping_gaps(gaps, subject)
    if gap_ids:
        text = (
            f"Data is missing in the investigated window ({len(gap_ids)} gaps), so the evidence for {t} may be "
            "incomplete."
        )
        add(Challenge(kind="coverage_gap", hypothesis_id=leader.id, disposition="flag", text=text, gap_ids=gap_ids))
    if subject.end_unix_nano > now_ns - ARCHIVE_LAG_NS:
        text = (
            f"The window ends less than {ARCHIVE_LAG_NS // 10**9} s before now, so its newest logs and metrics may "
            "not be recorded yet."
        )
        add(Challenge(kind="archive_lag", hypothesis_id=leader.id, disposition="flag", text=text))
    hosts: dict[str, str] = {}
    for eid in support:
        record = ledger.get(eid)
        if record is None:
            continue
        for rid in (eid, *record.derived_from):
            r = ledger.get(rid)
            if r is not None and r.container.host_id:
                hosts.setdefault(r.container.host_id, rid)
    if len(hosts) >= 2:
        text = f"The evidence for {t} comes from {len(hosts)} hosts whose clocks may differ."
        add(
            Challenge(
                kind="clock_skew",
                hypothesis_id=leader.id,
                disposition="flag",
                text=text,
                evidence_ids=list(hosts.values()),
            )
        )
    return found


def resolution(c: Challenge, results: Mapping[str, DiagnosticResult]) -> Resolution:
    """D18: a flag is noted; a test is open until it ran, untestable when blind, upheld when a found redeploy."""
    if c.disposition == "flag":
        return "noted"
    result = results.get(c.test)
    if result is None:
        return "open"
    if result.status == "blind":
        return "untestable"
    if c.kind == "redeploy" and result.status == "found":
        return "upheld"
    return "answered"


def requested_tests(challenges: Sequence[Challenge], done: Collection[str]) -> list[str]:
    """The distinct tests of TEST challenges that have not run, in challenge order (D20)."""
    return list(dict.fromkeys(c.test for c in challenges if c.disposition == "test" and c.test not in done))


def offered_tests(done: Collection[str], existing: Sequence[Challenge]) -> list[str]:
    """The registered diagnostics neither run nor already requested."""
    return sorted(set(DIAGNOSTICS) - set(done) - set(requested_tests(existing, done)))


def support_blocks(
    leader_id: str, contributions: Sequence[Contribution], ledger: Mapping[str, pb.Evidence]
) -> tuple[DataBlock, ...]:
    """The leader's supporting evidence as data blocks, labelled with its first supporting line."""
    line: dict[str, str] = {}
    for c in contributions:
        if c.hypothesis_id == leader_id and c.stance == "supports":
            line.setdefault(c.evidence_id, c.line)
    ids = [i for i in support_ids(leader_id, contributions) if i in ledger][:MAX_SKEPTIC_BLOCKS]
    return tuple(DataBlock(i, f"{line[i]}: {ledger[i].excerpt}") for i in ids)


def critique_request(
    prompts: Prompts,
    prompt: str,
    leader: HypothesisEntry,
    rivals: Sequence[HypothesisEntry],
    offered: Sequence[str],
    raised: Sequence[str],
    blocks: Sequence[DataBlock],
) -> ModelRequest:
    """Pure: trusted values into the template (§6.9), the ask as the user message, the support as data blocks. The
    operator's question is not sent."""
    context: dict[str, object] = {
        "leader": {"id": leader.id, "title": trusted_title(leader)},
        "rivals": [{"id": r.id, "title": trusted_title(r)} for r in rivals],
        "tests": list(offered),
        "raised": list(raised),
        "max_refutations": MAX_REFUTATIONS,
    }
    instructions = Instructions.from_prompt(prompts, prompt, **context)
    items: list[InputMessage | DataMessage] = [InputMessage("user", SKEPTIC_ASK)]
    if blocks:
        items.append(DataMessage(tuple(blocks)))
    return ModelRequest(instructions, tuple(items))


def sanitize_critique(
    result: Critique,
    leader: HypothesisEntry,
    hypotheses: Sequence[HypothesisEntry],
    offered: Sequence[str],
    existing: Sequence[Challenge],
) -> tuple[list[Challenge], int]:
    """Pure, deterministic: offered rivals and tests only, no duplicate, at most MAX_REFUTATIONS; (kept, dropped)."""
    rivals = {h.id: h for h in hypotheses if h.status == "live" and h.id != leader.id}
    tests = set(offered)
    known = {c.identity for c in existing}
    t = trusted_title(leader)
    kept: list[Challenge] = []
    dropped = 0
    for ref in result.refutations:
        rival = ref.rival if ref.rival in rivals else ""
        test = ref.test if ref.test in tests else ""
        identity = ("refutation", leader.id, rival, test)
        if (not rival and not test) or identity in known or len(kept) == MAX_REFUTATIONS:
            dropped += 1
            continue
        known.add(identity)
        if rival and test:
            text = (
                f"{trusted_title(rivals[rival])} may explain the evidence as well; {test} would separate it from {t}."
            )
        elif rival:
            text = (
                f"{trusted_title(rivals[rival])} may explain the evidence as well, and no available test separates "
                f"it from {t}."
            )
        else:
            text = f"{test} may contradict {t}."
        kept.append(
            Challenge(
                kind="refutation",
                hypothesis_id=leader.id,
                rival=rival,
                test=test,
                disposition="test" if test else "flag",
                text=text,
            )
        )
    return kept, dropped


def challenge_event(c: Challenge) -> pb.SkepticChallenge:
    disposition = pb.CHALLENGE_DISPOSITION_TEST if c.disposition == "test" else pb.CHALLENGE_DISPOSITION_FLAG
    return pb.SkepticChallenge(hypothesis_id=c.hypothesis_id, text=c.text, disposition=disposition)


@REGISTRIES.node("llm.challenge", needs={"streaming", "function_calling"})
async def challenge(state: InvestigationState, config: RunnableConfig) -> dict[str, Any]:
    """`skeptic`: confounders, then at most one critic call; emits each new challenge once; no `except` (D10)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    loaded = ctx.require_config()
    role = node_model_role(config)
    prompt = node_prompt(config)
    if prompt is None:
        raise ValueError("skeptic needs a prompt (graph.yaml prompt:)")
    live = [h for h in by_confidence(state.hypotheses) if h.status == "live"]
    if not live:
        log.info(
            "skeptic %s: 0 new challenges (0 tests, 0 flags), 0 refutations dropped, critic skipped",
            ctx.scope.conversation_id,
        )
        return {"challenges": list(state.challenges)}
    if state.subject is None:
        raise ValueError("skeptic needs the subject")
    leader, rivals = live[0], live[1:]
    results = {r.use: r for r in state.test_results}  # the last entry wins
    support = support_ids(leader.id, state.contributions)
    ledger = ctx.scope.ledger
    new = confounders(
        leader,
        state.hypotheses,
        results,
        ctx.scope.gaps,
        ledger,
        state.subject,
        ctx.now_ns(),
        support,
        state.challenges,
    )
    existing = [*state.challenges, *new]
    offered = offered_tests(set(results), existing)
    emit = get_stream_writer()
    dropped = 0
    called = bool(rivals or offered)
    if called:
        raised = [c.text for c in existing if c.hypothesis_id == leader.id]
        blocks = support_blocks(leader.id, state.contributions, ledger)
        request = critique_request(loaded.prompts, prompt, leader, rivals, offered, raised, blocks)
        result = await ctx.require_llm().structured(
            role, request, Critique, name="critique", description=DESCRIPTION, budget=ctx.scope.budget, emit=emit
        )
        refutations, dropped = sanitize_critique(result.value, leader, state.hypotheses, offered, existing)
        new += refutations
    for c in new:
        emit(challenge_event(c))
    tests = sum(1 for c in new if c.disposition == "test")
    log.info(
        "skeptic %s: %d new challenges (%d tests, %d flags), %d refutations dropped, critic %s",
        ctx.scope.conversation_id,
        len(new),
        tests,
        len(new) - tests,
        dropped,
        "called" if called else "skipped",
    )
    return {"challenges": [*state.challenges, *new]}
