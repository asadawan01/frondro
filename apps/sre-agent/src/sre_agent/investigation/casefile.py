"""`case_file` (spec L2-M3-S07 §6.6, §6.7; D1, D4, D5, D6, D9, D10, D22): the case file, verified before it is
published, and its Markdown export.

One writer call drafts the timeline and the next steps; everything it wrote passes `claims.check_claims` (D1). Claims
about the system live only in fields that carry evidence ids: `timeline` and `rejected`. The verdict and "what would
settle it" are rendered by Python from trusted values (D4); static and tool-failure blind spots become read-only next
steps rendered by Python, and the overlapping gaps go in `blind_spot_gap_ids` (D5). A model step that would change the
system is refused silently; one stating a specific is UNCITED (D19). The node emits `ClaimRejected`*, `CaseFileReady`,
then `Finished`, and no `NarrativeDelta` (D9, D22); every `ModelError` propagates (D10). `case_markdown` is the
reference renderer of the export W07 shows (D6): pure, over wire data only, every untrusted string escaped and only app
links rendered. The log carries ids and counts only.
"""

import logging
import re
import string
from collections.abc import Callable, Mapping, Sequence
from types import MappingProxyType
from typing import Any, Final

from langchain_core.runnables import RunnableConfig
from pydantic import BaseModel

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.claims import Claim, Rejection, check_claims, rejected_event
from sre_agent.config.prompts import Prompts
from sre_agent.gateway.normalize import format_time_ns, parse_time_ns
from sre_agent.graph.context import node_context
from sre_agent.investigation.skeptic import overlapping_gaps, resolution, trusted_title
from sre_agent.investigation.state import (
    CaseEntry,
    CaseFileData,
    CaseRejected,
    Challenge,
    Contribution,
    DiagnosticResult,
    HypothesisEntry,
    InvestigationState,
    Standing,
    Subject,
)
from sre_agent.llm.client import node_model_role, node_prompt
from sre_agent.llm.request import DataBlock, DataMessage, InputMessage, Instructions, ModelRequest
from sre_agent.registry import REGISTRIES

MAX_TIMELINE: Final = 12
MAX_ENTRY_CHARS: Final = 300
MAX_NEXT_STEPS: Final = 8
MAX_STEP_CHARS: Final = 200
MAX_CASE_BLOCKS: Final = 24
MAX_QUESTION_CHARS: Final = 4000
FALLBACK_QUESTION: Final = "Write the case file."
MUTATING: Final = frozenset(
    {
        "restart",
        "reboot",
        "stop",
        "kill",
        "terminate",
        "delete",
        "remove",
        "rm",
        "prune",
        "scale",
        "resize",
        "rollback",
        "redeploy",
        "deploy",
        "recreate",
        "upgrade",
        "downgrade",
        "patch",
        "apply",
        "edit",
        "increase",
        "decrease",
        "raise",
        "lower",
    }
)
WHY_TEXT: Final[Mapping[str, str]] = {
    "no_live_hypothesis": "Inconclusive: every hypothesis was refuted or could not be tested.",
    "low_confidence": "Inconclusive: {leader} leads, but not with enough confidence.",
    "small_margin": "Inconclusive: {leader} and {runner} explain the evidence about equally well.",
    "challenge_open": "Inconclusive: a challenge to {leader} could not be tested.",
    "challenge_upheld": "Inconclusive: a challenge to {leader} was upheld.",
    "loop_limit": "Inconclusive: the investigation reached its loop limit before {leader} was settled.",
}
UNAVAILABLE: Final = ".unavailable"

_WORD: Final = re.compile(r"[a-z]+")
_EVIDENCE_ID: Final = re.compile(r"e(\d+)")
_APP_LINK: Final = re.compile(r"/(?!/)[^\s()<>\[\]]*")
_NO_TITLES: Final[Mapping[str, str]] = MappingProxyType({})

log = logging.getLogger("sre_agent")


class DraftEntry(BaseModel):
    time: str
    text: str
    evidence_ids: list[str]


class CaseFileDraft(BaseModel):
    """Write the case file's timeline and its read-only next steps."""

    timeline: list[DraftEntry]
    next_steps: list[str]


DESCRIPTION: Final = "Write the case file's timeline and its read-only next steps."


def span(ev: pb.Evidence) -> str:
    """A record's time: one instant, `start to end`, or `no time`."""
    if not ev.HasField("range") or ev.range.start_unix_nano <= 0:
        return "no time"
    start, end = ev.range.start_unix_nano, ev.range.end_unix_nano
    return format_time_ns(start) if end <= start else f"{format_time_ns(start)} to {format_time_ns(end)}"


def case_blocks(
    standing: Standing,
    hypotheses: Sequence[HypothesisEntry],
    contributions: Sequence[Contribution],
    challenges: Sequence[Challenge],
    results: Mapping[str, DiagnosticResult],
    ledger: Mapping[str, pb.Evidence],
) -> tuple[DataBlock, ...]:
    """Pure: the leader's, the runner-up's and the refuting evidence, then the answered and upheld tests' results."""
    labels: dict[str, str] = {}
    for hid in (standing.leader, standing.runner_up):
        for c in contributions:
            if hid and c.hypothesis_id == hid:
                labels.setdefault(c.evidence_id, c.line)
    for h in hypotheses:
        if h.status == "refuted":
            for c in contributions:
                if c.hypothesis_id == h.id and c.stance == "refutes":
                    labels.setdefault(c.evidence_id, c.line)
    for ch in challenges:
        if ch.test and resolution(ch, results) in ("answered", "upheld"):
            for eid in results[ch.test].evidence_ids:
                labels.setdefault(eid, f"test {ch.test}")
    ids = [i for i in labels if i in ledger][:MAX_CASE_BLOCKS]
    return tuple(DataBlock(i, f"{labels[i]} | {span(ledger[i])} | {ledger[i].excerpt}") for i in ids)


def _why(standing: Standing) -> str:
    return "loop_limit" if standing.outcome == "test_more" else standing.why


def verdict_text(
    standing: Standing, hypotheses: Sequence[HypothesisEntry], *, title: Callable[[HypothesisEntry], str]
) -> str:
    """The leader's title when conclusive, else WHY_TEXT; the prompt passes `trusted_title` (§6.9)."""
    by_id = {h.id: h for h in hypotheses}
    leader, runner = by_id.get(standing.leader), by_id.get(standing.runner_up)
    if standing.outcome == "conclude":
        if leader is None:
            raise ValueError("a conclusive standing names a hypothesis of the set")
        return title(leader)
    return WHY_TEXT[_why(standing)].format(
        leader=title(leader) if leader else "a hypothesis", runner=title(runner) if runner else "the alternatives"
    )


def case_request(
    prompts: Prompts,
    prompt: str,
    verdict: str,
    inconclusive: bool,
    hypotheses: Sequence[HypothesisEntry],
    blocks: Sequence[DataBlock],
    question: str,
) -> ModelRequest:
    """Pure: trusted values into the template (§6.9), the question as the user message, the evidence as data blocks."""
    context: dict[str, object] = {
        "verdict": verdict,
        "inconclusive": inconclusive,
        "hypotheses": [{"id": h.id, "title": trusted_title(h), "status": h.status} for h in hypotheses],
        "max_entries": MAX_TIMELINE,
    }
    instructions = Instructions.from_prompt(prompts, prompt, **context)
    text = question[:MAX_QUESTION_CHARS] if question.strip() else FALLBACK_QUESTION
    items: list[InputMessage | DataMessage] = [InputMessage("user", text)]
    if blocks:
        items.append(DataMessage(tuple(blocks)))
    return ModelRequest(instructions, tuple(items))


def mutating(step: str) -> bool:
    """The read-only screen (D19): a whole lower-case word from MUTATING."""
    return any(w in MUTATING for w in _WORD.findall(step.lower()))


def blind_step(name: str) -> str:
    if name.endswith(UNAVAILABLE):
        return f"Retry {name.removesuffix(UNAVAILABLE)} later: it failed during the investigation."
    return f"Check {name} outside the agent: it cannot read it through MCP."


def _settle_with(
    standing: Standing,
    hypotheses: Sequence[HypothesisEntry],
    challenges: Sequence[Challenge],
    results: Mapping[str, DiagnosticResult],
) -> str:
    by_id = {h.id: h for h in hypotheses}
    leader, runner = by_id.get(standing.leader), by_id.get(standing.runner_up)
    parts: list[str] = []
    if standing.next_tests:
        parts.append("run " + ", ".join(standing.next_tests))
    upheld = list(
        dict.fromkeys(
            c.test
            for c in challenges
            if leader is not None and c.hypothesis_id == leader.id and resolution(c, results) == "upheld"
        )
    )
    if upheld:
        parts.append(f"rule out what {', '.join(upheld)} found")
    pool = [h for h in (leader, runner) if h is not None] if leader is not None else list(hypotheses)
    names: list[str] = []
    for h in pool:
        names += h.blind_spots
        names += [results[t.use].blind_spot for t in h.tests if t.use in results and results[t.use].status == "blind"]
    static = [n for n in dict.fromkeys(names) if n and not n.endswith(UNAVAILABLE)]
    if static:
        parts.append(f"observe {', '.join(static)}, which the agent cannot read")
    text = "; ".join(parts) if parts else "nothing the agent can read would settle it"
    return text[0].upper() + text[1:] + "."


def assemble(
    draft: CaseFileDraft,
    *,
    standing: Standing,
    hypotheses: Sequence[HypothesisEntry],
    contributions: Sequence[Contribution],
    challenges: Sequence[Challenge],
    results: Mapping[str, DiagnosticResult],
    gaps: Sequence[pb.Gap],
    subject: Subject,
    ledger: Mapping[str, pb.Evidence],
) -> tuple[CaseFileData, list[Rejection], int]:
    """Pure (§6.6): the verified case file, the claims dropped (timeline first, then next steps) and the number of
    model steps refused by the read-only screen."""
    rejections: list[Rejection] = []
    kept_entries: list[tuple[int, int, CaseEntry]] = []
    for i, entry in enumerate(draft.timeline[:MAX_TIMELINE]):
        time = entry.time.strip()
        text = entry.text.strip()[:MAX_ENTRY_CHARS]
        claim = Claim(text=f"{time} {text}", evidence_ids=list(entry.evidence_ids))
        t = parse_time_ns(time)
        if t is None:
            rejections.append(Rejection(claim, "mismatch"))
            continue
        kept, dropped = check_claims([claim], ledger)
        rejections += dropped
        if kept:
            kept_entries.append((t, i, CaseEntry(time_unix_nano=t, text=text, evidence_ids=kept[0].evidence_ids)))
    timeline = [e for _, _, e in sorted(kept_entries, key=lambda k: (k[0], k[1]))]

    rejected: list[CaseRejected] = []
    for h in hypotheses:
        if h.status != "refuted":
            continue
        refuting = [c for c in contributions if c.hypothesis_id == h.id and c.stance == "refutes"]
        reason = "refuted by " + ", ".join(dict.fromkeys(c.line for c in refuting))
        ids = list(dict.fromkeys(c.evidence_id for c in refuting))
        kept, dropped = check_claims([Claim(text=reason, evidence_ids=ids)], ledger)  # a guard (§6.6)
        rejections += dropped
        if kept:
            rejected.append(CaseRejected(hypothesis_id=h.id, reason=reason, evidence_ids=kept[0].evidence_ids))

    blind_names = sorted(
        {r.blind_spot for r in results.values() if r.status == "blind"}
        | {b for h in hypotheses if h.status == "untestable" for b in h.blind_spots}
    )
    steps = [blind_step(n) for n in blind_names][:MAX_NEXT_STEPS]
    refused = 0
    for raw in draft.next_steps:
        if len(steps) >= MAX_NEXT_STEPS:
            break
        step = raw.strip()[:MAX_STEP_CHARS]
        if not step:
            continue
        if mutating(step):
            refused += 1
            continue
        kept, dropped = check_claims([Claim(text=step, evidence_ids=[], general=True)], ledger)
        rejections += dropped
        steps += [c.text for c in kept]

    by_id = {h.id: h for h in hypotheses}
    leader = by_id.get(standing.leader)
    inconclusive = standing.outcome != "conclude"
    verdict = verdict_text(standing, hypotheses, title=lambda h: h.title)  # raises when conclusive with no leader
    if inconclusive or leader is None:
        hypothesis_id, confidence = "", leader.confidence if leader is not None else 0.0
        settle = _settle_with(standing, hypotheses, challenges, results)
    else:
        hypothesis_id, confidence, settle = leader.id, leader.confidence, ""
    data = CaseFileData(
        inconclusive=inconclusive,
        verdict=verdict,
        hypothesis_id=hypothesis_id,
        confidence=confidence,
        timeline=timeline,
        rejected=rejected,
        blind_spot_gap_ids=overlapping_gaps(gaps, subject),
        next_steps=steps,
        settle_with=settle,
    )
    return data, rejections, refused


def case_pb(data: CaseFileData) -> pb.CaseFile:
    """The wire form of the state's case file, field for field."""
    return pb.CaseFile(
        inconclusive=data.inconclusive,
        verdict=data.verdict,
        hypothesis_id=data.hypothesis_id,
        confidence=data.confidence,
        timeline=[
            pb.CaseFileEntry(time_unix_nano=e.time_unix_nano, text=e.text, evidence_ids=e.evidence_ids)
            for e in data.timeline
        ],
        rejected=[
            pb.RejectedHypothesis(hypothesis_id=r.hypothesis_id, reason=r.reason, evidence_ids=r.evidence_ids)
            for r in data.rejected
        ],
        blind_spot_gap_ids=data.blind_spot_gap_ids,
        next_steps=data.next_steps,
        settle_with=data.settle_with,
    )


# --- the Markdown export (§6.7, D6) ---------------------------------------------------------------------------------


def md(text: str) -> str:
    """Whitespace collapsed to single spaces, then every ASCII punctuation character backslash-escaped (F11)."""
    return "".join("\\" + ch if ch in string.punctuation else ch for ch in " ".join(text.split()))


def _cite(ids: Sequence[str], ledger: Mapping[str, pb.Evidence]) -> str:
    out: list[str] = []
    for i in ids:
        record = ledger.get(i)
        if _EVIDENCE_ID.fullmatch(i) and record is not None and _APP_LINK.fullmatch(record.link):
            out.append(f"[{i}]({record.link})")
        else:
            out.append(md(i))
    return ", ".join(out)


def _by_number(i: str) -> tuple[int, str]:
    m = _EVIDENCE_ID.fullmatch(i)
    return (int(m.group(1)), "") if m else (-1, i)


def _section(title: str, rows: Sequence[str]) -> list[str]:
    return [f"## {title}", *(rows or ["- none"])]


def case_markdown(
    case: pb.CaseFile,
    ledger: Mapping[str, pb.Evidence],
    gaps: Sequence[pb.Gap],
    *,
    titles: Mapping[str, str] = _NO_TITLES,
) -> str:
    """Pure, deterministic Markdown of a case file from wire data only (§6.7); LF, one trailing newline."""
    lines = ["# Case file", "", f"**Verdict:** {md(case.verdict)}"]
    percent = round(case.confidence * 100)
    if case.inconclusive:
        lines.append(f"**Inconclusive.** Leading confidence: {percent}%")
    else:
        lines.append(f"**Confidence:** {percent}%")
    lines.append("")
    timeline = [
        f"- {format_time_ns(e.time_unix_nano)} — {md(e.text)} ({_cite(e.evidence_ids, ledger)})" for e in case.timeline
    ]
    cited = dict.fromkeys(
        i for ids in [*(e.evidence_ids for e in case.timeline), *(r.evidence_ids for r in case.rejected)] for i in ids
    )
    evidence = [
        f"- {_cite([i], ledger)}: {md(ledger[i].signal or ledger[i].tool)}, {span(ledger[i])}"
        for i in sorted((i for i in cited if i in ledger), key=_by_number)
    ]
    rejected = [
        f"- {md(titles.get(r.hypothesis_id, r.hypothesis_id))}: {md(r.reason)} ({_cite(r.evidence_ids, ledger)})"
        for r in case.rejected
    ]
    by_gap = {g.gap_id: g for g in gaps}
    blind = [
        f"- {md(g.gap_id)} ({md(g.kind)}, {md(g.tool)}): {md(g.detail)}"
        for g in (by_gap[i] for i in case.blind_spot_gap_ids if i in by_gap)
    ]
    steps = [f"- {md(s)}" for s in case.next_steps]
    lines += _section("Timeline", timeline)
    lines += _section("Evidence", evidence)
    lines += _section("Rejected hypotheses", rejected)
    lines += _section("Blind spots", blind)
    lines += _section("Next steps", steps)
    if case.inconclusive:
        lines += ["## What would settle it", md(case.settle_with)]
    return "\n".join(lines) + "\n"


@REGISTRIES.node("llm.case_file", needs={"streaming", "function_calling"})
async def write_case_file(state: InvestigationState, config: RunnableConfig) -> dict[str, Any]:
    """`case_file`: one writer call, verified by `assemble`, then ClaimRejected*, CaseFileReady and Finished (D1, D22);
    no `except` (D10)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    loaded = ctx.require_config()
    llm = ctx.require_llm()
    role = node_model_role(config)
    prompt = node_prompt(config)
    if prompt is None:
        raise ValueError("case_file needs a prompt (graph.yaml prompt:)")
    standing = state.standing
    if standing is None:
        raise ValueError("case_file needs the standing that the verify node records")
    if state.subject is None:
        raise ValueError("case_file needs the subject")
    results = {r.use: r for r in state.test_results}  # the last entry wins
    ledger = ctx.scope.ledger
    verdict = verdict_text(standing, state.hypotheses, title=trusted_title)
    blocks = case_blocks(standing, state.hypotheses, state.contributions, state.challenges, results, ledger)
    request = case_request(
        loaded.prompts, prompt, verdict, standing.outcome != "conclude", state.hypotheses, blocks, state.question
    )
    emit = get_stream_writer()
    draft = await llm.structured(
        role, request, CaseFileDraft, name="case_file", description=DESCRIPTION, budget=ctx.scope.budget, emit=emit
    )
    data, rejections, refused = assemble(
        draft.value,
        standing=standing,
        hypotheses=state.hypotheses,
        contributions=state.contributions,
        challenges=state.challenges,
        results=results,
        gaps=ctx.scope.gaps,
        subject=state.subject,
        ledger=ledger,
    )
    for r in rejections:
        emit(rejected_event(r))
    emit(pb.CaseFileReady(case_file=case_pb(data)))
    emit(pb.Finished(inconclusive=data.inconclusive, loops=standing.runs - 1))
    log.info(
        "case file %s: %s, %d timeline entries, %d rejected hypotheses, %d gaps, %d next steps, %d claims dropped, "
        "%d steps refused",
        ctx.scope.conversation_id,
        "inconclusive" if data.inconclusive else "conclusive",
        len(data.timeline),
        len(data.rejected),
        len(data.blind_spot_gap_ids),
        len(data.next_steps),
        len(rejections),
        refused,
    )
    return {"case_file": data}
