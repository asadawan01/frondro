"""`differential` (spec L2-M3-S06 §6.9; D11, D19, D21, D25, D26): one structured model call ranks the catalog and may
add hypotheses; the node, not the model, decides the set.

Instructions carry trusted values only (the symptom, the catalog's YAML, the signal statuses and names) through
`Instructions.from_prompt` (D-250, D-262); the question is a user message and each found signal reaches the model as a
`DataBlock` keyed by its evidence id. The set is the playbook's seed (always kept), the model's ranked catalog ids up to
`MAX_HYPOTHESES`, and the sanitized `added-` hypotheses the playbook allows; invalid entries are dropped, never retried.
Every `ModelError`, `BudgetExhausted` and `GatewayNotReady` propagates (D21, D-268). The model's ranking orders and
selects; it is never a belief contribution (D4). The log carries ids and counts only.
"""

import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, Final

from langchain_core.runnables import RunnableConfig
from pydantic import BaseModel

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import Hypothesis
from sre_agent.config.prompts import Prompts
from sre_agent.graph.context import node_context
from sre_agent.investigation import signals
from sre_agent.investigation.frame import Framing, choose_playbook
from sre_agent.investigation.state import (
    DiagnosticLine,
    HypothesisEntry,
    InvestigationState,
    Line,
    SignalHit,
    SignalStatus,
)
from sre_agent.llm.client import node_model_role, node_prompt
from sre_agent.llm.request import DataBlock, DataMessage, InputMessage, Instructions, ModelRequest
from sre_agent.registry import REGISTRIES

MAX_HYPOTHESES: Final = 10  # catalog members of a set
MAX_TITLE_CHARS: Final = 80
MAX_ADDED_LINES: Final = 4
MAX_QUESTION_CHARS: Final = 4000
MAX_DATA_BLOCKS: Final = 20
MAX_SLUG_CHARS: Final = 40
ADDED_PREFIX: Final = "added-"
FALLBACK_QUESTION: Final = "Rank the hypotheses for this symptom."

_SLUG: Final = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")

log = logging.getLogger("sre_agent")


class AddedHypothesis(BaseModel):
    id: str
    title: str
    predicts: list[str]
    refuted_by: list[str]


class Differential(BaseModel):
    """Rank the catalog hypotheses for this investigation and add any it lacks."""

    ranked: list[str]
    added: list[AddedHypothesis]


DESCRIPTION: Final = "Rank the catalog hypotheses for this investigation and add any it lacks."


def differential_request(
    prompts: Prompts,
    prompt: str,
    framing: Framing,
    catalog: Mapping[str, Hypothesis],
    hits: Sequence[SignalHit],
    ledger: Mapping[str, pb.Evidence],
    statuses: Mapping[str, SignalStatus],
    question: str,
) -> ModelRequest:
    """Pure: trusted context into the template, the question as a user message, found signals as data blocks."""
    context: dict[str, object] = {
        "symptom": framing.symptom,
        "catalog": [
            {
                "id": name,
                "title": h.metadata.title or name,
                "fits": framing.symptom in h.applies_to,
                "predicts": list(h.predicts),
                "refuted_by": list(h.refuted_by),
            }
            for name, h in sorted(catalog.items())
        ],
        "statuses": [{"name": n, "status": statuses.get(n, "no_data")} for n in signals.SIGNALS],
        "signal_names": list(signals.SIGNALS),
        "max_added": framing.added.limit if framing.added is not None else 0,
    }
    instructions = Instructions.from_prompt(prompts, prompt, **context)
    text = question[:MAX_QUESTION_CHARS] if question.strip() else FALLBACK_QUESTION
    items: list[InputMessage | DataMessage] = [InputMessage("user", text)]
    blocks = tuple(
        DataBlock(hit.evidence_id, f"{hit.name}: {ledger[hit.evidence_id].excerpt}") for hit in hits[:MAX_DATA_BLOCKS]
    )
    if blocks:
        items.append(DataMessage(blocks))
    return ModelRequest(instructions, tuple(items))


def _distinct(names: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(names))


def catalog_entry(h: Hypothesis) -> HypothesisEntry:
    """A catalog hypothesis with its YAML strengths resolved to weights (D6, D25); unlisted lines are moderate."""
    w = {"strong": h.weights.strong, "moderate": h.weights.moderate, "weak": h.weights.weak}

    def weight(line: str) -> float:
        return w[h.strengths.get(line, "moderate")]

    return HypothesisEntry(
        id=h.metadata.name,
        title=h.metadata.title or h.metadata.name,
        origin="catalog",
        predicts=[Line(name=n, weight=weight(n)) for n in h.predicts],
        refuted_by=[Line(name=n, weight=weight(n)) for n in h.refuted_by],
        tests=[DiagnosticLine(use=t.use, cost=t.cost, weight=weight(t.use)) for t in h.tests],
        absent=h.weights.weak,
        blind_spots=list(h.blind_spots),
    )


def _added(
    result: Differential, framing: Framing, catalog: Mapping[str, Hypothesis], signal_names: Sequence[str]
) -> list[HypothesisEntry]:
    if framing.added is None:
        return []
    weight, vocabulary = framing.added.weight, set(signal_names)
    out: list[HypothesisEntry] = []
    for a in result.added:
        if len(out) == framing.added.limit:
            break
        slug, title = a.id, a.title.strip()[:MAX_TITLE_CHARS]
        hid = ADDED_PREFIX + slug
        if len(slug) > MAX_SLUG_CHARS or _SLUG.fullmatch(slug) is None:
            continue
        if slug in catalog or hid in catalog or any(e.id == hid for e in out) or not title:
            continue
        predicts = _distinct(p for p in a.predicts if p in vocabulary)[:MAX_ADDED_LINES]
        refuted_by = _distinct(r for r in a.refuted_by if r in vocabulary and r not in predicts)[:MAX_ADDED_LINES]
        if not predicts:
            continue
        out.append(
            HypothesisEntry(
                id=hid,
                title=title,
                origin="model",
                predicts=[Line(name=n, weight=weight) for n in predicts],
                refuted_by=[Line(name=n, weight=weight) for n in refuted_by],
                tests=[],
                absent=weight,
                blind_spots=[],
            )
        )
    return out


def sanitize(
    result: Differential, framing: Framing, catalog: Mapping[str, Hypothesis], signal_names: Sequence[str]
) -> list[HypothesisEntry]:
    """Pure, deterministic: the seed, the model's ranked catalog ids (bounded), then the valid added hypotheses."""
    ranked = _distinct(r for r in result.ranked if r in catalog)
    seed = list(framing.seed)
    extra = [r for r in ranked if r not in seed][: max(0, MAX_HYPOTHESES - len(seed))]
    members = {*seed, *extra}
    order = [r for r in ranked if r in members] + [s for s in seed if s not in ranked]
    return [catalog_entry(catalog[name]) for name in order] + _added(result, framing, catalog, signal_names)


def changed(entry: HypothesisEntry) -> pb.HypothesisChanged:
    """The board row for an entry (§6.13)."""
    status = {
        "live": pb.HYPOTHESIS_STATUS_LIVE,
        "refuted": pb.HYPOTHESIS_STATUS_REFUTED,
        "untestable": pb.HYPOTHESIS_STATUS_UNTESTABLE,
    }[entry.status]
    return pb.HypothesisChanged(
        hypothesis_id=entry.id,
        title=entry.title,
        status=status,
        log_odds=entry.log_odds,
        confidence=entry.confidence,
    )


@REGISTRIES.node("llm.hypothesize", needs={"streaming", "function_calling"})
async def hypothesize(state: InvestigationState, config: RunnableConfig) -> dict[str, Any]:
    """`differential`: one structured call in the node's YAML role and prompt; no `except` (D21, D-268)."""
    from langgraph.config import get_stream_writer  # LangGraph is imported only by what runs a graph

    ctx = node_context()
    loaded = ctx.require_config()
    llm = ctx.require_llm()
    role = node_model_role(config)
    prompt = node_prompt(config)
    if prompt is None:
        raise ValueError("differential needs a prompt (graph.yaml prompt:)")
    framing = choose_playbook(state.question, loaded.playbooks, loaded.hypotheses)
    request = differential_request(
        loaded.prompts,
        prompt,
        framing,
        loaded.hypotheses,
        state.signals,
        ctx.scope.ledger,
        state.signal_status,
        state.question,
    )
    emit = get_stream_writer()
    result = await llm.structured(
        role, request, Differential, name="differential", description=DESCRIPTION, budget=ctx.scope.budget, emit=emit
    )
    entries = sanitize(result.value, framing, loaded.hypotheses, tuple(signals.SIGNALS))
    for entry in entries:
        emit(changed(entry))
    added = sum(1 for e in entries if e.origin == "model")
    asked = set(result.value.ranked)
    kept_ranked = sum(1 for e in entries if e.origin == "catalog" and e.id in asked)
    dropped = len(result.value.ranked) - kept_ranked + len(result.value.added) - added
    log.info(
        "differential %s: %d hypotheses (%d seeded, %d ranked, %d added), %d dropped",
        ctx.scope.conversation_id,
        len(entries),
        len(framing.seed),
        len(entries) - len(framing.seed) - added,
        added,
        dropped,
    )
    return {"hypotheses": entries}
