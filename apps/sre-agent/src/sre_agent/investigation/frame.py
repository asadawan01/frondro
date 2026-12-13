"""`frame` (spec L2-M3-S06 §6.8; D9, D10): pick the playbook from the operator's question, with no model call.

The question's lower-cased `[a-z0-9]+` tokens are matched against each playbook's YAML `keywords`; the most distinct
hits win, ties by name; no hit picks the `unknown` playbook, and with none of those an implicit framing seeds the whole
catalog. YAML declares the keywords, Python owns the matching. `frame` sets the playbook, the symptom and the recon's
baselines; it never sets `subject`, which the invoker passes (S09). The log carries the playbook name and a count,
never the question.
"""

import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final

from sre_agent.config.models import AddedHypotheses, Hypothesis, Playbook
from sre_agent.graph.context import node_context
from sre_agent.investigation.state import InvestigationState
from sre_agent.registry import REGISTRIES

UNKNOWN_SYMPTOM: Final = "unknown"

_TOKEN: Final = re.compile(r"[a-z0-9]+")

log = logging.getLogger("sre_agent")


@dataclass(frozen=True)
class Framing:
    playbook: str  # "" for the implicit framing
    symptom: str
    seed: tuple[str, ...]
    baselines: tuple[str, ...]
    added: AddedHypotheses | None
    hits: int


def _framing(p: Playbook, hits: int) -> Framing:
    return Framing(p.metadata.name, p.symptom, tuple(p.seed), tuple(p.baselines), p.added, hits)


def choose_playbook(question: str, playbooks: Mapping[str, Playbook], catalog: Mapping[str, Hypothesis]) -> Framing:
    """Pure: the playbook for `question` by keyword hits (D9)."""
    tokens = set(_TOKEN.findall(question.lower()))
    by_name = sorted(playbooks.values(), key=lambda p: p.metadata.name)
    scored = [(len(tokens & set(p.keywords)), p) for p in by_name]
    best = max((hits for hits, _ in scored), default=0)
    if best > 0:
        return _framing(next(p for hits, p in scored if hits == best), best)
    unknown = next((p for p in by_name if p.symptom == UNKNOWN_SYMPTOM), None)
    if unknown is not None:
        return _framing(unknown, 0)
    return Framing("", UNKNOWN_SYMPTOM, tuple(sorted(catalog)), (), None, 0)


@REGISTRIES.node("intake.frame")
async def frame(state: InvestigationState) -> dict[str, Any]:
    """`frame`: the playbook, the symptom and the recon's baselines; no model call (🔶9 choice 11 (a))."""
    ctx = node_context()
    loaded = ctx.require_config()
    framing = choose_playbook(state.question, loaded.playbooks, loaded.hypotheses)
    log.info("frame %s: playbook %s, %d keyword hits", ctx.scope.conversation_id, framing.playbook or "-", framing.hits)
    return {"playbook": framing.playbook, "symptom": framing.symptom, "baselines": list(framing.baselines)}
