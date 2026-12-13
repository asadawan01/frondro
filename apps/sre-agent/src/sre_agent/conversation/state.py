"""The conversation graph's state, `conversation.v1` (spec L2-M3-S09 §6.3; D1, D13, D23).

It lives on the LangGraph thread keyed by the conversation id. Three groups of keys:
- per-turn keys, reset by each turn's input (`runner.turn_start`);
- keys shared with `investigation.v1`, all plain: `subject`, `question`, `hypotheses`, `contributions`, `challenges`,
  `case_file`. They flow into the subgraph on every investigation and back out of it (§7 F5);
- the conversation's memory: `target`, `seen`, `turns`, `summary`, `case_files`.
The ledger, the gaps and the cache stay in `ConversationScope`; no copy of them is kept here (D1). `recon`,
`test_results`, `standing`, `signals` and `baselines` are never declared (D23, D-274). The module is proto-free, and no
class here starts with `Test` (S01 D27).
"""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from sre_agent.claims import AnswerFields, Claim
from sre_agent.graph.state import GraphState
from sre_agent.investigation.state import CaseFileData, Challenge, Contribution, HypothesisEntry, Subject
from sre_agent.registry import REGISTRIES

_VALUE = ConfigDict(frozen=True, extra="forbid")

RouteName = Literal["answer", "lookup", "investigate"]
Reason = Literal[
    "held",  # the model's (D4)
    "general",
    "quick_lookup",
    "needs_investigation",
    "extends",  # Python's (D7, D11, D12)
    "needs_container",
    "range_too_short",
    "over_budget",
]


class RouteDecision(BaseModel):
    """What `turn.choose_route` recorded; `route.turn` returns its outcome."""

    model_config = _VALUE

    outcome: RouteName
    reason: Reason


class Seen(BaseModel):
    """A container a `list_containers` reply listed (D21)."""

    model_config = _VALUE

    host_id: str
    host_name: str  # "" when the reply had none
    container_id: str
    name: str  # "" when the reply had none
    state: str


class TurnRecord(BaseModel):
    """One answered turn, kept verbatim while it is in the history window (D8)."""

    model_config = _VALUE

    number: int = Field(ge=1)
    route: RouteName
    message: str  # ≤ history.turn_chars
    answer: list[Claim]  # verified, as AnswerReady carried it; rendered ≤ history.turn_chars (history.record_of)
    over_budget: bool = False


@REGISTRIES.state("conversation.v1")
class ConversationState(GraphState, AnswerFields):
    """The conversation graph's state (L2 🔶10): draft → answer from AnswerFields (S07 H2), loops from GraphState."""

    # the conversation (S08 passes it in every turn's input)
    target: Subject | None = None  # ConversationContext as a Subject; None = free scope
    # this turn: reset by runner.turn_start
    number: int = 0
    message: str = ""
    route: RouteDecision | None = None  # turn.choose_route
    notices: list[str] = Field(default_factory=list)  # Python-rendered general sentences, from the router
    limit: str = ""  # "<turn|conversation>.<metric>" when a node stopped at a budget
    # shared with investigation.v1: plain keys (S05 H4, S06 H2, S07 H3)
    subject: Subject | None = None  # the last investigated subject; set by the router
    question: str = ""  # set by the router on investigate
    hypotheses: list[HypothesisEntry] = Field(default_factory=list)
    contributions: list[Contribution] = Field(default_factory=list)
    challenges: list[Challenge] = Field(default_factory=list)
    case_file: CaseFileData | None = None  # this turn's (reset by turn_start)
    # the conversation's memory
    seen: list[Seen] = Field(default_factory=list)  # ≤ inventory.MAX_SEEN; turn.lookup
    turns: list[TurnRecord] = Field(default_factory=list)  # ≤ history.turns; run_turn's close
    summary: str = ""  # ≤ history.summary_chars; run_turn's close
    case_files: list[CaseFileData] = Field(default_factory=list)  # newest last, ≤ MAX_CASE_FILES; run_turn's close
