"""The investigation subgraph's state, `investigation.v1` (spec L2-M3-S05 §6.3, D7, D8; L2-M3-S06 §6.6, D18, D25;
L2-M3-S07 §6.2, D15).

S05 fills subject → recon_plan → recon → signals; S06 extends the model in place: frame → hypotheses → planned_tests →
test_results → contributions; S07 adds skeptic → `challenges`, verify → `standing`, case_file → `case_file`. Fetched
data enters state only as typed, bounded extracts, never raw replies (S05 D7). There are two additive keys, each
appended to by parallel `Send` tasks: `recon` (`recon.fetch`), keyed by `ReconResult.key`, and `test_results`
(`analysts.run`), keyed by `DiagnosticResult.use`, the last entry winning; consumers never read either by position.
Every other key is a plain overwrite. No class here starts with `Test` (S01 D27: pytest collects it from a test module
that imports it).
"""

import operator
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from sre_agent.graph.state import GraphState
from sre_agent.registry import REGISTRIES

_VALUE = ConfigDict(frozen=True, extra="forbid")


class Subject(BaseModel):
    """The container and absolute range an investigation is about (D8): the invoker passes it (L2-M3-S06 D9)."""

    model_config = _VALUE

    host_id: str = Field(min_length=1)
    container_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    start_unix_nano: int = Field(gt=0)
    end_unix_nano: int

    @model_validator(mode="after")
    def _ordered(self) -> "Subject":
        if self.end_unix_nano <= self.start_unix_nano:
            raise ValueError("end_unix_nano must be after start_unix_nano")
        return self


ReconRole = Literal["detail", "stats", "histogram", "errors_histogram", "error_lines"]


class ReconCall(BaseModel):
    """One planned MCP read: one `Send` item."""

    model_config = _VALUE

    role: ReconRole
    window: str  # "incident" or a baseline Duration ("24h", "7d")
    start_unix_nano: int  # the window this call reads (W or a baseline)
    end_unix_nano: int
    tool: str
    arguments: dict[str, str | int | bool]

    @property
    def key(self) -> str:
        return f"{self.role}@{self.window}"


class DetailExtract(BaseModel):
    model_config = _VALUE

    kind: Literal["detail"] = "detail"
    state: str
    started_at: str
    finished_at: str
    exit_code: int | None


class StatsExtract(BaseModel):
    model_config = _VALUE

    kind: Literal["stats"] = "stats"
    step_s: float
    times_ns: list[int]  # each point's window end
    memory: list[float | None]
    memory_max: list[float | None]
    cpu: list[float | None]
    limit_bytes: int | None


class HistogramExtract(BaseModel):
    model_config = _VALUE

    kind: Literal["histogram"] = "histogram"
    step_s: float
    starts_ns: list[int]
    counts: list[int]  # stdout + stderr


class LinesExtract(BaseModel):
    model_config = _VALUE

    kind: Literal["lines"] = "lines"
    times_ns: list[int]
    times: list[str]  # the reply's timestamp strings
    texts: list[str]  # message, at most MAX_LINE_CHARS
    more: bool  # newerCursor set: the read stopped at the line limit


Extract = Annotated[DetailExtract | StatsExtract | HistogramExtract | LinesExtract, Field(discriminator="kind")]


class ReconResult(BaseModel):
    model_config = _VALUE

    key: str  # ReconCall.key
    call_id: str
    outcome: int  # investigator_pb2.ToolOutcome
    cached: bool
    evidence_ids: list[str]  # ToolReply.evidence ids: one per OK call for these four tools
    extract: Extract | None  # None unless OK and the role is read by a signal (§6.5)


SignalStatus = Literal["found", "none", "no_data"]


class SignalHit(BaseModel):
    model_config = _VALUE

    name: str
    evidence_id: str


# --- S06: hypotheses, planned tests, results and contributions (spec L2-M3-S06 §6.6) ------------------------------


class Window(BaseModel):
    model_config = _VALUE

    name: str  # "incident" or a baseline Duration
    start_unix_nano: int
    end_unix_nano: int


class PlannedTest(BaseModel):
    """One `Send` item for `analysts.run` (D-276: the target takes Any)."""

    model_config = _VALUE

    use: str  # a registered diagnostic
    cost: int  # the largest YAML cost among its live listers
    calls: int  # the diagnostic's declared maximum
    hypotheses: list[str]  # the live hypotheses that list it, in set order
    subject: Subject
    windows: list[Window]  # incident first, then baselines in recon_plan order


DiagnosticStatus = Literal["found", "none", "blind"]


class DiagnosticResult(BaseModel):
    model_config = _VALUE

    use: str
    status: DiagnosticStatus
    evidence_ids: list[str]  # found: [derived id] or the supporting reads; none: the reads; blind: []
    blind_spot: str  # a Name when blind, else ""
    calls: int  # Gateway.calls made (cached included)


class Line(BaseModel):
    model_config = _VALUE

    name: str  # a signal name
    weight: float  # > 0: the magnitude when found


class DiagnosticLine(BaseModel):
    model_config = _VALUE

    use: str
    cost: int
    weight: float


HypothesisStatusName = Literal["live", "refuted", "untestable"]


class HypothesisEntry(BaseModel):
    """One member of the hypothesis set, its catalog data copied as resolved weights (D25)."""

    model_config = _VALUE

    id: str  # catalog name, or "added-<slug>"
    title: str
    origin: Literal["catalog", "model"]
    predicts: list[Line]
    refuted_by: list[Line]
    tests: list[DiagnosticLine]
    absent: float  # catalog: weights.weak; model: added.weight
    blind_spots: list[str]
    status: HypothesisStatusName = "live"
    log_odds: float = 0.0
    confidence: float = 0.5


class Contribution(BaseModel):
    model_config = _VALUE

    hypothesis_id: str
    line: str  # the signal or test it came from
    evidence_id: str
    weight: float  # signed
    stance: Literal["supports", "refutes"]


# --- S07: challenges, the standing and the case file (spec L2-M3-S07 §6.2) -----------------------------------------

ChallengeKind = Literal["redeploy", "coverage_gap", "archive_lag", "clock_skew", "refutation"]
Disposition = Literal["test", "flag"]


class Challenge(BaseModel):
    """A skeptic challenge against the leader; identity `(kind, hypothesis_id, rival, test)` (D7, D18)."""

    model_config = _VALUE

    kind: ChallengeKind
    hypothesis_id: str  # the leader it challenges
    rival: str = ""  # refutation: a live hypothesis of the set, else ""
    test: str = ""  # set iff disposition == "test": a registered diagnostic
    disposition: Disposition
    text: str  # rendered by Python from trusted values (D7)
    evidence_ids: list[str] = Field(default_factory=list)  # clock_skew: one record per host
    gap_ids: list[str] = Field(default_factory=list)  # coverage_gap: the overlapping gaps

    @property
    def identity(self) -> tuple[str, str, str, str]:
        return (self.kind, self.hypothesis_id, self.rival, self.test)


Outcome = Literal["conclude", "test_more", "inconclusive"]
Why = Literal["confident", "no_live_hypothesis", "low_confidence", "small_margin", "challenge_open", "challenge_upheld"]


class Standing(BaseModel):
    """What `verify` (`claims.standing`) decided this pass; `route.after_verify` returns its outcome (D8, D17)."""

    model_config = _VALUE

    outcome: Outcome
    why: Why
    leader: str  # "" when no hypothesis is live
    runner_up: str
    runs: int  # this run of the route's node, 1-based (= loops[node] after the bump)
    next_tests: list[str]  # the `use`s planning.next_round would run next


class CaseEntry(BaseModel):
    """≙ pb.CaseFileEntry."""

    model_config = _VALUE

    time_unix_nano: int
    text: str
    evidence_ids: list[str]


class CaseRejected(BaseModel):
    """≙ pb.RejectedHypothesis."""

    model_config = _VALUE

    hypothesis_id: str
    reason: str
    evidence_ids: list[str]


class CaseFileData(BaseModel):
    """≙ pb.CaseFile, field for field; `casefile.case_pb` converts (this module stays proto-free)."""

    model_config = _VALUE

    inconclusive: bool
    verdict: str
    hypothesis_id: str
    confidence: float
    timeline: list[CaseEntry]
    rejected: list[CaseRejected]
    blind_spot_gap_ids: list[str]
    next_steps: list[str]
    settle_with: str


@REGISTRIES.state("investigation.v1")
class InvestigationState(GraphState):
    """The investigation subgraph's state (L2 🔶9). S05: subject → recon → signals; S06: the differential; S07: the
    skeptic, the standing and the case file."""

    subject: Subject | None = None
    question: str = ""  # input (S09)
    recon_plan: list[ReconCall] = Field(default_factory=list)
    recon: Annotated[list[ReconResult], operator.add] = Field(default_factory=list)  # additive (S05 D7)
    signals: list[SignalHit] = Field(default_factory=list)
    signal_status: dict[str, SignalStatus] = Field(default_factory=dict)
    playbook: str = ""  # frame
    symptom: str = ""  # frame
    baselines: list[str] = Field(default_factory=list)  # frame → gather (S06 D10)
    hypotheses: list[HypothesisEntry] = Field(default_factory=list)  # differential, then beliefs
    planned_tests: list[PlannedTest] = Field(default_factory=list)  # plan_tests; always written (S06 D12)
    test_results: Annotated[list[DiagnosticResult], operator.add] = Field(default_factory=list)  # additive (S06 D18)
    contributions: list[Contribution] = Field(default_factory=list)  # beliefs
    challenges: list[Challenge] = Field(default_factory=list)  # skeptic: previous + new (plain overwrite)
    standing: Standing | None = None  # verify (claims.standing)
    case_file: CaseFileData | None = None  # case_file
