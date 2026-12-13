"""The four configuration document kinds (spec L2-M3-S01 §6.3; L2_SCOPE.md §3.8; L2_DESIGN.md §6.9).

YAML declares structure and domain knowledge; Python owns behaviour. Every model is strict, forbids unknown keys and
is frozen (D24); the committed JSON Schemas under apps/sre-agent/schemas are generated from these (D6), so a change
here is followed by `sre-agent config schemas --out schemas`.
"""

import re
from typing import Annotated, Final, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationInfo, field_validator, model_validator

API_VERSION: Final = "sre.investigator/v1"

# What a provider can do and a node may need (D8); strict_functions: the provider accepts strict function schemas,
# read by the LLM client (spec L2-M3-S03 D4).
Capability = Literal["streaming", "function_calling", "strict_functions"]

# Name patterns (§6.2). Ident excludes LangGraph's reserved ':' and '|' and its __start__ / __end__.
Ident = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*$", max_length=63)]
Name = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$", max_length=127)]
Slug = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$", max_length=63)]
Target = Annotated[str, StringConstraints(pattern=r"^([a-z][a-z0-9_]*|END)$", max_length=63)]
PromptFile = Annotated[str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9_-]*\.j2$", max_length=80)]
ModelId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]*$", max_length=128)]
Duration = Annotated[str, StringConstraints(pattern=r"^[1-9][0-9]*[mhd]$", max_length=8)]

END: Final = "END"


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Metadata(Strict):
    name: Slug = Field(description="The document's name, a lower-case slug.")
    title: Annotated[str, StringConstraints(min_length=1, max_length=120)] | None = None


class Document(Strict):
    """What every document carries: the header (checked before validation) and its metadata."""

    api_version: Literal["sre.investigator/v1"] = Field(alias="apiVersion")
    metadata: Metadata


# --- agent.yaml ---------------------------------------------------------------------------------------------------


class ProviderConfig(Strict):
    flags: list[Capability] = Field(description="What the provider supports; a node's needs must be among them.")
    models: Annotated[dict[Ident, ModelId], Field(min_length=1)] = Field(
        description="A model id per role (RoleModel in investigator.proto)."
    )

    @model_validator(mode="after")
    def _flags_unique(self) -> Self:
        if len(set(self.flags)) != len(self.flags):
            raise ValueError("flags must not repeat a capability")
        return self


class Providers(Strict):
    """The two providers (the Provider enum and SRE_LLM_PROVIDER values); both are checked (D8)."""

    openai_api_key: ProviderConfig
    chatgpt_plan: ProviderConfig


# The MCP tool gateway and the budgets (spec L2-M3-S02 §6.1; D5, D6, D9, D11, D13, D22).

Endpoint = Annotated[
    str, StringConstraints(pattern=r"^https?://[A-Za-z0-9.-]+(:[0-9]{1,5})?(/[A-Za-z0-9._~-]+)*/?$", max_length=200)
]

# A replacement's group reference: \N or \g<N> / \g<name>; any other escape is skipped (D13).
_GROUP_REF: Final = re.compile(r"\\(?:g<([^>]*)>|([1-9][0-9]?))|\\.")


class BusyBackoff(Strict):
    max_retries: Annotated[int, Field(ge=0, le=5)] = Field(description="`busy` replies retried before BUSY (D6).")
    base_delay_ms: Annotated[int, Field(ge=50, le=10_000)] = Field(description="The first retry's delay bound.")
    max_delay_ms: Annotated[int, Field(ge=50, le=60_000)] = Field(description="The cap of the doubling delay.")

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        if self.max_delay_ms < self.base_delay_ms:
            raise ValueError("max_delay_ms must be at least base_delay_ms")
        return self


class ConcurrencyClass(Strict):
    limit: Annotated[int, Field(ge=1, le=2)] = Field(
        description="Calls in flight; at most MCP's per-caller share of 2."
    )
    per_host: bool = Field(description="One limit per host argument (no host: the key '*'); false: one overall.")


class WhenAny(Strict):
    arguments: Annotated[list[Ident], Field(min_length=1)] = Field(description="Arguments that switch the classes.")
    classes: Annotated[list[Ident], Field(min_length=1)] = Field(description="The classes used instead of the base.")


class ToolRule(Strict):
    classes: Annotated[list[Ident], Field(min_length=1)] = Field(description="The concurrency classes a call takes.")
    when_any: WhenAny | None = Field(
        default=None, description="If the call sets any of these arguments, these classes replace the base ones."
    )


class CacheBounds(Strict):
    max_entries: Annotated[int, Field(ge=1, le=4096)] = Field(description="Results kept per conversation (LRU).")
    max_bytes: Annotated[int, Field(ge=65_536, le=67_108_864)] = Field(description="Bytes kept per conversation.")
    live_ttl_ms: Annotated[int, Field(ge=1_000, le=86_400_000)] = Field(
        description="How long a result relative to now is reused (D9)."
    )


class EvidenceBounds(Strict):
    excerpt_max_chars: Annotated[int, Field(ge=256, le=16_384)] = Field(description="An evidence excerpt's cap.")


class RedactionPattern(Strict):
    name: Ident
    regex: Annotated[str, StringConstraints(min_length=1, max_length=512)] = Field(description="A Python regex.")
    replacement: Annotated[str, StringConstraints(max_length=128)] = Field(
        description="re.sub's replacement; it may reference only groups the regex defines."
    )

    @model_validator(mode="after")
    def _compiles(self) -> Self:
        try:
            pattern = re.compile(self.regex)
        except re.error as exc:
            raise ValueError(f"regex does not compile: {exc}") from exc
        for match in _GROUP_REF.finditer(self.replacement):
            named, number = match.group(1), match.group(2)
            ref = number if number is not None else named
            if ref is None:
                continue
            known = int(ref) <= pattern.groups if ref.isdigit() else ref in pattern.groupindex
            if not known:
                raise ValueError(f"replacement references group {ref}, which the regex does not define")
        return self


class Redaction(Strict):
    enabled: bool = Field(default=True, description="On by default (L2 choice 10a).")
    patterns: list[RedactionPattern] = Field(default_factory=list, description="Applied in order (D13).")

    @model_validator(mode="after")
    def _names_unique(self) -> Self:
        names = [p.name for p in self.patterns]
        if len(set(names)) != len(names):
            raise ValueError("pattern names must be unique")
        return self


class McpConfig(Strict):
    endpoint: Endpoint = Field(description="The backend's MCP endpoint (POST /mcp).")
    call_timeout_ms: Annotated[int, Field(ge=1_000, le=60_000)] = Field(description="One call's deadline.")
    readiness_retry_ms: Annotated[int, Field(ge=1_000, le=600_000)] = Field(
        description="How often a not-ready gateway probes again (D3)."
    )
    busy: BusyBackoff
    classes: Annotated[dict[Ident, ConcurrencyClass], Field(min_length=1)] = Field(
        description="The concurrency classes, matching MCP's shares (D5)."
    )
    tools: Annotated[dict[Ident, ToolRule], Field(min_length=1)] = Field(
        description="Every tool the gateway may call, with its classes; readiness needs all of them listed (D4)."
    )
    cache: CacheBounds
    evidence: EvidenceBounds
    redaction: Redaction

    @model_validator(mode="after")
    def _classes_known(self) -> Self:
        for tool, rule in self.tools.items():
            lists = [rule.classes] + ([rule.when_any.classes] if rule.when_any is not None else [])
            for names in lists:
                if len(set(names)) != len(names):
                    raise ValueError(f"tool {tool!r} repeats a class in one list")
                for name in names:
                    if name not in self.classes:
                        raise ValueError(f"tool {tool!r} names class {name!r}, which classes does not define")
        return self


class BudgetLimits(Strict):
    tool_calls: Annotated[int, Field(ge=1, le=100_000)]
    model_calls: Annotated[int, Field(ge=1, le=100_000)]
    tokens: Annotated[int, Field(ge=1, le=1_000_000_000)]
    wall_time_ms: Annotated[int, Field(ge=1_000, le=604_800_000)]


class Budgets(Strict):
    """Per turn and per conversation (🔶10; D11); the wire limit is never 0."""

    turn: BudgetLimits
    conversation: BudgetLimits

    @model_validator(mode="after")
    def _turn_within_conversation(self) -> Self:
        for field in BudgetLimits.model_fields:
            if getattr(self.turn, field) > getattr(self.conversation, field):
                raise ValueError(f"turn.{field} must not exceed conversation.{field}")
        return self


class ModelRetry(Strict):
    """LangGraph RetryPolicy numbers for one model request (spec L2-M3-S03 D5); backoff_factor is 2, jitter on."""

    max_attempts: Annotated[int, Field(ge=1, le=5)] = Field(description="Requests per call, the first included.")
    initial_interval_ms: Annotated[int, Field(ge=100, le=60_000)] = Field(description="The first retry's base delay.")
    max_interval_ms: Annotated[int, Field(ge=100, le=300_000)] = Field(description="The cap of the doubling delay.")


class AnswerDeltas(Strict):
    """Coalescing of streamed text into AnswerDelta/NarrativeDelta (spec L2-M3-S03 D17)."""

    min_chars: Annotated[int, Field(ge=1, le=4_096)] = Field(description="A delta is emitted once this many wait.")
    max_interval_ms: Annotated[int, Field(ge=0, le=10_000)] = Field(
        description="Or once this long has passed since the last delta."
    )


class LlmConfig(Strict):
    """The LLM client (spec L2-M3-S03 D21). No endpoint: the API base URL is fixed in code (D15)."""

    call_timeout_ms: Annotated[int, Field(ge=1_000, le=900_000)] = Field(description="One request's whole deadline.")
    models_check_retry_ms: Annotated[int, Field(ge=1_000, le=3_600_000)] = Field(
        description="How often a transient start-up model check runs again (D7)."
    )
    max_output_chars: Annotated[int, Field(ge=1_000, le=1_000_000)] = Field(
        description="Streamed text, refusal and argument characters one request may return (D6)."
    )
    retry: ModelRetry
    answer_deltas: AnswerDeltas


class HistoryBounds(Strict):
    """The conversation history each model request carries (spec L2-M3-S09 D8); in characters."""

    turns: Annotated[int, Field(ge=1, le=50)] = Field(description="Answered turns passed verbatim to the model.")
    turn_chars: Annotated[int, Field(ge=200, le=60_000)] = Field(
        description="The cap on each history message and on the current message."
    )
    summary_chars: Annotated[int, Field(ge=200, le=100_000)] = Field(description="The rolling summary's bound.")


class EvidenceItems(Strict):
    """The compact cited evidence items each model request carries (spec L2-M3-S09 D8; the spec's EvidenceBounds,
    renamed because `mcp.evidence` already owns that name)."""

    items: Annotated[int, Field(ge=1, le=200)] = Field(description="Evidence records passed to the model per request.")
    item_chars: Annotated[int, Field(ge=100, le=10_000)] = Field(description="The cap on each record's text.")


class LookupBounds(Strict):
    max_steps: Annotated[int, Field(ge=1, le=20)] = Field(description="Model steps of one lookup turn.")
    max_calls_per_step: Annotated[int, Field(ge=1, le=10)] = Field(description="MCP reads one step may make.")


class ConversationConfig(Strict):
    """The conversation layer (spec L2-M3-S09 D6, D8)."""

    history: HistoryBounds
    evidence: EvidenceItems
    lookup: LookupBounds


class ListBounds(Strict):
    """ListConversations paging (spec L2-M3-S08 D14)."""

    default_page: Annotated[int, Field(ge=1, le=1_000)] = Field(description="ListConversations page_size 0.")
    max_page: Annotated[int, Field(ge=1, le=1_000)] = Field(description="The cap on page_size.")

    @model_validator(mode="after")
    def _default_within_max(self) -> Self:
        if self.default_page > self.max_page:
            raise ValueError("default_page must not exceed max_page")
        return self


class Retention(Strict):
    """Whichever removes first (spec L2-M3-S08 D14, D21): age bounds stored excerpts, count bounds volume."""

    max_age: Duration = Field(description="Conversations idle longer are removed (never one with an open turn).")
    max_conversations: Annotated[int, Field(ge=1, le=100_000)] = Field(description="Only the newest are kept.")


class ServerConfig(Strict):
    """The gRPC server and its persistence (spec L2-M3-S08 D14); provisional, tuned by L2-M3-X04."""

    max_running_turns: Annotated[int, Field(ge=1, le=32)] = Field(description="Turns running at once (N).")
    scopes_held: Annotated[int, Field(ge=1, le=256)] = Field(description="Conversations whose scope stays in memory.")
    subscriber_buffer: Annotated[int, Field(ge=16, le=65_536)] = Field(description="Events one stream may lag by.")
    message_chars: Annotated[int, Field(ge=1, le=60_000)] = Field(description="The bound on a message's text.")
    list: ListBounds
    retention: Retention

    @model_validator(mode="after")
    def _running_within_held(self) -> Self:
        if self.max_running_turns > self.scopes_held:
            raise ValueError("max_running_turns must not exceed scopes_held")
        return self


class AgentConfig(Document):
    kind: Literal["AgentConfig"]
    providers: Providers
    llm: LlmConfig
    mcp: McpConfig
    budgets: Budgets
    conversation: ConversationConfig
    server: ServerConfig

    @model_validator(mode="after")
    def _message_within_history(self) -> Self:
        # An accepted message is never cut by the conversation layer (spec L2-M3-S08 D14).
        if self.server.message_chars > self.conversation.history.turn_chars:
            raise ValueError("server.message_chars must not exceed conversation.history.turn_chars")
        return self


# --- graph.yaml ---------------------------------------------------------------------------------------------------


class Ui(Strict):
    """Hints for the graph view (D1, D11); never the wire's run-time GraphNode.lane."""

    label: Annotated[str, StringConstraints(min_length=1, max_length=60)] | None = None
    column: Ident | None = None


class SendSpec(Strict):
    over: Ident = Field(description="A list field of the body's state model; one task per item.")
    to: Ident = Field(description="A node id in the same body (D13).")


class Node(Strict):
    id: Ident
    uses: Name | None = Field(default=None, description="A registered node function.")
    graph: Ident | None = Field(default=None, description="A key of the document's subgraphs.")
    send: SendSpec | None = None
    model: Ident | None = Field(default=None, description="A model role of agent.yaml; uses-nodes only.")
    prompt: PromptFile | None = Field(default=None, description="A file in prompts/; requires model.")
    ui: Ui | None = None

    @model_validator(mode="after")
    def _one_kind(self) -> Self:
        if (self.uses is None) == (self.graph is None):
            raise ValueError("a node has exactly one of uses and graph")
        if self.graph is not None and (self.send, self.model, self.prompt) != (None, None, None):
            raise ValueError("a graph node takes no send, model or prompt")
        if self.prompt is not None and self.model is None:
            raise ValueError("prompt requires model")
        return self


class Route(Strict):
    router: Name = Field(description="A registered router function.")
    outcomes: Annotated[dict[Ident, Target], Field(min_length=1)] = Field(
        description="Each outcome the router returns, and the node (or END) it leads to."
    )
    max_loops: Annotated[int, Field(ge=1, le=100)] | None = Field(
        default=None, description="The most times the looping outcomes are taken in one run of the body (D17)."
    )
    on_max_loops: Ident | None = Field(default=None, description="The outcome taken once max_loops is spent.")

    @model_validator(mode="after")
    def _bounded_together(self) -> Self:
        if (self.max_loops is None) != (self.on_max_loops is None):
            raise ValueError("max_loops and on_max_loops are set together")
        return self


class Body(Strict):
    """A graph body: the root (conversation) graph or a subgraph (D2)."""

    state: Name = Field(description="A registered state model.")
    entry: Ident
    nodes: Annotated[list[Node], Field(min_length=1)]
    edges: list[Annotated[list[Target], Field(min_length=2)]] = Field(
        default_factory=list, description="Paths of node ids; consecutive pairs are plain edges; END only last."
    )
    routes: dict[Ident, Route] = Field(default_factory=dict, description="Keyed by the node the route leaves.")


class Graph(Body, Document):
    kind: Literal["Graph"]
    subgraphs: dict[Ident, Body] = Field(default_factory=dict, description="Named bodies a graph node runs.")


# --- hypotheses/*.yaml (spec L2-M3-S06 §6.1; D6, D30) ---------------------------------------------------------------

# How much a line weighs when found (L2-M3-S06 D6); an unlisted line is moderate.
Strength = Literal["strong", "moderate", "weak"]
Keyword = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]+$", max_length=32)]


def _unique(values: list[str], what: str) -> list[str]:
    repeated = sorted({v for v in values if values.count(v) > 1})
    if repeated:
        raise ValueError(f"{what} must not repeat: {', '.join(repeated)}")
    return values


class DiagnosticTest(Strict):
    use: Name = Field(description="A registered diagnostic test.")
    cost: Annotated[int, Field(ge=1, le=100)]


class Weights(Strict):
    strong: Annotated[float, Field(gt=0)]
    moderate: Annotated[float, Field(gt=0)]
    weak: Annotated[float, Field(gt=0)]


class Hypothesis(Document):
    kind: Literal["Hypothesis"]
    applies_to: Annotated[list[Slug], Field(min_length=1)]
    predicts: Annotated[list[Name], Field(min_length=1)] = Field(description="Registered signals.")
    refuted_by: list[Name] = Field(default_factory=list, description="Registered signals.")
    tests: list[DiagnosticTest] = Field(default_factory=list)
    weights: Weights
    blind_spots: list[Name] = Field(
        default_factory=list, description="Evidence the agent cannot collect; named, never resolved."
    )
    strengths: dict[Name, Strength] = Field(
        default_factory=dict,
        description="How much a line weighs when found: a predicted or refuting signal, or a test; unlisted lines "
        "are moderate.",
    )

    # Field-level, so a defect reports at its own key (D30). A field that failed is absent from info.data: skip it.
    @field_validator("predicts")
    @classmethod
    def _predicts_unique(cls, v: list[str]) -> list[str]:
        return _unique(v, "predicts")

    @field_validator("refuted_by")
    @classmethod
    def _refuted_by_apart(cls, v: list[str], info: ValidationInfo) -> list[str]:
        _unique(v, "refuted_by")
        shared = sorted(set(v) & set(info.data.get("predicts", ())))
        if shared:
            raise ValueError(f"a line cannot both predict and refute: {', '.join(shared)}")
        return v

    @field_validator("tests")
    @classmethod
    def _tests_unique(cls, v: list[DiagnosticTest]) -> list[DiagnosticTest]:
        _unique([t.use for t in v], "tests[].use")
        return v

    @field_validator("strengths")
    @classmethod
    def _strengths_own_lines(cls, v: dict[str, str], info: ValidationInfo) -> dict[str, str]:
        fields = ("predicts", "refuted_by", "tests")
        if not all(f in info.data for f in fields):
            return v
        lines = {*info.data["predicts"], *info.data["refuted_by"], *(t.use for t in info.data["tests"])}
        unknown = sorted(set(v) - lines)
        if unknown:
            raise ValueError(f"not a line of this hypothesis (predicts, refuted_by, tests[].use): {', '.join(unknown)}")
        return v


# --- playbooks/*.yaml (spec L2-M3-S06 §6.1; D9, D10, D11) -----------------------------------------------------------


class AddedHypotheses(Strict):
    limit: Annotated[int, Field(ge=1, le=3)] = Field(description="The most hypotheses the model may add.")
    weight: Annotated[float, Field(gt=0)] = Field(description="The log-odds weight of each of their lines.")


class Playbook(Document):
    kind: Literal["Playbook"]
    symptom: Slug
    seed: Annotated[list[Slug], Field(min_length=1, max_length=10)] = Field(
        description="Hypothesis metadata.name values."
    )
    gather_first: list[Ident] = Field(default_factory=list, description="MCP tool names (checked live by S02).")
    baselines: Annotated[list[Duration], Field(max_length=3)] = Field(
        default_factory=list, description="The recon's baseline windows; empty: the default (24h, 7d)."
    )
    keywords: list[Keyword] = Field(default_factory=list, description="Question words that pick this playbook.")
    added: AddedHypotheses | None = Field(default=None, description="Absent: the model may not add hypotheses.")

    @field_validator("baselines")
    @classmethod
    def _baselines_unique(cls, v: list[str]) -> list[str]:
        return _unique(v, "baselines")

    @field_validator("keywords")
    @classmethod
    def _keywords_unique(cls, v: list[str]) -> list[str]:
        return _unique(v, "keywords")
