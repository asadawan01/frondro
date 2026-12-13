/**
 * The chat's state: a conversation's event log folded into turns (`L2-M3-W05` §6.3). The event
 * stream is the one source (D14, D27) and P02's ordering rules 1–6 (`spec_L2-M3-P02.md:678-711`)
 * are this reducer's contract, so a live stream and a replay fold to the same state.
 *
 * Invariant 5 (D17): events are **folded**, never kept — deltas become one string per turn and the
 * work kinds become counts and three conversation-wide maps — so memory follows the conversation's
 * content, which the agent bounds (budgets, `server.retention`, `server.message_chars`). The fold
 * shares structure: an event touches one `TurnView`, so a replay re-renders only the turn it
 * changed (D28). `NarrativeDelta` and a kind newer than the generated code only advance `lastSeq`.
 *
 * `L2-M3-W07` (§6.1, D26; D-313) folds the work kinds — node runs, tool calls, the turn's evidence
 * and gap ids, hypotheses with their log-odds, contributions, skeptic challenges, the latest budget
 * tick, the failed node and `Finished` — into each turn's `panel`, here and nowhere else, so the work
 * panel reads the same one fold the thread does and a live stream and a replay give the same panel.
 * A kind that changes nothing returns the same `TurnView`; no event is kept, and every per-turn list
 * is bounded by the agent's per-turn budgets (invariant 5). Pure, no directive.
 */

import {
  TurnState,
  type AnswerSegment,
  type BeliefContribution,
  type BudgetTick,
  type CaseFile,
  type ClaimRejected,
  type ConversationEvent,
  type Evidence,
  type Gap,
  type SkepticChallenge,
} from "@/gen/observability/sre/v1/investigator_pb";

/** One run of a graph node: `NodeStarted` … `NodeFinished` (D-297). */
export type NodeRun = {
  nodeId: string;
  runId: string;
  /** `NodeStarted.loop`; 0 for a run seen only by its `NodeFinished`. */
  loop: number;
  /** The `NodeStarted` event's time; 0n when only `NodeFinished` was seen. */
  startedNs: bigint;
  /** `NodeFinished`, sent on success only (S08 D30); null while open. */
  finished: { durationMs: bigint; tokens: bigint; modelId: string; promptHash: string } | null;
};

/** One `ToolCall`, with its `ToolResult` once paired by `call_id` (D-253). */
export type ToolRow = {
  callId: string;
  /** "" for a result seen without its call. */
  tool: string;
  nodeId: string;
  /** Redacted by the agent (proto :282); shown as plain text only. */
  argumentsJson: string;
  /** The `ToolCall` event's time; 0n for an orphan result. */
  calledNs: bigint;
  result: { outcome: number; durationMs: bigint; busyRetries: number; cached: boolean; evidenceIds: readonly string[]; error: string } | null;
};

export type BoardRow = { hypothesisId: string; title: string; status: number; logOdds: number; confidence: number };

/** W07 (D26): a turn's work, folded; every list is bounded by the agent's per-turn budgets. */
export type TurnPanel = {
  /** `TurnStarted.config_digest`. */
  configDigest: string;
  /** First-seen order. */
  runs: readonly NodeRun[];
  /** `ToolCall` order. */
  calls: readonly ToolRow[];
  /** Distinct, first seen via `EvidenceAdded` or `ToolResult.evidence_ids`. */
  evidenceIds: readonly string[];
  /** Distinct, `GapFound` order. */
  gapIds: readonly string[];
  /** The latest `HypothesisChanged` per id in this turn, first-seen order. */
  board: ReadonlyMap<string, BoardRow>;
  contributions: readonly BeliefContribution[];
  challenges: readonly SkepticChallenge[];
  /** The turn's latest `BudgetTick`. */
  budget: BudgetTick | null;
  /** `Failed.node_id`; "" when none or empty. */
  failedNodeId: string;
  finished: { inconclusive: boolean; loops: number } | null;
};

/** The empty panel `newTurn` starts from; shared, never mutated. */
export const EMPTY_PANEL: TurnPanel = {
  configDigest: "",
  runs: [],
  calls: [],
  evidenceIds: [],
  gapIds: [],
  board: new Map(),
  contributions: [],
  challenges: [],
  budget: null,
  failedNodeId: "",
  finished: null,
};

export type TurnView = {
  turnId: string;
  /** `TurnStarted.number`; 0 until seen. */
  number: number;
  /** The `TurnStarted` event's time. */
  startedNs: bigint;
  userText: string;
  /** `Route`; ROUTE_UNSPECIFIED (0) until `RouteChosen`; unknown numbers kept. */
  route: number;
  reason: string;
  /** Concatenated `AnswerDelta` text since the last resume (D12); raw, markers kept. */
  draft: string;
  answer: AnswerSegment[] | null;
  rejected: ClaimRejected[];
  /** `TurnState`: RUNNING from `TurnStarted`; any number from `TurnFinished` is kept. */
  state: number;
  pause: { reason: number; detail: string; resumeAfterNs: bigint } | null;
  failure: string | null;
  caseFile: CaseFile | null;
  /** D3: this turn's own counts; the latest status per hypothesis id. */
  work: { evidence: number; gaps: number; hypotheses: ReadonlyMap<string, number> };
  /** Set by `Paused`; the next event of the turn that is not `TurnFinished` or `Paused` resumes it. */
  resumePending: boolean;
  /** W07 (D26): the turn's work for the panel. */
  panel: TurnPanel;
};

export type ChatState = {
  lastSeq: bigint;
  /** In first-seen order. */
  turns: readonly TurnView[];
  /** Conversation-wide: a follow-up cites earlier evidence (proto :319). */
  ledger: ReadonlyMap<string, Evidence>;
  gaps: ReadonlyMap<string, Gap>;
  hypotheses: ReadonlyMap<string, { title: string; status: number; confidence: number }>;
};

export const initialChatState: ChatState = { lastSeq: 0n, turns: [], ledger: new Map(), gaps: new Map(), hypotheses: new Map() };

function newTurn(turnId: string): TurnView {
  return {
    turnId,
    number: 0,
    startedNs: 0n,
    userText: "",
    route: 0,
    reason: "",
    draft: "",
    answer: null,
    rejected: [],
    state: TurnState.RUNNING,
    pause: null,
    failure: null,
    caseFile: null,
    work: { evidence: 0, gaps: 0, hypotheses: new Map() },
    resumePending: false,
    panel: EMPTY_PANEL,
  };
}

const withEntry = <V>(map: ReadonlyMap<string, V>, key: string, value: V): ReadonlyMap<string, V> => new Map(map).set(key, value);

/** The turn with `patch` applied to its panel (§6.1). */
const withPanel = (turn: TurnView, patch: Partial<TurnPanel>): TurnView => ({ ...turn, panel: { ...turn.panel, ...patch } });

/** `ids` with each of `more` not yet in it appended; the same array when nothing is new. */
function appendDistinct(ids: readonly string[], more: readonly string[]): readonly string[] {
  const added = more.filter((id, i) => !ids.includes(id) && more.indexOf(id) === i);
  return added.length === 0 ? ids : [...ids, ...added];
}

/** The index of the last element matching `test`, or -1. */
function lastIndex<T>(items: readonly T[], test: (item: T) => boolean): number {
  for (let i = items.length - 1; i >= 0; i -= 1) if (test(items[i] as T)) return i;
  return -1;
}

/** W07's rules per work kind (§6.1), after W05's handling of the same kind; the same `TurnView` when the kind changes nothing. */
function foldWork(turn: TurnView, event: ConversationEvent): TurnView {
  const kind = event.kind;
  const panel = turn.panel;
  switch (kind.case) {
    case "nodeStarted": {
      const { nodeId, runId, loop } = kind.value;
      // D7: a restored task emits no new NodeStarted (D-297), so a repeated run id is ignored.
      if (panel.runs.some((r) => r.runId === runId)) return turn;
      return withPanel(turn, { runs: [...panel.runs, { nodeId, runId, loop, startedNs: event.timeUnixNano, finished: null }] });
    }
    case "nodeFinished": {
      const { nodeId, runId, durationMs, tokens, modelId, promptHash } = kind.value;
      const finished = { durationMs, tokens, modelId, promptHash };
      const at = lastIndex(panel.runs, (r) => r.runId === runId);
      if (at < 0) return withPanel(turn, { runs: [...panel.runs, { nodeId, runId, loop: 0, startedNs: 0n, finished }] });
      const run = panel.runs[at] as NodeRun;
      if (run.finished !== null) return turn;
      return withPanel(turn, { runs: panel.runs.map((r, i) => (i === at ? { ...run, finished } : r)) });
    }
    case "toolCall": {
      const { callId, tool, nodeId, argumentsJson } = kind.value;
      return withPanel(turn, { calls: [...panel.calls, { callId, tool, nodeId, argumentsJson, calledNs: event.timeUnixNano, result: null }] });
    }
    case "toolResult": {
      const { callId, outcome, durationMs, busyRetries, cached, evidenceIds, error } = kind.value;
      const result = { outcome, durationMs, busyRetries, cached, evidenceIds, error };
      const at = lastIndex(panel.calls, (c) => c.callId === callId && c.result === null);
      const calls = at < 0 ? [...panel.calls, { callId, tool: "", nodeId: "", argumentsJson: "", calledNs: 0n, result }] : panel.calls.map((c, i) => (i === at ? { ...c, result } : c));
      return withPanel(turn, { calls, evidenceIds: appendDistinct(panel.evidenceIds, evidenceIds) });
    }
    case "evidenceAdded": {
      const id = kind.value.evidence?.evidenceId;
      if (id === undefined || panel.evidenceIds.includes(id)) return turn;
      return withPanel(turn, { evidenceIds: [...panel.evidenceIds, id] });
    }
    case "gapFound": {
      const id = kind.value.gap?.gapId;
      if (id === undefined || panel.gapIds.includes(id)) return turn;
      return withPanel(turn, { gapIds: [...panel.gapIds, id] });
    }
    case "hypothesisChanged": {
      const { hypothesisId, title, status, logOdds, confidence } = kind.value;
      return withPanel(turn, { board: withEntry(panel.board, hypothesisId, { hypothesisId, title, status, logOdds, confidence }) });
    }
    case "beliefContribution":
      return withPanel(turn, { contributions: [...panel.contributions, kind.value] });
    case "skepticChallenge":
      return withPanel(turn, { challenges: [...panel.challenges, kind.value] });
    case "budgetTick":
      return withPanel(turn, { budget: kind.value });
    case "failed":
      return withPanel(turn, { failedNodeId: kind.value.nodeId });
    case "finished":
      return withPanel(turn, { finished: { inconclusive: kind.value.inconclusive, loops: kind.value.loops } });
    default:
      // `NarrativeDelta` (D16), the kinds W05 alone draws, and a kind newer than the generated code.
      return turn;
  }
}

/** One event: dedupe by seq, find or create the turn, apply the resume rule, then the kind (§6.3). */
export function applyEvent(state: ChatState, event: ConversationEvent): ChatState {
  // Rule 1, the dedupe (D27): a seq at or below the last applied one changes nothing.
  if (event.seq <= state.lastSeq) return state;

  // Rule 2: the turn by id, created lazily.
  const index = state.turns.findIndex((t) => t.turnId === event.turnId);
  const before = index >= 0 ? (state.turns[index] as TurnView) : newTurn(event.turnId);
  let turn = before;
  const kind = event.kind;

  // Rule 3, the resume rule (D12; P02 rule 6): the paused turn's next event that is not its end or
  // another pause starts a fresh draft, so a resumed node's repeated text is not shown twice.
  if (turn.resumePending && kind.case !== "turnFinished" && kind.case !== "paused") {
    turn = { ...turn, state: TurnState.RUNNING, pause: null, draft: "", resumePending: false };
  }

  let { ledger, gaps, hypotheses } = state;
  switch (kind.case) {
    case "turnStarted":
      turn = { ...turn, number: kind.value.number, startedNs: event.timeUnixNano, state: TurnState.RUNNING, panel: { ...turn.panel, configDigest: kind.value.configDigest } };
      break;
    case "userMessage":
      turn = { ...turn, userText: kind.value.text };
      break;
    case "routeChosen":
      turn = { ...turn, route: kind.value.route, reason: kind.value.reason };
      break;
    case "answerDelta":
      turn = { ...turn, draft: turn.draft + kind.value.text };
      break;
    case "answerReady":
      turn = { ...turn, answer: kind.value.segments };
      break;
    case "turnFinished":
      turn = { ...turn, state: kind.value.state, pause: null, resumePending: false };
      break;
    case "paused":
      turn = { ...turn, state: TurnState.PAUSED, pause: { reason: kind.value.reason, detail: kind.value.detail, resumeAfterNs: kind.value.resumeAfterUnixNano }, resumePending: true };
      break;
    case "failed":
      turn = { ...turn, failure: kind.value.message };
      break;
    case "evidenceAdded": {
      const evidence = kind.value.evidence;
      if (evidence !== undefined) ledger = withEntry(ledger, evidence.evidenceId, evidence);
      turn = { ...turn, work: { ...turn.work, evidence: turn.work.evidence + 1 } };
      break;
    }
    case "gapFound": {
      const gap = kind.value.gap;
      if (gap !== undefined) gaps = withEntry(gaps, gap.gapId, gap);
      turn = { ...turn, work: { ...turn.work, gaps: turn.work.gaps + 1 } };
      break;
    }
    case "hypothesisChanged": {
      const { hypothesisId, title, status, confidence } = kind.value;
      hypotheses = withEntry(hypotheses, hypothesisId, { title, status, confidence });
      turn = { ...turn, work: { ...turn.work, hypotheses: withEntry(turn.work.hypotheses, hypothesisId, status) } };
      break;
    }
    case "claimRejected":
      turn = { ...turn, rejected: [...turn.rejected, kind.value] };
      break;
    case "caseFileReady":
      turn = { ...turn, caseFile: kind.value.caseFile ?? null };
      break;
    default:
      // Every other kind, and one newer than the generated code (`case` undefined): rules 1–3 only.
      break;
  }
  // W07 (§6.1): the work kinds fold into the turn's panel.
  turn = foldWork(turn, event);

  let turns = state.turns;
  if (index < 0) turns = [...state.turns, turn];
  else if (turn !== before) turns = state.turns.map((t, i) => (i === index ? turn : t));
  return { lastSeq: event.seq, turns, ledger, gaps, hypotheses };
}

/** Open = RUNNING or PAUSED; every other number, 0 and unknown ones included, is finished (proto :160). */
export const isOpen = (turn: TurnView): boolean => turn.state === TurnState.RUNNING || turn.state === TurnState.PAUSED;

/** The open turn; a conversation has at most one (proto :18). */
export function openTurn(state: ChatState): TurnView | null {
  for (let i = state.turns.length - 1; i >= 0; i -= 1) {
    const turn = state.turns[i] as TurnView;
    if (isOpen(turn)) return turn;
  }
  return null;
}
