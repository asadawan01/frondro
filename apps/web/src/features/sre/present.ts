/**
 * The chat's words and link guard (`L2-M3-W05` §6.6, D12, D13, D29, D30): every string a test
 * matches lives here once, and every state is an icon **and** a word (design §6.8, D20).
 *
 * `safeAppPath` is the one gate every SRE `href` passes (D13): an evidence link must stay a
 * single-slash path on the page's own origin, since `//evil.example` also "starts with /" (§7
 * G14). Unknown enum numbers read as the proto says: a turn state as finished (:160), a route as
 * unlabelled (:181-182), a pause reason as unexplained (:457), a hypothesis status as live.
 *
 * `L2-M3-W07` (§6.8, D30) adds the work panel's words here, once. None collides with a W05 control
 * or message: the panel's retries read "Reload the map" and "Read again", never "Retry". A stance
 * or disposition the proto does not name reads as the proto says (inconclusive, noted), and every
 * percent is half-even, as the agent's case file rounds it (D33). Pure, no directive.
 *
 * `L2-M3-W06` (§6.4, D9–D14) adds the provider chip's words and view. `MANAGE_USAGE_URL` is the one
 * SRE `href` exempt from `safeAppPath` (D-320): a constant, matched exactly, never built from wire,
 * server or model data. A provider or state number the proto does not name reads as the proto says:
 * an unknown provider is "Model provider", an unknown state is unavailable (:505).
 *
 * `L2-M3-W09` (§6.11) adds the case view's words: the tabs, the verdict header's headlines and
 * lines, the stepper and the Evidence tab. `footer()`'s literals moved into those constants with
 * byte-identical output.
 */

import {
  Activity,
  Ban,
  Bot,
  ChartLine,
  CircleAlert,
  CircleCheck,
  CircleDashed,
  CircleDot,
  CircleHelp,
  CirclePause,
  CircleX,
  Cpu,
  FileText,
  Flag,
  FlaskConical,
  GitCompareArrows,
  KeyRound,
  LoaderCircle,
  LogIn,
  MemoryStick,
  MessageSquareText,
  MessageSquareWarning,
  Microscope,
  Power,
  Route as RouteIcon,
  ScrollText,
  Search,
  Server,
  ShieldQuestion,
  ThumbsDown,
  ThumbsUp,
  TriangleAlert,
  type LucideIcon,
} from "lucide-react";

import { ChallengeDisposition, HypothesisStatus, PauseReason, Provider, ProviderState, RejectionReason, Route, Stance, TurnState, type Gap } from "@/gen/observability/sre/v1/investigator_pb";
import type { SreError } from "@/lib/api/sre";
import type { StatsHistoryFailure } from "@/lib/api/statsHistory";
import { formatCount, formatDuration } from "@/lib/format";
import { SreErrorCode } from "@/lib/sre/types";

import { roundHalfEven } from "./caseMarkdown";
import type { CallStatus, NodeTone } from "./panelModel";

export type Word = { icon: LucideIcon; word: string };

export const INVESTIGATOR_UNAVAILABLE = "Investigator unavailable";
/** A citation chip's `title`: the evidence excerpt, at most this many characters. */
export const EXCERPT_TITLE_CHARS = 200;
/** D13: the reserved `.invalid` TLD never resolves; only the origin comparison uses it. */
export const SAFE_LINK_BASE = "http://app.invalid";

/** D13: the normalised path, search and hash of an in-app link, or `null`. */
export function safeAppPath(link: string): string | null {
  if (!link.startsWith("/")) return null;
  let url: URL;
  try {
    url = new URL(link, SAFE_LINK_BASE);
  } catch {
    return null;
  }
  return url.origin === SAFE_LINK_BASE ? `${url.pathname}${url.search}${url.hash}` : null;
}

/** The agent's marker grammar (`claims.py:49`) with its leading whitespace. */
const MARKER = /\s*\[\s*(?:general|e\d+(?:\s*,\s*e\d+)*)\s*\]/g;
/** A marker still being typed at the end of the stream. */
const OPEN_MARKER = /\s*\[[ \t0-9a-z,]{0,40}$/;

/** D12: the unverified draft as shown — complete markers removed, a trailing partial one hidden. */
export function draftText(raw: string): string {
  return raw.replace(MARKER, "").replace(OPEN_MARKER, "");
}

/** The router's choice; `null` for ROUTE_UNSPECIFIED on a finished turn. */
export function routeBadge(route: number, running: boolean): Word | null {
  switch (route) {
    case Route.ANSWER:
      return { icon: MessageSquareText, word: "Answer" };
    case Route.LOOKUP:
      return { icon: Search, word: "Lookup" };
    case Route.INVESTIGATE:
      return { icon: Microscope, word: "Investigate" };
    case Route.UNSPECIFIED:
      return running ? { icon: RouteIcon, word: CHOOSING_ROUTE } : null;
    default:
      return { icon: RouteIcon, word: "Unlabelled route" };
  }
}

export type PauseView = { reason: number; detail: string; resumeAfterNs: bigint };

export function pauseText(p: Pick<PauseView, "reason" | "detail">): string {
  const withDetail = (lead: string): string => (p.detail === "" ? lead : `${lead}: ${p.detail}`);
  if (p.reason === PauseReason.PLAN) return withDetail("Paused by the ChatGPT plan");
  if (p.reason === PauseReason.INTERRUPTED) return "Interrupted: the agent restarted while this turn ran";
  return withDetail("Paused");
}

/** A turn's state line; `null` for COMPLETED, whose answer speaks for it. */
export function footer(turn: { state: number; pause: PauseView | null; failure: string | null }): Word | null {
  switch (turn.state) {
    case TurnState.RUNNING:
      return { icon: LoaderCircle, word: WORKING };
    case TurnState.PAUSED:
      return { icon: CirclePause, word: turn.pause === null ? "Paused" : pauseText(turn.pause) };
    case TurnState.COMPLETED:
      return null;
    case TurnState.OVER_BUDGET:
      return { icon: TriangleAlert, word: STOPPED_AT_BUDGET };
    case TurnState.CANCELLED:
      return { icon: Ban, word: CANCELLED };
    case TurnState.FAILED:
      return { icon: CircleX, word: turn.failure === null || turn.failure === "" ? FAILED : `${FAILED}: ${turn.failure}` };
    default:
      return { icon: CircleCheck, word: FINISHED };
  }
}

export function rejectionText(reason: number): string {
  switch (reason) {
    case RejectionReason.UNCITED:
      return "cites no evidence";
    case RejectionReason.UNKNOWN_EVIDENCE:
      return "cites evidence this conversation does not hold";
    case RejectionReason.MISMATCH:
      return "does not match the evidence it cites";
    default:
      return "failed verification";
  }
}

/** D29: what a citation opens, from its link's shape (D-255). */
export function evidenceKind(link: string): Word {
  if (link.includes("logsAt=")) return { icon: ScrollText, word: "Logs" };
  if (link.includes("tab=stats")) return { icon: ChartLine, word: "Metrics" };
  if (/^\/hosts\/[^/?]+$/.test(link)) return { icon: Server, word: "Host" };
  return { icon: FileText, word: "Record" };
}

export const excerptTitle = (excerpt: string): string => (excerpt.length > EXCERPT_TITLE_CHARS ? `${excerpt.slice(0, EXCERPT_TITLE_CHARS - 1)}…` : excerpt);

/** An unknown status reads as live (proto); UNSPECIFIED does not. */
export const isLiveHypothesis = (status: number): boolean => status === HypothesisStatus.LIVE || status > HypothesisStatus.UNTESTABLE || status < 0;

const plural = (n: number, one: string, many: string): string => `${String(n)} ${n === 1 ? one : many}`;

/** D3: the investigation card's live counts. */
export function workLine(work: { evidence: number; gaps: number; hypotheses: ReadonlyMap<string, number> }): string {
  const total = work.hypotheses.size;
  const live = [...work.hypotheses.values()].filter(isLiveHypothesis).length;
  return `Gathered ${plural(work.evidence, "record", "records")} · ${plural(work.gaps, "gap", "gaps")} · ${String(live)} of ${plural(total, "hypothesis", "hypotheses")} live`;
}

/** D30: an agent `detail` verbatim, else words for the code. */
export function errorText(e: SreError): string {
  if (e.detail !== null) return e.detail;
  switch (e.code) {
    case SreErrorCode.Unavailable:
      return INVESTIGATOR_UNAVAILABLE;
    case SreErrorCode.Timeout:
      return "The investigator did not answer in time.";
    case SreErrorCode.Misconfigured:
      return "The SRE agent is misconfigured.";
    case SreErrorCode.NotFound:
      return "This conversation no longer exists.";
    default:
      break;
  }
  if (e.status === 413) return "The message is too large.";
  if (e.code === "forbidden") return "The request was refused.";
  if (e.status === 0) return "The dashboard could not reach the server.";
  return `Something went wrong (${e.code ?? String(e.status)}).`;
}

/** Wire nanoseconds as an ISO instant for the `format*` helpers. */
export const nsToIso = (ns: bigint): string => new Date(Number(ns / 1_000_000n)).toISOString();
export const nsToMs = (ns: bigint): number => Number(ns / 1_000_000n);

// ---------------------------------------------------------------- the work panel (`L2-M3-W07` §6.8)

export const WORK_BUTTON = "Show the work";
/** The panel header's state word for a COMPLETED turn, where `footer()` is `null`. */
export const ANSWERED = "Answered";
export const FOLLOW_LATEST = "Show the latest turn";
/** `L2-M3-W09` D28: the canvas is "Incident timeline", so the page has one "timeline"; Evidence is the new tab's section. */
export const SECTION = { map: "Reasoning map", board: "Hypotheses", timeline: "Incident timeline", ledger: "Tools and budgets", caseFile: "Case file", evidence: "Evidence" } as const;

/** D33: the board, the case file view and the export round the same way (K1). */
export const percent = (confidence: number): number => roundHalfEven(confidence * 100);

// The reasoning map (D5, D13, D31).
export function runWord(tone: NodeTone): string {
  switch (tone) {
    case "running":
      return "Running";
    case "paused":
      return "Paused";
    case "done":
      return "Done";
    case "stopped":
      return "Stopped";
    case "failed":
      return "Failed";
    default:
      return "Not run";
  }
}
export const MAP_LOADING = "Loading the map…";
export const MAP_UNAVAILABLE = "The map is unavailable.";
export const MAP_RELOAD = "Reload the map";
export const MAP_OLDER_CONFIG = "This turn ran under an earlier configuration; the map shows the current one.";
export const MAP_STRAYS = "Not in the current map";
export const ROOT_BODY = "Conversation";

// The hypothesis board (D4, D34).
export function statusWord(status: number): Word {
  if (status === HypothesisStatus.REFUTED) return { icon: CircleX, word: "Refuted" };
  if (status === HypothesisStatus.UNTESTABLE) return { icon: ShieldQuestion, word: "Untestable" };
  if (status === HypothesisStatus.UNSPECIFIED) return { icon: CircleDashed, word: "No status" };
  return { icon: CircleDot, word: "Live" };
}
export const UNTESTABLE_LINE = "Its only test hits a blind spot: the agent cannot read the data it needs.";
export const UNTESTABLE_SEE_CASE = "The case file's next steps name the blind spots.";
export const LEADING = "Leading";
export const contributionsLabel = (n: number): string => `Contributions (${String(n)})`;
/** Proto :361-362: 0 and an unknown number read as inconclusive. */
export function stanceWord(stance: number): Word {
  if (stance === Stance.SUPPORTS) return { icon: ThumbsUp, word: "Supports" };
  if (stance === Stance.REFUTES) return { icon: ThumbsDown, word: "Refutes" };
  return { icon: CircleHelp, word: "Inconclusive" };
}
/** A signed log-odds weight, two decimals, a U+2212 minus. */
export const weightText = (w: number): string => `${w >= 0 ? "+" : "−"}${Math.abs(w).toFixed(2)}`;
export const fromTurn = (n: number): string => `from turn ${String(n)}`;
export function dispositionWord(disposition: number): Word {
  if (disposition === ChallengeDisposition.TEST) return { icon: FlaskConical, word: "Tested" };
  if (disposition === ChallengeDisposition.FLAG) return { icon: Flag, word: "Flagged" };
  return { icon: MessageSquareWarning, word: "Noted" };
}
export const SKEPTIC = "Skeptic";
export const OTHER_CHALLENGES = "Other challenges";
export const BOARD_EMPTY = "This turn weighed no hypotheses.";

// The evidence timeline (D1, D3, D14, D15, D18).
/** A signal's kind, from its registered name's prefix (`signals.py`). */
export function signalKind(signal: string): Word {
  switch (signal.split(".")[0]) {
    case "lifecycle":
      return { icon: Power, word: "Lifecycle" };
    case "memory":
      return { icon: MemoryStick, word: "Memory" };
    case "cpu":
      return { icon: Cpu, word: "CPU" };
    case "logs":
      return { icon: ScrollText, word: "Logs" };
    case "correlation":
      return { icon: GitCompareArrows, word: "Correlation" };
    default:
      return { icon: Activity, word: "Signal" };
  }
}
export const lookedLabel = (id: string, tool: string): string => `Looked: ${id} ${tool}`;
export const gapWords = (gap: Pick<Gap, "kind" | "detail">): string => `${gap.kind.replaceAll("_", " ")}: ${gap.detail}`;
export const NO_DATA_RECORDED = "No data recorded";
export const markerLabel = (kindWord: string, id: string): string => `${kindWord} · ${id}`;
export const LEGEND_LOOKED = "Looked";
export const LEGEND_MISSING = "Missing data";
export const FROM = "From";
export const TIMELINE_EMPTY = "This turn read nothing with a time.";
export const notCharted = (n: number): string => `${String(n)} more ${n === 1 ? "container is" : "containers are"} not charted.`;
export const OFF_TIMELINE = "Not on the timeline";
export function historyText(reason: StatsHistoryFailure | "loading"): string {
  switch (reason) {
    case "metrics_disabled":
      return "No metrics history is stored for this container.";
    case "busy":
      return "The metrics history is busy.";
    case "metrics_unavailable":
    case "unavailable":
    case "timeout":
      return "The metrics history can't be read right now.";
    case "denied":
      return "You can't view this container's metrics history.";
    case "host_not_found":
      return "This host is no longer registered.";
    case "invalid_request":
      return "This window can't be shown.";
    default:
      return "Reading the metrics history…";
  }
}
export const READ_AGAIN = "Read again";

// The tool ledger and gauges (D35, D36).
export function callWord(status: CallStatus, error: string): string {
  switch (status) {
    case "running":
      return "Running";
    case "no_result":
      return "No result";
    case "ok":
      return "Done";
    case "busy":
      return "Busy";
    default:
      return error === "" ? "Failed" : `Failed: ${error}`;
  }
}
export const CACHED = "Cached";
export const busyRetries = (n: number): string => plural(n, "busy retry", "busy retries");
export const records = (n: number): string => plural(n, "record", "records");
export const msText = (ms: number): string => (ms < 1000 ? `${String(ms)} ms` : formatDuration(ms));
export const ledgerCounts = (turnCalls: number, conversationCalls: number): string => `This turn: ${plural(turnCalls, "call", "calls")} · Conversation so far: ${plural(conversationCalls, "call", "calls")}`;
export const LEDGER_EMPTY = "This turn made no tool calls.";
export const GAUGE_GROUP = { turn: "This turn", conversation: "This conversation" } as const;
export const GAUGE_ROW = { toolCalls: "Tool calls", modelCalls: "Model calls", tokens: "Tokens", wallTimeMs: "Wall time" } as const;
export function budgetText(row: { key: keyof typeof GAUGE_ROW; used: number; limit: number }): string {
  const v = (n: number): string => (row.key === "wallTimeMs" ? formatDuration(n) : formatCount(n));
  return row.limit > 0 ? `${v(row.used)} of ${v(row.limit)}` : `${v(row.used)} · No limit`;
}
export const BUDGET_EMPTY = "No budget use was reported in this turn.";

// The case file section (D9, D10).
export const EXPORT_MARKDOWN = "Export Markdown";
export const EXPORTED = "Case file exported as Markdown";

// ---------------------------------------------------------------- the case view (`L2-M3-W09` §6.11)
// The case-first conversation's words, once. `footer()` and `routeBadge()` read the turn-state
// literals below, so their output is byte-identical to W05's. None collides with a W05–W07 control:
// "Live" is a tab count, not a control, and the retries keep "Retry", "Reload the map", "Read again".

export const CASE_KICKER = "Case";
export const CASE_LABEL = "The case for this turn";
export const TABLIST_LABEL = "Case sections";
export const TABS = { findings: "Findings", evidence: "Evidence", run: "Run" } as const;
export const LIVE = "Live";
export const THREAD_TITLE = "Thread";
export const turnsCount = (n: number): string => plural(n, "turn", "turns");
export const SPEAKER = { user: "You", agent: "SRE agent" } as const;
export const TURNS_NAV = "Turns";
export const turnOf = (i: number, n: number): string => `Turn ${String(i)} of ${String(n)}`;
export const PREVIOUS_TURN = "Previous turn";
export const NEXT_TURN = "Next turn";

// Headlines and the turn-state words `footer()` shares.
export const WORKING = "Working…";
export const CHOOSING_ROUTE = "Choosing a route…";
export const INVESTIGATING = "Investigating";
export const LOOKING_UP = "Looking it up";
export const ANSWERING = "Answering";
export const NO_VERDICT = "No verdict yet";
export const STOPPED_AT_BUDGET = "Stopped at a budget";
export const CANCELLED = "Cancelled";
export const FAILED = "Failed";
export const FINISHED = "Finished";

// Outcomes and confidence (half-even, as the board and the export round, D-318).
export const CONCLUDED = "Concluded";
export const INCONCLUSIVE = "Inconclusive";
export const CONFIDENCE = "Confidence";
export const PROVISIONAL = "Provisional, still testing";
export const PROVISIONAL_ENDED = "Provisional: the turn ended without a verdict";
export const caseOutcome = (cf: { inconclusive: boolean; confidence: number }): string => (cf.inconclusive ? INCONCLUSIVE : `${CONCLUDED} · ${String(percent(cf.confidence))}%`);

// The verdict header's lines and notes (D14, D31).
export const leadingSoFar = (title: string, p: number): string => `Leading so far: ${title} · ${String(p)}%`;
export const tryAgainAfter = (clock: string): string => `Try again after ${clock}.`;
export const RESUME_HINT = "Resume or cancel it in the composer.";
export const NO_CASE_FILE = "This turn has no case file. Its answer is in the thread, and its evidence and work are in the tabs below.";
export const NO_CASE_INVESTIGATION = "The investigation ended without a case file.";
export const ruledOutText = (title: string): string => `${title} ruled out`;
export const droppedClaims = (n: number): string => `${plural(n, "claim", "claims")} dropped by the verifier`;

// The Evidence tab, the canvas and the case file (D5, D8, D28).
export const CITED = "Cited";
export const EVIDENCE_EMPTY = "This turn gathered no evidence.";
export const OTHER_CONTAINERS = "Other containers in this turn";
export const CHAIN_OF_EVENTS = "Chain of events";
export const INVESTIGATION = "Investigation";

// The case column with no turn (D19).
export const NO_TURNS_TITLE = "No turns yet";
export const NO_TURNS_BODY = "The case for a turn appears here once it starts.";

// ---------------------------------------------------------------- the provider chip (`L2-M3-W06` §6.4)

/** D-320: the one SRE href exempt from D-312, matched exactly; never built from wire, server or model data. */
export const MANAGE_USAGE_URL = "https://chatgpt.com/settings/usage";
export const MANAGE_USAGE = "Manage usage";
export const CONTINUE_WITH_CHATGPT = "Continue with ChatGPT";
/** D14: OpenAI's first-use strings (spec §7 F4). */
export const PLAN_WELCOME = { title: "You’re using your ChatGPT plan", body: "Eligible usage in this app uses your ChatGPT plan. Manage usage in your ChatGPT settings.", action: "Got it" } as const;
/** D15: the plan's sign-in is the agent CLI's, run by the operator (scope §3.8 :341). */
export const PLAN_SIGN_IN = { lead: "The agent needs a new ChatGPT sign-in.", login: "sre-agent auth login", import: "sre-agent auth import" } as const;
/** `L2-M4-W17` D9: OpenAI's not-affiliated notice (scope §3.8), beside the plan's chip in every frame. */
export const PLAN_NOTICE = "Not affiliated with or endorsed by OpenAI. ChatGPT is a trademark of OpenAI.";

export type ProviderKind = "api_key" | "plan" | "unknown";
export type ProviderStateKey = "ready" | "paused" | "sign_in" | "forbidden" | "unavailable";
export type ProviderChipView = {
  kind: ProviderKind;
  state: ProviderStateKey;
  /** `null` = no provider icon: the plan is named in text only (`L2-M4-W17` D8); otherwise the provider's lucide icon. */
  icon: LucideIcon | null;
  label: string;
  /** `null` for READY. */
  stateWord: Word | null;
  tone: "gray" | "yellow" | "orange" | "red";
  manageUsage: "link" | "primary" | null;
  signIn: boolean;
  welcome: boolean;
};

/** D9–D12, D14: the chip for a `ProviderStatus`; plan extras only for `PROVIDER_CHATGPT_PLAN`. */
export function providerChip(status: { provider: number; state: number }): ProviderChipView {
  const kind: ProviderKind = status.provider === Provider.OPENAI_API_KEY ? "api_key" : status.provider === Provider.CHATGPT_PLAN ? "plan" : "unknown";
  const plan = kind === "plan";
  const base = { kind, icon: kind === "api_key" ? KeyRound : plan ? null : Bot, label: kind === "api_key" ? "API key" : plan ? "ChatGPT plan" : "Model provider", manageUsage: null, signIn: false, welcome: false };
  switch (status.state) {
    case ProviderState.READY:
      return { ...base, state: "ready", label: plan ? "Using ChatGPT plan" : base.label, stateWord: null, tone: "gray", manageUsage: plan ? "link" : null, welcome: plan };
    case ProviderState.PAUSED:
      return { ...base, state: "paused", stateWord: { icon: CirclePause, word: "Usage limit reached" }, tone: "yellow", manageUsage: plan ? "primary" : null };
    case ProviderState.SIGN_IN_REQUIRED:
      return { ...base, state: "sign_in", stateWord: { icon: LogIn, word: "Sign in again" }, tone: "orange", signIn: plan };
    case ProviderState.FORBIDDEN:
      return { ...base, state: "forbidden", stateWord: { icon: Ban, word: "Access refused" }, tone: "red" };
    default:
      return { ...base, state: "unavailable", stateWord: { icon: CircleAlert, word: "Unavailable" }, tone: "red" };
  }
}
