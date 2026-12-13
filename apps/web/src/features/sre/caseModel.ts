/**
 * The case view's derived views (`L2-M3-W09` §6.3, §6.4; D5, D14, D15, D25, D31): the verdict
 * header for the selected turn, the budgets an over-budget turn exhausted, and the Evidence tab's
 * rows. Everything comes from the one fold (`chatState.ts`, D-313, D-316) and is derived at render,
 * so a live turn and a replayed one read the same; nothing is stored when a turn ends.
 *
 * Only wire data is shown (D5): the headline is the case file's verdict or a word for the turn's
 * state, a confidence is the case file's or the board's leader's (half-even, D-318), and **Cited** is
 * an id the turn's verified answer, case-file timeline or rejected hypotheses cite — a dropped
 * claim's evidence is not "cited", since the verifier rejected it. Unknown numbers read as the proto
 * says (a turn state as finished, :160). Pure, no directive.
 */

import { CircleCheck, CircleHelp, LoaderCircle } from "lucide-react";

import { Route, TurnState, type BudgetTick, type Evidence } from "@/gen/observability/sre/v1/investigator_pb";
import { formatDateTime } from "@/lib/format";

import { isOpen, type TurnView } from "./chatState";
import { boardView, budgetRows } from "./panelModel";
import {
  ANSWERED,
  ANSWERING,
  budgetText,
  CANCELLED,
  CHOOSING_ROUTE,
  CONCLUDED,
  FAILED,
  FINISHED,
  footer,
  GAUGE_GROUP,
  GAUGE_ROW,
  INCONCLUSIVE,
  INVESTIGATING,
  LOOKING_UP,
  NO_CASE_FILE,
  NO_CASE_INVESTIGATION,
  NO_VERDICT,
  nsToIso,
  pauseText,
  percent,
  PROVISIONAL,
  PROVISIONAL_ENDED,
  ruledOutText,
  STOPPED_AT_BUDGET,
  WORKING,
  type Word,
} from "./present";
import { turnSets } from "./timelineModel";

export type VerdictKind = "concluded" | "inconclusive" | "running" | "paused" | "over_budget" | "cancelled" | "failed" | "answered" | "finished";
export type VerdictView = {
  kind: VerdictKind;
  /** The h1: the case file's verdict, else the state headline. Plain text (D-312). */
  headline: string;
  /** Icon + word, never colour alone. */
  state: Word;
  /** null when there is neither a case file nor a live leader on the board. */
  confidence: { percent: number; tone: "signal" | "muted"; caption: string } | null;
  /** The board's leader when there is no concluded case file ("Leading so far"). */
  leader: { title: string; percent: number } | null;
  /** OVER_BUDGET only: one line per exhausted budget, turn first, then conversation, in `budgetRows` order. */
  exhausted: string[];
  /** PAUSED only. */
  pause: { text: string; resumeAfterNs: bigint } | null;
  /** The case file's rejected hypotheses, by title (id when the title is unknown). */
  ruledOut: string[];
  /** `turn.rejected.length`. */
  dropped: number;
  /** A finished turn with no case file: the note to show; null otherwise. */
  noCase: string | null;
};

/** §6.3: the running headline by route; an unknown route is "Working…". */
function runningHeadline(route: number): string {
  switch (route) {
    case Route.INVESTIGATE:
      return INVESTIGATING;
    case Route.LOOKUP:
      return LOOKING_UP;
    case Route.ANSWER:
      return ANSWERING;
    case Route.UNSPECIFIED:
      return CHOOSING_ROUTE;
    default:
      return WORKING;
  }
}

/** One line per budget at or over a non-zero limit (proto :413: limit 0 is no limit), turn first. */
export function exhaustedBudgets(tick: BudgetTick | null): string[] {
  if (tick === null) return [];
  const scopes = [
    ["turn", tick.turn],
    ["conversation", tick.conversation],
  ] as const;
  return scopes.flatMap(([scope, usage]) => budgetRows(usage).filter((row) => row.limit > 0 && row.used >= row.limit).map((row) => `${GAUGE_GROUP[scope]} · ${GAUGE_ROW[row.key]}: ${budgetText(row)}`));
}

/** §6.3's state table, first matching row wins. */
export function verdictView(turns: readonly TurnView[], index: number, titles: ReadonlyMap<string, { title: string }>): VerdictView {
  const turn = turns[index];
  if (turn === undefined) return { kind: "finished", headline: FINISHED, state: { icon: CircleCheck, word: FINISHED }, confidence: null, leader: null, exhausted: [], pause: null, ruledOut: [], dropped: 0, noCase: null };

  const caseFile = turn.caseFile;
  const top = boardView(turns, index).rows.find((r) => r.leader);
  const leader = top === undefined ? null : { title: top.title === "" ? top.hypothesisId : top.title, percent: percent(top.confidence) };
  const provisional = (caption: string): VerdictView["confidence"] => (leader === null ? null : { percent: leader.percent, tone: "muted", caption });
  const base = {
    leader,
    exhausted: [] as string[],
    pause: null,
    ruledOut: caseFile?.rejected.map((r) => ruledOutText(titles.get(r.hypothesisId)?.title || r.hypothesisId)) ?? [],
    dropped: turn.rejected.length,
    noCase: caseFile === null && !isOpen(turn) ? (turn.route === Route.INVESTIGATE ? NO_CASE_INVESTIGATION : NO_CASE_FILE) : null,
  };
  const ended = (kind: VerdictKind, headline: string): VerdictView => ({ ...base, kind, headline, state: footer(turn) ?? { icon: CircleCheck, word: FINISHED }, confidence: provisional(PROVISIONAL_ENDED) });

  if (caseFile !== null && !caseFile.inconclusive) {
    return { ...base, kind: "concluded", headline: caseFile.verdict || CONCLUDED, state: footer(turn) ?? { icon: CircleCheck, word: CONCLUDED }, confidence: { percent: percent(caseFile.confidence), tone: "signal", caption: CONCLUDED }, leader: null };
  }
  if (caseFile !== null) {
    return { ...base, kind: "inconclusive", headline: caseFile.verdict || INCONCLUSIVE, state: footer(turn) ?? { icon: CircleHelp, word: INCONCLUSIVE }, confidence: { percent: percent(caseFile.confidence), tone: "muted", caption: INCONCLUSIVE } };
  }
  switch (turn.state) {
    case TurnState.RUNNING:
      return { ...base, kind: "running", headline: runningHeadline(turn.route), state: footer(turn) ?? { icon: LoaderCircle, word: WORKING }, confidence: provisional(PROVISIONAL) };
    case TurnState.PAUSED:
      return { ...ended("paused", NO_VERDICT), pause: turn.pause === null ? null : { text: pauseText(turn.pause), resumeAfterNs: turn.pause.resumeAfterNs } };
    case TurnState.OVER_BUDGET:
      return { ...ended("over_budget", STOPPED_AT_BUDGET), exhausted: exhaustedBudgets(turn.panel.budget) };
    case TurnState.CANCELLED:
      return ended("cancelled", CANCELLED);
    case TurnState.FAILED:
      return ended("failed", FAILED);
    case TurnState.COMPLETED:
      return { ...ended("answered", ANSWERED), state: { icon: CircleCheck, word: ANSWERED } };
    default:
      return ended("finished", FINISHED);
  }
}

export type EvidenceRow = { id: string; evidence: Evidence | null; cited: boolean };

/** D5: `turnSets(turn).evidenceIds` in that order; `cited` = cited by the answer, the case file's timeline or its rejected hypotheses. */
export function evidenceRows(turn: TurnView, ledger: ReadonlyMap<string, Evidence>): EvidenceRow[] {
  const cited = new Set([...(turn.answer ?? []).flatMap((s) => s.evidenceIds), ...(turn.caseFile?.timeline ?? []).flatMap((e) => e.evidenceIds), ...(turn.caseFile?.rejected ?? []).flatMap((r) => r.evidenceIds)]);
  return turnSets(turn).evidenceIds.map((id) => ({ id, evidence: ledger.get(id) ?? null, cited: cited.has(id) }));
}

/** §6.4: a record's time or range in words; null with no range or a start ≤ 0. */
export function rangeText(evidence: Pick<Evidence, "range"> | null): string | null {
  const start = evidence?.range?.startUnixNano ?? 0n;
  const end = evidence?.range?.endUnixNano ?? 0n;
  if (start <= 0n) return null;
  if (end <= start) return formatDateTime(nsToIso(start));
  return `${formatDateTime(nsToIso(start))} – ${formatDateTime(nsToIso(end))}`;
}
