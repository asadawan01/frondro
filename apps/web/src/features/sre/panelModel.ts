/**
 * The work panel's derived views (`L2-M3-W07` §6.2): run and node states, the reasoning map's view,
 * the hypothesis board, contributions across turns, call states and budget rows — all computed at
 * render from the one fold (`chatState.ts`, D-313), so a live stream and a replay give the same panel.
 *
 * A run's state is derived from the run and its turn and nothing is stored when the turn ends (D7):
 * `NodeFinished` is sent on success only (S08 D30), so an open run reads running, paused, failed or
 * stopped by its turn's state, and the same run reads running again after a resume (`run_id` is
 * stable, D-297). The map draws `GetGraph` as the agent laid it out (D-298, 🔶9 choice 9): the root
 * body always, a subgraph only when the turn ran one of its nodes (D11(d)); runs whose node is not in
 * today's graph are strays (D13). Unknown numbers read as the proto says. Pure, no directive.
 */

import { HypothesisStatus, ToolOutcome, TurnState, type BeliefContribution, type BudgetUsage, type Graph, type SkepticChallenge } from "@/gen/observability/sre/v1/investigator_pb";
import type { DiagramEdge, DiagramNode } from "@/ui/diagram";

import type { BoardRow, NodeRun, ToolRow, TurnView } from "./chatState";
import { isLiveHypothesis, runWord } from "./present";

export type RunTone = "running" | "paused" | "done" | "stopped" | "failed";
export type NodeTone = RunTone | "idle";

type TurnLike = Pick<TurnView, "state" | "panel">;

/** D7: finished → done; else by the turn: RUNNING → running; PAUSED → paused; FAILED at this node → failed; anything else → stopped. */
export function runTone(run: NodeRun, turn: TurnLike): RunTone {
  if (run.finished !== null) return "done";
  if (turn.state === TurnState.RUNNING) return "running";
  if (turn.state === TurnState.PAUSED) return "paused";
  if (turn.state === TurnState.FAILED && turn.panel.failedNodeId === run.nodeId) return "failed";
  return "stopped";
}

const TONE_RANK: Record<RunTone, number> = { running: 5, failed: 4, paused: 3, stopped: 2, done: 1 };

/** Precedence over a node's runs: running > failed > paused > stopped > done; no runs → idle. */
export function nodeTone(runs: readonly NodeRun[], turn: TurnLike): NodeTone {
  let best: NodeTone = "idle";
  for (const run of runs) {
    const tone = runTone(run, turn);
    if (best === "idle" || TONE_RANK[tone] > TONE_RANK[best]) best = tone;
  }
  return best;
}

/** The turn's runs by node id, each list in first-seen order. */
export function runsByNode(turn: TurnView): ReadonlyMap<string, readonly NodeRun[]> {
  const byNode = new Map<string, NodeRun[]>();
  for (const run of turn.panel.runs) {
    const list = byNode.get(run.nodeId);
    if (list === undefined) byNode.set(run.nodeId, [run]);
    else list.push(run);
  }
  return byNode;
}

/** START and END at the root and inside a subgraph (`shape.py:24-28`). */
export const isTerminal = (nodeId: string): boolean => nodeId === "__start__" || nodeId === "__end__" || nodeId.endsWith(":__start__") || nodeId.endsWith(":__end__");

export type MapView = {
  nodes: DiagramNode[];
  edges: DiagramEdge[];
  /** Runs whose node is not in the graph (D13), by node in first-seen order. */
  strays: { nodeId: string; tone: NodeTone; runs: readonly NodeRun[] }[];
  /** Both digests non-empty and different (D13). */
  digestDiffers: boolean;
};

/** §6.2: the drawn bodies, nodes with tone, word and badges, merged edges with their active path, strays and the digest note. */
export function mapView(graph: Graph, turn: TurnView): MapView {
  const runs = runsByNode(turn);
  const known = new Set(graph.nodes.map((n) => n.nodeId));
  const bodies = new Set([""]);
  for (const node of graph.nodes) if (runs.has(node.nodeId)) bodies.add(node.subgraph);

  const drawn = graph.nodes.filter((n) => bodies.has(n.subgraph));
  const drawnIds = new Set(drawn.map((n) => n.nodeId));
  const nodes: DiagramNode[] = drawn.map((n) => {
    const terminal = isTerminal(n.nodeId);
    const own = runs.get(n.nodeId) ?? [];
    const tone = terminal ? "idle" : nodeTone(own, turn);
    const badges: string[] = [];
    if (own.length > 1) badges.push(`×${String(own.length)}`);
    const loop = Math.max(0, ...own.map((r) => r.loop));
    if (loop > 0) badges.push(`loop ${String(loop)}`);
    return { id: n.nodeId, label: n.label, x: n.x, y: n.y, tone, word: terminal ? "" : runWord(tone), badges, terminal };
  });

  const visited = (id: string): boolean => runs.has(id);
  const merged = new Map<string, DiagramEdge>();
  for (const edge of graph.edges) {
    if (!drawnIds.has(edge.fromNodeId) || !drawnIds.has(edge.toNodeId)) continue;
    const key = `${edge.fromNodeId}>${edge.toNodeId}`;
    const before = merged.get(key);
    if (before !== undefined) {
      if (edge.outcome !== "") merged.set(key, { ...before, label: before.label === "" ? edge.outcome : `${before.label}, ${edge.outcome}` });
      continue;
    }
    const ends = [edge.fromNodeId, edge.toNodeId];
    const active = ends.every((id) => visited(id) || isTerminal(id)) && ends.some(visited);
    merged.set(key, { key, from: edge.fromNodeId, to: edge.toNodeId, label: edge.outcome, active });
  }

  const strays: MapView["strays"] = [];
  for (const [nodeId, own] of runs) if (!known.has(nodeId)) strays.push({ nodeId, tone: nodeTone(own, turn), runs: own });

  const digest = turn.panel.configDigest;
  return { nodes, edges: [...merged.values()], strays, digestDiffers: digest !== "" && graph.configDigest !== "" && digest !== graph.configDigest };
}

export type CallStatus = "running" | "no_result" | "ok" | "busy" | "error";

/** D35: no result → RUNNING ? running : no_result; OK → ok; BUSY → busy; ERROR, 0 and an unknown number → error (proto :296). */
export function callStatus(row: ToolRow, turn: Pick<TurnView, "state">): CallStatus {
  if (row.result === null) return turn.state === TurnState.RUNNING ? "running" : "no_result";
  if (row.result.outcome === ToolOutcome.OK) return "ok";
  if (row.result.outcome === ToolOutcome.BUSY) return "busy";
  return "error";
}

/** D35: the calls of turns[0..index]. */
export const conversationCallCount = (turns: readonly TurnView[], index: number): number => turns.slice(0, index + 1).reduce((sum, t) => sum + t.panel.calls.length, 0);

export type BoardEntry = BoardRow & { leader: boolean; challenges: readonly SkepticChallenge[] };
export type BoardView = { rows: BoardEntry[]; otherChallenges: readonly SkepticChallenge[] };

/** D34's groups: live (unknown numbers included), untestable, no status, refuted. */
function group(status: number): number {
  if (isLiveHypothesis(status)) return 0;
  if (status === HypothesisStatus.UNTESTABLE) return 1;
  if (status === HypothesisStatus.UNSPECIFIED) return 2;
  return 3;
}

/** D34 / D11(b): the selected turn's hypotheses in group, confidence, first-seen order; its leader; challenges pinned by id. */
export function boardView(turns: readonly TurnView[], index: number): BoardView {
  const turn = turns[index];
  if (turn === undefined) return { rows: [], otherChallenges: [] };
  const seen = [...turn.panel.board.values()];
  const order = seen.map((row, i) => ({ row, i })).sort((a, b) => group(a.row.status) - group(b.row.status) || b.row.confidence - a.row.confidence || a.i - b.i);
  const caseFile = turn.caseFile;
  const concluded = caseFile !== null && !caseFile.inconclusive && turn.panel.board.has(caseFile.hypothesisId) ? caseFile.hypothesisId : null;
  const leader = concluded ?? order.find(({ row }) => isLiveHypothesis(row.status))?.row.hypothesisId ?? null;
  const rows = order.map(({ row }) => ({ ...row, leader: row.hypothesisId === leader, challenges: turn.panel.challenges.filter((c) => c.hypothesisId === row.hypothesisId) }));
  return { rows, otherChallenges: turn.panel.challenges.filter((c) => !turn.panel.board.has(c.hypothesisId)) };
}

export type ContributionEntry = { contribution: BeliefContribution; turnNumber: number; earlier: boolean };

/** D11(b): the contributions to `hypothesisId` from turns[0..index], in fold order; their sum is the row's log-odds (D-279). */
export function contributionsFor(turns: readonly TurnView[], index: number, hypothesisId: string): ContributionEntry[] {
  return turns.slice(0, index + 1).flatMap((t, i) => t.panel.contributions.filter((c) => c.hypothesisId === hypothesisId).map((contribution) => ({ contribution, turnNumber: t.number, earlier: i < index })));
}

export type BudgetRow = { key: "toolCalls" | "modelCalls" | "tokens" | "wallTimeMs"; used: number; limit: number };

/** D36: four rows in that order from a `BudgetUsage`; an absent `Budget` is 0 of 0 (proto :413: limit 0 is no limit). */
export function budgetRows(usage: BudgetUsage | undefined): BudgetRow[] {
  const keys: BudgetRow["key"][] = ["toolCalls", "modelCalls", "tokens", "wallTimeMs"];
  return keys.map((key) => {
    const budget = usage?.[key];
    return { key, used: Number(budget?.used ?? 0n), limit: Number(budget?.limit ?? 0n) };
  });
}
