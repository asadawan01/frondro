import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { ChallengeDisposition, GraphSchema, HypothesisStatus, Stance, ToolOutcome, TurnState, type ConversationEvent } from "@/gen/observability/sre/v1/investigator_pb";
import { ev, FIXTURE_GRAPH, recordedInvestigation } from "@/lib/api/sreFake";

import { applyEvent, EMPTY_PANEL, initialChatState, type ChatState, type NodeRun, type ToolRow, type TurnView } from "./chatState";
import { boardView, budgetRows, callStatus, contributionsFor, conversationCallCount, mapView, nodeTone, runTone } from "./panelModel";
import { budgetText, callWord, dispositionWord, percent, stanceWord, weightText } from "./present";

const fold = (events: ConversationEvent[]): ChatState => events.reduce(applyEvent, initialChatState);
const turnOf = (state: ChatState, turnId: string): TurnView => {
  const turn = state.turns.find((t) => t.turnId === turnId);
  if (turn === undefined) throw new Error(`no turn ${turnId}`);
  return turn;
};
const REC = fold(recordedInvestigation());
const kinds = (turnId: string, list: Parameters<typeof ev>[2][]): TurnView => turnOf(fold(list.map((kind, i) => ev(i + 1, turnId, kind))), turnId);
const run = (over: Partial<NodeRun> = {}): NodeRun => ({ nodeId: "lookup", runId: "r", loop: 0, startedNs: 1n, finished: null, ...over });
const finished = { durationMs: 5n, tokens: 0n, modelId: "", promptHash: "" };
const turnIn = (state: number, failedNodeId = ""): Pick<TurnView, "state" | "panel"> => ({ state, panel: { ...EMPTY_PANEL, failedNodeId } });

describe("the work panel's model (L2-M3-W07 §6.2)", () => {
  // W07-T2 (AC3; D7, D11(d), D13, D-297) — a run's state comes from the run and its turn, so an open
  // run ends with its turn and reads running again after a resume; a node takes its most pressing
  // run's state; the map draws the root always and a subgraph only when the turn ran in it, lights the
  // turn's path, badges parallel runs and later passes, merges router edges, and lists strays.
  it("W07-T2 — run and node states, and the map view of each turn", () => {
    const rows: [string, NodeRun, Pick<TurnView, "state" | "panel">, string][] = [
      ["RUNNING, open", run(), turnIn(TurnState.RUNNING), "running"],
      ["PAUSED, open", run(), turnIn(TurnState.PAUSED), "paused"],
      ["OVER_BUDGET, open", run(), turnIn(TurnState.OVER_BUDGET), "stopped"],
      ["CANCELLED, open", run(), turnIn(TurnState.CANCELLED), "stopped"],
      ["FAILED at this node", run(), turnIn(TurnState.FAILED, "lookup"), "failed"],
      ["FAILED at another node", run({ nodeId: "route" }), turnIn(TurnState.FAILED, "lookup"), "stopped"],
      ["finished, failed turn", run({ finished }), turnIn(TurnState.FAILED, "lookup"), "done"],
      ["finished, running turn", run({ finished }), turnIn(TurnState.RUNNING), "done"],
      ["state 42, open", run(), turnIn(42), "stopped"],
    ];
    for (const [why, r, turn, want] of rows) expect(runTone(r, turn), why).toBe(want);
    // Resume (D7): the same run id reads paused, then running again; no second run appears.
    const paused = [{ case: "turnStarted", value: { number: 1 } }, { case: "nodeStarted", value: { nodeId: "lookup", runId: "r1" } }, { case: "paused", value: { reason: 2 } }] as const;
    const before = kinds("t", [...paused]);
    const after = kinds("t", [...paused, { case: "nodeStarted", value: { nodeId: "lookup", runId: "r1" } }, { case: "toolCall", value: { callId: "c1", nodeId: "lookup" } }]);
    expect([runTone(before.panel.runs[0] ?? run(), before), runTone(after.panel.runs[0] ?? run(), after), after.panel.runs.length]).toEqual(["paused", "running", 1]);

    const tones: [Pick<TurnView, "state" | "panel">, NodeRun[], string][] = [
      [turnIn(TurnState.RUNNING), [run({ finished }), run()], "running"],
      [turnIn(TurnState.FAILED, "x"), [run({ finished }), run({ nodeId: "y" }), run({ nodeId: "x" })], "failed"],
      [turnIn(TurnState.PAUSED), [run({ finished }), run()], "paused"],
      [turnIn(TurnState.OVER_BUDGET), [run({ finished }), run()], "stopped"],
      [turnIn(TurnState.COMPLETED), [run({ finished })], "done"],
      [turnIn(TurnState.RUNNING), [], "idle"],
    ];
    for (const [turn, runs, want] of tones) expect(nodeTone(runs, turn), want).toBe(want);

    const w1 = mapView(FIXTURE_GRAPH, turnOf(REC, "w1"));
    const activeOf = (view: typeof w1): string[] => view.edges.filter((e) => e.active).map((e) => e.key);
    expect(w1.nodes.filter((n) => FIXTURE_GRAPH.nodes.find((g) => g.nodeId === n.id)?.subgraph === "investigate")).toEqual([]);
    expect(activeOf(w1).sort()).toEqual(["__start__>route", "check_answer>__end__", "lookup>check_answer", "route>lookup"]);
    expect(w1.edges.find((e) => e.key === "route>answer")?.active).toBe(false);
    expect(w1.nodes.flatMap((n) => n.badges)).toEqual([]);
    expect(w1.nodes.find((n) => n.id === "lookup")).toMatchObject({ tone: "done", word: "Done", x: 2, y: 1 });

    const w2 = mapView(FIXTURE_GRAPH, turnOf(REC, "w2"));
    const badges = (id: string): readonly string[] | undefined => w2.nodes.find((n) => n.id === id)?.badges;
    expect([w2.nodes.some((n) => n.id === "frame"), badges("fetch"), badges("plan_tests")]).toEqual([true, ["×3"], ["×2", "loop 1"]]);
    expect(w2.edges.filter((e) => e.key === "verify>case_file").map((e) => e.label)).toEqual(["conclude, inconclusive"]);
    expect([w2.strays, w2.digestDiffers]).toEqual([[], false]);

    const stray = mapView(FIXTURE_GRAPH, kinds("t", [{ case: "turnStarted", value: { number: 1, configDigest: "cfg-old" } }, { case: "nodeStarted", value: { nodeId: "recon", runId: "r1" } }]));
    expect([stray.strays[0]?.nodeId, stray.strays[0]?.tone, stray.digestDiffers]).toEqual(["recon", "running", true]);
    const blank = kinds("t", [{ case: "turnStarted", value: { number: 1, configDigest: "" } }]);
    expect([mapView(FIXTURE_GRAPH, blank).digestDiffers, mapView(create(GraphSchema, { configDigest: "" }), turnOf(REC, "w1")).digestDiffers]).toEqual([false, false]);
  });

  // W07-T3 (AC4, AC6; D11(b), D33–D36) — the board's group order and leader, contributions summed
  // across turns, the call states with unknown outcomes as failures, the words the panel shows, and
  // budget rows from a tick that may lack a budget.
  it("W07-T3 — board order and leader, contributions across turns, call states, words and budgets", () => {
    const w2 = boardView(REC.turns, 1);
    expect(w2.rows.map((r) => [r.hypothesisId, r.leader, r.challenges.length])).toEqual([
      ["oom-kill", true, 1],
      ["noisy-neighbour", false, 0],
      ["memory-leak", false, 0],
    ]);
    expect(w2.otherChallenges).toEqual([]);

    const h = (hypothesisId: string, status: number, confidence: number): Parameters<typeof ev>[2] => ({ case: "hypothesisChanged", value: { hypothesisId, title: hypothesisId, status, confidence } });
    const mixed = kinds("t", [
      h("refuted", HypothesisStatus.REFUTED, 0.9),
      h("none", 0, 0.9),
      h("untestable", HypothesisStatus.UNTESTABLE, 0.9),
      h("future", 7, 0.1),
      h("live", HypothesisStatus.LIVE, 0.2),
      { case: "skepticChallenge", value: { hypothesisId: "elsewhere", text: "x", disposition: ChallengeDisposition.TEST } },
    ]);
    const board = boardView([mixed], 0);
    expect(board.rows.map((r) => [r.hypothesisId, r.leader])).toEqual([
      ["live", true],
      ["future", false],
      ["untestable", false],
      ["none", false],
      ["refuted", false],
    ]);
    expect(board.otherChallenges.map((c) => c.hypothesisId)).toEqual(["elsewhere"]);
    expect([0.125, 0.845, 0.8320183851339245].map(percent)).toEqual([12, 84, 83]);

    const two = fold([
      ev(1, "a", { case: "turnStarted", value: { number: 1 } }),
      ev(2, "a", { case: "beliefContribution", value: { hypothesisId: "h", evidenceId: "e1", weight: 1.0, stance: Stance.SUPPORTS } }),
      ev(3, "b", { case: "turnStarted", value: { number: 2 } }),
      ev(4, "b", { case: "beliefContribution", value: { hypothesisId: "h", evidenceId: "e2", weight: -0.5, stance: Stance.REFUTES } }),
      ev(5, "b", { case: "hypothesisChanged", value: { hypothesisId: "h", logOdds: 0.5 } }),
    ]);
    const entries = contributionsFor(two.turns, 1, "h");
    expect(entries.map((e) => [e.turnNumber, e.earlier, e.contribution.evidenceId])).toEqual([
      [1, true, "e1"],
      [2, false, "e2"],
    ]);
    expect(entries.reduce((sum, e) => sum + e.contribution.weight, 0)).toBe(turnOf(two, "b").panel.board.get("h")?.logOdds);

    const row = (outcome: number | null): ToolRow => ({ callId: "c", tool: "t", nodeId: "n", argumentsJson: "", calledNs: 1n, result: outcome === null ? null : { outcome, durationMs: 1n, busyRetries: 0, cached: false, evidenceIds: [], error: "" } });
    const statuses: [ToolRow, number, string][] = [
      [row(null), TurnState.RUNNING, "running"],
      [row(null), TurnState.COMPLETED, "no_result"],
      [row(ToolOutcome.OK), TurnState.COMPLETED, "ok"],
      [row(ToolOutcome.BUSY), TurnState.COMPLETED, "busy"],
      [row(ToolOutcome.ERROR), TurnState.COMPLETED, "error"],
      [row(0), TurnState.COMPLETED, "error"],
      [row(9), TurnState.COMPLETED, "error"],
    ];
    for (const [r, state, want] of statuses) expect(callStatus(r, { state }), want).toBe(want);
    expect([callWord("error", "boom"), callWord("error", ""), callWord("no_result", "")]).toEqual(["Failed: boom", "Failed", "No result"]);
    expect([0, 3, 9].map((s) => stanceWord(s).word)).toEqual(["Inconclusive", "Inconclusive", "Inconclusive"]);
    expect([1, 2, 0].map((d) => dispositionWord(d).word)).toEqual(["Tested", "Flagged", "Noted"]);
    expect([weightText(1.2), weightText(-2.5)]).toEqual(["+1.20", "−2.50"]);

    expect(budgetRows(undefined)).toEqual(["toolCalls", "modelCalls", "tokens", "wallTimeMs"].map((key) => ({ key, used: 0, limit: 0 })));
    expect([budgetText({ key: "tokens", used: 1900, limit: 0 }), budgetText({ key: "wallTimeMs", used: 48_000, limit: 300_000 })]).toEqual(["1,900 · No limit", "48s of 5m 0s"]);
    expect(budgetRows(turnOf(REC, "w2").panel.budget?.conversation).map((r) => [r.used, r.limit])).toEqual([
      [7, 400],
      [7, 200],
      [17_720, 2_000_000],
      [61_000, 3_600_000],
    ]);
    expect(conversationCallCount(REC.turns, 1)).toBe(8);
  });
});
