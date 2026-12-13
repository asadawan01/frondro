import { describe, expect, it } from "vitest";

import { PauseReason, Route, TurnState, type ConversationEvent } from "@/gen/observability/sre/v1/investigator_pb";
import { ev, recordedInvestigation, secondInvestigation } from "@/lib/api/sreFake";

import { verdictView, type VerdictView } from "./caseModel";
import { applyEvent, initialChatState, type ChatState } from "./chatState";
import { budgetText, NO_CASE_FILE, NO_CASE_INVESTIGATION, PROVISIONAL, PROVISIONAL_ENDED } from "./present";

const fold = (events: ConversationEvent[]): ChatState => events.reduce(applyEvent, initialChatState);
const REC = recordedInvestigation();
const of = (turnId: string): ConversationEvent[] => REC.filter((e) => e.turnId === turnId);
const through = (turnId: string, test: (e: ConversationEvent) => boolean): ConversationEvent[] => of(turnId).slice(0, of(turnId).findIndex(test) + 1);
/** One in-test turn `x9`, seq 1… */
const START: Parameters<typeof ev>[2] = { case: "turnStarted", value: { number: 9 } };
const turn = (...kinds: Parameters<typeof ev>[2][]): ConversationEvent[] => [START, ...kinds].map((kind, i) => ev(i + 1, "x9", kind));
const routed = (route: Route): Parameters<typeof ev>[2] => ({ case: "routeChosen", value: { route, reason: "r" } });
const finish = (state: number): Parameters<typeof ev>[2] => ({ case: "turnFinished", value: { state } });
const use = (used: number, limit: number): { used: bigint; limit: bigint } => ({ used: BigInt(used), limit: BigInt(limit) });

/** The fields §6.3's table decides, for the state's last turn. */
function project(state: ChatState): Record<string, unknown> {
  const index = state.turns.length - 1;
  const v: VerdictView = verdictView(state.turns, index, state.hypotheses);
  return { kind: v.kind, headline: v.headline, state: v.state.word, confidence: v.confidence, leader: v.leader, exhausted: v.exhausted, pause: v.pause, noCase: v.noCase, ruledOut: v.ruledOut };
}
const none = { confidence: null, leader: null, exhausted: [], pause: null, noCase: null, ruledOut: [] };
const OOM = "OOM kill at the memory limit";

describe("the case view's model (L2-M3-W09 §6.3)", () => {
  // W09-T8 (AC3; D5, D14, D15, D25, D31) — the verdict header's view for every turn state, from wire
  // data only: the first matching row of §6.3's table wins, the leader is provisional while running
  // and after a turn ends without a verdict, and an over-budget turn names exactly what it exhausted.
  it("W09-T8 — verdictView and exhaustedBudgets branch on every state", () => {
    const resumeAfter = 1_795_790_000_000n * 1_000_000n;
    const w2 = of("w2");
    const cfAt = w2.findIndex((e) => e.kind.case === "hypothesisChanged") + 3;
    const rows: [string, ChatState, Record<string, unknown>][] = [
      ["concluded (w2)", fold(of("w1").concat(w2)), { ...none, kind: "concluded", headline: "web was OOM-killed at its 512 MiB memory limit.", state: "Concluded", confidence: { percent: 83, tone: "signal", caption: "Concluded" }, ruledOut: ["Memory leak ruled out"] }],
      [
        "inconclusive, leader set",
        fold([...w2.slice(0, cfAt), ev(500, "w2", { case: "caseFileReady", value: { caseFile: { inconclusive: true, verdict: "Not enough to decide.", confidence: 0.4 } } }), ev(501, "w2", finish(TurnState.COMPLETED))]),
        { ...none, kind: "inconclusive", headline: "Not enough to decide.", state: "Inconclusive", confidence: { percent: 40, tone: "muted", caption: "Inconclusive" }, leader: { title: OOM, percent: 50 } },
      ],
      ["running investigate, board", fold(through("w2", (e) => e.kind.case === "hypothesisChanged")), { ...none, kind: "running", headline: "Investigating", state: "Working…", confidence: { percent: 50, tone: "muted", caption: PROVISIONAL }, leader: { title: OOM, percent: 50 } }],
      ["running investigate, no board", fold(through("w2", (e) => e.kind.case === "toolCall")), { ...none, kind: "running", headline: "Investigating", state: "Working…" }],
      ["running lookup", fold(through("w1", (e) => e.kind.case === "toolCall")), { ...none, kind: "running", headline: "Looking it up", state: "Working…" }],
      ["running, route unspecified", fold(turn()), { ...none, kind: "running", headline: "Choosing a route…", state: "Working…" }],
      [
        "paused by the plan, resume after",
        fold(turn(routed(Route.LOOKUP), { case: "paused", value: { reason: PauseReason.PLAN, detail: "usage limit reached", resumeAfterUnixNano: resumeAfter } })),
        { ...none, kind: "paused", headline: "No verdict yet", state: "Paused by the ChatGPT plan: usage limit reached", pause: { text: "Paused by the ChatGPT plan: usage limit reached", resumeAfterNs: resumeAfter } },
      ],
      [
        "interrupted (w4)",
        fold([...REC, ...secondInvestigation()]),
        { ...none, kind: "paused", headline: "No verdict yet", state: "Interrupted: the agent restarted while this turn ran", confidence: { percent: 60, tone: "muted", caption: PROVISIONAL_ENDED }, leader: { title: "Neighbour memory pressure", percent: 60 }, pause: { text: "Interrupted: the agent restarted while this turn ran", resumeAfterNs: 0n } },
      ],
      ["over budget (w3)", fold(REC), { ...none, kind: "over_budget", headline: "Stopped at a budget", state: "Stopped at a budget", exhausted: [`This turn · Wall time: ${budgetText({ key: "wallTimeMs", used: 300_000, limit: 300_000 })}`], noCase: NO_CASE_FILE }],
      [
        "over budget in both scopes; a limit of 0 is never exhausted",
        fold(turn(routed(Route.LOOKUP), { case: "budgetTick", value: { turn: { toolCalls: use(40, 40), tokens: use(9, 0) }, conversation: { modelCalls: use(201, 200), wallTimeMs: use(10, 0) } } }, finish(TurnState.OVER_BUDGET))),
        { ...none, kind: "over_budget", headline: "Stopped at a budget", state: "Stopped at a budget", exhausted: ["This turn · Tool calls: 40 of 40", "This conversation · Model calls: 201 of 200"], noCase: NO_CASE_FILE },
      ],
      ["cancelled answer", fold(turn(routed(Route.ANSWER), finish(TurnState.CANCELLED))), { ...none, kind: "cancelled", headline: "Cancelled", state: "Cancelled", noCase: NO_CASE_FILE }],
      ["failed, with its message", fold(turn(routed(Route.LOOKUP), { case: "failed", value: { nodeId: "lookup", message: "MCP is not ready: gateway down" } }, finish(TurnState.FAILED))), { ...none, kind: "failed", headline: "Failed", state: "Failed: MCP is not ready: gateway down", noCase: NO_CASE_FILE }],
      ["completed lookup (w1)", fold(of("w1")), { ...none, kind: "answered", headline: "Answered", state: "Answered", noCase: NO_CASE_FILE }],
      ["investigation cancelled with no case file", fold(turn(routed(Route.INVESTIGATE), finish(TurnState.CANCELLED))), { ...none, kind: "cancelled", headline: "Cancelled", state: "Cancelled", noCase: NO_CASE_INVESTIGATION }],
      ["unknown state 99", fold(turn(routed(Route.LOOKUP), finish(99))), { ...none, kind: "finished", headline: "Finished", state: "Finished", noCase: NO_CASE_FILE }],
    ];
    for (const [why, state, want] of rows) expect(project(state), why).toEqual(want);
  });
});
