import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { CaseFileSchema, HypothesisStatus, PauseReason, RejectionReason, Route, Stance, ToolOutcome, TurnState, type ConversationEvent } from "@/gen/observability/sre/v1/investigator_pb";
import { ev, recordedConversation, recordedInvestigation } from "@/lib/api/sreFake";

import { applyEvent, initialChatState, isOpen, openTurn, type ChatState, type TurnView } from "./chatState";

const fold = (events: ConversationEvent[], from: ChatState = initialChatState): ChatState => events.reduce(applyEvent, from);
const turnOf = (state: ChatState, turnId: string): TurnView => {
  const turn = state.turns.find((t) => t.turnId === turnId);
  if (turn === undefined) throw new Error(`no turn ${turnId}`);
  return turn;
};
const t1 = (): ConversationEvent[] => recordedConversation().filter((e) => e.turnId === "t1");

describe("the chat fold (P02 rules 1–6)", () => {
  // T1 (AC3, AC6) — the turn kinds fold into one TurnView; a seq at or below the last applied one
  // is the same object (the dedupe D27 relies on); unknown numbers and kinds are kept or ignored as
  // the proto says, and an unseen turn is created lazily.
  it("T1 — the turn kinds fold, the dedupe returns the same state, and unknown numbers survive", () => {
    const events = t1();
    const started = fold(events.slice(0, 2));
    expect([turnOf(started, "t1").state, turnOf(started, "t1").number, turnOf(started, "t1").userText]).toEqual([TurnState.RUNNING, 1, "Why did web restart at 14:02?"]);
    const routed = fold(events.slice(0, 3));
    expect([turnOf(routed, "t1").route, turnOf(routed, "t1").reason]).toEqual([Route.LOOKUP, "A few reads answer this."]);

    const done = fold(events);
    const turn = turnOf(done, "t1");
    expect(turn.draft).toBe("The container was OOM-killed at 14:02:11 [e1]. Memory reached its 512 MiB limit [e2]. Restarts after an OOM kill are expected [general].");
    expect(turn.answer?.map((s) => [s.text, s.evidenceIds, s.general])).toEqual([
      ["The container was OOM-killed at 14:02:11.", ["e1"], false],
      ["Memory reached its 512 MiB limit.", ["e2"], false],
      ["Restarts after an OOM kill are expected.", [], true],
    ]);
    expect([turn.state, isOpen(turn), openTurn(done)]).toEqual([TurnState.COMPLETED, false, null]);

    for (const old of events) expect(applyEvent(done, old), `seq ${String(old.seq)} again`).toBe(done);
    const unknownKind = applyEvent(done, ev(99, "t1", { case: undefined }));
    expect([unknownKind.lastSeq, unknownKind.turns, unknownKind.ledger]).toEqual([99n, done.turns, done.ledger]);
    expect(unknownKind.turns).toBe(done.turns);

    const route9 = applyEvent(routed, ev(4, "t1", { case: "routeChosen", value: { route: 9 as Route, reason: "new" } }));
    expect(turnOf(route9, "t1").route).toBe(9);
    for (const state of [0, 42]) {
      const finished = applyEvent(routed, ev(4, "t1", { case: "turnFinished", value: { state } }));
      expect(isOpen(turnOf(finished, "t1")), `TurnFinished{${String(state)}}`).toBe(false);
    }
    const lazy = applyEvent(done, ev(100, "t7", { case: "answerDelta", value: { text: "x" } }));
    expect([turnOf(lazy, "t7").number, turnOf(lazy, "t7").state, turnOf(lazy, "t7").draft]).toEqual([0, TurnState.RUNNING, "x"]);
  });

  // T2 (AC3, AC7) — a pause holds the turn open; its next event that is not its end starts a fresh
  // draft (a resumed node repeats its text, S08 R3); a pause then cancel, or a failure, keeps the
  // unverified partial (S09 D18) — the resume rule never fires on TurnFinished (gotcha 5).
  it("T2 — pause, resume with a fresh draft, and partials kept on cancel and failure", () => {
    const base = [ev(1, "t1", { case: "turnStarted", value: { number: 1 } }), ev(2, "t1", { case: "answerDelta", value: { text: "abc" } })];
    const paused = fold([...base, ev(3, "t1", { case: "paused", value: { reason: PauseReason.PLAN, detail: "usage limit reached", resumeAfterUnixNano: 5n } })]);
    const turn = turnOf(paused, "t1");
    expect([turn.state, turn.pause, openTurn(paused)?.turnId]).toEqual([TurnState.PAUSED, { reason: PauseReason.PLAN, detail: "usage limit reached", resumeAfterNs: 5n }, "t1"]);

    const resumed = applyEvent(paused, ev(4, "t1", { case: "nodeStarted", value: { nodeId: "answer" } }));
    expect([turnOf(resumed, "t1").state, turnOf(resumed, "t1").draft, turnOf(resumed, "t1").pause]).toEqual([TurnState.RUNNING, "", null]);
    expect(turnOf(applyEvent(resumed, ev(5, "t1", { case: "answerDelta", value: { text: "xyz" } })), "t1").draft).toBe("xyz");

    const cancelled = fold([...base, ev(3, "t1", { case: "paused", value: { reason: PauseReason.INTERRUPTED } }), ev(4, "t1", { case: "turnFinished", value: { state: TurnState.CANCELLED } })]);
    expect([turnOf(cancelled, "t1").state, turnOf(cancelled, "t1").draft]).toEqual([TurnState.CANCELLED, "abc"]);

    const failed = fold([...base, ev(3, "t1", { case: "failed", value: { message: "MCP is not ready: gateway down" } }), ev(4, "t1", { case: "turnFinished", value: { state: TurnState.FAILED } })]);
    expect([turnOf(failed, "t1").failure, turnOf(failed, "t1").answer, turnOf(failed, "t1").draft]).toEqual(["MCP is not ready: gateway down", null, "abc"]);
  });

  // T3 (AC4) — the ledger, gaps and hypotheses are conversation-wide (a follow-up cites earlier
  // evidence, proto :319) while the card's counts are each turn's own; the latest status wins.
  it("T3 — the ledger is conversation-wide and the card counts are per turn", () => {
    const state = fold(recordedConversation());
    expect([...state.ledger.keys()]).toEqual(["e1", "e2", "e3"]);
    expect([...state.gaps.keys()]).toEqual(["g1"]);
    expect(state.hypotheses.get("h_spike")?.status).toBe(HypothesisStatus.REFUTED);
    const t2 = turnOf(state, "t2");
    expect([t2.work.evidence, t2.work.gaps, t2.work.hypotheses.size, [...t2.work.hypotheses.values()].filter((s) => s === HypothesisStatus.LIVE).length]).toEqual([1, 1, 2, 1]);
    expect(turnOf(state, "t1").work).toEqual({ evidence: 2, gaps: 0, hypotheses: new Map() });
    expect(t2.caseFile?.hypothesisId).toBe("h_leak");
    expect(turnOf(state, "t1").rejected.map((r) => [r.claim, r.reason])).toEqual([["It restarted 5 times today", RejectionReason.UNKNOWN_EVIDENCE]]);
  });
});

describe("the panel fold (L2-M3-W07 §6.1)", () => {
  // W07-T1 (AC2; D26, D7, D16, D-313) — every work kind folds into its turn's `panel` through W05's
  // one `applyEvent`: runs dedupe by run id, results pair with the last open call, ids stay distinct,
  // the board keeps first-seen order; a kind that changes nothing keeps `turns`, `work` keeps W05's
  // keys, and a replayed seq is the same state. The recorded investigation folds to its K5 case file.
  it("W07-T1 — the work kinds fold into the turn's panel, with structural sharing and no event kept", () => {
    const kinds: Parameters<typeof ev>[2][] = [
      { case: "turnStarted", value: { number: 1, configDigest: "cfg-2" } },
      { case: "nodeStarted", value: { nodeId: "route", runId: "r1" } },
      { case: "nodeFinished", value: { nodeId: "route", runId: "r1", durationMs: 120n, tokens: 812n, modelId: "fixture-model", promptHash: "sha256:0a1b" } },
      { case: "nodeStarted", value: { nodeId: "fetch", runId: "f1" } },
      { case: "nodeStarted", value: { nodeId: "fetch", runId: "f2" } },
      { case: "nodeStarted", value: { nodeId: "fetch", runId: "f1" } },
      { case: "nodeFinished", value: { nodeId: "x", runId: "z9", durationMs: 7n } },
      { case: "nodeStarted", value: { nodeId: "verify", runId: "v2", loop: 1 } },
      { case: "toolCall", value: { callId: "c1", tool: "get_container_logs", nodeId: "lookup", argumentsJson: "{}" } },
      { case: "toolResult", value: { callId: "c1", outcome: ToolOutcome.OK, durationMs: 140n, busyRetries: 1, cached: false, evidenceIds: ["e1"] } },
      { case: "toolCall", value: { callId: "c1", tool: "get_container_logs", nodeId: "lookup" } },
      { case: "toolResult", value: { callId: "c1", outcome: ToolOutcome.BUSY } },
      { case: "toolResult", value: { callId: "c9", outcome: ToolOutcome.OK } },
      { case: "evidenceAdded", value: { evidence: { evidenceId: "e1" } } },
      { case: "gapFound", value: { gap: { gapId: "g1" } } },
      { case: "gapFound", value: { gap: { gapId: "g1" } } },
      { case: "hypothesisChanged", value: { hypothesisId: "h1", title: "One", status: HypothesisStatus.LIVE, logOdds: 0.1 } },
      { case: "hypothesisChanged", value: { hypothesisId: "h2", title: "Two", status: HypothesisStatus.LIVE } },
      { case: "hypothesisChanged", value: { hypothesisId: "h1", title: "One", status: HypothesisStatus.LIVE, logOdds: 0.9 } },
      { case: "beliefContribution", value: { hypothesisId: "h1", evidenceId: "e1", weight: 0.9, stance: Stance.SUPPORTS } },
      { case: "skepticChallenge", value: { hypothesisId: "h1", text: "Check it." } },
      { case: "budgetTick", value: { turn: { toolCalls: { used: 1n, limit: 40n } } } },
      { case: "budgetTick", value: { turn: { toolCalls: { used: 2n, limit: 40n } } } },
      { case: "failed", value: { nodeId: "lookup", message: "x" } },
      { case: "finished", value: { inconclusive: false, loops: 1 } },
      { case: "narrativeDelta", value: { text: "thinking" } },
    ];
    const events = kinds.map((kind, i) => ev(i + 1, "w", kind));
    const states = events.reduce<ChatState[]>((acc, e) => [...acc, applyEvent(acc.at(-1) ?? initialChatState, e)], []);
    const after = (seq: number): ChatState => states[seq - 1] ?? initialChatState;
    const panel = (seq: number): TurnView["panel"] => turnOf(after(seq), "w").panel;

    expect(panel(1).configDigest).toBe("cfg-2");
    expect(panel(3).runs).toEqual([{ nodeId: "route", runId: "r1", loop: 0, startedNs: events[1]?.timeUnixNano, finished: { durationMs: 120n, tokens: 812n, modelId: "fixture-model", promptHash: "sha256:0a1b" } }]);
    expect(panel(5).runs.filter((r) => r.nodeId === "fetch").map((r) => r.runId)).toEqual(["f1", "f2"]);
    expect(after(6).turns, "a repeated run id changes nothing").toBe(after(5).turns);
    expect(panel(7).runs.at(-1)).toEqual({ nodeId: "x", runId: "z9", loop: 0, startedNs: 0n, finished: { durationMs: 7n, tokens: 0n, modelId: "", promptHash: "" } });
    expect(panel(8).runs.at(-1)?.loop).toBe(1);
    expect(panel(9).calls[0]?.result).toBeNull();
    expect(panel(10).calls[0]?.result).toEqual({ outcome: ToolOutcome.OK, durationMs: 140n, busyRetries: 1, cached: false, evidenceIds: ["e1"], error: "" });
    expect(panel(12).calls.map((c) => [c.callId, c.result?.outcome])).toEqual([
      ["c1", ToolOutcome.OK],
      ["c1", ToolOutcome.BUSY],
    ]);
    expect(panel(12).calls[0], "the first row is untouched").toBe(panel(10).calls[0]);
    expect(panel(13).calls[2]).toMatchObject({ callId: "c9", tool: "", nodeId: "", argumentsJson: "", calledNs: 0n });
    expect([panel(14).evidenceIds, panel(16).gapIds]).toEqual([["e1"], ["g1"]]);
    expect([...panel(19).board.keys()]).toEqual(["h1", "h2"]);
    expect(panel(19).board.get("h1")?.logOdds).toBe(0.9);
    expect([panel(21).contributions.length, panel(21).challenges.length]).toEqual([1, 1]);
    expect(panel(23).budget?.turn?.toolCalls?.used).toBe(2n);
    expect([panel(24).failedNodeId, turnOf(after(24), "w").failure]).toEqual(["lookup", "x"]);
    expect(panel(25).finished).toEqual({ inconclusive: false, loops: 1 });
    expect(after(26).turns, "NarrativeDelta changes nothing").toBe(after(25).turns);

    const last = after(26);
    expect(Object.keys(turnOf(last, "w").work)).toEqual(["evidence", "gaps", "hypotheses"]);
    for (const old of events) expect(applyEvent(last, old), `seq ${String(old.seq)} again`).toBe(last);

    // The recorded investigation (§6.9): w2's runs and calls, and its case file is K5's input.
    const w2 = turnOf(fold(recordedInvestigation()), "w2");
    expect([w2.panel.runs.length, w2.panel.calls.length]).toEqual([23, 6]);
    const ms = (h: number, m: number, s: number): bigint => BigInt(Date.UTC(2026, 10, 27, h, m, s)) * 1_000_000n;
    expect(w2.caseFile).toEqual(
      create(CaseFileSchema, {
        inconclusive: false,
        verdict: "web was OOM-killed at its 512 MiB memory limit.",
        hypothesisId: "oom-kill",
        confidence: 0.8320183851339245,
        timeline: [
          { timeUnixNano: ms(14, 1, 30), text: "Memory reached 97% of its limit", evidenceIds: ["e6"] },
          { timeUnixNano: ms(14, 2, 11) + 123_456_789n, text: "The kernel killed the process (OOM)", evidenceIds: ["e7", "e2"] },
        ],
        rejected: [{ hypothesisId: "memory-leak", reason: "Memory fell back to its baseline after the restart", evidenceIds: ["e3"] }],
        blindSpotGapIds: ["g1"],
        nextSteps: ["Check host memory outside the agent: it cannot read it through MCP.", "Compare heap snapshots across a restart"],
      }),
    );
  });
});
