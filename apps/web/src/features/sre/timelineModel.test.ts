import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { EvidenceSchema, GapSchema, type ConversationEvent, type Evidence, type Gap } from "@/gen/observability/sre/v1/investigator_pb";
import { statsHistoryFixture } from "@/lib/centrifuge/fake";
import { FIXTURE_CONTAINER, FIXTURE_HOST, FIXTURE_NEIGHBOUR, recordedInvestigation } from "@/lib/api/sreFake";

import { applyEvent, initialChatState, type ChatState, type TurnView } from "./chatState";
import { memoryLimit, missingRuns, overlayFor, timelineView, turnSets } from "./timelineModel";

const fold = (events: ConversationEvent[]): ChatState => events.reduce(applyEvent, initialChatState);
const REC = fold(recordedInvestigation());
const turnOf = (turnId: string): TurnView => {
  const turn = REC.turns.find((t) => t.turnId === turnId);
  if (turn === undefined) throw new Error(`no turn ${turnId}`);
  return turn;
};
const utc = (h: number, m: number, s = 0, ms = 0): number => Date.UTC(2026, 10, 27, h, m, s, ms);
const ns = (ms: number): bigint => BigInt(ms) * 1_000_000n;
const H = 3_600_000;
const DAY = 24 * H;
const A = FIXTURE_CONTAINER;
const CONTEXT = { hostId: FIXTURE_HOST, containerId: A, fromMs: utc(13, 50), toMs: utc(14, 10) };
const viewOf = (turnId: string): ReturnType<typeof timelineView> => timelineView({ ...turnSets(turnOf(turnId)), ledger: REC.ledger, gaps: REC.gaps, context: CONTEXT });

/** A ledger record on `containerId` over [fromMs, toMs] (no range when `fromMs` is null). */
const rec = (id: string, containerId: string, fromMs: number | null, toMs = fromMs): Evidence =>
  create(EvidenceSchema, { evidenceId: id, tool: "t", container: { hostId: FIXTURE_HOST, containerId }, range: fromMs === null ? undefined : { startUnixNano: ns(fromMs), endUnixNano: ns(toMs ?? fromMs) } });
const view = (records: Evidence[], context: typeof CONTEXT | null = null): ReturnType<typeof timelineView> =>
  timelineView({ evidenceIds: records.map((r) => r.evidenceId), gapIds: [], ledger: new Map(records.map((r) => [r.evidenceId, r])), gaps: new Map<string, Gap>(), context });
const axis = (v: ReturnType<typeof timelineView>): [string, number, number][] => v.charts.map((c) => [c.containerId, c.from, c.to]);

describe("the evidence timeline's model (L2-M3-W07 §6.3)", () => {
  // W07-T4 (AC5; D3, D11(c)) — each charted container's axis is the latest cluster of its ranges
  // (baselines a day back fall off), widened to 10 min and clamped to 31 d on whole minutes; the
  // context container comes first; at most four are charted; nothing undrawn is lost.
  it("W07-T4 — the axis, the charted containers, and what falls off the timeline", () => {
    const w2 = viewOf("w2");
    expect(axis(w2)).toEqual([
      [A, 1795786800000, 1795789200000],
      [FIXTURE_NEIGHBOUR, 1795786800000, 1795789200000],
    ]);
    expect(w2.off.evidenceIds).toEqual(expect.arrayContaining(["e4", "e8"]));
    expect(axis(viewOf("w1"))).toEqual([[A, 1795787400000, 1795788600000]]);

    expect(axis(view([rec("e1", "c", utc(14, 2, 11, 123))]))).toEqual([["c", utc(13, 57), utc(14, 8)]]);
    expect(axis(view([rec("e1", "c", utc(10, 0), utc(10, 10)), rec("e2", "c", utc(15, 10), utc(15, 20))]))).toEqual([["c", utc(10, 0), utc(15, 20)]]);
    const split = view([rec("e1", "c", utc(8, 0), utc(8, 10)), rec("e2", "c", utc(15, 10), utc(15, 20))]);
    expect([axis(split), split.off.evidenceIds]).toEqual([[["c", utc(15, 10), utc(15, 20)]], ["e1"]]);
    expect(axis(view([rec("e1", "c", utc(14, 0) - 40 * DAY, utc(14, 0))]))).toEqual([["c", utc(14, 0) - 31 * DAY, utc(14, 0)]]);

    const five = view(["c1", "c2", "c3", "c4", "c5"].map((c, i) => rec(`e${String(i + 1)}`, c, utc(14, 0))));
    expect([five.charts.map((c) => c.containerId), five.notCharted, five.off.evidenceIds]).toEqual([["c1", "c2", "c3", "c4"], 1, ["e5"]]);
    expect(view([rec("e1", "other", utc(14, 0)), rec("e2", A, utc(14, 0))], CONTEXT).charts.map((c) => c.containerId)).toEqual([A, "other"]);
    const off = timelineView({
      evidenceIds: ["e1", "e2", "e3", "e9"],
      gapIds: [],
      ledger: new Map([
        ["e1", rec("e1", "c", 0)],
        ["e2", rec("e2", "c", null)],
        ["e3", rec("e3", "", utc(14, 0))],
      ]),
      gaps: new Map(),
      context: null,
    });
    expect([off.charts, off.off.evidenceIds]).toEqual([[], ["e1", "e2", "e3", "e9"]]);
  });

  // W07-T5 (AC5; D14, D18, S05 H5) — the chart's overlay: tool windows as the looked band, signals
  // and instant records as markers in time order, wire gaps and the read's own holes as hatching;
  // and the memory limit from the read.
  it("W07-T5 — looked bands, markers, wire and read-derived hatching, and the memory limit", () => {
    const chartA = viewOf("w2").charts[0];
    if (chartA === undefined) throw new Error("no chart for A");
    expect(chartA.looked.map((l) => [l.id, l.from, l.to])).toEqual([["e3", utc(13, 40), utc(14, 20)]]);
    expect(chartA.markers.map((m) => [m.id, m.at, m.kind])).toEqual([
      ["e6", utc(14, 1, 30), "signal"],
      ["e2", utc(14, 2, 11, 123), "record"],
      ["e7", utc(14, 2, 11, 123), "signal"],
    ]);
    expect([chartA.gaps.map((g) => g.id), chartA.markers[2]?.evidence.derivedFrom]).toEqual([["g1"], ["e2"]]);

    const holed = statsHistoryFixture({ end: chartA.to, stepMs: 20_000, n: 120, seamIndex: 40, rollup: "unavailable" });
    const step = 20_000;
    const first = (holed.times[0] ?? 0) - step;
    expect(missingRuns(holed)).toEqual([{ from: first, to: holed.times[40] }]);
    expect(missingRuns(statsHistoryFixture({ end: chartA.to, stepMs: step, n: 120, allNull: true }))).toEqual([{ from: first, to: holed.times[119] }]);
    expect(missingRuns(statsHistoryFixture({ end: chartA.to, stepMs: step, n: 120 }))).toEqual([]);

    const overlay = overlayFor(chartA, holed);
    expect(overlay.bands.map((b) => [b.kind, b.label])).toEqual([
      ["looked", "Looked: e3 get_container_stats_history"],
      ["missing", "null points: no samples from 14:05 to 14:06"],
      ["missing", "No data recorded"],
    ]);
    expect(overlay.markers.map((m) => [m.key, m.label])).toEqual([
      ["e6", "Memory · e6"],
      ["e2", "Logs · e2"],
      ["e7", "Lifecycle · e7"],
    ]);
    expect(overlayFor(chartA, null).bands).toHaveLength(2);
    const gapOnly = timelineView({ evidenceIds: [], gapIds: ["g"], ledger: new Map(), gaps: new Map([["g", create(GapSchema, { gapId: "g", kind: "k", container: { hostId: FIXTURE_HOST, containerId: "c" }, range: { startUnixNano: ns(utc(14, 0)), endUnixNano: ns(utc(14, 0)) } })]]), context: null });
    expect([gapOnly.charts[0]?.gaps, gapOnly.off.gaps.map((g) => g.gapId)]).toEqual([[], ["g"]]);

    expect([memoryLimit(holed), memoryLimit(statsHistoryFixture({ end: chartA.to, stepMs: step, n: 3, allNull: true }))]).toEqual([512 * 1024 ** 2, undefined]);
  });

  // HOTFIX sre-timeline-coverage-hatch — a coverage gap is ranged over the whole read, so it is
  // listed under the chart but never drawn; the read's own null runs hatch only the hole.
  it("HOTFIX — a coverage gap is listed under the chart, not hatched over the whole window", () => {
    const window = { startUnixNano: ns(utc(14, 0)), endUnixNano: ns(utc(14, 16)) };
    const container = { hostId: FIXTURE_HOST, containerId: "c" };
    const looked = create(EvidenceSchema, { evidenceId: "e1", tool: "get_container_stats_history", container, range: window });
    const coverage = create(GapSchema, { gapId: "g1", kind: "coverage", tool: "get_container_stats_history", container, range: window, detail: "coverage 0.594 over 32 points" });
    const v = timelineView({ evidenceIds: ["e1"], gapIds: ["g1"], ledger: new Map([["e1", looked]]), gaps: new Map([["g1", coverage]]), context: null });
    const chart = v.charts[0];
    if (chart === undefined) throw new Error("no chart");
    expect([chart.gaps.map((g) => g.id), v.off.gaps]).toEqual([["g1"], []]);

    const holed = statsHistoryFixture({ end: chart.to, stepMs: 30_000, n: 32, seamIndex: 12, rollup: "unavailable" });
    expect(overlayFor(chart, holed).bands.map((b) => [b.kind, b.label])).toEqual([
      ["looked", "Looked: e1 get_container_stats_history"],
      ["missing", "No data recorded"],
    ]);
    expect(overlayFor(chart, null).bands.map((b) => b.kind)).toEqual(["looked"]);
  });
});
