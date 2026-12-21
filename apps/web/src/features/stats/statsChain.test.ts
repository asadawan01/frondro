import { describe, expect, it } from "vitest";

import type { ArchivedContainer, StatsChainMember, StatsHistory, StatsStartReason } from "@/lib/api/types";
import { statsHistoryFixture } from "@/lib/centrifuge/fake";

import { CHAIN_LIMIT_TEXT, chainOwners, chainView } from "./statsChain";

const MIN = 60_000;
const BASE = statsHistoryFixture({ end: Date.parse("2027-01-12T09:00:00Z"), stepMs: MIN, n: 10 });
const T = (k: number): number => BASE.times[k] ?? Number.NaN;
const NEW = "1111111111110000000000000000000000000000000000000000000000000000";
const OLD = "894dcb33909f0000000000000000000000000000000000000000000000000000";
const OLDER = "222222222222ffff000000000000000000000000000000000000000000000000";
const member = (containerId: string, name: string, from: number | null, to: number | null): StatsChainMember => ({ containerId, name, from, to });
const withChain = (members: StatsChainMember[], startReason: StatsStartReason | null = null, candidates: ArchivedContainer[] = []): StatsHistory => ({ ...BASE, chain: { members, startReason, candidates } });
const record = (i: number): ArchivedContainer => ({ id: `c${String(i)}`.padEnd(64, "0"), name: `svc-${String(i)}`, image: "img", composeProject: "p", composeService: "s", composeNumber: 1, composeOneoff: false, createdAt: null, startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt: null });
const LABEL = "Earlier container gostream (894dcb33909f)";

describe("statsChain (L2-M4-W22, 🔶18)", () => {
  // W22-C1 (AC3; D4, D5, D6, D-377) — ownership is the server's (a creation on a grid instant is the
  // older's), a divider only for an earlier member that owns a point, labels only on its points.
  it("W22-C1 — owners, boundaries and point labels follow D-377", () => {
    const between = T(4) + 30_000;
    const rows: { why: string; value: StatsHistory; owners?: number[]; boundaries: [string, number, string][] | null; labelled?: number[] }[] = [
      { why: "(a) creation between grid points", value: withChain([member(NEW, "gostream", between, null), member(OLD, "gostream", null, between)]), owners: [1, 1, 1, 1, 1, 0, 0, 0, 0, 0], boundaries: [[OLD, between, LABEL]], labelled: [0, 1, 2, 3, 4] },
      { why: "(b) creation exactly on times[4] (R8)", value: withChain([member(NEW, "gostream", T(4), null), member(OLD, "gostream", null, T(4))]), owners: [1, 1, 1, 1, 1, 0, 0, 0, 0, 0], boundaries: [[OLD, T(4), LABEL]], labelled: [0, 1, 2, 3, 4] },
      { why: "(c) predecessor owns no point (archive sub-ms case)", value: withChain([member(NEW, "gostream", T(0) - 1, null), member(OLD, "gostream", null, T(0) - 1)]), owners: Array<number>(10).fill(0), boundaries: null },
      {
        why: "(d) three members",
        value: withChain([member(NEW, "gostream", T(6) + 1, null), member(OLD, "gostream", T(2) + 1, T(6) + 1), member(OLDER, "older", null, T(2) + 1)]),
        owners: [2, 2, 2, 1, 1, 1, 1, 0, 0, 0],
        boundaries: [
          [OLD, T(6) + 1, LABEL],
          [OLDER, T(2) + 1, "Earlier container older (222222222222)"],
        ],
        labelled: [0, 1, 2, 3, 4, 5, 6],
      },
      { why: "(e) empty name", value: withChain([member(NEW, "x", between, null), member(OLD, "", null, between)]), boundaries: [[OLD, between, "Earlier container 894dcb33909f"]], labelled: [0, 1, 2, 3, 4] },
      { why: "(f) no chain", value: BASE, boundaries: null },
    ];
    for (const row of rows) {
      if (row.owners !== undefined) expect(chainOwners(row.value.times, row.value.chain?.members ?? []), row.why).toEqual(row.owners);
      const view = chainView(row.value);
      if (row.boundaries === null) {
        expect(view, row.why).toBeNull();
        continue;
      }
      expect(view?.boundaries.map((b) => [b.key, b.at, b.label]), row.why).toEqual(row.boundaries);
      expect(view?.pointLabels?.flatMap((l, i) => (l === null ? [] : [i])), row.why).toEqual(row.labelled);
      expect(view?.pointLabels?.[0], row.why).toBe(row.boundaries[row.boundaries.length - 1]?.[2]);
    }
  });

  // W22-C2 (AC3; D7, D8) — the stop: the log viewer's words or CHAIN_LIMIT_TEXT, short label up to
  // the first " · ", shown only when the chain begins after the first point.
  it("W22-C2 — the stop marker's words, label and conditions", () => {
    const start = T(3) + 1;
    const two = (reason: StatsStartReason, candidates: ArchivedContainer[] = []): StatsHistory =>
      withChain([member(NEW, "gostream", T(6) + 1, null), member(OLD, "gostream", start, T(6) + 1)], reason, candidates);
    const rows: { why: string; value: StatsHistory; stop: { at: number; label: string; title: string | RegExp } | null; boundaries?: number }[] = [
      { why: "container-start", value: two("container-start"), stop: { at: start, label: "Start of this service's history", title: "Start of this service's history" } },
      { why: "ambiguous, 6 candidates", value: two("ambiguous-predecessor", [1, 2, 3, 4, 5, 6].map(record)), stop: { at: start, label: "History stops here", title: /^History stops here · more than one earlier container could come before this one: svc-1 \(c10000000000\), .* and 1 more$/ } },
      { why: "chain-limit", value: two("chain-limit"), stop: { at: start, label: "History stops here", title: CHAIN_LIMIT_TEXT } },
      { why: "oldest from ≤ times[0]", value: withChain([member(NEW, "gostream", T(6) + 1, null), member(OLD, "gostream", T(0), T(6) + 1)], "container-start"), stop: null },
      { why: "oldest from null", value: withChain([member(NEW, "gostream", T(6) + 1, null), member(OLD, "gostream", null, T(6) + 1)], "container-start"), stop: null },
      { why: "chain of one (D8)", value: withChain([member(NEW, "gostream", start, null)], "container-start"), stop: { at: start, label: "Start of this service's history", title: "Start of this service's history" }, boundaries: 0 },
    ];
    for (const row of rows) {
      const stop = chainView(row.value)?.stop ?? null;
      if (row.stop === null) {
        expect(stop, row.why).toBeNull();
        continue;
      }
      expect([stop?.at, stop?.label], row.why).toEqual([row.stop.at, row.stop.label]);
      if (typeof row.stop.title === "string") expect(stop?.title, row.why).toBe(row.stop.title);
      else expect(stop?.title, row.why).toMatch(row.stop.title);
      if (row.boundaries !== undefined) expect(chainView(row.value)?.boundaries, row.why).toHaveLength(row.boundaries);
    }
  });
});
