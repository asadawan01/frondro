import { describe, expect, it } from "vitest";

import type { ArchivedContainer } from "@/lib/api/types";

import { containerQuery, customRange, DEFAULT_LIVE_RANGE, HISTORY_PRESETS, historyQuery, LIVE_RANGES, lifetimeRange, parseStatsRange, statsRangeParam, type StatsRange } from "./statsRange";

const H = 3_600_000;
const D = 24 * H;
const NOW = Date.parse("2026-11-25T10:00:00Z");
const iso = (ms: number): string => new Date(ms).toISOString();
const preset = (token: string): StatsRange => {
  const found = HISTORY_PRESETS.find((r) => r.token === token);
  if (found === undefined) throw new Error(`no preset ${token}`);
  return found;
};
const RECORD: ArchivedContainer = { id: "c".repeat(64), name: "web-old", image: "nginx:1.27", composeProject: "", composeService: "", composeNumber: 0, composeOneoff: false, createdAt: "2027-01-10T08:00:00Z", startedAt: "2027-01-10T08:00:05Z", firstArchivedAt: "2027-01-10T08:00:06Z", lastArchivedAt: "2027-01-12T09:00:00Z", removedAt: "2027-01-12T09:00:01Z" };
const CREATED = Date.parse("2027-01-10T08:00:00Z");
const REMOVED = Date.parse("2027-01-12T09:00:01Z");

describe("statsRange", () => {
  // W02-R1 (AC2, AC6; D3, D10) — the `?statsRange=` grammar: exact tokens, a whole-ms pair with
  // from < to, live tokens only on the live page, the page default for everything else, and a
  // sub-minute pair widened about its centre. Every non-default range round-trips through the URL.
  it("W02-R1 — parses tokens and pairs, falls back on anything else, and round-trips every non-default range", () => {
    const live = DEFAULT_LIVE_RANGE;
    const lifetime = lifetimeRange(RECORD);
    const [oneMin, fiveMin] = LIVE_RANGES;
    const rows: { value: string | null; live: boolean; want: StatsRange }[] = [
      { value: null, live: true, want: live },
      { value: "", live: false, want: lifetime },
      { value: "1m", live: true, want: oneMin! },
      { value: "5m", live: true, want: fiveMin! },
      { value: "5m", live: false, want: lifetime },
      ...["1h", "6h", "24h", "7d", "30d", "90d", "1y"].map((token) => ({ value: token, live: true, want: preset(token) })),
      { value: "1y", live: false, want: preset("1y") },
      { value: "1764064800000_1764151200000", live: true, want: { kind: "custom", from: 1764064800000, to: 1764151200000 } },
      { value: "1764151200000_1764064800000", live: true, want: live },
      { value: "1764064800000_1764064800000", live: false, want: lifetime },
      { value: "1764064800000_1764064810000", live: true, want: { kind: "custom", from: 1764064775000, to: 1764064835000 } },
      ...["-5_10", "1.5_2", "abc", "7D", "1h ", "99999999999999999_99999999999999999"].map((value) => ({ value, live: true, want: live })),
    ];
    for (const row of rows) {
      expect(parseStatsRange(row.value, { live: row.live, fallback: row.live ? live : lifetime }), `${String(row.value)} (live: ${String(row.live)})`).toEqual(row.want);
    }
    expect(preset("1y")).toMatchObject({ ms: 365 * 86_400_000 });

    for (const row of rows) {
      const r = row.want;
      const param = statsRangeParam(r);
      if (r === live || r === lifetime) {
        expect(param, "a page default is never written").toBeNull();
        continue;
      }
      expect(parseStatsRange(param, { live: r.kind === "live", fallback: row.live ? live : lifetime }), `round trip ${String(param)}`).toEqual(r);
    }
  });

  // W02-R2 (AC2, AC3, AC6; D5, D10, D17, D19) — what a range asks for (a preset `from` only, no
  // `to`, no `points`), the 60 s widening, the archive's Lifetime fallbacks, and the URLs both
  // pages write: with no range they are byte-identical to the pre-W02 `?` / `?tab=x`.
  it("W02-R2 — preset and Custom queries, the 60 s minimum, Lifetime from the record, and the container query", () => {
    const hour = historyQuery({ kind: "preset", token: "1h", label: "1 h", ms: H }, NOW);
    expect(Object.keys(hour.query), "a preset sends no to and no points").toEqual(["from"]);
    expect(hour).toEqual({ query: { from: iso(NOW - H) }, window: { from: NOW - H, to: NOW } });
    expect(historyQuery({ kind: "preset", token: "1y", label: "1 y", ms: 365 * D }, NOW).query).toEqual({ from: iso(NOW - 365 * D) });
    const [a, b] = [NOW - 2 * H, NOW];
    expect(historyQuery(customRange(a, b), NOW)).toEqual({ query: { from: iso(a), to: iso(b) }, window: { from: a, to: b } });

    const widened: [number, number, { from: number; to: number }][] = [
      [a, a + 10_000, { from: a + 5_000 - 30_000, to: a + 5_000 + 30_000 }],
      [a, b, { from: a, to: b }],
      [0, 5_000, { from: 0, to: 60_000 }],
    ];
    for (const [from, to, want] of widened) expect(customRange(from, to), `${String(from)}…${String(to)}`).toEqual({ kind: "custom", ...want });

    const lifetimes: { why: string; record: ArchivedContainer; want: StatsRange }[] = [
      { why: "created to removed", record: RECORD, want: { kind: "lifetime", from: CREATED, to: REMOVED } },
      { why: "no createdAt: started", record: { ...RECORD, createdAt: null }, want: { kind: "lifetime", from: Date.parse("2027-01-10T08:00:05Z"), to: REMOVED } },
      { why: "no start at all: the day before removal", record: { ...RECORD, createdAt: null, startedAt: null, firstArchivedAt: null }, want: { kind: "lifetime", from: REMOVED - D, to: REMOVED } },
      { why: "two years old: capped at 365 d", record: { ...RECORD, createdAt: "2025-01-12T09:00:01Z" }, want: { kind: "lifetime", from: REMOVED - 365 * D, to: REMOVED } },
      { why: "no removedAt: the 30 d preset", record: { ...RECORD, removedAt: null }, want: preset("30d") },
    ];
    for (const row of lifetimes) expect(lifetimeRange(row.record), row.why).toEqual(row.want);

    const queries: [string, string | null, string][] = [
      ["logs", null, "?"],
      ["stats", null, "?tab=stats"],
      ["logs", "7d", "?statsRange=7d"],
      ["stats", "1764064800000_1764151200000", "?tab=stats&statsRange=1764064800000_1764151200000"],
      ["details", "5m", "?tab=details&statsRange=5m"],
    ];
    for (const [tab, param, want] of queries) expect(containerQuery(tab, param), `${tab} ${String(param)}`).toBe(want);
  });
});
