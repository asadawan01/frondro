import { afterEach, describe, expect, it, vi } from "vitest";

import { HISTORY_TIMEOUT_MS } from "./backend";
import { asStatsHistory, fetchStatsHistory, STATS_HISTORY_FETCH_DEADLINE_MS, type StatsHistoryOutcome, type StatsHistoryQuery } from "./statsHistory";
import type { StatsHistory } from "./types";

const T0 = "2026-11-24T09:55:00Z";
const T1 = "2026-11-24T10:10:00Z";
const ENC = encodeURIComponent;
/** B05 §6.10's example, made consistent: three 5-min points, rollup then an `unavailable` raw segment whose point is null. */
const BODY = {
  version: 1,
  from: T0,
  to: T1,
  stepSeconds: 300,
  segments: [
    { from: T0, to: "2026-11-24T10:05:00Z", stepSeconds: 300, tier: "rollup", status: "ok" },
    { from: "2026-11-24T10:05:00Z", to: T1, stepSeconds: 300, tier: "raw", status: "unavailable" },
  ],
  times: ["2026-11-24T10:00:00Z", "2026-11-24T10:05:00.000000000Z", T1],
  cpuPercent: { avg: [12.5, 13.1, null], max: [40, 22.75, null] },
  memoryBytes: { avg: [104857600, 105000000, null], max: [110000000, 106000000, null] },
  memoryLimitBytes: [536870912, 536870912, null],
  networkRxBytesPerSecond: [1200.5, 980, null],
  networkTxBytesPerSecond: [300, 310.25, null],
  onlineCpus: [2, 2, null],
};
const ms = (t: string): number => Date.parse(t);
const NARROWED: StatsHistory = {
  ...BODY,
  from: ms(T0),
  to: ms(T1),
  segments: [
    { from: ms(T0), to: ms("2026-11-24T10:05:00Z"), stepSeconds: 300, tier: "rollup", status: "ok" },
    { from: ms("2026-11-24T10:05:00Z"), to: ms(T1), stepSeconds: 300, tier: "raw", status: "unavailable" },
  ],
  times: [ms("2026-11-24T10:00:00Z"), ms("2026-11-24T10:05:00Z"), ms(T1)],
};
/** Real timers: no retry waits, and a deadline no row reaches. */
const FAST = { retryDelaysMs: [0], deadlineMs: 1_000 };

type Reply = () => Promise<Response>;
const raw = (status: number, text: string): Reply => () => Promise.resolve(new Response(text, { status, headers: { "content-type": "application/json" } }));
const json = (status: number, body: unknown): Reply => raw(status, JSON.stringify(body));
const error = (status: number, code: string): Reply => json(status, { version: 1, error: code });
const busy = error(503, "busy");
const ok = json(200, BODY);
/** Settles only by aborting, as a real `fetch` does. */
const hang = (_url: string, init: RequestInit): Promise<Response> =>
  new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));

/** Stubs `fetch` with `replies` in turn (the last repeats) and returns the calls it saw. */
function stubFetch(replies: Reply[]): [string, RequestInit][] {
  const seen: [string, RequestInit][] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string, init: RequestInit) => {
      const reply = replies[Math.min(seen.length, replies.length - 1)] as Reply;
      seen.push([url, init]);
      return reply();
    }),
  );
  return seen;
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("statsHistory (L2-M2-W01, 🔶8)", () => {
  // SH1 (AC3; D24, invariant 2) — the relative relay path, both ids encoded, and only the keys the
  // caller gave in the order from, to, points; nothing pre-validated; same-origin and no-store.
  it("SH1 — requests the relative relay path with only the caller's keys, in order, same-origin and no-store", async () => {
    const rows: { why: string; host: string; query: StatsHistoryQuery; url: string }[] = [
      { why: "all three, id encoded", host: "h/1", query: { points: 120, to: T1, from: T0 }, url: `/api/hosts/h%2F1/containers/c1/stats/history?from=${ENC(T0)}&to=${ENC(T1)}&points=120` },
      { why: "from alone", host: "h1", query: { from: T0 }, url: `/api/hosts/h1/containers/c1/stats/history?from=${ENC(T0)}` },
      { why: "points 0 is still sent (the backend judges)", host: "h1", query: { from: T0, points: 0 }, url: `/api/hosts/h1/containers/c1/stats/history?from=${ENC(T0)}&points=0` },
      // W22-N2 (AC2; W22 D2) — `chain` only when the caller gives it, after `points`.
      { why: "W22-N2 chain false, last", host: "h1", query: { chain: false, points: 50, from: T0 }, url: `/api/hosts/h1/containers/c1/stats/history?from=${ENC(T0)}&points=50&chain=false` },
    ];
    for (const row of rows) {
      const seen = stubFetch([ok]);
      await fetchStatsHistory(row.host, "c1", row.query, new AbortController().signal, FAST);
      expect(seen.map(([url, init]) => [url, init.credentials, init.cache]), row.why).toEqual([[row.url, "same-origin", "no-store"]]);
    }
  });

  // SH2 (AC3; D7, D15) — every (status, code) maps per D15 and the call never rejects; only
  // `503 busy` is fetched twice, and a second busy answers `busy`.
  it("SH2 — maps every status per D15, never rejects, and retries only busy, once", async () => {
    const rows: { why: string; replies: Reply[]; expected: StatsHistoryOutcome; calls: number }[] = [
      { why: "200 valid", replies: [ok], expected: { ok: true, value: NARROWED }, calls: 1 },
      { why: "200 {}", replies: [json(200, {})], expected: { ok: false, reason: "unavailable", code: null }, calls: 1 },
      { why: "200 not JSON", replies: [raw(200, "<html>")], expected: { ok: false, reason: "unavailable", code: null }, calls: 1 },
      { why: "400 invalid_points", replies: [error(400, "invalid_points")], expected: { ok: false, reason: "invalid_request", code: "invalid_points" }, calls: 1 },
      { why: "401", replies: [error(401, "unauthenticated")], expected: { ok: false, reason: "denied", code: "unauthenticated" }, calls: 1 },
      { why: "403", replies: [error(403, "forbidden")], expected: { ok: false, reason: "denied", code: "forbidden" }, calls: 1 },
      { why: "404 metrics_disabled", replies: [error(404, "metrics_disabled")], expected: { ok: false, reason: "metrics_disabled", code: "metrics_disabled" }, calls: 1 },
      { why: "404 host_not_found", replies: [error(404, "host_not_found")], expected: { ok: false, reason: "host_not_found", code: "host_not_found" }, calls: 1 },
      { why: "404 container_not_found", replies: [error(404, "container_not_found")], expected: { ok: false, reason: "unavailable", code: "container_not_found" }, calls: 1 },
      { why: "503 metrics_unavailable", replies: [error(503, "metrics_unavailable")], expected: { ok: false, reason: "metrics_unavailable", code: "metrics_unavailable" }, calls: 1 },
      { why: "502 bad_gateway", replies: [error(502, "bad_gateway")], expected: { ok: false, reason: "unavailable", code: "bad_gateway" }, calls: 1 },
      { why: "500", replies: [error(500, "internal_error")], expected: { ok: false, reason: "unavailable", code: "internal_error" }, calls: 1 },
      { why: "a thrown TypeError", replies: [() => Promise.reject(new TypeError("fetch failed"))], expected: { ok: false, reason: "unavailable", code: null }, calls: 1 },
      { why: "busy then ok", replies: [busy, ok], expected: { ok: true, value: NARROWED }, calls: 2 },
      { why: "busy twice", replies: [busy, busy, ok], expected: { ok: false, reason: "busy", code: "busy" }, calls: 2 },
    ];
    for (const row of rows) {
      const seen = stubFetch(row.replies);
      expect(await fetchStatsHistory("h1", "c1", { from: T0 }, new AbortController().signal, FAST), row.why).toEqual(row.expected);
      expect(seen, row.why).toHaveLength(row.calls);
    }
  });

  // SH3 (AC3; D5, invariant 5) — one deadline over every attempt: the caller's abort is `aborted`,
  // the deadline is `timeout`, and the default deadline sits above the relay's bound.
  it("SH3 — reports aborted and timeout, and bounds the call above the relay", async () => {
    vi.stubGlobal("fetch", vi.fn(hang));
    const caller = new AbortController();
    const pending = fetchStatsHistory("h1", "c1", { from: T0 }, caller.signal, FAST);
    caller.abort();
    expect(await pending, "the view went away").toEqual({ ok: false, reason: "aborted", code: null });
    expect(await fetchStatsHistory("h1", "c1", { from: T0 }, new AbortController().signal, { retryDelaysMs: [0], deadlineMs: 50 }), "the deadline").toEqual({ ok: false, reason: "timeout", code: null });
    expect(STATS_HISTORY_FETCH_DEADLINE_MS).toBeGreaterThan(HISTORY_TIMEOUT_MS);
  });

  // SH4 (AC4; D13, D14) — the narrower is total: ms instants, aligned nullable columns where a bad
  // element is a gap, segments kept with an unknown status unavailable and an unknown tier dropped,
  // and any envelope fault rejects the body.
  it("SH4 — narrows to epoch ms with aligned nullable columns, and rejects a malformed body", () => {
    expect(asStatsHistory(BODY)).toEqual(NARROWED);
    expect(asStatsHistory({ ...BODY, cpuPercent: { ...BODY.cpuPercent, avg: [12.5, "x", Number.NaN] } })?.cpuPercent.avg, "a bad element is a gap").toEqual([12.5, null, null]);
    const segments = [{ ...BODY.segments[0], status: "degraded" }, { ...BODY.segments[1], tier: "cold" }, { ...BODY.segments[1], to: "yesterday" }];
    expect(asStatsHistory({ ...BODY, segments })?.segments, "unknown status → unavailable; unknown tier and bad instant dropped").toEqual([{ ...NARROWED.segments[0], status: "unavailable" }]);
    expect(asStatsHistory({ ...BODY, version: "1" })?.version).toBe(0);

    const faults: [string, unknown][] = [
      ["a column one short", { ...BODY, onlineCpus: [2, 2] }],
      ["times not ascending", { ...BODY, times: [BODY.times[1], BODY.times[0], T1] }],
      ["times empty", { ...BODY, times: [] }],
      ["a time with an offset", { ...BODY, times: ["2026-11-24T10:00:00+00:00", BODY.times[1], T1] }],
      ["stepSeconds 0", { ...BODY, stepSeconds: 0 }],
      ["memoryBytes without max", { ...BODY, memoryBytes: { avg: BODY.memoryBytes.avg } }],
      ["from not an instant", { ...BODY, from: null }],
      ["segments not an array", { ...BODY, segments: {} }],
      ["not a record", "history"],
    ];
    for (const [why, body] of faults) expect(asStatsHistory(body), why).toBeNull();
  });

  // W22-N1 (AC2; W22 D3) — the chain narrows all or nothing and never costs the body: a body without
  // a valid, non-empty `containers` is today's model with no `chain` key.
  it("W22-N1 — narrows containers, startReason and candidates totally", () => {
    const A = "894dcb33909f".padEnd(64, "a");
    const B = "c0ffee000001".padEnd(64, "b");
    const SUB_MS = "2026-11-24T10:02:30.123456789Z";
    const record = (id: string, name: string) => ({ id, name, image: "img", composeProject: "p", composeService: "s", composeNumber: 1, composeOneoff: false, createdAt: null, startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt: null });
    const two = [{ containerId: A, name: "gostream", from: SUB_MS, to: null }, { containerId: B, name: "gostream-old", from: null, to: SUB_MS }];
    const rows: { why: string; extra: Record<string, unknown>; chain: unknown }[] = [
      { why: "(a) two members, ambiguous + 2 candidates", extra: { containers: two, startReason: "ambiguous-predecessor", candidates: [record("x1", "a"), { bad: true }, record("x2", "b")] }, chain: { members: [{ containerId: A, name: "gostream", from: ms("2026-11-24T10:02:30.123Z"), to: null }, { containerId: B, name: "gostream-old", from: null, to: ms("2026-11-24T10:02:30.123Z") }], startReason: "ambiguous-predecessor", candidates: [record("x1", "a"), record("x2", "b")] } },
      { why: "(b) chain of one + container-start", extra: { containers: [{ containerId: A, name: "gostream", from: T0, to: null }], startReason: "container-start" }, chain: { members: [{ containerId: A, name: "gostream", from: ms(T0), to: null }], startReason: "container-start", candidates: [] } },
      { why: "(c) no containers", extra: {}, chain: undefined },
      { why: "(d) containers empty", extra: { containers: [], startReason: "container-start" }, chain: undefined },
      { why: "(e) one bad member drops the whole chain", extra: { containers: [two[0], { ...two[1], from: "nope" }] }, chain: undefined },
      { why: "(f) unknown startReason", extra: { containers: two, startReason: "retention" }, chain: { members: expect.any(Array), startReason: null, candidates: [] } },
      { why: "(g) candidates without ambiguous-predecessor", extra: { containers: two, startReason: "container-start", candidates: [record("x1", "a")] }, chain: { members: expect.any(Array), startReason: "container-start", candidates: [] } },
    ];
    for (const row of rows) {
      const got = asStatsHistory({ ...BODY, ...row.extra });
      if (row.chain === undefined) expect(got, row.why).toStrictEqual(NARROWED);
      else expect(got, row.why).toEqual({ ...NARROWED, chain: row.chain });
    }
  });
});
