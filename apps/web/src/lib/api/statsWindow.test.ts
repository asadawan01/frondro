import { afterEach, describe, expect, it, vi } from "vitest";

import type { Stats } from "@/types/envelopes";

import { fetchStatsWindow, type StatsWindowOutcome } from "./statsWindow";

const HOST = "host_01";
/** A slash, so the encoding is visible in the path. */
const CONTAINER = "a/b";
const PATH = `/api/hosts/${HOST}/containers/a%2Fb/stats/window`;
const SAMPLE: Stats = { version: 1, type: "stats", hostId: HOST, containerId: CONTAINER, timestamp: "2027-01-15T08:00:01.500000001Z", cpuPercent: null, memoryUsedBytes: 1024, memoryLimitBytes: 0, networkRxBytesPerSecond: null, networkTxBytesPerSecond: null };
const OK_BODY = { version: 1, samples: [SAMPLE, { ...SAMPLE, type: undefined }], truncated: true };
const OK: StatsWindowOutcome = { ok: true, samples: [SAMPLE], truncated: true };
const UNAVAILABLE: StatsWindowOutcome = { ok: false, reason: "unavailable" };
/** Real timers: no retry wait, and a deadline no row but the last can reach. */
const FAST = { retryDelaysMs: [0], deadlineMs: 1_000 };

const json = (status: number, body: unknown): Promise<Response> => Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }));
const busy = (): Promise<Response> => json(503, { version: 1, error: "busy" });
const ok = (): Promise<Response> => json(200, OK_BODY);
/** Settles only by aborting, as a real `fetch` does. */
const hang = (_url: string, init: RequestInit): Promise<Response> =>
  new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("fetchStatsWindow", () => {
  // W13-F1 (AC2; D10, D12, invariants 2 and 5) — the owner's one call: relative, same-origin,
  // `no-store`, no query; each sample narrowed by `asStats`; `busy` retried once and nothing else;
  // one deadline, and the caller's abort honoured. It never rejects: every failure is an outcome.
  it("W13-F1 — narrows each sample, retries only busy and only once, and turns every failure into an outcome", async () => {
    const rows: { why: string; replies: ((url: string, init: RequestInit) => Promise<Response>)[]; expected: StatsWindowOutcome; calls: number }[] = [
      { why: "ok, an element without `type` dropped, truncated carried", replies: [ok], expected: OK, calls: 1 },
      { why: "samples not an array", replies: [() => json(200, { ...OK_BODY, samples: {} })], expected: UNAVAILABLE, calls: 1 },
      { why: "truncated missing", replies: [() => json(200, { version: 1, samples: [SAMPLE] })], expected: UNAVAILABLE, calls: 1 },
      { why: "busy then ok", replies: [busy, ok], expected: OK, calls: 2 },
      { why: "busy twice", replies: [busy, busy, ok], expected: { ok: false, reason: "busy" }, calls: 2 },
      { why: "degraded 503", replies: [() => json(503, { version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "degraded" })], expected: UNAVAILABLE, calls: 1 },
      { why: "404", replies: [() => json(404, { version: 1, error: "container_not_found" })], expected: UNAVAILABLE, calls: 1 },
      { why: "502", replies: [() => json(502, { version: 1, error: "bad_gateway" })], expected: UNAVAILABLE, calls: 1 },
      { why: "network error", replies: [() => Promise.reject(new TypeError("fetch failed"))], expected: UNAVAILABLE, calls: 1 },
    ];
    for (const row of rows) {
      const seen: [string, RequestInit][] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn((url: string, init: RequestInit) => {
          const reply = row.replies[seen.length] as (url: string, init: RequestInit) => Promise<Response>;
          seen.push([url, init]);
          return reply(url, init);
        }),
      );
      expect(await fetchStatsWindow(HOST, CONTAINER, new AbortController().signal, FAST), row.why).toEqual(row.expected);
      expect(seen, row.why).toHaveLength(row.calls);
      for (const [url, init] of seen) expect([url, init.credentials, init.cache], `${row.why}: relative, no query`).toEqual([PATH, "same-origin", "no-store"]);
    }

    vi.stubGlobal("fetch", vi.fn(hang));
    const caller = new AbortController();
    const pending = fetchStatsWindow(HOST, CONTAINER, caller.signal, FAST);
    caller.abort();
    expect(await pending, "the entry closed").toEqual({ ok: false, reason: "aborted" });
    expect(await fetchStatsWindow(HOST, CONTAINER, new AbortController().signal, { retryDelaysMs: [0], deadlineMs: 20 }), "the deadline").toEqual({ ok: false, reason: "timeout" });
  });
});
