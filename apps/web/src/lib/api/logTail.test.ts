import { afterEach, describe, expect, it, vi } from "vitest";

import { fetchLogTail, tailRelayPath, type BackfillOutcome } from "./logTail";
import type { LogTailEntry } from "./types";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);
const PATH = `/api/hosts/${HOST}/containers/${CONTAINER}/logs/tail`;
const UNTIL = "2027-01-15T08:00:05.123456789Z";
const ENTRIES: LogTailEntry[] = [
  { timestamp: "2027-01-15T08:00:04Z", stream: "stderr", message: "boot", dataTruncated: false },
  { timestamp: "2027-01-15T08:00:05.1Z", stream: "stdout", message: "cut", dataTruncated: true },
];
const OK_BODY = { version: 1, entries: [...ENTRIES, { timestamp: "2027-01-15T08:00:05.2Z", stream: "tty", message: "dropped" }], truncated: true, until: UNTIL };
const OK: BackfillOutcome = { ok: true, entries: ENTRIES, truncated: true, until: UNTIL };
const UNAVAILABLE: BackfillOutcome = { ok: false, reason: "unavailable" };
/** G3: real timers, so no retry waits and a deadline no row but the last can reach. */
const FAST = { retryDelaysMs: [0, 0], deadlineMs: 1_000 };

const json = (status: number, body: unknown): Promise<Response> => Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }));
const busy = (): Promise<Response> => json(503, { version: 1, error: "busy" });
const ok = (): Promise<Response> => json(200, OK_BODY);
/** Settles only by aborting, as a real `fetch` does. */
const hang = (_url: string, init: RequestInit): Promise<Response> =>
  new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("tailRelayPath", () => {
  // IT2 (MVP-M6-W14 AC2; D3, invariant 5) — the one seam a stored `tailLines` crosses: only the four
  // choices leave as `lines`; any other stored value sends no query, so the agent's default applies.
  it("IT2 — sends ?lines=N for the four choices and no query for anything else", () => {
    for (const n of [100, 500, 1000, 5000]) expect(tailRelayPath(HOST, CONTAINER, n), String(n)).toBe(`${PATH}?lines=${String(n)}`);
    for (const stored of [250, 0, 5001, -100, Number.NaN, "500", null, undefined]) {
      expect(tailRelayPath(HOST, CONTAINER, stored as number | undefined), String(stored)).toBe(PATH);
    }
  });
});

describe("fetchLogTail", () => {
  // BF3 (MVP-M5-W13 AC4, amended by MVP-M6-W14 D5; D8, D11, invariants 2 and 5) — the browser's one
  // call: relative, same-origin, the viewer's `lines` and nothing else; bounded by one deadline; `busy`
  // retried at most twice and nothing else retried. It never rejects: every failure is an outcome.
  it("BF3 — narrows the reply, retries only busy and at most twice, and turns every failure into an outcome", async () => {
    const rows: { why: string; replies: ((url: string, init: RequestInit) => Promise<Response>)[]; expected: BackfillOutcome; calls: number }[] = [
      { why: "ok, one malformed entry dropped", replies: [ok], expected: OK, calls: 1 },
      { why: "entries not an array", replies: [() => json(200, { ...OK_BODY, entries: {} })], expected: UNAVAILABLE, calls: 1 },
      { why: "until not a UTC instant", replies: [() => json(200, { ...OK_BODY, until: "2027-01-15T10:00:05+02:00" })], expected: UNAVAILABLE, calls: 1 },
      { why: "degraded 503", replies: [() => json(503, { version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "degraded" })], expected: UNAVAILABLE, calls: 1 },
      { why: "404", replies: [() => json(404, { version: 1, error: "container_not_found" })], expected: UNAVAILABLE, calls: 1 },
      { why: "502", replies: [() => json(502, { version: 1, error: "bad_gateway" })], expected: UNAVAILABLE, calls: 1 },
      { why: "network error", replies: [() => Promise.reject(new TypeError("fetch failed"))], expected: UNAVAILABLE, calls: 1 },
      { why: "busy three times", replies: [busy, busy, busy, ok], expected: { ok: false, reason: "busy" }, calls: 3 },
      { why: "busy then ok", replies: [busy, ok], expected: OK, calls: 2 },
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
      expect(await fetchLogTail(HOST, CONTAINER, new AbortController().signal, 100, FAST), row.why).toEqual(row.expected);
      expect(seen, row.why).toHaveLength(row.calls);
      for (const [url, init] of seen) {
        expect(url, `${row.why}: relative, and lines only`).toBe(`${PATH}?lines=100`);
        expect(init.credentials, row.why).toBe("same-origin");
      }
    }

    vi.stubGlobal("fetch", vi.fn(hang));
    const caller = new AbortController();
    const pending = fetchLogTail(HOST, CONTAINER, caller.signal, 100, FAST);
    caller.abort();
    expect(await pending, "the view went away").toEqual({ ok: false, reason: "aborted" });
    expect(await fetchLogTail(HOST, CONTAINER, new AbortController().signal, 100, { retryDelaysMs: [0, 0], deadlineMs: 20 }), "the deadline").toEqual({ ok: false, reason: "timeout" });
  });
});
