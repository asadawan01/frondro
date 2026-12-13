import { afterEach, describe, expect, it, vi } from "vitest";

import { fetchArchiveStatus, type ArchiveStatusOutcome } from "./archiveStatus";

const json = (status: number, body: unknown): Promise<Response> => Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }));
/** Settles only by aborting, as a real `fetch` does. */
const hang = (_url: string, init: RequestInit): Promise<Response> => new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));

const BODY = {
  version: 1,
  generatedAt: "2026-11-22T10:00:00Z",
  store: { status: "ok", sizeBytes: 10, limit: { mode: "bytes", percent: 0, bytes: 100 }, filesystem: { totalBytes: 1000, freeBytes: 500, readOnly: false }, settings: { retention: "100y", memoryPercent: 10, memoryAllowedBytes: 1, memoryLimitBytes: 10 } },
  contents: { status: "degraded", oldestLine: null, rows: 0, rowsLast24h: 0 },
  transport: { status: "ok", bytes: 0, messages: 0, maxBytes: -1, maxAgeSeconds: 0 },
  projection: null,
  hosts: [],
  warnings: ["near_limit", "a_future_warning"],
};

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("fetchArchiveStatus", () => {
  // W3 (AC6; D12, §6.7, invariants 2 and 5) — one same-origin, no-store GET to the relay under a
  // deadline; every reply becomes an outcome and nothing throws: a good body narrows (an unknown
  // warning dropped, an unknown status read as unavailable), a wrong version is bad_body, an error
  // body keeps its code, no response is unavailable and the deadline is timeout.
  it("W3 — narrows a good body forward-compatibly and turns every failure into an outcome", async () => {
    const rows: { why: string; reply: (url: string, init: RequestInit) => Promise<Response>; deadlineMs?: number; check: (o: ArchiveStatusOutcome) => void }[] = [
      {
        why: "good body",
        reply: () => json(200, BODY),
        check: (o) => {
          expect(o.ok).toBe(true);
          if (!o.ok) return;
          expect(o.value.warnings).toEqual(["near_limit"]);
          expect(o.value.contents.status).toBe("unavailable");
          expect(o.value.store.limit.bytes).toBe(100);
        },
      },
      { why: "version 2", reply: () => json(200, { ...BODY, version: 2 }), check: (o) => expect(o).toEqual({ ok: false, status: 200, code: "bad_body" }) },
      { why: "403", reply: () => json(403, { version: 1, error: "forbidden" }), check: (o) => expect(o).toEqual({ ok: false, status: 403, code: "forbidden" }) },
      { why: "rejected fetch", reply: () => Promise.reject(new TypeError("network")), check: (o) => expect(o).toEqual({ ok: false, status: 0, code: "unavailable" }) },
      { why: "deadline", reply: hang, deadlineMs: 1, check: (o) => expect(o).toEqual({ ok: false, status: 0, code: "timeout" }) },
    ];
    for (const row of rows) {
      const seen: [string, RequestInit][] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn((url: string, init: RequestInit) => {
          seen.push([url, init]);
          return row.reply(url, init);
        }),
      );
      const outcome = await fetchArchiveStatus(undefined, { deadlineMs: row.deadlineMs });
      row.check(outcome);
      const [url, init] = seen[0] as [string, RequestInit];
      expect([seen.length, url, init.method, init.credentials, init.cache], row.why).toEqual([1, "/api/admin/archive/status", "GET", "same-origin", "no-store"]);
      expect(init.signal, row.why).toBeInstanceOf(AbortSignal);
    }
  });
});
