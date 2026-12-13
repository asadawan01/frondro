import { afterEach, describe, expect, it, vi } from "vitest";

import { HISTORY_TIMEOUT_MS } from "./backend";
import { fetchMetricsStatus, METRICS_STATUS_FETCH_DEADLINE_MS, type MetricsStatusOutcome } from "./metricsStatus";

const json = (status: number, body: unknown): Promise<Response> => Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }));
/** Settles only by aborting, as a real `fetch` does. */
const hang = (_url: string, init: RequestInit): Promise<Response> => new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));

const PUBLISHER = { status: "on", reportedAt: "2026-11-25T09:59:50Z", resolutionMs: 1000, batchesPublished: 10, batchesDropped: 0, bufferedBytes: 0 };
const HOST = { hostId: "host_01", name: "Local", state: "ok", resolutionMs: 1000, newestSampleAt: "2026-11-25T09:59:56Z", newestSampleAgeSeconds: 4, rollupWatermark: "2026-11-24T09:00:00Z", rollupLagSeconds: 90000, containers: 12, gapWindows: null, publisher: PUBLISHER };
const BODY = {
  version: 1,
  generatedAt: "2026-11-25T10:00:00Z",
  tiers: {
    raw: { status: "degraded", dataBytes: 0, freeBytes: 0, floorBytes: 0, readOnly: false, retention: null, startedAt: null },
    rollup: { status: "ok", dataBytes: 10, freeBytes: 500, floorBytes: 100, readOnly: false, retention: "", startedAt: "2026-11-25T08:00:00Z" },
  },
  budget: { limitBytes: 600, usedBytes: null, overBudget: null },
  writer: { status: "ok", rollupBudgetExceeded: false },
  transport: { status: "ok", bytes: 0, messages: 0, maxBytes: -1, maxAgeSeconds: 0 },
  client: { authRetries: 2, deleteAuthRetries: 0 },
  hosts: [HOST, { ...HOST, hostId: "host_02", state: "weird", publisher: { ...PUBLISHER, status: "later" } }, { ...HOST, hostId: "" }],
  warnings: ["rollup_gaps", "a_future_warning", "read_only"],
};

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("fetchMetricsStatus", () => {
  // MS1 (L2-M2-W03 AC3, AC2; D1, D16, §6.2; invariants 2 and 5) — one same-origin, no-store GET to
  // the relay under a deadline above the relay's; every reply is an outcome, nothing throws, and a
  // good body narrows forward-compatibly (unknowns to the failed state, unknown warnings dropped).
  it("MS1 — narrows a good body forward-compatibly and turns every failure into an outcome", async () => {
    expect(METRICS_STATUS_FETCH_DEADLINE_MS, "client deadline above the relay's").toBeGreaterThan(HISTORY_TIMEOUT_MS);
    const rows: { why: string; reply: (url: string, init: RequestInit) => Promise<Response>; deadlineMs?: number; check: (o: MetricsStatusOutcome) => void }[] = [
      {
        why: "good body",
        reply: () => json(200, BODY),
        check: (o) => {
          expect(o.ok).toBe(true);
          if (!o.ok) return;
          const v = o.value;
          expect(v.warnings).toEqual(["rollup_gaps", "read_only"]);
          expect([v.tiers.raw.status, v.tiers.rollup.status, v.tiers.rollup.retention]).toEqual(["unavailable", "ok", null]);
          expect([v.budget.usedBytes, v.budget.overBudget]).toEqual([null, null]);
          expect(v.hosts.map((h) => [h.hostId, h.state, h.publisher.status, h.gapWindows])).toEqual([
            ["host_01", "ok", "on", null],
            ["host_02", "unavailable", "not_reported", null],
          ]);
        },
      },
      { why: "version 2", reply: () => json(200, { ...BODY, version: 2 }), check: (o) => expect(o).toEqual({ ok: false, status: 200, code: "bad_body" }) },
      { why: "client section missing", reply: () => json(200, { ...BODY, client: undefined }), check: (o) => expect(o).toEqual({ ok: false, status: 200, code: "bad_body" }) },
      { why: "non-JSON 200", reply: () => Promise.resolve(new Response("<html>", { status: 200 })), check: (o) => expect(o).toEqual({ ok: false, status: 200, code: "bad_body" }) },
      { why: "403", reply: () => json(403, { version: 1, error: "forbidden" }), check: (o) => expect(o).toEqual({ ok: false, status: 403, code: "forbidden" }) },
      { why: "401", reply: () => json(401, { version: 1, error: "unauthenticated" }), check: (o) => expect(o).toEqual({ ok: false, status: 401, code: "unauthenticated" }) },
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
      const outcome = await fetchMetricsStatus(undefined, { deadlineMs: row.deadlineMs });
      row.check(outcome);
      const [url, init] = seen[0] as [string, RequestInit];
      expect([seen.length, url, init.method, init.credentials, init.cache], row.why).toEqual([1, "/api/admin/metrics/status", "GET", "same-origin", "no-store"]);
      expect(init.signal, row.why).toBeInstanceOf(AbortSignal);
    }
  });
});
