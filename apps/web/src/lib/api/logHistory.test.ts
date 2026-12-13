import { afterEach, describe, expect, it, vi } from "vitest";

import { HISTORY_TIMEOUT_MS } from "./backend";
import {
  asArchivedContainers,
  asLogHistogram,
  asLogPage,
  asLogSearchPage,
  exportUrl,
  fetchArchivedContainers,
  fetchLogHistogram,
  fetchLogPage,
  fetchLogSearch,
  HISTORY_FETCH_DEADLINE_MS,
  type HistoryOutcome,
  type LogPageQuery,
} from "./logHistory";
import type { LogPage } from "./types";

const HOST = "h/1";
const CONTAINER = "a/b";
const BASE = "/api/hosts/h%2F1/containers/a%2Fb/logs";
const T0 = "2027-01-15T08:00:00Z";
const T1 = "2027-01-15T09:00:00Z";
const RECORD = {
  id: "a".repeat(64),
  name: "web",
  image: "nginx:1",
  composeProject: "shop",
  composeService: "web",
  composeNumber: 1,
  composeOneoff: false,
  createdAt: "2027-01-15T07:00:00Z",
  startedAt: "2027-01-15T07:00:01.5Z",
  firstArchivedAt: "2027-01-15T07:00:02Z",
  lastArchivedAt: T0,
  removedAt: null,
};
const OLDER = { ...RECORD, id: "b".repeat(64), removedAt: "2027-01-15T06:59:00Z" };
const LINE = { kind: "line", timestamp: "2027-01-15T07:30:00.123456789Z", stream: "stdout", message: "boot", dataTruncated: false, level: "info", cursor: "Y3Vyc29yLTE", containerId: RECORD.id };
const GAP = { ...LINE, kind: "gap", stream: "stderr", message: "", level: "", cursor: "Y3Vyc29yLTI" };
const DIVIDER = { kind: "divider", olderCursor: "b2xkZXI", newerCursor: "bmV3ZXI", container: OLDER };
const PAGE = { version: 1, entries: [DIVIDER, LINE, GAP], older: "b2xkZXI", newer: null, reachedStart: true, startReason: "archive-start", candidates: [OLDER], scannedTo: null, archiveHorizon: T0, container: RECORD };
const NARROWED = { ...PAGE, entries: [DIVIDER, LINE, { ...GAP, level: null }] } as LogPage;
const HISTOGRAM = { version: 1, from: T0, to: T1, stepSeconds: 36, buckets: [{ start: T0, stdout: 3, stderr: 1 }], total: 4, scannedTo: T1 };
const BEFORE: LogPageQuery = { anchor: { mode: "before", cursor: "Y3Vyc29yLTE" } };
/** Real timers: no retry waits, and a deadline no row reaches. */
const FAST = { retryDelaysMs: [0], deadlineMs: 1_000 };

type Reply = () => Promise<Response>;
const json = (status: number, body: unknown): Reply => () => Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }));
const error = (status: number, code: string): Reply => json(status, { version: 1, error: code });
const busy = error(503, "busy");
/** Settles only by aborting, as a real `fetch` does. */
const hang = (_url: string, init: RequestInit): Promise<Response> =>
  new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));

/** Stubs `fetch` with `replies` in turn and returns the calls it saw. */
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

describe("logHistory", () => {
  // LH1 (L1-M9-W17 AC1, AC2; D5, D14, invariant 2) — each call goes to its relative relay path with
  // only the keys the caller gave (defaults and an empty `q` never sent, one mode key per page), and
  // `exportUrl` refuses with the backend's own code what a URL builder can check, never throwing.
  it("LH1 — builds relative, same-origin requests from the given keys only, and exportUrl's URL or refusal", async () => {
    const rows: { why: string; call: () => Promise<unknown>; url: string }[] = [
      { why: "page, cursor only", call: () => fetchLogPage(HOST, CONTAINER, BEFORE, new AbortController().signal, FAST), url: `${BASE}?before=Y3Vyc29yLTE` },
      {
        why: "page at, defaults omitted",
        call: () => fetchLogPage(HOST, CONTAINER, { anchor: { mode: "at", at: T0 }, limit: 50, q: "", caseSensitive: false, chain: true, stream: "stderr", level: "warn" }, new AbortController().signal, FAST),
        url: `${BASE}?at=2027-01-15T08%3A00%3A00Z&limit=50&stream=stderr&level=warn`,
      },
      { why: "page around, non-defaults", call: () => fetchLogPage(HOST, CONTAINER, { anchor: { mode: "around", cursor: "c2" }, q: "x&y", caseSensitive: true, chain: false }, new AbortController().signal, FAST), url: `${BASE}?around=c2&q=x%26y&case=sensitive&chain=false` },
      { why: "histogram", call: () => fetchLogHistogram(HOST, CONTAINER, { chain: false, from: T0, to: T1, buckets: 20 }, new AbortController().signal, FAST), url: `${BASE}/histogram?chain=false&from=2027-01-15T08%3A00%3A00Z&to=2027-01-15T09%3A00%3A00Z&buckets=20` },
      { why: "histogram, nothing given", call: () => fetchLogHistogram(HOST, CONTAINER, {}, new AbortController().signal, FAST), url: `${BASE}/histogram` },
      { why: "archived", call: () => fetchArchivedContainers(HOST, new AbortController().signal, FAST), url: "/api/hosts/h%2F1/archived-containers" },
    ];
    for (const row of rows) {
      const seen = stubFetch([error(404, "archive_disabled")]);
      await row.call();
      expect(seen.map(([url]) => url), row.why).toEqual([row.url]);
      expect(seen[0]?.[1].credentials, row.why).toBe("same-origin");
      expect(seen[0]?.[1].cache, row.why).toBe("no-store");
    }

    const exports: { why: string; query: Parameters<typeof exportUrl>[2]; expected: ReturnType<typeof exportUrl> }[] = [
      { why: "valid", query: { q: "err", caseSensitive: true, chain: false, from: T0, to: T1, format: "ndjson" }, expected: { ok: true, url: `${BASE}/export?q=err&case=sensitive&chain=false&from=2027-01-15T08%3A00%3A00Z&to=2027-01-15T09%3A00%3A00Z&format=ndjson` } },
      { why: "defaults and an empty q omitted", query: { q: "", format: "text", chain: true }, expected: { ok: true, url: `${BASE}/export` } },
      { why: "256 code points (512 UTF-16 units) is allowed", query: { q: "😀".repeat(256) }, expected: { ok: true, url: `${BASE}/export?q=${encodeURIComponent("😀".repeat(256))}` } },
      { why: "from with an offset", query: { from: "2027-01-15T10:00:00+02:00", to: T1 }, expected: { ok: false, reason: "invalid_request", code: "invalid_from" } },
      { why: "bad to", query: { from: T0, to: "yesterday" }, expected: { ok: false, reason: "invalid_request", code: "invalid_to" } },
      { why: "from equals to", query: { from: T0, to: "2027-01-15T08:00:00.000Z" }, expected: { ok: false, reason: "invalid_request", code: "invalid_range" } },
      { why: "257 code points", query: { q: "😀".repeat(257) }, expected: { ok: false, reason: "invalid_request", code: "invalid_q" } },
    ];
    for (const row of exports) expect(exportUrl(HOST, CONTAINER, row.query), row.why).toEqual(row.expected);
  });

  // LH2 (AC1, AC2; D6, D7, M9 DoD "say so") — every (status, error) pair maps to its own outcome, so
  // the viewer can tell the archive being off from a missing host and the store down from a busy
  // pool; only `busy` is retried, once; nothing rejects.
  it("LH2 — maps each status and code to its typed outcome and retries busy once", async () => {
    const fail = (reason: string, code: string | null): HistoryOutcome<LogPage> => ({ ok: false, reason, code }) as HistoryOutcome<LogPage>;
    const rows: { why: string; replies: Reply[]; expected: HistoryOutcome<LogPage>; calls: number }[] = [
      { why: "200", replies: [json(200, PAGE)], expected: { ok: true, value: NARROWED }, calls: 1 },
      { why: "200 that does not narrow", replies: [json(200, { ...PAGE, entries: null })], expected: fail("unavailable", null), calls: 1 },
      { why: "400 invalid_cursor", replies: [error(400, "invalid_cursor")], expected: fail("invalid_cursor", "invalid_cursor"), calls: 1 },
      { why: "400 invalid_limit", replies: [error(400, "invalid_limit")], expected: fail("invalid_request", "invalid_limit"), calls: 1 },
      { why: "401", replies: [error(401, "unauthenticated")], expected: fail("denied", "unauthenticated"), calls: 1 },
      { why: "403", replies: [error(403, "forbidden")], expected: fail("denied", "forbidden"), calls: 1 },
      { why: "404 archive_disabled", replies: [error(404, "archive_disabled")], expected: fail("archive_disabled", "archive_disabled"), calls: 1 },
      { why: "404 host_not_found", replies: [error(404, "host_not_found")], expected: fail("host_not_found", "host_not_found"), calls: 1 },
      { why: "503 archive_unavailable, not retried", replies: [error(503, "archive_unavailable")], expected: fail("archive_unavailable", "archive_unavailable"), calls: 1 },
      { why: "500", replies: [error(500, "internal_error")], expected: fail("unavailable", "internal_error"), calls: 1 },
      { why: "502", replies: [error(502, "bad_gateway")], expected: fail("unavailable", "bad_gateway"), calls: 1 },
      { why: "a non-JSON 502", replies: [() => Promise.resolve(new Response("<html>gateway</html>", { status: 502 }))], expected: fail("unavailable", null), calls: 1 },
      { why: "network error", replies: [() => Promise.reject(new TypeError("fetch failed"))], expected: fail("unavailable", null), calls: 1 },
      { why: "busy, busy", replies: [busy, busy, json(200, PAGE)], expected: fail("busy", "busy"), calls: 2 },
      { why: "busy, ok", replies: [busy, json(200, PAGE)], expected: { ok: true, value: NARROWED }, calls: 2 },
    ];
    for (const row of rows) {
      const seen = stubFetch(row.replies);
      expect(await fetchLogPage(HOST, CONTAINER, BEFORE, new AbortController().signal, FAST), row.why).toEqual(row.expected);
      expect(seen, row.why).toHaveLength(row.calls);
    }
  });

  // LH3 (AC2; §6.3, D-160) — the narrowers are total: a bad item is dropped, an unknown level is no
  // level, `archive-start` is a reason, and any envelope fault rejects the whole body.
  it("LH3 — narrows pages, histograms and lists, dropping bad items and rejecting bad envelopes", () => {
    const badEntries = [
      { ...LINE, kind: "note" },
      { ...LINE, timestamp: "2027-01-15T09:30:00+02:00" },
      { ...LINE, stream: "tty" },
      { ...LINE, cursor: "" },
      { ...DIVIDER, container: { ...OLDER, composeNumber: "1" } },
      null,
    ];
    const unknownLevel = { ...LINE, level: "fatal" };
    expect(asLogPage({ ...PAGE, entries: [...PAGE.entries, ...badEntries, unknownLevel], candidates: [OLDER, { ...RECORD, removedAt: 0 }] })).toEqual({
      ...NARROWED,
      entries: [...NARROWED.entries, { ...unknownLevel, level: null }],
    });
    const envelopeFaults: [string, unknown][] = [
      ["entries not an array", { ...PAGE, entries: {} }],
      ["candidates not an array", { ...PAGE, candidates: null }],
      ["older a number", { ...PAGE, older: 1 }],
      ["reachedStart a string", { ...PAGE, reachedStart: "true" }],
      ["unknown startReason", { ...PAGE, startReason: "deleted" }],
      ["bad container", { ...PAGE, container: { ...RECORD, id: "" } }],
      ["not an object", "page"],
    ];
    for (const [why, body] of envelopeFaults) expect(asLogPage(body), why).toBeNull();

    expect(asLogHistogram({ ...HISTOGRAM, buckets: [...HISTOGRAM.buckets, { start: T0, stdout: -1, stderr: 0 }] })).toEqual(HISTOGRAM);
    expect(asLogHistogram({ ...HISTOGRAM, stepSeconds: "36" }), "a scalar of the wrong type").toBeNull();
    expect(asArchivedContainers({ version: 1, containers: [OLDER, RECORD, { id: RECORD.id }] }), "unfiltered, bad record dropped").toEqual([OLDER, RECORD]);
    expect(asArchivedContainers({ version: 1, containers: {} })).toBeNull();
  });

  // LH4 (AC3; D6, D12, invariant 5) — one deadline over every attempt: a caller abort is `aborted`,
  // the deadline expiring in the busy wait is `timeout`, and the default deadline sits above the
  // relay's 35 s bound so the relay answers first.
  it("LH4 — reports aborted and timeout, and bounds the call above the relay", async () => {
    vi.stubGlobal("fetch", vi.fn(hang));
    const caller = new AbortController();
    const pending = fetchLogPage(HOST, CONTAINER, BEFORE, caller.signal, FAST);
    caller.abort();
    expect(await pending, "the view went away").toEqual({ ok: false, reason: "aborted", code: null });

    const seen = stubFetch([busy]);
    expect(await fetchLogHistogram(HOST, CONTAINER, {}, new AbortController().signal, { retryDelaysMs: [10_000], deadlineMs: 20 }), "the deadline, during the busy wait").toEqual({ ok: false, reason: "timeout", code: null });
    expect(seen).toHaveLength(1);

    const requested: number[] = [];
    const timeout = AbortSignal.timeout.bind(AbortSignal);
    vi.spyOn(AbortSignal, "timeout").mockImplementation((ms: number) => {
      requested.push(ms);
      return timeout(ms);
    });
    stubFetch([json(200, { version: 1, containers: [] })]);
    expect(await fetchArchivedContainers(HOST, new AbortController().signal)).toEqual({ ok: true, value: [] });
    expect(requested, "one deadline, the default").toEqual([HISTORY_FETCH_DEADLINE_MS]);
    expect(HISTORY_FETCH_DEADLINE_MS).toBeGreaterThan(HISTORY_TIMEOUT_MS);
  });

  // W2 (L1-M9-W22 AC5; D5, §6.7, invariant 2) — the search sends each non-empty list as one
  // comma-joined key in the relay's order and nothing unset; its narrower keeps only lines that name
  // a host, and a body missing `unsearched` is no page at all.
  it("W2 — sends the search's selection as comma lists and narrows its page", async () => {
    const seen = stubFetch([error(404, "archive_disabled")]);
    await fetchLogSearch({ hosts: ["h1", "h2"], containers: [], names: ["web"], q: "x", before: "c", limit: 3 }, new AbortController().signal, FAST);
    expect(seen.map(([url]) => url)).toEqual(["/api/logs/search?hosts=h1%2Ch2&names=web&before=c&limit=3&q=x"]);

    const line = { ...LINE, hostId: "host_01" };
    const record = { ...RECORD, hostId: "host_01" };
    const body = { version: 1, entries: [line, DIVIDER, LINE], older: "b2xkZXI", reachedStart: false, scannedTo: null, containers: [record, RECORD], searched: 2, notSearched: 0, unsearched: [{ hostId: "host_02", error: "archive_unavailable" }] };
    expect(asLogSearchPage(body)).toEqual({ ...body, entries: [line], containers: [record] });
    stubFetch([json(200, { ...body, unsearched: undefined })]);
    expect(await fetchLogSearch({}, new AbortController().signal, FAST)).toEqual({ ok: false, reason: "unavailable", code: null });
  });
});
