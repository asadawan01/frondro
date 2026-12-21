import { afterEach, describe, expect, it, vi } from "vitest";

import { EXPORT_TIMEOUT_MS, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

import { GET as searchHistogram } from "../logs/histogram/route";
import { GET as search } from "../logs/search/route";

import { GET as archived } from "./[hostId]/archived-containers/route";
import { GET as exportGet, HEAD as exportHead } from "./[hostId]/containers/[containerId]/logs/export/route";
import { GET as histogram } from "./[hostId]/containers/[containerId]/logs/histogram/route";
import { GET as page } from "./[hostId]/containers/[containerId]/logs/route";
import { GET as tail } from "./[hostId]/containers/[containerId]/logs/tail/route";
import { GET as statsHistory } from "./[hostId]/containers/[containerId]/stats/history/route";
import { GET as statsWindow } from "./[hostId]/containers/[containerId]/stats/window/route";
import { GET as containers } from "./[hostId]/containers/route";
import { GET as hostDetail } from "./[hostId]/route";

const COOKIE = "obs_session=header.payload.sig";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("containers relay", () => {
  // T6 (AC2, AC3) — the 🔶6 relay contract across every status the container route can return.
  // Cookie goes up, status and body come back byte-for-byte (so the degraded 503's hostId /
  // hostStatus survive for D13), Cache-Control: no-store is set, and no Access-Control-Allow-*
  // header is ever set — same-origin by construction, no CORS. No network: fetch is stubbed.
  it("T6 — forwards Cookie, passes status and body through byte-for-byte, sets no CORS header", async () => {
    const rows = [
      { name: "ok", status: 200, body: '{"version":1,"containers":[]}' },
      {
        name: "degraded",
        status: 503,
        body: '{"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"degraded"}',
      },
      { name: "host_not_found", status: 404, body: '{"version":1,"error":"host_not_found"}' },
      { name: "unauthenticated", status: 401, body: '{"version":1,"error":"unauthenticated"}' },
    ];

    for (const row of rows) {
      const calls: [string, RequestInit][] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string, init: RequestInit) => {
          calls.push([url, init]);
          return new Response(row.body, {
            status: row.status,
            headers: { "content-type": "application/json" },
          });
        }),
      );

      const response = await containers(
        new Request("http://localhost:3000/api/hosts/host_01/containers", {
          headers: { cookie: COOKIE },
        }),
        { params: Promise.resolve({ hostId: "host_01" }) },
      );

      const [url, init] = calls[0] as [string, RequestInit];
      expect(url, row.name).toBe("http://127.0.0.1:8080/api/v1/hosts/host_01/containers");
      expect(new Headers(init.headers).get("cookie"), row.name).toBe(COOKIE);

      expect(response.status, row.name).toBe(row.status);
      expect(await response.text(), row.name).toBe(row.body);
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
      const cors = [...response.headers.keys()].filter((key) =>
        key.toLowerCase().startsWith("access-control-allow-"),
      );
      expect(cors, row.name).toEqual([]);
    }
  });
});

describe("host-detail relay", () => {
  // W03-R1 (L1-M4-W03 AC4; D1, invariant 2) — the eighth relay, the Overview card's only path to
  // `host_info`: same contract as T6. The id is encoded, so "a/b" can never reach the containers
  // route. No network: fetch is stubbed.
  it("W03-R1 — forwards the cookie to /api/v1/hosts/{enc(id)} and passes status and body through, with no CORS header", async () => {
    const rows = [
      { name: "ok", hostId: "host_01", upstream: "host_01", status: 200, body: '{"version":1,"host":{"hostId":"host_01","status":"online","docker":{"engineVersion":"27.3.1","containersTotal":12}}}' },
      { name: "offline", hostId: "host_01", upstream: "host_01", status: 503, body: '{"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"offline"}' },
      { name: "host_not_found", hostId: "host_01", upstream: "host_01", status: 404, body: '{"version":1,"error":"host_not_found"}' },
      { name: "unauthenticated", hostId: "host_01", upstream: "host_01", status: 401, body: '{"version":1,"error":"unauthenticated"}' },
      { name: "encoded id", hostId: "a/b", upstream: "a%2Fb", status: 404, body: '{"version":1,"error":"host_not_found"}' },
    ];

    for (const row of rows) {
      const calls: [string, RequestInit][] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string, init: RequestInit) => {
          calls.push([url, init]);
          return new Response(row.body, { status: row.status, headers: { "content-type": "application/json" } });
        }),
      );

      const response = await hostDetail(new Request(`http://localhost:3000/api/hosts/${encodeURIComponent(row.hostId)}`, { headers: { cookie: COOKIE } }), {
        params: Promise.resolve({ hostId: row.hostId }),
      });

      expect(calls, row.name).toHaveLength(1);
      const [url, init] = calls[0] as [string, RequestInit];
      expect(url, row.name).toBe(`http://127.0.0.1:8080/api/v1/hosts/${row.upstream}`);
      expect(new Headers(init.headers).get("cookie"), row.name).toBe(COOKIE);
      expect(response.status, row.name).toBe(row.status);
      expect(await response.text(), row.name).toBe(row.body);
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
      expect([...response.headers.keys()].filter((key) => key.toLowerCase().startsWith("access-control-")), row.name).toEqual([]);
    }
  });
});

describe("log-tail relay", () => {
  // BF1 (MVP-M5-W13 AC4, amended by MVP-M6-W14 D1; invariant 2) — the tail relay forwards the
  // viewer's `lines` and drops `until`, which would only shrink the reply (MVP-M5-B14 R3). Every
  // status the tail route returns passes through byte-for-byte: the browser tells `busy` from the
  // degraded 503 by the body alone. Same-origin, so no CORS header. No network: fetch is stubbed.
  it("BF1 — forwards `lines` but not `until`, encodes both ids, and passes every tail status and body through byte-for-byte", async () => {
    const rows = [
      { name: "ok", status: 200, body: '{"version":1,"entries":[{"timestamp":"2027-01-15T08:00:00.123456789Z","stream":"stdout","message":"boot","dataTruncated":false}],"truncated":false,"until":"2027-01-15T08:00:01Z"}' },
      { name: "busy", status: 503, body: '{"version":1,"error":"busy"}' },
      { name: "degraded", status: 503, body: '{"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"degraded"}' },
      { name: "container_not_found", status: 404, body: '{"version":1,"error":"container_not_found"}' },
      { name: "unauthenticated", status: 401, body: '{"version":1,"error":"unauthenticated"}' },
    ];

    for (const row of rows) {
      const calls: [string, RequestInit][] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string, init: RequestInit) => {
          calls.push([url, init]);
          return new Response(row.body, { status: row.status, headers: { "content-type": "application/json" } });
        }),
      );

      const response = await tail(
        new Request("http://localhost:3000/api/hosts/host_01/containers/a%2Fb/logs/tail?lines=5&until=2027-01-15T08:00:00Z", { headers: { cookie: COOKIE } }),
        { params: Promise.resolve({ hostId: "host_01", containerId: "a/b" }) },
      );

      expect(calls, row.name).toHaveLength(1);
      const [url, init] = calls[0] as [string, RequestInit];
      expect(url, `${row.name}: only lines reaches the backend`).toBe("http://127.0.0.1:8080/api/v1/hosts/host_01/containers/a%2Fb/logs/tail?lines=5");
      expect(new Headers(init.headers).get("cookie"), row.name).toBe(COOKIE);
      expect(response.status, row.name).toBe(row.status);
      expect(await response.text(), row.name).toBe(row.body);
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
      expect([...response.headers.keys()].filter((key) => key.toLowerCase().startsWith("access-control-")), row.name).toEqual([]);
    }
  });

  // IT1 (MVP-M6-W14 AC1, AC2; D2, invariant 2) — the relay is never open: the backend sees the first
  // incoming `lines`, re-encoded, as its only key, or no query at all. The range is the backend's.
  it("IT1 — forwards `lines` and nothing else", async () => {
    const until = "2027-01-15T08:00:00Z";
    const rows: { name: string; query: string; forwarded: [string, string][] }[] = [
      { name: "until and a stray key dropped", query: `?lines=100&until=${until}&follow=1`, forwarded: [["lines", "100"]] },
      { name: "no query", query: "", forwarded: [] },
      { name: "until alone", query: `?until=${until}`, forwarded: [] },
      { name: "first value wins", query: "?lines=5000&lines=1", forwarded: [["lines", "5000"]] },
      { name: "a smuggled until stays inside the one value", query: `?lines=5%26until%3D${until}`, forwarded: [["lines", `5&until=${until}`]] },
      { name: "empty value, for the backend to reject", query: "?lines=", forwarded: [["lines", ""]] },
      { name: "500", query: "?lines=500", forwarded: [["lines", "500"]] },
      { name: "1000", query: "?lines=1000", forwarded: [["lines", "1000"]] },
      { name: "5000", query: "?lines=5000", forwarded: [["lines", "5000"]] },
    ];

    for (const row of rows) {
      const urls: string[] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string) => {
          urls.push(url);
          return new Response('{"version":1,"error":"invalid_lines"}', { status: 400, headers: { "content-type": "application/json" } });
        }),
      );

      const response = await tail(new Request(`http://localhost:3000/api/hosts/host_01/containers/a%2Fb/logs/tail${row.query}`), {
        params: Promise.resolve({ hostId: "host_01", containerId: "a/b" }),
      });

      expect(urls, row.name).toHaveLength(1);
      const forwarded = new URL(urls[0] as string);
      expect(forwarded.pathname, row.name).toBe("/api/v1/hosts/host_01/containers/a%2Fb/logs/tail");
      expect([...forwarded.searchParams.entries()], row.name).toEqual(row.forwarded);
      expect(response.status, `${row.name}: the backend's verdict passes through`).toBe(400);
    }
  });
});

describe("stats-window relay", () => {
  // W13-R1 (L1-M5-W13 AC2; D22, invariant 2) — the ninth relay forwards no query (B15 D10), encodes
  // both ids, forwards the cookie, and passes every status the window route returns through
  // byte-for-byte, so the browser tells `busy` from the rest by the body alone. No network: stubbed.
  it("W13-R1 — drops the query, encodes both ids, and passes every window status and body through byte-for-byte", async () => {
    const rows = [
      { name: "ok", status: 200, body: '{"version":1,"samples":[{"version":1,"type":"stats","hostId":"host_01","containerId":"a/b","timestamp":"2027-01-15T08:00:01.123456789Z","cpuPercent":null,"memoryUsedBytes":1024,"memoryLimitBytes":0,"networkRxBytesPerSecond":null,"networkTxBytesPerSecond":null}],"truncated":false}' },
      { name: "busy", status: 503, body: '{"version":1,"error":"busy"}' },
      { name: "offline", status: 503, body: '{"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"offline"}' },
      { name: "bad_gateway", status: 502, body: '{"version":1,"error":"bad_gateway"}' },
      { name: "container_not_found", status: 404, body: '{"version":1,"error":"container_not_found"}' },
      { name: "unauthenticated", status: 401, body: '{"version":1,"error":"unauthenticated"}' },
    ];

    for (const row of rows) {
      const calls: [string, RequestInit][] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string, init: RequestInit) => {
          calls.push([url, init]);
          return new Response(row.body, { status: row.status, headers: { "content-type": "application/json" } });
        }),
      );

      const response = await statsWindow(new Request("http://localhost:3000/api/hosts/host_01/containers/a%2Fb/stats/window?x=1", { headers: { cookie: COOKIE } }), {
        params: Promise.resolve({ hostId: "host_01", containerId: "a/b" }),
      });

      expect(calls, row.name).toHaveLength(1);
      const [url, init] = calls[0] as [string, RequestInit];
      expect(url, `${row.name}: no query reaches the backend`).toBe("http://127.0.0.1:8080/api/v1/hosts/host_01/containers/a%2Fb/stats/window");
      expect(new Headers(init.headers).get("cookie"), row.name).toBe(COOKIE);
      expect(response.status, row.name).toBe(row.status);
      expect(await response.text(), row.name).toBe(row.body);
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
      expect([...response.headers.keys()].filter((key) => key.toLowerCase().startsWith("access-control-")), row.name).toEqual([]);
    }
  });
});

describe("history relays", () => {
  const BASE = "http://127.0.0.1:8080/api/v1/hosts/host_01/containers/a%2Fb/logs";
  const IDS = { params: Promise.resolve({ hostId: "host_01", containerId: "a/b" }) };
  const ARCHIVED_IDS = { params: Promise.resolve({ hostId: "a/b" }) };
  const T0 = "2027-01-15T08%3A00%3A00Z";
  const T1 = "2027-01-15T09%3A00%3A00Z";
  type Relay = (request: Request) => Promise<Response>;
  const relays: { name: string; relay: Relay; upstream: string }[] = [
    { name: "page", relay: (r) => page(r, IDS), upstream: BASE },
    { name: "histogram", relay: (r) => histogram(r, IDS), upstream: `${BASE}/histogram` },
    { name: "archived", relay: (r) => archived(r, ARCHIVED_IDS), upstream: "http://127.0.0.1:8080/api/v1/hosts/a%2Fb/archived-containers" },
    { name: "search", relay: search, upstream: "http://127.0.0.1:8080/api/v1/logs/search" },
    { name: "search histogram", relay: searchHistogram, upstream: "http://127.0.0.1:8080/api/v1/logs/histogram" },
    { name: "stats history", relay: (r) => statsHistory(r, IDS), upstream: "http://127.0.0.1:8080/api/v1/hosts/host_01/containers/a%2Fb/stats/history" },
  ];
  const noCors = (response: Response): string[] => [...response.headers.keys()].filter((key) => key.startsWith("access-control-"));
  /** Records each `AbortSignal.timeout` request and hands back `controller`'s signal instead (the T7 seam). */
  function spyTimeout(controller = new AbortController()): number[] {
    const requested: number[] = [];
    vi.spyOn(AbortSignal, "timeout").mockImplementation((ms: number) => {
      requested.push(ms);
      return controller.signal;
    });
    return requested;
  }

  // HR1 (L1-M9-W17 AC1; D13, B26 H1, invariant 2) — each relay forwards its allow-list only: in
  // list order, first values, a present-but-empty value kept, unknown keys dropped, a smuggled `&`
  // kept inside its one value, both ids encoded. The archived relay sends no query. Cookie goes up.
  // The two search relays (L1-M9-W22 §6.6) add the comma-list selectors and drop chain and at.
  // The stats-history relay (L2-M2-W01 D23) forwards from, to, points and chain (L2-M4-W22 D2) only; every row drops `query`.
  it("HR1 — forwards exactly each relay's allow-listed keys, first values, in order, with the cookie", async () => {
    const incoming =
      "?chain=false&zz=1&q=x%26chain%3Dfalse&q=second&format=ndjson&buckets=5&to=2027-01-15T09:00:00Z&from=2027-01-15T08:00:00Z" +
      "&level=warn&stream=&case=sensitive&limit=10&at=2027-01-15T08:00:00Z&around=r1&after=a1&before=b1" +
      "&services=api&names=web&containers=c1&hosts=h1,h2&hosts=h3&points=50&points=60&query=up";
    const filter = "q=x%26chain%3Dfalse&case=sensitive&stream=&level=warn&chain=false";
    const searchFilter = "q=x%26chain%3Dfalse&case=sensitive&stream=&level=warn";
    const scope = "hosts=h1%2Ch2&containers=c1&names=web&services=api";
    const rows: { name: string; relay: Relay; forwarded: string }[] = [
      { name: "page", relay: (r) => page(r, IDS), forwarded: `${BASE}?before=b1&after=a1&around=r1&at=${T0}&limit=10&${filter}` },
      { name: "histogram", relay: (r) => histogram(r, IDS), forwarded: `${BASE}/histogram?${filter}&from=${T0}&to=${T1}&buckets=5` },
      { name: "export", relay: (r) => exportGet(r, IDS), forwarded: `${BASE}/export?${filter}&from=${T0}&to=${T1}&format=ndjson` },
      { name: "archived", relay: (r) => archived(r, ARCHIVED_IDS), forwarded: "http://127.0.0.1:8080/api/v1/hosts/a%2Fb/archived-containers" },
      { name: "search", relay: search, forwarded: `http://127.0.0.1:8080/api/v1/logs/search?${scope}&before=b1&limit=10&${searchFilter}&from=${T0}&to=${T1}` },
      { name: "search histogram", relay: searchHistogram, forwarded: `http://127.0.0.1:8080/api/v1/logs/histogram?${scope}&${searchFilter}&from=${T0}&to=${T1}&buckets=5` },
      { name: "stats history", relay: (r) => statsHistory(r, IDS), forwarded: `http://127.0.0.1:8080/api/v1/hosts/host_01/containers/a%2Fb/stats/history?from=${T0}&to=${T1}&points=50&chain=false` },
    ];
    for (const row of rows) {
      const calls: [string, RequestInit][] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string, init: RequestInit) => {
          calls.push([url, init]);
          return new Response('{"version":1,"error":"invalid_range"}', { status: 400, headers: { "content-type": "application/json" } });
        }),
      );
      const response = await row.relay(new Request(`http://localhost:3000/api/hosts/x${incoming}`, { headers: { cookie: COOKIE } }));
      expect(calls, row.name).toHaveLength(1);
      const [url, init] = calls[0] as [string, RequestInit];
      expect(url, row.name).toBe(row.forwarded);
      expect(new Headers(init.headers).get("cookie"), row.name).toBe(COOKIE);
      expect(response.status, `${row.name}: the backend's verdict passes through`).toBe(400);
    }
  });

  // HR2 (AC1, AC3; D2, D-135, invariant 5) — the JSON relays (W22's two search relays and L2-M2-W01's stats history too) are pipes bounded at 35 s: every
  // history status and body passes through byte-for-byte with no-store and no CORS header, and an
  // upstream that never answers is a 502 when the bound fires.
  it("HR2 — passes every history status through, requests HISTORY_TIMEOUT_MS, and maps an abort to 502", async () => {
    const rows = [
      { status: 200, body: '{"version":1,"containers":[]}' },
      { status: 400, body: '{"version":1,"error":"invalid_cursor"}' },
      { status: 404, body: '{"version":1,"error":"archive_disabled"}' },
      { status: 503, body: '{"version":1,"error":"archive_unavailable"}' },
      { status: 503, body: '{"version":1,"error":"busy"}' },
      { status: 404, body: '{"version":1,"error":"metrics_disabled"}' },
      { status: 503, body: '{"version":1,"error":"metrics_unavailable"}' },
    ];
    for (const { name, relay, upstream } of relays) {
      for (const row of rows) {
        const why = `${name} ${row.body}`;
        const requested = spyTimeout();
        const urls: string[] = [];
        vi.stubGlobal(
          "fetch",
          vi.fn(async (url: string) => {
            urls.push(url);
            return new Response(row.body, { status: row.status, headers: { "content-type": "application/json" } });
          }),
        );
        const response = await relay(new Request("http://localhost:3000/api/hosts/x", { headers: { cookie: COOKIE } }));
        expect(urls, why).toEqual([upstream]);
        expect(requested, why).toEqual([HISTORY_TIMEOUT_MS]);
        expect(response.status, why).toBe(row.status);
        expect(await response.text(), why).toBe(row.body);
        expect(response.headers.get("cache-control"), why).toBe("no-store");
        expect(noCors(response), why).toEqual([]);
        vi.restoreAllMocks();
      }

      const controller = new AbortController();
      spyTimeout(controller);
      vi.stubGlobal(
        "fetch",
        vi.fn(
          (_url: string, init: RequestInit) =>
            new Promise<Response>((_resolve, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("timed out", "TimeoutError")))),
        ),
      );
      const pending = relay(new Request("http://localhost:3000/api/hosts/x"));
      await new Promise((resolve) => setTimeout(resolve, 0));
      controller.abort();
      const aborted = await pending;
      expect(aborted.status, `${name}: the bound fired`).toBe(502);
      expect(await aborted.json(), name).toEqual({ version: 1, error: "bad_gateway" });
      vi.restoreAllMocks();
    }
  });

  // HR3 (AC1, AC3; D3, D4, invariant 5) — the export streams: the relay answers at the upstream's
  // headers, before its body ends, with exactly D3's headers, and a chunk reads straight through.
  // Cancelling the download cancels the upstream. HEAD goes up as HEAD, never a full export.
  it("HR3 — streams the export unbuffered with D3's headers, bounded at EXPORT_TIMEOUT_MS, and forwards HEAD as HEAD", async () => {
    const requested = spyTimeout();
    let cancelled = false;
    const methods: (string | undefined)[] = [];
    const disposition = 'attachment; filename="aaaaaaaaaaaa-1-2.ndjson"';
    const upstreamHeaders = { "content-type": "application/x-ndjson", "content-disposition": disposition, "x-request-id": "req-1" };
    vi.stubGlobal(
      "fetch",
      vi.fn(async (_url: string, init: RequestInit) => {
        methods.push(init.method);
        if (init.method === "HEAD") return new Response(null, { status: 200, headers: upstreamHeaders });
        const open = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('{"kind":"line"}\n'));
          },
          cancel() {
            cancelled = true;
          },
        });
        return new Response(open, { status: 200, headers: upstreamHeaders });
      }),
    );

    const response = await Promise.race([
      exportGet(new Request("http://localhost:3000/api/hosts/x", { headers: { cookie: COOKIE } }), IDS),
      new Promise<never>((_resolve, reject) => setTimeout(() => reject(new Error("the relay waited for the body to end")), 1_000)),
    ]);
    expect(requested).toEqual([EXPORT_TIMEOUT_MS]);
    expect(response.status).toBe(200);
    expect(Object.fromEntries(response.headers)).toEqual({ "cache-control": "no-store", "content-type": "application/x-ndjson", "content-disposition": disposition });
    const reader = (response.body as ReadableStream<Uint8Array>).getReader();
    const first = await reader.read();
    expect(new TextDecoder().decode(first.value)).toBe('{"kind":"line"}\n');
    await reader.cancel();
    expect(cancelled, "a download the browser drops cancels the upstream").toBe(true);

    const head = await exportHead(new Request("http://localhost:3000/api/hosts/x", { method: "HEAD" }), IDS);
    expect(head.status).toBe(200);
    expect(head.headers.get("content-disposition")).toBe(disposition);
    expect(methods).toEqual(["GET", "HEAD"]);
  });

  // HR4 (AC3; D3, history_export.go:18-23) — an export never looks whole when it is not: a failure
  // after the headers errors the relayed body; before them it is the backend's JSON or a 502.
  it("HR4 — errors the relayed body on a post-header failure and passes pre-header failures through", async () => {
    let pulls = 0;
    const breaking = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (pulls++ === 0) controller.enqueue(new TextEncoder().encode("first line\n"));
        else controller.error(new Error("upstream aborted"));
      },
    });
    vi.stubGlobal("fetch", vi.fn(async () => new Response(breaking, { status: 200, headers: { "content-type": "text/plain; charset=utf-8" } })));
    const truncated = await exportGet(new Request("http://localhost:3000/api/hosts/x"), IDS);
    expect(truncated.status).toBe(200);
    await expect(truncated.text(), "a truncated download must fail, not end cleanly").rejects.toThrow();

    const disabled = '{"version":1,"error":"archive_disabled"}';
    vi.stubGlobal("fetch", vi.fn(async () => new Response(disabled, { status: 404, headers: { "content-type": "application/json" } })));
    const refused = await exportGet(new Request("http://localhost:3000/api/hosts/x"), IDS);
    expect(refused.status).toBe(404);
    expect(refused.headers.get("content-type")).toBe("application/json");
    expect(await refused.text()).toBe(disabled);

    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        throw new TypeError("fetch failed");
      }),
    );
    const unreachable = await exportGet(new Request("http://localhost:3000/api/hosts/x"), IDS);
    expect(unreachable.status).toBe(502);
    expect(await unreachable.json()).toEqual({ version: 1, error: "bad_gateway" });
  });
});
