import { afterEach, describe, expect, it, vi } from "vitest";

import * as mcpTokens from "../mcp-tokens/route";
import * as cancel from "./[hostId]/cancel/route";
import * as finish from "./[hostId]/finish/route";
import * as item from "./[hostId]/route";
import * as token from "./[hostId]/token/route";
import * as collection from "./route";

const UPSTREAM = "http://127.0.0.1:8080/api/v1/admin/hosts";
const BIND = "http://0.0.0.0:3000/api/admin/hosts";
const COOKIE = "obs_session=header.payload.sig";
const SAME_ORIGIN = { host: "192.0.2.10:3000", origin: "http://192.0.2.10:3000" };
const JSON_TYPE = { "content-type": "application/json" };
// An id no backend accepts, so an id that is not encoded would show as another path.
const ID = "a/../b?c";
const ENCODED = "a%2F..%2Fb%3Fc";
const context = { params: Promise.resolve({ hostId: ID }) };
const CREATED = `{"version":1,"host":{},"kind":"enroll","secret":"obs_enroll_${"A".repeat(43)}","expiresAt":"2026-12-25T11:00:00Z"}`;
const REFUSED = '{"version":1,"error":"exists","message":"The host id is taken.","changed":false}';

type Call = [string, RequestInit];
type Route = { name: string; send: (request: Request) => Promise<Response>; method: string; url: string; body?: string; status: number; reply: string };

const LIST: Route = { name: "list", send: collection.GET, method: "GET", url: UPSTREAM, status: 200, reply: '{"version":1,"hosts":[]}' };
const CHANGES: Route[] = [
  { name: "create", send: collection.POST, method: "POST", url: UPSTREAM, body: '{"hostId":"host_x","name":"x","description":""}', status: 201, reply: CREATED },
  { name: "edit", send: (r) => item.PATCH(r, context), method: "PATCH", url: `${UPSTREAM}/${ENCODED}`, body: '{"name":"x","description":""}', status: 409, reply: REFUSED },
  { name: "new token", send: (r) => token.POST(r, context), method: "POST", url: `${UPSTREAM}/${ENCODED}/token`, body: '{"restartRotation":false}', status: 201, reply: CREATED },
  { name: "cancel", send: (r) => cancel.POST(r, context), method: "POST", url: `${UPSTREAM}/${ENCODED}/cancel`, status: 204, reply: "" },
  { name: "finish", send: (r) => finish.POST(r, context), method: "POST", url: `${UPSTREAM}/${ENCODED}/finish`, status: 200, reply: '{"version":1,"host":{},"retiredFile":""}' },
  { name: "remove", send: (r) => item.DELETE(r, context), method: "DELETE", url: `${UPSTREAM}/${ENCODED}`, status: 200, reply: '{"version":1,"retiredFile":""}' },
];

function stubUpstream(status: number, reply: string): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit) => {
      calls.push([url, init]);
      return new Response(reply === "" ? null : reply, { status, headers: JSON_TYPE });
    }),
  );
  return calls;
}

const request = (route: Route, headers: Record<string, string>): Request => new Request(BIND, { method: route.method, headers: { cookie: COOKIE, ...(route.body === undefined ? {} : JSON_TYPE), ...headers }, body: route.body });

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("the admin host relays (L2-M5-W23)", () => {
  // W23-R1 (AC7; D16, invariant 12) — each of the seven methods reaches its own backend path with the
  // bytes and Content-Type it got, the answer comes back unchanged, and nothing is logged: two of
  // these answers carry a token.
  it("W23-R1 — seven methods send the right method, path and bytes, and pass status and body through silently", async () => {
    const logs = (["log", "info", "warn", "error", "debug"] as const).map((method) => vi.spyOn(console, method));
    for (const route of [LIST, ...CHANGES]) {
      const calls = stubUpstream(route.status, route.reply);
      const response = await route.send(request(route, { ...SAME_ORIGIN, "x-forwarded-for": "192.0.2.7" }));

      expect(calls, route.name).toHaveLength(1);
      const [url, init] = calls[0] as Call;
      expect([url, init.method ?? "GET"], route.name).toEqual([route.url, route.method]);
      const sent = new Headers(init.headers);
      expect([...sent.keys()].sort(), route.name).toEqual(route.body === undefined ? ["cookie"] : ["content-type", "cookie"]);
      expect(sent.get("cookie"), route.name).toBe(COOKIE);
      expect(init.body === undefined ? "" : new TextDecoder().decode(init.body as Uint8Array), route.name).toBe(route.body ?? "");

      expect([response.status, await response.text()], route.name).toEqual([route.status, route.reply]);
      expect(response.headers.get("cache-control"), route.name).toBe("no-store");
      expect([...response.headers.keys()].filter((key) => key.startsWith("access-control-")), route.name).toEqual([]);
    }
    for (const spy of logs) expect(spy).not.toHaveBeenCalled();
    // Each file exports only the methods that have a page: the browser reaches nothing else (D16).
    expect([collection, item, token, cancel, finish].map((module) => Object.keys(module).sort())).toEqual([["GET", "POST"], ["DELETE", "PATCH"], ["POST"], ["POST"], ["POST"]]);
  });

  // W23-R2 (AC7; D8, invariant 5) — a change from another origin goes nowhere, and each bound lies
  // above the backend's own (20 s for the list, 60 s for a change) while the other admin relays keep 10 s.
  it("W23-R2 — cross-origin changes are refused unsent; the list waits 25 s, a change 65 s, an MCP token change still 10 s", async () => {
    const refused = stubUpstream(200, "{}");
    for (const route of CHANGES) {
      const response = await route.send(request(route, { host: SAME_ORIGIN.host, origin: "https://evil.example" }));
      expect([response.status, await response.text()], route.name).toEqual([403, '{"version":1,"error":"forbidden"}']);
    }
    expect(refused).toEqual([]);

    const timeout = vi.spyOn(AbortSignal, "timeout");
    const mcp: Route = { name: "mcp token", send: mcpTokens.POST, method: "POST", url: "", body: "{}", status: 201, reply: "{}" };
    for (const [route, ms] of [[LIST, 25_000], ...CHANGES.map((change) => [change, 65_000] as const), [mcp, 10_000]] as [Route, number][]) {
      stubUpstream(route.status, route.reply);
      timeout.mockClear();
      await route.send(request(route, SAME_ORIGIN));
      expect(timeout.mock.calls, route.name).toEqual([[ms]]);
    }
  });
});
