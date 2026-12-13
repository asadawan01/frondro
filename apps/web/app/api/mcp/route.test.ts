import { afterEach, describe, expect, it, vi } from "vitest";

import { PASS_THROUGH_TIMEOUT_MS } from "@/lib/api/backend";

import * as route from "./route";

const { POST } = route;
const URL_IN = "http://localhost:3000/api/mcp?x=1";
const UPSTREAM = "http://127.0.0.1:8080/mcp";
const BEARER = "Bearer header.payload.sig";
const COOKIE = "obs_session=header.payload.sig";
const MIB = 1024 * 1024;
const UNAUTHENTICATED = '{"version":1,"error":"unauthenticated"}';

type Call = [string, RequestInit];

/** Stub `fetch` with one fixed upstream answer and record every call. */
function stubUpstream(answer: () => Response): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit) => {
      calls.push([url, init]);
      return answer();
    }),
  );
  return calls;
}

/** Realm-agnostic byte view (spec §7 gotcha 3). */
const bytesOf = async (response: Response): Promise<number[]> => Array.from(new Uint8Array(await response.arrayBuffer()));
const accessControl = (response: Response): string[] => [...response.headers.keys()].filter((key) => key.startsWith("access-control-"));

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("MCP relay", () => {
  // W14-R1 (AC1, AC2; D3, D10, gotcha 1) — only the six allow-listed headers reach the backend, values
  // and body bytes unchanged, the query dropped; `host`, `origin` and the other mcp-* never go up, and
  // nothing is logged (§6.6: the bodies are tool arguments and results).
  it("W14-R1 — forwards exactly the D3 headers and the exact body bytes, and logs nothing", async () => {
    const logs = (["log", "info", "warn", "error", "debug"] as const).map((method) => vi.spyOn(console, method));
    const calls = stubUpstream(() => new Response('{"jsonrpc":"2.0","id":1,"result":{}}', { status: 200, headers: { "content-type": "application/json" } }));
    const forwarded: Record<string, string> = {
      accept: "application/json, text/event-stream",
      authorization: BEARER,
      "content-type": "application/json",
      "mcp-method": "tools/call",
      "mcp-name": "list_hosts",
      "mcp-protocol-version": "2026-07-28",
    };
    const body = '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_hosts","arguments":{"q":"café ✓"}}}';

    await POST(
      new Request(URL_IN, {
        method: "POST",
        headers: {
          ...forwarded,
          host: "192.0.2.10:3000",
          origin: "http://192.0.2.10:3000",
          "x-forwarded-for": "100.64.0.9",
          "mcp-session-id": "s-1",
          "last-event-id": "7",
          "mcp-param-host": "host_01",
        },
        body,
      }),
    );

    expect(calls).toHaveLength(1);
    const [url, init] = calls[0] as Call;
    expect(url).toBe(UPSTREAM);
    expect(init.method).toBe("POST");
    expect(init.redirect).toBe("manual");
    const sent = new Headers(init.headers);
    expect([...sent.keys()].sort()).toEqual(Object.keys(forwarded).sort());
    for (const [name, value] of Object.entries(forwarded)) {
      expect(sent.get(name), name).toBe(value);
    }
    expect(Array.from(init.body as Uint8Array)).toEqual(Array.from(new TextEncoder().encode(body)));
    for (const spy of logs) {
      expect(spy).not.toHaveBeenCalled();
    }
  });

  // W14-R2 (AC1, AC2; D2, D-132) — a cookie never reaches the bearer surface, so a cookie-only request
  // carries no credential at all; the backend's 401 challenge comes back, and its Set-Cookie does not.
  it("W14-R2 — never forwards cookie; the 401 challenge passes back and Set-Cookie does not", async () => {
    const rows: { name: string; headers: Record<string, string>; authorization: string | null }[] = [
      { name: "cookie and bearer", headers: { cookie: COOKIE, authorization: BEARER }, authorization: BEARER },
      { name: "cookie only", headers: { cookie: COOKIE }, authorization: null },
    ];
    for (const row of rows) {
      const calls = stubUpstream(
        () =>
          new Response(UNAUTHENTICATED, {
            status: 401,
            headers: { "content-type": "application/json", "www-authenticate": "Bearer", "set-cookie": `${COOKIE}; Path=/; HttpOnly` },
          }),
      );

      const response = await POST(new Request(URL_IN, { method: "POST", headers: row.headers, body: "{}" }));

      const sent = new Headers((calls[0] as Call)[1].headers);
      expect(sent.get("cookie"), row.name).toBeNull();
      expect(sent.get("authorization"), row.name).toBe(row.authorization);
      expect(response.status, row.name).toBe(401);
      expect(response.headers.get("set-cookie"), row.name).toBeNull();
      expect(response.headers.get("www-authenticate"), row.name).toBe("Bearer");
      expect(await response.text(), row.name).toBe(UNAUTHENTICATED);
    }
  });

  // W14-R3 (AC1, AC3; D1, D2) — every upstream answer comes back byte for byte, including the text
  // bodies `backendFetch` would turn into 502 (the disabled endpoint's 404 is the exit gate's check)
  // and bytes that are not UTF-8. The upstream's own CORS header must not leak through.
  it("W14-R3 — passes every upstream status and body through byte for byte, with only the allow-listed headers", async () => {
    const text = "text/plain; charset=utf-8";
    const enc = (s: string) => Array.from(new TextEncoder().encode(s));
    const rows = [
      { name: "200 JSON-RPC", status: 200, type: "application/json", challenge: false, bytes: enc('{"jsonrpc":"2.0","id":1,"result":{"content":[]}}') },
      { name: "202 notification", status: 202, type: null, challenge: false, bytes: [] },
      { name: "401 challenge", status: 401, type: "application/json", challenge: true, bytes: enc(UNAUTHENTICATED) },
      { name: "404 disabled", status: 404, type: text, challenge: false, bytes: enc("404 page not found\n") },
      { name: "400 accept", status: 400, type: text, challenge: false, bytes: enc("Accept must contain both 'application/json' and 'text/event-stream'\n") },
      { name: "413 too large", status: 413, type: text, challenge: false, bytes: enc("http: request body too large\n") },
      { name: "415 media type", status: 415, type: text, challenge: false, bytes: enc("Content-Type must be 'application/json'\n") },
      { name: "200 non-UTF-8", status: 200, type: "application/json", challenge: false, bytes: [0x7b, 0xff, 0xfe, 0x7d] },
    ];
    for (const row of rows) {
      stubUpstream(() => {
        const headers = new Headers({ "access-control-allow-origin": "*" });
        if (row.type !== null) headers.set("content-type", row.type);
        if (row.challenge) headers.set("www-authenticate", "Bearer");
        return new Response(row.bytes.length === 0 ? null : new Uint8Array(row.bytes), { status: row.status, headers });
      });

      const response = await POST(new Request(URL_IN, { method: "POST", body: "{}" }));

      expect(response.status, row.name).toBe(row.status);
      expect(await bytesOf(response), row.name).toEqual(row.bytes);
      expect(response.headers.get("content-type"), row.name).toBe(row.type);
      expect(response.headers.get("www-authenticate"), row.name).toBe(row.challenge ? "Bearer" : null);
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
      expect(accessControl(response), row.name).toEqual([]);
    }
  });

  // W14-R4 (AC1, AC4; D5) — every other method is an exported 405 naming `Allow`. A dropped export
  // fails its row, so Next's automatic OPTIONS 204 (spec §7 N1) cannot come back unnoticed.
  it("W14-R4 — every non-POST method is an exported 405 with allow: POST and no upstream call", async () => {
    const calls = stubUpstream(() => new Response(null, { status: 500 }));
    const handlers = route as unknown as Record<string, unknown>;
    for (const method of ["GET", "HEAD", "PUT", "PATCH", "DELETE", "OPTIONS"]) {
      const handler = handlers[method];
      expect(typeof handler, `${method} is exported`).toBe("function");
      const response = await (handler as (request: Request) => Response | Promise<Response>)(new Request(URL_IN, { method }));
      expect(response.status, method).toBe(405);
      expect(response.headers.get("allow"), method).toBe("POST");
      expect(response.headers.get("cache-control"), method).toBe("no-store");
      expect(await response.text(), method).toBe("");
    }
    expect(calls).toHaveLength(0);
  });

  // W14-R5 (AC2; D6, invariant 5) — the relay's 1 MiB bound: a declared length over it is refused
  // unread, an endless stream is cancelled once past it, and exactly 1 MiB still goes up whole.
  it("W14-R5 — refuses a body over 1 MiB, declared or streamed, and forwards exactly 1 MiB", async () => {
    const declared = new Request(URL_IN, { method: "POST", headers: { "content-length": String(2 * MIB) }, body: "tiny" });
    let cancelled = false;
    const endless = new ReadableStream<Uint8Array>({
      pull: (controller) => controller.enqueue(new Uint8Array(768 * 1024)),
      cancel: () => {
        cancelled = true;
      },
    });
    const streamed = new Request(URL_IN, { method: "POST", body: endless, duplex: "half" } as RequestInit);

    for (const [name, request] of [["declared", declared], ["streamed", streamed]] as const) {
      const calls = stubUpstream(() => new Response(null, { status: 500 }));
      const response = await POST(request);
      expect(response.status, name).toBe(413);
      expect(await response.text(), name).toBe("");
      expect(response.headers.get("cache-control"), name).toBe("no-store");
      expect(calls, name).toHaveLength(0);
    }
    expect(declared.bodyUsed, "a declared oversize is never read").toBe(false);
    expect(cancelled, "the streamed reader is cancelled").toBe(true);

    const calls = stubUpstream(() => new Response(null, { status: 202 }));
    const exact = await POST(new Request(URL_IN, { method: "POST", headers: { "content-length": String(MIB) }, body: new Uint8Array(MIB).fill(0x61) }));
    expect(exact.status).toBe(202);
    expect(calls).toHaveLength(1);
    const sent = (calls[0] as Call)[1].body as Uint8Array;
    expect(sent.byteLength).toBe(MIB);
    expect(sent.every((byte) => byte === 0x61)).toBe(true);
  });

  // W14-R6 (AC3; D4, invariant 5) — a connect failure or the timeout answers the existing 502, and the
  // timeout is the pass-through budget, above the backend's 30 s WriteTimeout — never the 10 s one.
  it("W14-R6 — a connect failure or timeout is 502 bad_gateway, bounded by PASS_THROUGH_TIMEOUT_MS", async () => {
    expect(PASS_THROUGH_TIMEOUT_MS).toBeGreaterThan(30_000);
    const timeout = vi.spyOn(AbortSignal, "timeout");
    const rows = [
      { name: "connect failure", error: new TypeError("fetch failed") },
      { name: "timeout", error: new DOMException("The operation timed out.", "TimeoutError") },
    ];
    for (const row of rows) {
      vi.stubGlobal(
        "fetch",
        vi.fn(async () => {
          throw row.error;
        }),
      );
      const response = await POST(new Request(URL_IN, { method: "POST", body: "{}" }));
      expect(response.status, row.name).toBe(502);
      expect(await response.text(), row.name).toBe('{"version":1,"error":"bad_gateway"}');
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
    }
    expect(timeout).toHaveBeenCalledWith(PASS_THROUGH_TIMEOUT_MS);
  });
});
