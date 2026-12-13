import { afterEach, describe, expect, it, vi } from "vitest";

import { ADMIN_RELAY_MAX_BODY_BYTES as MAX } from "@/lib/api/relay";

import * as item from "./[tokenId]/route";
import * as collection from "./route";

type Method = "GET" | "POST" | "PATCH" | "DELETE";
type Call = [string, RequestInit];

// `request.url` is the standalone bind address (spec §7 F5), so it never matches `Origin`; the
// relay must judge by `Host` alone, as these requests do.
const BIND = "http://0.0.0.0:3000/api/admin/mcp-tokens";
const UPSTREAM = "http://127.0.0.1:8080/api/v1/admin/mcp-tokens";
const ID = "0123456789abcdef0123456789abcdef";
const COOKIE = "obs_session=header.payload.sig";
const HOST = "192.0.2.10:3000";
const SAME_ORIGIN = { host: HOST, origin: "http://192.0.2.10:3000" };
const FORBIDDEN = '{"version":1,"error":"forbidden"}';
const TOKEN = `{"id":"${ID}","label":"laptop","owner":"root","createdAt":"2026-11-02T10:00:00.000Z","expiresAt":"2026-12-02T10:00:00.000Z"}`;
const CREATE = '{"label":"laptop","expiresAt":"2026-12-02T10:00:00.000Z"}';

/** Stub `fetch` with one fixed upstream answer and record every call. */
function stubUpstream(status: number, reply: string): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit) => {
      calls.push([url, init]);
      return new Response(reply, { status, headers: { "content-type": "application/json" } });
    }),
  );
  return calls;
}

function request(method: Method, headers: Record<string, string>, body?: BodyInit): Request {
  const url = method === "GET" || method === "POST" ? BIND : `${BIND}/${ID}`;
  return new Request(url, { method, headers, body });
}

function send(method: Method, req: Request): Promise<Response> {
  const context = { params: Promise.resolve({ tokenId: ID }) };
  switch (method) {
    case "GET":
      return collection.GET(req);
    case "POST":
      return collection.POST(req);
    case "PATCH":
      return item.PATCH(req, context);
    case "DELETE":
      return item.DELETE(req, context);
  }
}

const bytes = (body: unknown): number[] => Array.from(body as Uint8Array);
const accessControl = (response: Response): string[] => [...response.headers.keys()].filter((key) => key.startsWith("access-control-"));

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("the MCP-token collection relay", () => {
  // W15-R1 (AC1, AC3; D6, D16, invariant 2) — the session cookie reaches the admin API and the answer
  // comes back byte-for-byte with `no-store` and no CORS header. Only `cookie` and a received
  // `Content-Type` go up (never defaulted, so the backend's 415 is reachable), and the relay logs
  // nothing — the 201 carries the secret.
  it("W15-R1 — forwards the cookie and Content-Type as received, passes status and body through, logs nothing", async () => {
    const logs = (["log", "info", "warn", "error", "debug"] as const).map((method) => vi.spyOn(console, method));
    const json = { "content-type": "application/json" };
    const browser = { ...SAME_ORIGIN, cookie: COOKIE, "x-forwarded-for": "100.64.0.9" };
    const rows: { name: string; method: Method; headers: Record<string, string>; body?: string | Uint8Array<ArrayBuffer>; sent: string[]; status: number; reply: string }[] = [
      { name: "list", method: "GET", headers: { cookie: COOKIE }, sent: ["cookie"], status: 200, reply: `{"version":1,"mcpEnabled":true,"tokens":[${TOKEN}]}` },
      {
        name: "create",
        method: "POST",
        headers: { ...browser, ...json },
        body: CREATE,
        sent: ["content-type", "cookie"],
        status: 201,
        reply: `{"version":1,"token":${TOKEN},"secret":"obs_mcp_test_not_a_real_secret_000000000000"}`,
      },
      // Bytes, not a string: a string body would make `Request` add `text/plain` itself.
      { name: "no content-type", method: "POST", headers: browser, body: new TextEncoder().encode(CREATE), sent: ["cookie"], status: 415, reply: '{"version":1,"error":"unsupported_media_type"}' },
      { name: "not an admin", method: "POST", headers: { ...browser, ...json }, body: CREATE, sent: ["content-type", "cookie"], status: 403, reply: FORBIDDEN },
      { name: "no session", method: "GET", headers: { cookie: COOKIE }, sent: ["cookie"], status: 401, reply: '{"version":1,"error":"unauthenticated"}' },
    ];

    for (const row of rows) {
      const calls = stubUpstream(row.status, row.reply);
      const response = await send(row.method, request(row.method, row.headers, row.body));

      expect(calls, row.name).toHaveLength(1);
      const [url, init] = calls[0] as Call;
      expect(url, row.name).toBe(UPSTREAM);
      expect(init.method ?? "GET", row.name).toBe(row.method);
      const sent = new Headers(init.headers);
      expect([...sent.keys()].sort(), row.name).toEqual(row.sent);
      expect(sent.get("cookie"), row.name).toBe(COOKIE);
      if (row.body === undefined) {
        expect(init.body, row.name).toBeUndefined();
      } else {
        const expected = typeof row.body === "string" ? new TextEncoder().encode(row.body) : row.body;
        expect(bytes(init.body), row.name).toEqual(Array.from(expected));
      }

      expect(response.status, row.name).toBe(row.status);
      expect(await response.text(), row.name).toBe(row.reply);
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
      expect(accessControl(response), row.name).toEqual([]);
    }
    for (const spy of logs) {
      expect(spy).not.toHaveBeenCalled();
    }
  });

  // W15-O1 (AC1, AC3; D8–D10, D16) — a cross-origin mutating request is refused with the backend's
  // own 403 before anything is read or sent: a same-site port on the tailnet IP, a foreign or `null`
  // Origin, any `Sec-Fetch-Site` but `same-origin` (even beside a matching Origin), and an Origin
  // with no Host to compare it with.
  it("W15-O1 — refuses a cross-origin POST, PATCH or DELETE with the D10 403, unread and never upstream", async () => {
    const calls = stubUpstream(200, '{"version":1}');
    const refused: Record<string, string>[] = [
      { host: HOST, origin: "http://192.0.2.10:8000" },
      { host: HOST, origin: "https://evil.example" },
      { host: HOST, origin: "null" },
      { host: HOST, "sec-fetch-site": "cross-site" },
      { host: HOST, "sec-fetch-site": "same-site" },
      { host: HOST, "sec-fetch-site": "none" },
      { ...SAME_ORIGIN, "sec-fetch-site": "cross-site" },
      { origin: SAME_ORIGIN.origin },
    ];

    for (const method of ["POST", "PATCH", "DELETE"] as const) {
      for (const headers of refused) {
        const name = `${method} ${JSON.stringify(headers)}`;
        const req = request(method, { ...headers, cookie: COOKIE, "content-type": "application/json" }, method === "DELETE" ? undefined : CREATE);
        const response = await send(method, req);

        expect(response.status, name).toBe(403);
        expect(await response.text(), name).toBe(FORBIDDEN);
        expect(response.headers.get("content-type"), name).toBe("application/json");
        expect(response.headers.get("cache-control"), name).toBe("no-store");
        expect(accessControl(response), name).toEqual([]);
        expect(req.bodyUsed, name).toBe(false);
      }
    }
    expect(calls).toEqual([]);
  });

  // W15-O2 (AC3; D8, D9, D11) — the negative control for O1: what a same-origin browser, or no
  // browser at all, sends still goes upstream. `URL` normalises the host's case; a request with
  // neither header (curl) is admitted for the backend to authenticate; GET is not origin-checked.
  it("W15-O2 — admits a case-only host difference, Sec-Fetch-Site same-origin alone, no header at all, and any GET", async () => {
    const rows: { name: string; method: Method; headers: Record<string, string> }[] = [
      { name: "host case", method: "POST", headers: { host: "Web.Tailnet.Example:3000", origin: "http://web.tailnet.example:3000" } },
      { name: "same-origin alone", method: "PATCH", headers: { host: HOST, "sec-fetch-site": "same-origin" } },
      { name: "neither header", method: "DELETE", headers: {} },
      { name: "GET cross-origin", method: "GET", headers: { host: HOST, origin: "https://evil.example", "sec-fetch-site": "cross-site" } },
    ];

    for (const row of rows) {
      const calls = stubUpstream(200, '{"version":1}');
      const body = row.method === "POST" || row.method === "PATCH" ? CREATE : undefined;
      const response = await send(row.method, request(row.method, { ...row.headers, cookie: COOKIE, "content-type": "application/json" }, body));

      expect(calls, row.name).toHaveLength(1);
      expect(response.status, row.name).toBe(200);
    }
  });

  // W15-B1 (AC3; D7, invariant 5) — the inbound body is bounded at 64 KiB: a declared length over it
  // is refused unread, a stream is cut off past it, and neither goes upstream. A body at the bound
  // reaches the backend, which judges its own 4 KiB limit (D-135).
  it("W15-B1 — a body over 65,536 bytes gets an empty 413 and no upstream call; exactly 65,536 goes up", async () => {
    const calls = stubUpstream(400, '{"version":1,"error":"bad_request"}');
    const headers = { ...SAME_ORIGIN, cookie: COOKIE, "content-type": "application/json" };

    const declared = request("POST", { ...headers, "content-length": String(MAX + 1) }, CREATE);
    const streamed = new Request(`${BIND}/${ID}`, {
      method: "PATCH",
      headers,
      body: new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new Uint8Array(MAX).fill(0x61));
          controller.enqueue(new Uint8Array(1).fill(0x61));
          controller.close();
        },
      }),
      duplex: "half",
    } as RequestInit);
    for (const [method, req] of [["POST", declared], ["PATCH", streamed]] as const) {
      const response = await send(method, req);
      expect(response.status, method).toBe(413);
      expect(await response.text(), method).toBe("");
      expect(response.headers.get("cache-control"), method).toBe("no-store");
    }
    expect(declared.bodyUsed).toBe(false);
    expect(calls).toEqual([]);

    const exact = await send("POST", request("POST", headers, new Uint8Array(MAX).fill(0x61)));
    expect(calls).toHaveLength(1);
    expect((calls[0]?.[1].body as Uint8Array).byteLength).toBe(MAX);
    expect(exact.status).toBe(400);
    expect(await exact.text()).toBe('{"version":1,"error":"bad_request"}');
  });
});
