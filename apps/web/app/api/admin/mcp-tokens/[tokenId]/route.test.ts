import { afterEach, describe, expect, it, vi } from "vitest";

import { DELETE, PATCH } from "./route";

type Call = [string, RequestInit];

const UPSTREAM = "http://127.0.0.1:8080/api/v1/admin/mcp-tokens";
const ID = "0123456789abcdef0123456789abcdef";
const COOKIE = "obs_session=header.payload.sig";
const BROWSER = { host: "192.0.2.10:3000", origin: "http://192.0.2.10:3000", cookie: COOKIE };
const EXTEND = '{"expiresAt":"2027-01-02T10:00:00.000Z"}';
const NOT_FOUND = '{"version":1,"error":"token_not_found"}';

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("the MCP-token item relay", () => {
  // W15-R2 (AC1, AC3; D16, B22 H1) — PATCH and DELETE reach `…/{tokenId}` with the cookie and pass the
  // answer through, including the backend's 204 with no body and no `Content-Type`; the id is one
  // encoded path segment, so `a/b` cannot reach another route.
  it("W15-R2 — PATCH 200 and 404, DELETE 204 with no body, and an encoded id, all passed through", async () => {
    const rows: { name: string; method: "PATCH" | "DELETE"; id: string; url: string; status: number; reply: string | null }[] = [
      { name: "extend", method: "PATCH", id: ID, url: `${UPSTREAM}/${ID}`, status: 200, reply: `{"version":1,"token":{"id":"${ID}","label":"laptop","owner":"root","createdAt":"2026-11-02T10:00:00.000Z","expiresAt":"2027-01-02T10:00:00.000Z"}}` },
      { name: "unknown id", method: "PATCH", id: ID, url: `${UPSTREAM}/${ID}`, status: 404, reply: NOT_FOUND },
      { name: "revoke", method: "DELETE", id: ID, url: `${UPSTREAM}/${ID}`, status: 204, reply: null },
      { name: "slash in the id", method: "DELETE", id: "a/b", url: `${UPSTREAM}/a%2Fb`, status: 404, reply: NOT_FOUND },
    ];

    for (const row of rows) {
      const calls: Call[] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string, init: RequestInit) => {
          calls.push([url, init]);
          const headers: Record<string, string> = row.reply === null ? {} : { "content-type": "application/json" };
          return new Response(row.reply, { status: row.status, headers });
        }),
      );
      const patch = row.method === "PATCH";
      const request = new Request(`http://0.0.0.0:3000/api/admin/mcp-tokens/${encodeURIComponent(row.id)}`, {
        method: row.method,
        headers: patch ? { ...BROWSER, "content-type": "application/json" } : BROWSER,
        body: patch ? EXTEND : undefined,
      });
      const handler = patch ? PATCH : DELETE;
      const response = await handler(request, { params: Promise.resolve({ tokenId: row.id }) });

      expect(calls, row.name).toHaveLength(1);
      const [url, init] = calls[0] as Call;
      expect(url, row.name).toBe(row.url);
      expect(init.method, row.name).toBe(row.method);
      const sent = new Headers(init.headers);
      expect([...sent.keys()].sort(), row.name).toEqual(patch ? ["content-type", "cookie"] : ["cookie"]);
      expect(sent.get("cookie"), row.name).toBe(COOKIE);
      if (patch) {
        expect(Array.from(init.body as Uint8Array), row.name).toEqual(Array.from(new TextEncoder().encode(EXTEND)));
      } else {
        expect(init.body, row.name).toBeUndefined();
      }

      expect(response.status, row.name).toBe(row.status);
      expect(await response.text(), row.name).toBe(row.reply ?? "");
      expect(response.headers.get("content-type"), row.name).toBe(row.reply === null ? null : "application/json");
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
      expect([...response.headers.keys()].filter((key) => key.startsWith("access-control-")), row.name).toEqual([]);
    }
  });
});
