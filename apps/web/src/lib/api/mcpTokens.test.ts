import { afterEach, describe, expect, it, vi } from "vitest";

import { createMcpToken, deleteMcpToken, listMcpTokens, redateMcpToken, type McpOutcome } from "./mcpTokens";
import type { McpToken } from "./types";

const SECRET = `obs_mcp_test_${"A".repeat(30)}`;
const TOKEN: McpToken = { id: "0123456789abcdef0123456789abcdef", label: "pc", owner: "admin", createdAt: "2026-11-02T10:00:00Z", expiresAt: "2026-12-02T10:00:00Z" };
const EXPIRES = "2026-12-02T10:00:00.000Z";

const json = (status: number, body: unknown): Promise<Response> => Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }));
/** Settles only by aborting, as a real `fetch` does. */
const hang = (_url: string, init: RequestInit): Promise<Response> => new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));

function serve(reply: (url: string, init: RequestInit) => Promise<Response>): [string, RequestInit][] {
  const seen: [string, RequestInit][] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string, init: RequestInit) => {
      seen.push([url, init]);
      return reply(url, init);
    }),
  );
  return seen;
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("the MCP-token relay calls", () => {
  // W16-F1 (AC3; D22, W15 H1, invariants 2 and 5) — each action reaches its relay with the method,
  // the encoded id, same-origin, no-store and a deadline signal; POST and PATCH carry a camelCase
  // JSON body with its Content-Type (the relay never defaults one); GET and DELETE carry neither.
  it("W16-F1 — each call sends its method, encoded path, credentials, cache, signal, and a JSON body only on POST and PATCH", async () => {
    const rows: { why: string; run: () => Promise<McpOutcome<unknown>>; reply: () => Promise<Response>; url: string; method: string; body: string | undefined }[] = [
      { why: "list", run: () => listMcpTokens(), reply: () => json(200, { version: 1, mcpEnabled: true, tokens: [] }), url: "/api/admin/mcp-tokens", method: "GET", body: undefined },
      { why: "create", run: () => createMcpToken({ label: "pc", expiresAt: EXPIRES }), reply: () => json(201, { version: 1, token: TOKEN, secret: SECRET }), url: "/api/admin/mcp-tokens", method: "POST", body: `{"label":"pc","expiresAt":"${EXPIRES}"}` },
      { why: "redate", run: () => redateMcpToken("a/b", EXPIRES), reply: () => json(200, { version: 1, token: TOKEN }), url: "/api/admin/mcp-tokens/a%2Fb", method: "PATCH", body: `{"expiresAt":"${EXPIRES}"}` },
      { why: "delete", run: () => deleteMcpToken("a/b"), reply: () => Promise.resolve(new Response(null, { status: 204 })), url: "/api/admin/mcp-tokens/a%2Fb", method: "DELETE", body: undefined },
    ];
    for (const row of rows) {
      const seen = serve(row.reply);
      expect((await row.run()).ok, row.why).toBe(true);
      expect(seen, row.why).toHaveLength(1);
      const [url, init] = seen[0] as [string, RequestInit];
      expect([url, init.method, init.credentials, init.cache], row.why).toEqual([row.url, row.method, "same-origin", "no-store"]);
      expect(init.signal, `${row.why}: bounded`).toBeInstanceOf(AbortSignal);
      expect(init.body, row.why).toBe(row.body);
      expect(new Headers(init.headers).get("content-type"), row.why).toBe(row.body === undefined ? null : "application/json");
    }
  });

  // W16-F2 (AC3; D16, D22, R3) — every reply narrows to an outcome and nothing throws: a bad list
  // element is dropped, a list or a 201 that does not narrow is `bad_body`, a 204 body is never
  // read, an error body's code is kept, an empty one is `unknown`, and no reply is `unavailable`
  // or — at the deadline — `timeout`.
  it("W16-F2 — every reply becomes an outcome: narrowed, bad_body, the error code, unknown, unavailable or timeout", async () => {
    const OTHER: McpToken = { ...TOKEN, id: "fedcba9876543210fedcba9876543210", label: "laptop" };
    const rows: { why: string; run: () => Promise<McpOutcome<unknown>>; reply: (url: string, init: RequestInit) => Promise<Response>; expected: McpOutcome<unknown> }[] = [
      {
        why: "a malformed element dropped, two kept in order",
        run: () => listMcpTokens(),
        reply: () => json(200, { version: 1, mcpEnabled: false, tokens: [TOKEN, { ...TOKEN, expiresAt: "soon" }, OTHER] }),
        expected: { ok: true, value: { version: 1, mcpEnabled: false, tokens: [TOKEN, OTHER] } },
      },
      { why: "mcpEnabled not a boolean", run: () => listMcpTokens(), reply: () => json(200, { version: 1, mcpEnabled: "true", tokens: [] }), expected: { ok: false, status: 200, code: "bad_body" } },
      { why: "a 201 secret without the prefix", run: () => createMcpToken({ label: "pc", expiresAt: EXPIRES }), reply: () => json(201, { version: 1, token: TOKEN, secret: "x" }), expected: { ok: false, status: 201, code: "bad_body" } },
      { why: "a 400 code kept", run: () => redateMcpToken(TOKEN.id, EXPIRES), reply: () => json(400, { version: 1, error: "invalid_expiry" }), expected: { ok: false, status: 400, code: "invalid_expiry" } },
      { why: "the relay's empty 413", run: () => createMcpToken({ label: "pc", expiresAt: EXPIRES }), reply: () => Promise.resolve(new Response("", { status: 413 })), expected: { ok: false, status: 413, code: "unknown" } },
      { why: "no response", run: () => listMcpTokens(), reply: () => Promise.reject(new TypeError("fetch failed")), expected: { ok: false, status: 0, code: "unavailable" } },
      { why: "the deadline", run: () => deleteMcpToken(TOKEN.id, undefined, { deadlineMs: 1 }), reply: hang, expected: { ok: false, status: 0, code: "timeout" } },
    ];
    for (const row of rows) {
      serve(row.reply);
      await expect(row.run(), row.why).resolves.toEqual(row.expected);
    }

    // A 204 has no body: reading it would throw, so it is never read.
    const noContent = new Response(null, { status: 204 });
    const read = vi.spyOn(noContent, "json");
    serve(() => Promise.resolve(noContent));
    expect(await deleteMcpToken(TOKEN.id)).toEqual({ ok: true, value: null });
    expect(read).not.toHaveBeenCalled();
  });
});
