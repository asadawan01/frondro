import { afterEach, describe, expect, it, vi } from "vitest";

import { POST as token } from "./route";

const COOKIE = "obs_session=header.payload.sig";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("realtime token relay", () => {
  // T3 (AC2) — invariant 2's enforcement point. This is the only way a connection token
  // reaches the browser, so the relay must stay same-origin and transparent: the session
  // cookie goes up, the minter's closed {version, token, expiresAt} body comes back
  // byte-for-byte (a rewrite here would be a place to leak something into it), no CORS header
  // is ever set, and a 401 arrives as a 401 so the client can stop instead of retrying.
  // No network: fetch is stubbed.
  it("T3 — forwards Cookie, passes status and body through byte-for-byte, sets no CORS header", async () => {
    const rows = [
      {
        name: "ok",
        status: 200,
        body: '{"version":1,"token":"h.p.s","expiresAt":"2026-09-17T10:05:00Z"}',
      },
      { name: "unauthenticated", status: 401, body: '{"version":1,"error":"unauthenticated"}' },
      { name: "upstream failure", status: 500, body: '{"version":1,"error":"internal"}' },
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

      const response = await token(
        new Request("http://127.0.0.1:3000/api/realtime/token", {
          method: "POST",
          headers: { cookie: COOKIE },
        }),
      );

      const [url, init] = calls[0] as [string, RequestInit];
      expect(url, row.name).toBe("http://127.0.0.1:8080/api/v1/realtime/token");
      expect(init.method, row.name).toBe("POST");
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
