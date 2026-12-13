import { afterEach, describe, expect, it, vi } from "vitest";

import { POST as logout } from "../logout/route";

import { POST as login } from "./route";

const UPSTREAM_SET_COOKIE = "obs_session=header.payload.sig; Path=/; Max-Age=43200; HttpOnly; SameSite=Lax";
const CLEARING_SET_COOKIE = "obs_session=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("auth relays", () => {
  // T5 (AC2) — the 🔶6 session plumbing. The login relay hands the upstream status, body and
  // Set-Cookie back untouched, so the HttpOnly/SameSite=Lax/Path=/ attributes the backend set
  // survive (api/login.go:109-114); the logout relay sends the request's Cookie up and returns
  // the clearing Set-Cookie. No network: fetch is stubbed.
  it("T5 — login returns the upstream status, body and Set-Cookie verbatim; logout forwards Cookie", async () => {
    const upstreamBody = '{"version":1,"user":{"username":"admin"},"expiresAt":"2026-09-17T22:00:00Z"}';
    const loginCalls: [string, RequestInit][] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init: RequestInit) => {
        loginCalls.push([url, init]);
        return new Response(upstreamBody, {
          status: 200,
          headers: { "content-type": "application/json", "set-cookie": UPSTREAM_SET_COOKIE },
        });
      }),
    );

    const credentials = '{"username":"admin","password":"dev-only-admin-password"}';
    const response = await login(
      new Request("http://localhost:3000/api/auth/login", { method: "POST", body: credentials }),
    );

    const [url, init] = loginCalls[0] as [string, RequestInit];
    expect(url).toBe("http://127.0.0.1:8080/api/v1/auth/login");
    expect(init.method).toBe("POST");
    expect(new Headers(init.headers).get("content-type")).toBe("application/json");
    // Not re-serialized: the backend rejects unknown fields and caps the body at 4 KiB.
    expect(init.body).toBe(credentials);

    expect(response.status).toBe(200);
    expect(await response.text()).toBe(upstreamBody);
    expect(response.headers.get("set-cookie")).toBe(UPSTREAM_SET_COOKIE);

    const logoutCalls: [string, RequestInit][] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init: RequestInit) => {
        logoutCalls.push([url, init]);
        return new Response(null, { status: 204, headers: { "set-cookie": CLEARING_SET_COOKIE } });
      }),
    );
    const cleared = await logout(
      new Request("http://localhost:3000/api/auth/logout", {
        method: "POST",
        headers: { cookie: "obs_session=header.payload.sig" },
      }),
    );
    const [, logoutInit] = logoutCalls[0] as [string, RequestInit];
    expect(new Headers(logoutInit.headers).get("cookie")).toBe("obs_session=header.payload.sig");
    expect(cleared.status).toBe(204);
    expect(cleared.headers.get("set-cookie")).toBe(CLEARING_SET_COOKIE);
  });
});
