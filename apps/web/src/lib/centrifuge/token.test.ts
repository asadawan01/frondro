import { UnauthorizedError } from "centrifuge";
import { afterEach, describe, expect, it, vi } from "vitest";

import { fetchConnectionToken, TOKEN_FETCH_TIMEOUT_MS } from "./token";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("fetchConnectionToken", () => {
  // T4 (AC5, AC2) — the 401-vs-everything-else split is the whole contract. UnauthorizedError
  // is the SDK's documented stop signal: a 401 settles the client in `disconnected`, while any
  // other failure is retried with bounded backoff. Getting it backwards is either an infinite
  // 401 loop or a dead page after one transient blip. The request itself must stay same-origin
  // and relative — the browser never learns BACKEND_ORIGIN (invariant 2). The timeout is driven
  // through a controller injected in place of AbortSignal.timeout (backend.test.ts:21-24), so
  // the 10 s bound is proven requested without waiting 10 s for it.
  it("T4 — returns the token, throws UnauthorizedError on 401, a plain Error otherwise, and aborts at TOKEN_FETCH_TIMEOUT_MS", async () => {
    expect(TOKEN_FETCH_TIMEOUT_MS).toBe(10_000);

    // Row 1 — 200 with the minter's body.
    const calls: [string, RequestInit][] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init: RequestInit) => {
        calls.push([url, init]);
        return new Response(
          '{"version":1,"token":"h.p.s","expiresAt":"2026-09-17T10:05:00Z"}',
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }),
    );
    expect(await fetchConnectionToken()).toBe("h.p.s");
    const [url, init] = calls[0] as [string, RequestInit];
    expect(url).toBe("/api/realtime/token");
    expect(init.method).toBe("POST");
    expect(init.credentials).toBe("same-origin");

    // Row 2 — 401 is the SDK's stop signal, not a retryable error.
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response('{"version":1,"error":"unauthenticated"}', { status: 401 })),
    );
    await expect(fetchConnectionToken()).rejects.toBeInstanceOf(UnauthorizedError);

    // Row 3 — a 500 is retryable, so it must NOT be an UnauthorizedError.
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response('{"version":1,"error":"internal"}', { status: 500 })),
    );
    const retryable = await fetchConnectionToken().catch((error: unknown) => error);
    expect(retryable).toBeInstanceOf(Error);
    expect(retryable).not.toBeInstanceOf(UnauthorizedError);

    // Row 4 — a relay that never answers is aborted at the bound, not left pending forever.
    const controller = new AbortController();
    let requested = -1;
    vi.spyOn(AbortSignal, "timeout").mockImplementation((ms: number) => {
      requested = ms;
      return controller.signal;
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(
        (_url: string, init: RequestInit) =>
          new Promise<Response>((_resolve, reject) => {
            init.signal?.addEventListener("abort", () => {
              reject(new DOMException("The operation was aborted", "TimeoutError"));
            });
          }),
      ),
    );
    const pending = fetchConnectionToken();
    controller.abort();
    await expect(pending).rejects.toBeInstanceOf(Error);
    expect(requested).toBe(TOKEN_FETCH_TIMEOUT_MS);
  });
});
