import { afterEach, describe, expect, it, vi } from "vitest";

import { backendFetch, REQUEST_TIMEOUT_MS } from "./backend";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("backendFetch", () => {
  // T7 (AC3) — invariant 5: the proxy boundary is bounded, and every way the upstream can fail
  // to answer collapses to one rendered error rather than a spinner that never resolves. The
  // abort is driven through a controller injected in place of AbortSignal.timeout, so the case
  // proves the 10 s bound is what is requested without waiting 10 s for it.
  it("T7 — bounds the call at REQUEST_TIMEOUT_MS and maps abort, connect failure and non-JSON to 502", async () => {
    expect(REQUEST_TIMEOUT_MS).toBe(10_000);

    // Row 1 — an upstream that never settles.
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
    const pending = backendFetch("/api/v1/hosts");
    controller.abort();
    const aborted = await pending;
    expect(requested).toBe(REQUEST_TIMEOUT_MS);
    expect(aborted.status).toBe(502);
    expect(await aborted.json()).toEqual({ version: 1, error: "bad_gateway" });
    vi.restoreAllMocks();

    // Row 2 — a connect/DNS rejection.
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        throw new TypeError("fetch failed");
      }),
    );
    const refused = await backendFetch("/api/v1/hosts");
    expect(refused.status).toBe(502);
    expect(await refused.json()).toEqual({ version: 1, error: "bad_gateway" });

    // Row 3 — a 200 whose body is not JSON: a 502, never a thrown parse error.
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("<html>gateway</html>", { status: 200 })),
    );
    const garbled = await backendFetch("/api/v1/hosts");
    expect(garbled.status).toBe(502);
    expect(await garbled.json()).toEqual({ version: 1, error: "bad_gateway" });
  });
});
