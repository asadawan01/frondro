import { backendFetch } from "@/lib/api/backend";

/**
 * The stats-window relay (`L1-M5-W13` §6.1, 🔶19), the ninth same-origin relay. `params` is a
 * Promise in Next.js 16. It forwards **no query** (B15 D10, W13 D22): an incoming one is dropped.
 * Every status and body passes through byte-for-byte — `200`, `503 busy`, the `503 host_unavailable`
 * with its `hostStatus`, the 4xx and the `502` — so the browser tells `busy` from the rest by the
 * body alone; a failure is `backendFetch`'s 502, and `no-store` is always set (invariant 2).
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string; containerId: string }> },
): Promise<Response> {
  const { hostId, containerId } = await context.params;
  return backendFetch(
    `/api/v1/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/stats/window`,
    {},
    request.headers.get("cookie"),
  );
}
