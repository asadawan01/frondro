import { backendFetch, forwardedQuery, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/**
 * `L2-M2-B05` §6.10: the keys the route reads; every other key — a raw `query=` included — is dropped
 * (`L1-M9-W17` D13). `chain` (`L2-M4-W22` D2) lets the evidence timeline read one container; the
 * backend validates it (`400 invalid_chain`).
 */
const STATS_HISTORY_KEYS = ["from", "to", "points", "chain"] as const;

/**
 * The stats-history relay (`L2-M2-W01` §6.1, 🔶8), the twentieth same-origin relay. `params` is a
 * Promise in Next.js 16. It forwards the allow-listed keys only, so the relay is never open and no
 * raw query reaches the backend (invariant 2; `L2_SCOPE.md` §3.4.9), and is bounded at
 * `HISTORY_TIMEOUT_MS`, above the backend's 25 s `historyBudget` and 30 s `WriteTimeout` (D5,
 * invariant 5). No origin check, as every `GET` relay (D6). Every status and body passes through
 * byte-for-byte — `200`, the `400 invalid_*`, `404 metrics_disabled` / `host_not_found`,
 * `503 metrics_unavailable` / `busy` — so the browser branches on the body alone; a failure is
 * `backendFetch`'s 502, and `no-store` is always set.
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string; containerId: string }> },
): Promise<Response> {
  const { hostId, containerId } = await context.params;
  const path = `/api/v1/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/stats/history`;
  return backendFetch(`${path}${forwardedQuery(request.url, STATS_HISTORY_KEYS)}`, {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
