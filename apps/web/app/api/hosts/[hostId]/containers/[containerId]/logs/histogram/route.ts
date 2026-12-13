import { backendFetch, forwardedQuery, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/** `L1-M9-B26` H1: the keys the histogram reads; every other key is dropped (`L1-M9-W17` D13). */
const HISTOGRAM_KEYS = ["q", "case", "stream", "level", "chain", "from", "to", "buckets"] as const;

/**
 * The history histogram relay (`L1-M9-W17` §6.2, 🔶22). Same contract as the page relay: the
 * allow-listed keys only (invariant 2), bounded at `HISTORY_TIMEOUT_MS` (D2, invariant 5), and every
 * status and body passed through with `no-store`.
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string; containerId: string }> },
): Promise<Response> {
  const { hostId, containerId } = await context.params;
  const path = `/api/v1/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs/histogram`;
  return backendFetch(`${path}${forwardedQuery(request.url, HISTOGRAM_KEYS)}`, {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
