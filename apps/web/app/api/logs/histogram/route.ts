import { backendFetch, forwardedQuery, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/** `L1-M9-W22` §6.2: the keys the search's histogram reads; every other key is dropped (`L1-M9-W17` D13). */
const SEARCH_HISTOGRAM_KEYS = ["hosts", "containers", "names", "services", "q", "case", "stream", "level", "from", "to", "buckets"] as const;

/**
 * The cross-container histogram relay (`L1-M9-W22` §6.6, 🔶22). Same contract as the search relay:
 * the allow-listed keys only (invariant 2), bounded at `HISTORY_TIMEOUT_MS` (invariant 5), and every
 * status and body passed through with `no-store`.
 */
export async function GET(request: Request): Promise<Response> {
  return backendFetch(`/api/v1/logs/histogram${forwardedQuery(request.url, SEARCH_HISTOGRAM_KEYS)}`, {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
