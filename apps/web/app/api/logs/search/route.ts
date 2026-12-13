import { backendFetch, forwardedQuery, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/** `L1-M9-W22` §6.2: the keys the search reads; every other key is dropped (`L1-M9-W17` D13). */
const SEARCH_KEYS = ["hosts", "containers", "names", "services", "before", "limit", "q", "case", "stream", "level", "from", "to"] as const;

/**
 * The cross-container search relay (`L1-M9-W22` §6.6, 🔶22). The history relays' contract: the
 * allow-listed keys only (invariant 2), bounded at `HISTORY_TIMEOUT_MS` (invariant 5), and every
 * status and body passed through with `no-store`.
 */
export async function GET(request: Request): Promise<Response> {
  return backendFetch(`/api/v1/logs/search${forwardedQuery(request.url, SEARCH_KEYS)}`, {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
