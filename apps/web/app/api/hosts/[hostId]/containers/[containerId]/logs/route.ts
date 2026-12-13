import { backendFetch, forwardedQuery, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/** `L1-M9-B26` H1: the keys the page reads; every other key is dropped (`L1-M9-W17` D13). */
const PAGE_KEYS = ["before", "after", "around", "at", "limit", "q", "case", "stream", "level", "chain"] as const;

/**
 * The history page relay (`L1-M9-W17` §6.2, 🔶22). `params` is a Promise in Next.js 16. It forwards
 * the allow-listed keys only, so the relay is never open (invariant 2), and is bounded at
 * `HISTORY_TIMEOUT_MS`, above the backend's 25 s budget (D2, invariant 5). Every status and body
 * passes through byte-for-byte; a failure is `backendFetch`'s 502, and `no-store` is always set.
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string; containerId: string }> },
): Promise<Response> {
  const { hostId, containerId } = await context.params;
  const path = `/api/v1/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs`;
  return backendFetch(`${path}${forwardedQuery(request.url, PAGE_KEYS)}`, {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
