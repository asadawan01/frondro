import { backendFetch, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/**
 * The archived-containers relay (`L1-M9-W17` §6.2, 🔶22). `params` is a Promise in Next.js 16. It
 * forwards **no query**: the list takes none (`L1-M9-B26` D19), so an incoming one is dropped
 * (invariant 2). Bounded at `HISTORY_TIMEOUT_MS` (D2, invariant 5); every status and body passes
 * through byte-for-byte, and `no-store` is always set.
 */
export async function GET(request: Request, context: { params: Promise<{ hostId: string }> }): Promise<Response> {
  const { hostId } = await context.params;
  return backendFetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/archived-containers`, {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
