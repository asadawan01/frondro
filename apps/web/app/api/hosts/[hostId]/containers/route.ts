import { backendFetch } from "@/lib/api/backend";

/**
 * The 🔶6 container-list relay. `params` is a Promise in Next.js 16 — forgetting the `await`
 * type-checks and fails at runtime.
 *
 * The status and body pass through untouched, so the degraded `503 host_unavailable` body
 * (with its `hostId`/`hostStatus`) and the `404 host_not_found` body reach the UI intact.
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string }> },
): Promise<Response> {
  const { hostId } = await context.params;
  return backendFetch(
    `/api/v1/hosts/${encodeURIComponent(hostId)}/containers`,
    {},
    request.headers.get("cookie"),
  );
}
