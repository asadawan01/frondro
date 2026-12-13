import { backendFetch } from "@/lib/api/backend";

/**
 * The host-detail relay (`L1-M4-W03` D1): the Overview card's only path to `host_info`. `params`
 * is a Promise in Next.js 16 — forgetting the `await` type-checks and fails at runtime.
 *
 * Status and body pass through untouched: 200 with `{version, host: {…six status fields…,
 * docker: {…}}}`, 503 `host_unavailable` (an offline host fails fast, `L1-M2-B07`), 404
 * `host_not_found`, 401.
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string }> },
): Promise<Response> {
  const { hostId } = await context.params;
  return backendFetch(`/api/v1/hosts/${encodeURIComponent(hostId)}`, {}, request.headers.get("cookie"));
}
