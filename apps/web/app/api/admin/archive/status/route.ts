import { backendFetch, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/**
 * The admin archive status relay (`L1-M9-W21` D12, D23; 🔶22 choice 3a). It forwards **no query**
 * (invariant 2) and has no origin check, as every `GET` relay (`L1-M7-W15` D11). Bounded at
 * `HISTORY_TIMEOUT_MS`, above the backend's 25 s budget (invariant 5); the backend judges the
 * session and the admin role, and every status and body passes through with `no-store`.
 */
export async function GET(request: Request): Promise<Response> {
  return backendFetch("/api/v1/admin/archive/status", {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
