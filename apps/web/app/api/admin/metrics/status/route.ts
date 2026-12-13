import { backendFetch, HISTORY_TIMEOUT_MS } from "@/lib/api/backend";

/**
 * The admin metrics status relay (`L2-M2-W03` D1, D16; 🔶8 choice 9a). It forwards **no query**
 * (invariant 2) and has no origin check, as every `GET` relay (`L1-M7-W15` D11). Bounded at
 * `HISTORY_TIMEOUT_MS`, above the backend's 25 s budget (`metricsstatus.go:179`; invariant 5); the
 * backend judges the session and the admin role, and every status and body passes through.
 */
export async function GET(request: Request): Promise<Response> {
  return backendFetch("/api/v1/admin/metrics/status", {}, request.headers.get("cookie"), HISTORY_TIMEOUT_MS);
}
