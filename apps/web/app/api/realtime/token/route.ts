import { backendFetch } from "@/lib/api/backend";

/**
 * The 🔶6 Centrifugo connection-token relay (D13) — the sixth explicit handler; there is still
 * no catch-all.
 *
 * This is invariant 2's enforcement point for the browser's first non-relay connection. The
 * browser never calls `BACKEND_ORIGIN`: it POSTs here same-origin, its `obs_session` cookie
 * goes up verbatim, and `backendFetch` returns the upstream status and body byte-for-byte with
 * `Cache-Control: no-store` and no `Access-Control-Allow-*` header (D5, D11).
 *
 * The body is the minter's closed struct `{version, token, expiresAt}`
 * (`api/realtime.go:18-22`); nothing is added to it here. The token carries claims exactly
 * `{sub, iat, exp}` — no NATS URL, no API key, no channel authority
 * (`realtime/minter.go:41-48`), so what reaches the browser is an identity assertion, never a
 * grant. A request without the session cookie gets the upstream's 401, unchanged.
 */
export async function POST(request: Request): Promise<Response> {
  return backendFetch("/api/v1/realtime/token", { method: "POST" }, request.headers.get("cookie"));
}
