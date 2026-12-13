import { backendFetch } from "@/lib/api/backend";

/**
 * The 🔶6 login relay (D11). The request body is forwarded as received — it is never
 * re-serialized, because the backend rejects unknown fields and caps the body at 4 KiB
 * (`api/login.go:17,19-32`) — and `Content-Type: application/json` is set, without which the
 * backend answers 415.
 *
 * The upstream `Set-Cookie` comes back verbatim, so the `obs_session` cookie keeps its
 * `HttpOnly; SameSite=Lax; Path=/` attributes and stays same-origin. JS never reads it.
 */
export async function POST(request: Request): Promise<Response> {
  const body = await request.text();
  return backendFetch("/api/v1/auth/login", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body,
  });
}
