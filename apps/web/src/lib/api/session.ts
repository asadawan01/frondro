import { cookies } from "next/headers";
import { redirect } from "next/navigation";

import { backendFetch } from "./backend";

/**
 * The only carrier of the session JWT (`api/session.go:14`). It is `HttpOnly`, so JS never
 * reads its value — server code forwards it, nothing more.
 *
 * The underscore matters: `obs_session` is not a NATS subject prefix.
 */
export const SESSION_COOKIE = "obs_session";

/** `cookies()` is async in Next.js 16. Returns the request's cookies as a `Cookie` header. */
export async function sessionCookieHeader(): Promise<string | null> {
  const store = await cookies();
  const pairs = store.getAll().map((cookie) => `${cookie.name}=${cookie.value}`);
  return pairs.length === 0 ? null : pairs.join("; ");
}

/**
 * The unauthenticated redirect (D7).
 *
 * The cookie check is a **UX affordance**, not an authorization decision — the browser makes
 * none (arch §4.1 `:249-253`). The authority is the backend's own 401, which every proxied
 * call returns and which is checked here too.
 */
export async function requireSession(): Promise<string> {
  const cookie = await sessionCookieHeader();
  if (cookie === null || !cookie.includes(`${SESSION_COOKIE}=`)) {
    redirect("/login");
  }
  const response = await backendFetch("/api/v1/me", {}, cookie);
  if (response.status === 401) {
    redirect("/login");
  }
  return cookie;
}
