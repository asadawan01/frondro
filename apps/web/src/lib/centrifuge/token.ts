import { UnauthorizedError } from "centrifuge";

/**
 * The browser's only route to a Centrifugo connection token (D14).
 *
 * It POSTs the **same-origin** relay `app/api/realtime/token/route.ts`, never
 * `BACKEND_ORIGIN` — invariant 2 and 🔶6. The cookie travels because of
 * `credentials: "same-origin"`; `obs_session` is `HttpOnly`, so this code never sees its value.
 *
 * `centrifuge` calls this before the **initial** connect (no `token` is supplied at
 * construction, D14), proactively while connected before the 5-minute token expires, and — because
 * `createLogStream` clears the cached token on every drop (`MVP-M4-W10` D6) — before **every
 * reconnect**, which the SDK would otherwise attempt with the cached token. One function covers
 * both of the card's bullets — "connecting with the token" and "token re-fetch".
 */

/**
 * Invariant 5: every async boundary is bounded. A compile-time constant, not an env key — no
 * operator tunes it (D15), matching `src/lib/api/backend.ts:12-18`'s value and shape because
 * it is the same relay hop. Without it a hung relay leaves `getToken` pending forever and the
 * client never leaves `connecting`, with nothing on screen to say why.
 */
export const TOKEN_FETCH_TIMEOUT_MS = 10_000;

/** The same-origin relay path. Not `BACKEND_ORIGIN` — that value never reaches the browser. */
const TOKEN_RELAY_PATH = "/api/realtime/token";

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/**
 * Fetch one connection token, or throw.
 *
 * **401 throws `UnauthorizedError`** — the SDK's documented stop signal: it settles the client
 * in `disconnected` instead of retrying a session that will keep being rejected. Every other
 * failure (5xx, a network blip, a body that is not the minter's struct, the timeout) throws a
 * plain `Error`, which the SDK retries with jittered backoff bounded by `MAX_RECONNECT_DELAY_MS`.
 * Getting that distinction backwards is either an infinite 401 loop or a dead page after one
 * transient error.
 */
export async function fetchConnectionToken(): Promise<string> {
  let response: Response;
  try {
    response = await fetch(TOKEN_RELAY_PATH, {
      method: "POST",
      credentials: "same-origin",
      cache: "no-store",
      signal: AbortSignal.timeout(TOKEN_FETCH_TIMEOUT_MS),
    });
  } catch (cause) {
    // The timeout aborts with a `DOMException`, which is **not** an `Error` in a browser or in
    // jsdom. Re-wrap it: the SDK only distinguishes `UnauthorizedError` from everything else,
    // but a caller that logs `error.message` deserves an `Error` to log.
    throw new Error(
      `realtime token relay did not answer within ${String(TOKEN_FETCH_TIMEOUT_MS)}ms or could not be reached`,
      { cause },
    );
  }

  if (response.status === 401) {
    throw new UnauthorizedError("realtime token relay returned 401; the session is not valid");
  }
  if (!response.ok) {
    throw new Error(`realtime token relay returned ${String(response.status)}`);
  }

  let body: unknown;
  try {
    body = await response.json();
  } catch (cause) {
    throw new Error("realtime token relay returned a body that is not JSON", { cause });
  }
  if (!isRecord(body) || typeof body.token !== "string" || body.token === "") {
    throw new Error("realtime token relay returned no token");
  }
  return body.token;
}
