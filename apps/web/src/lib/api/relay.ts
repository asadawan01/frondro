/**
 * The admin relays' shared guard and pipe (`L1-M7-W15`, 🔶21 (1a)): `app/api/admin/mcp-tokens`
 * and `…/[tokenId]`, the history delete, and the five relays of `app/api/admin/hosts` that take a
 * change (`L2-M5-W23`, `L2-M5-W24`). Server-only: it imports `backend.ts`, so a Client Component never imports it.
 *
 * A relay is a pipe, never a second judge (D-135): the backend checks the session, the admin role,
 * the media type and its own 4 KiB body limit, and every one of those answers passes through. The
 * relay adds exactly two refusals of its own, both before anything goes upstream — a cross-origin
 * `POST`, `PATCH` or `DELETE` (D8–D10) and a body over `ADMIN_RELAY_MAX_BODY_BYTES` (D7). It logs
 * nothing: the 201 carries the token `secret` (design §6.6), and `Origin` is attacker-controlled.
 */

import { backendFetch, REQUEST_TIMEOUT_MS } from "./backend";
import { ErrorCode, RESPONSE_VERSION } from "./types";

/** D7: invariant 5's bound on the inbound body, 16× the backend's own 4 KiB, which stays the judge. */
export const ADMIN_RELAY_MAX_BODY_BYTES = 65_536;

/** D10: the backend's own 403 shape and code (`api/errors.go:22`), with no `access-control-*`. */
function forbidden(): Response {
  return new Response(JSON.stringify({ version: RESPONSE_VERSION, error: ErrorCode.Forbidden }), {
    status: 403,
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

/** D7: the same empty 413 as the MCP relay. */
function tooLarge(): Response {
  return new Response(null, { status: 413, headers: { "cache-control": "no-store" } });
}

/**
 * D9: `Origin` against `Host` only. `request.url` is the bind address in standalone (§7 F5) and
 * `X-Forwarded-Host` is set by nothing in L1 (R3). A missing `Host` or a parse failure — `null`
 * among them — is a mismatch; `URL` normalises case and default ports.
 */
function originMatchesHost(origin: string, host: string | null): boolean {
  if (host === null || host === "") {
    return false;
  }
  try {
    const parsed = new URL(origin);
    return parsed.host === new URL(`${parsed.protocol}//${host}`).host;
  } catch {
    return false;
  }
}

/**
 * D8: the D10 403 when any header present says cross-origin, else `null`. `Sec-Fetch-Site` must be
 * exactly `same-origin` (same-site is cross-origin, §7 F3), and `Origin` must match `Host`. With
 * neither header the request is admitted: a browser always sends `Origin` on these methods (§7 F2),
 * and `Sec-Fetch-*` is absent over plain-HTTP tailnet IPs (§7 F1). Pure: it reads no body.
 */
export function crossOriginRefusal(request: Request): Response | null {
  const site = request.headers.get("sec-fetch-site");
  if (site !== null && site !== "same-origin") {
    return forbidden();
  }
  const origin = request.headers.get("origin");
  if (origin !== null && !originMatchesHost(origin, request.headers.get("host"))) {
    return forbidden();
  }
  return null;
}

/**
 * D7: the body, or `null` once it is over `limit` — a declared `Content-Length` is refused unread,
 * and a stream is cancelled as soon as it passes the limit. The algorithm of `mcp/route.ts:48-80`,
 * which `L1-M7-B23` keeps unchanged (R2).
 */
export async function readBounded(request: Request, limit: number): Promise<Uint8Array<ArrayBuffer> | null> {
  const declared = request.headers.get("content-length");
  if (declared !== null && Number(declared) > limit) {
    return null;
  }
  if (request.body === null) {
    return new Uint8Array(0);
  }

  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }
    total += value.byteLength;
    if (total > limit) {
      await reader.cancel();
      return null;
    }
    chunks.push(value);
  }

  const body = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

/**
 * One mutating admin call (D16): origin check → body bound → upstream. The upstream request is
 * built fresh — the cookie (through `backendFetch`) and, for `POST` and `PATCH`, `Content-Type`
 * exactly as received, never defaulted (D6), so the backend's 415 stays reachable. The body goes
 * up as bytes, which `fetch` labels with no type of its own. `DELETE` sends no body. `timeoutMs`
 * bounds the upstream call; the host relays pass a longer one (`L2-M5-W23` D8).
 */
export async function relayMutation(request: Request, path: string, method: "POST" | "PATCH" | "DELETE", timeoutMs: number = REQUEST_TIMEOUT_MS): Promise<Response> {
  const refusal = crossOriginRefusal(request);
  if (refusal !== null) {
    return refusal;
  }
  const cookie = request.headers.get("cookie");
  if (method === "DELETE") {
    return backendFetch(path, { method }, cookie, timeoutMs);
  }

  const body = await readBounded(request, ADMIN_RELAY_MAX_BODY_BYTES);
  if (body === null) {
    return tooLarge();
  }
  const headers = new Headers();
  const contentType = request.headers.get("content-type");
  if (contentType !== null) {
    headers.set("content-type", contentType);
  }
  return backendFetch(path, { method, headers, body }, cookie, timeoutMs);
}
