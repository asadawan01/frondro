import { backendPassThrough } from "@/lib/api/backend";

/**
 * The MCP relay (`L1-M6-W14`, 🔶20 choice 4(a)), the tenth same-origin relay; still no catch-all.
 * The backend's `POST /mcp` stays on loopback, and an MCP client on the operator's PC reaches it
 * here. It is a pipe: it holds no secret, judges no credential and logs nothing (D10), so a
 * missing `Authorization` arrives missing and the backend's 401 and challenge come back. Only the
 * D3 headers go up, built fresh, so never `cookie`, `host` or `origin`. The query is dropped, the
 * body is capped at 1 MiB (D6), and the upstream status and bytes return unchanged (D1).
 */

const MAX_BODY_BYTES = 1024 * 1024;

/** D3: the card's four, plus the two go-sdk v1.8.0 requires at `Mcp-Protocol-Version` ≥ 2026-07-28. */
const FORWARDED = ["authorization", "content-type", "accept", "mcp-protocol-version", "mcp-method", "mcp-name"] as const;

export async function POST(request: Request): Promise<Response> {
  const body = await readBounded(request, MAX_BODY_BYTES);
  if (body === null) {
    return new Response(null, { status: 413, headers: { "cache-control": "no-store" } });
  }
  const headers = new Headers();
  for (const name of FORWARDED) {
    const value = request.headers.get(name);
    if (value !== null) {
      headers.set(name, value);
    }
  }
  return backendPassThrough("/mcp", { method: "POST", headers, body });
}

/** D5: exported, so `OPTIONS` is not Next's automatic 204 and every non-POST names `Allow`. */
function methodNotAllowed(): Response {
  return new Response(null, { status: 405, headers: { allow: "POST", "cache-control": "no-store" } });
}

export const GET = methodNotAllowed;
export const HEAD = methodNotAllowed;
export const PUT = methodNotAllowed;
export const PATCH = methodNotAllowed;
export const DELETE = methodNotAllowed;
export const OPTIONS = methodNotAllowed;

/**
 * The body, or `null` once it is over `limit` (D6): a declared `Content-Length` is refused
 * unread, and a stream is cancelled as soon as it passes the limit.
 */
async function readBounded(request: Request, limit: number): Promise<Uint8Array<ArrayBuffer> | null> {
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
