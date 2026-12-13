import { backendStream, forwardedQuery } from "@/lib/api/backend";

/** `L1-M9-B26` H1: the keys the export reads; every other key is dropped (`L1-M9-W17` D13). */
const EXPORT_KEYS = ["q", "case", "stream", "level", "chain", "from", "to", "format"] as const;

/**
 * The history export relay (`L1-M9-W17` §6.2, D3, D4; 🔶22). It forwards the allow-listed keys only
 * (invariant 2) and streams the download through `backendStream`, unbuffered and bounded over the
 * whole transfer (invariant 5). A failure after the headers errors the body, so the browser sees an
 * incomplete download, never a file that looks whole.
 *
 * `HEAD` is exported as `GET`, which forwards `request.method`: Next's automatic HEAD would run this
 * handler as a GET upstream, a full export for a request that reads no body (D4).
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string; containerId: string }> },
): Promise<Response> {
  const { hostId, containerId } = await context.params;
  const path = `/api/v1/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs/export`;
  return backendStream(`${path}${forwardedQuery(request.url, EXPORT_KEYS)}`, request.method === "HEAD" ? "HEAD" : "GET", request.headers.get("cookie"));
}

export const HEAD = GET;
