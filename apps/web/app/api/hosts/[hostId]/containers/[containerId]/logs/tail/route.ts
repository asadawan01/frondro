import { backendFetch } from "@/lib/api/backend";

/**
 * The log-tail relay (`MVP-M5-W13` §6.1). `params` is a Promise in Next.js 16.
 *
 * It forwards **`lines` and nothing else** (🔶10, `MVP-M6-W14` D2): the first incoming value,
 * re-encoded as the only query key, so a smuggled `&until=` stays inside that one value and the
 * relay is never open (invariant 2). No `lines` forwards no query, and the agent's default applies.
 * `until` and every other key are dropped (`MVP-M5-W13` D17): a supplied `until` would only shrink
 * the reply (`MVP-M5-B14` R3). The range is the backend's to check, so its 400 passes through like
 * every status: `503 busy`, the degraded `503 host_unavailable` and the 404s reach the browser
 * intact; a failure is `backendFetch`'s 502, and `no-store` is always set.
 */
export async function GET(
  request: Request,
  context: { params: Promise<{ hostId: string; containerId: string }> },
): Promise<Response> {
  const { hostId, containerId } = await context.params;
  const path = `/api/v1/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs/tail`;
  const lines = new URL(request.url).searchParams.get("lines");
  return backendFetch(
    lines === null ? path : `${path}?${new URLSearchParams({ lines }).toString()}`,
    {},
    request.headers.get("cookie"),
  );
}
