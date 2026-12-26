import { HOST_CHANGE_TIMEOUT_MS } from "@/lib/api/backend";
import { relayMutation } from "@/lib/api/relay";

/**
 * The admin host relay (`L2-M5-W23` D16): **Edit**. The id is encoded and never judged here. Only
 * `PATCH` is exported: a method without a page has no relay. `params` is a Promise in Next.js 16.
 */
type Context = { params: Promise<{ hostId: string }> };

export async function PATCH(request: Request, context: Context): Promise<Response> {
  const { hostId } = await context.params;
  return relayMutation(request, `/api/v1/admin/hosts/${encodeURIComponent(hostId)}`, "PATCH", HOST_CHANGE_TIMEOUT_MS);
}
