import { HOST_CHANGE_TIMEOUT_MS } from "@/lib/api/backend";
import { relayMutation } from "@/lib/api/relay";

/** The pending-host relay (`L2-M5-W23` D16): **Cancel**, which kills the host's token with it. */
type Context = { params: Promise<{ hostId: string }> };

export async function POST(request: Request, context: Context): Promise<Response> {
  const { hostId } = await context.params;
  return relayMutation(request, `/api/v1/admin/hosts/${encodeURIComponent(hostId)}/cancel`, "POST", HOST_CHANGE_TIMEOUT_MS);
}
