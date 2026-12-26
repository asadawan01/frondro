import { HOST_CHANGE_TIMEOUT_MS } from "@/lib/api/backend";
import { relayMutation } from "@/lib/api/relay";

/** The host-token relay (`L2-M5-W23` D16): **New token**. The 201 carries the token once; nothing is logged. */
type Context = { params: Promise<{ hostId: string }> };

export async function POST(request: Request, context: Context): Promise<Response> {
  const { hostId } = await context.params;
  return relayMutation(request, `/api/v1/admin/hosts/${encodeURIComponent(hostId)}/token`, "POST", HOST_CHANGE_TIMEOUT_MS);
}
