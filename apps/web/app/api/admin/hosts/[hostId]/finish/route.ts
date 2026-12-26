import { HOST_CHANGE_TIMEOUT_MS } from "@/lib/api/backend";
import { relayMutation } from "@/lib/api/relay";

/** The rotation relay (`L2-M5-W24` §6.2): **Finish**, which revokes the host's old identity. */
type Context = { params: Promise<{ hostId: string }> };

export async function POST(request: Request, context: Context): Promise<Response> {
  const { hostId } = await context.params;
  return relayMutation(request, `/api/v1/admin/hosts/${encodeURIComponent(hostId)}/finish`, "POST", HOST_CHANGE_TIMEOUT_MS);
}
