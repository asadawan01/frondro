import { backendFetch } from "@/lib/api/backend";
import { relayMutation } from "@/lib/api/relay";

/**
 * The admin history-delete relay (`L1-M9-B28` D2, D15; 🔶22 choice 9a). `DELETE` is refused
 * cross-origin before it goes upstream (`relay.ts`); `GET` forwards no query and has no origin
 * check, as every `GET` relay (`L1-M7-W15` D11). Ids are not validated here: the backend judges
 * them (D-135). Both run under `REQUEST_TIMEOUT_MS`, above the backend's 8 s budget (invariant 5).
 * `params` is a Promise in Next.js 16.
 */
type Context = { params: Promise<{ hostId: string; containerId: string }> };

const pathOf = async (context: Context): Promise<string> => {
  const { hostId, containerId } = await context.params;
  return `/api/v1/admin/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs`;
};

export async function GET(request: Request, context: Context): Promise<Response> {
  return backendFetch(await pathOf(context), {}, request.headers.get("cookie"));
}

export async function DELETE(request: Request, context: Context): Promise<Response> {
  return relayMutation(request, await pathOf(context), "DELETE");
}
