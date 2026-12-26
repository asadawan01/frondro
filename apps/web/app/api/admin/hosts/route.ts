import { backendFetch, HOST_CHANGE_TIMEOUT_MS, HOST_LIST_TIMEOUT_MS } from "@/lib/api/backend";
import { relayMutation } from "@/lib/api/relay";

/**
 * The admin host collection relay (`L2-M5-W23` D16, 🔶19): the list, and Add Host. The backend judges
 * the session, the admin role and the body; status and body pass through. The 201 carries a token
 * once, so nothing is logged. Both bounds lie above the backend's own (§6.2), so its message arrives.
 */
const PATH = "/api/v1/admin/hosts";

export async function GET(request: Request): Promise<Response> {
  return backendFetch(PATH, {}, request.headers.get("cookie"), HOST_LIST_TIMEOUT_MS);
}

export async function POST(request: Request): Promise<Response> {
  return relayMutation(request, PATH, "POST", HOST_CHANGE_TIMEOUT_MS);
}
