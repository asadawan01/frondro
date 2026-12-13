import { backendFetch } from "@/lib/api/backend";
import { relayMutation } from "@/lib/api/relay";

/**
 * The MCP-token collection relay (`L1-M7-W15`, 🔶21 (1a)), one of the browser relays. The
 * backend judges the session and the admin role; status and body pass through. `GET` is not
 * origin-checked (D11); `POST` is refused cross-origin and over 64 KiB before it goes upstream
 * (`src/lib/api/relay.ts`). Only these two methods are exported: Next answers the rest (D12).
 */
const PATH = "/api/v1/admin/mcp-tokens";

export async function GET(request: Request): Promise<Response> {
  return backendFetch(PATH, {}, request.headers.get("cookie"));
}

export async function POST(request: Request): Promise<Response> {
  return relayMutation(request, PATH, "POST");
}
