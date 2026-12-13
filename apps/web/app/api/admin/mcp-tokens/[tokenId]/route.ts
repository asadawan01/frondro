import { relayMutation } from "@/lib/api/relay";

/**
 * The MCP-token item relay (`L1-M7-W15`, 🔶21 (1a)): `PATCH` and `DELETE`, both refused
 * cross-origin before they go upstream (`src/lib/api/relay.ts`). The id is not validated here —
 * the backend judges it (D-135). `params` is a Promise in Next.js 16: forgetting the `await`
 * type-checks and fails at runtime.
 */
type Context = { params: Promise<{ tokenId: string }> };

const pathOf = async (context: Context): Promise<string> =>
  `/api/v1/admin/mcp-tokens/${encodeURIComponent((await context.params).tokenId)}`;

export async function PATCH(request: Request, context: Context): Promise<Response> {
  return relayMutation(request, await pathOf(context), "PATCH");
}

export async function DELETE(request: Request, context: Context): Promise<Response> {
  return relayMutation(request, await pathOf(context), "DELETE");
}
