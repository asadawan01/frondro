import { GetConversationResponseSchema } from "@/gen/observability/sre/v1/investigator_pb";
import { callOptions, SRE_UNARY_TIMEOUT_MS, sreAgent, sreFailure, sreJson, srePrelude } from "@/lib/sre/agent";

/**
 * One SRE conversation: get and delete (`L2-M3-W04` §6.1 row 2). The prelude runs first (D11);
 * `DELETE` is refused cross-origin (D12) and answers 204 with no body. The id is passed verbatim:
 * the agent answers `NOT_FOUND` for an unknown id of any shape (S08 D23). `params` is a Promise in
 * Next.js 16.
 */
type Context = { params: Promise<{ id: string }> };

export async function GET(request: Request, context: Context): Promise<Response> {
  const refused = await srePrelude(request, false);
  if (refused !== null) return refused;
  const { id } = await context.params;

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  try {
    const got = await agent.client.getConversation({ conversationId: id }, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return sreJson(200, GetConversationResponseSchema, got);
  } catch (err) {
    return sreFailure(err);
  }
}

export async function DELETE(request: Request, context: Context): Promise<Response> {
  const refused = await srePrelude(request, true);
  if (refused !== null) return refused;
  const { id } = await context.params;

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  try {
    await agent.client.deleteConversation({ conversationId: id }, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return new Response(null, { status: 204, headers: { "cache-control": "no-store" } });
  } catch (err) {
    return sreFailure(err);
  }
}
