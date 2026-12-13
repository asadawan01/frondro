import { GetProviderStatusResponseSchema } from "@/gen/observability/sre/v1/investigator_pb";
import { callOptions, SRE_UNARY_TIMEOUT_MS, sreAgent, sreFailure, sreJson, srePrelude } from "@/lib/sre/agent";

/**
 * The model provider's state (`L2-M3-W04` §6.1 row 8, D10; W06's chip renders it):
 * `{"version":1,"status":{…}}`. Top-level, because it takes no conversation. The prelude runs
 * first (D11).
 */
export async function GET(request: Request): Promise<Response> {
  const refused = await srePrelude(request, false);
  if (refused !== null) return refused;

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  try {
    const got = await agent.client.getProviderStatus({}, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return sreJson(200, GetProviderStatusResponseSchema, got);
  } catch (err) {
    return sreFailure(err);
  }
}
