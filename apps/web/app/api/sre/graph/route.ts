import { GetGraphResponseSchema } from "@/gen/observability/sre/v1/investigator_pb";
import { callOptions, SRE_UNARY_TIMEOUT_MS, sreAgent, sreFailure, sreJson, srePrelude } from "@/lib/sre/agent";

/**
 * The reasoning map (`L2-M3-W04` §6.1 row 7, D10; W07 renders it): `{"version":1,"graph":{…}}`.
 * Top-level, because it takes no conversation. The prelude runs first (D11).
 */
export async function GET(request: Request): Promise<Response> {
  const refused = await srePrelude(request, false);
  if (refused !== null) return refused;

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  try {
    const got = await agent.client.getGraph({}, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return sreJson(200, GetGraphResponseSchema, got);
  } catch (err) {
    return sreFailure(err);
  }
}
