import { ErrorCode } from "@/lib/api/types";
import { ResumeTurnResponseSchema } from "@/gen/observability/sre/v1/investigator_pb";
import {
  callOptions,
  planTurnRefusal,
  readJsonBody,
  SRE_UNARY_TIMEOUT_MS,
  soleString,
  sreAgent,
  sreError,
  sreFailure,
  sreJson,
  srePrelude,
} from "@/lib/sre/agent";

/**
 * Resume a paused turn from its last checkpoint (`L2-M3-W04` §6.1 row 6, D10): the body is exactly
 * `{"turnId": <string>}`, and the resumed events arrive on the open `…/events` stream. The prelude
 * runs first, with the cross-origin refusal (D11, D12). The plan check runs before the agent call
 * (`L2-M4-W17` D3, D10).
 */
export async function POST(request: Request, context: { params: Promise<{ id: string }> }): Promise<Response> {
  const refused = await srePrelude(request, true);
  if (refused !== null) return refused;

  const parsed = await readJsonBody(request);
  if (parsed instanceof Response) return parsed;
  const turnId = soleString(parsed.body, "turnId");
  if (turnId === null) return sreError(400, ErrorCode.BadRequest);
  const { id } = await context.params;

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  const plan = await planTurnRefusal(request, agent);
  if (plan !== null) return plan;
  try {
    const resumed = await agent.client.resumeTurn({ conversationId: id, turnId }, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return sreJson(200, ResumeTurnResponseSchema, resumed);
  } catch (err) {
    return sreFailure(err);
  }
}
