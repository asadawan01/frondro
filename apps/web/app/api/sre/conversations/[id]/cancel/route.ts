import { ErrorCode } from "@/lib/api/types";
import { CancelTurnResponseSchema } from "@/gen/observability/sre/v1/investigator_pb";
import {
  callOptions,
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
 * Cancel a running or paused turn (`L2-M3-W04` §6.1 row 5, D10): the body is exactly
 * `{"turnId": <string>}`. The prelude runs first, with the cross-origin refusal (D11, D12); a
 * finished turn is the agent's `FAILED_PRECONDITION` → 409.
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
  try {
    const cancelled = await agent.client.cancelTurn({ conversationId: id, turnId }, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return sreJson(200, CancelTurnResponseSchema, cancelled);
  } catch (err) {
    return sreFailure(err);
  }
}
