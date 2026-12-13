import { ErrorCode } from "@/lib/api/types";
import { SendMessageResponseSchema } from "@/gen/observability/sre/v1/investigator_pb";
import {
  callOptions,
  planTurnRefusal,
  readJsonBody,
  SRE_SEND_TIMEOUT_MS,
  soleString,
  sreAgent,
  sreError,
  sreFailure,
  sreJson,
  srePrelude,
} from "@/lib/sre/agent";

/**
 * Send a message: start a turn (`L2-M3-W04` §6.1 row 3, D16). The prelude runs first, with the
 * cross-origin refusal (D11, D12); the body is exactly `{"text": <string>}`. The route opens
 * `SendMessage` and waits for the first streamed message or a refusal: the first message answers
 * `202 {"version":1,"event":{…TurnStarted…}}` and leaving the loop closes the call, which detaches
 * and never cancels the turn (proto :29, P02 D10). A send while a turn is open is the agent's
 * `FAILED_PRECONDITION` → 409 with its text. The browser follows the turn on `…/events`. The plan check
 * runs before the agent call (`L2-M4-W17` D3, D10).
 */
export async function POST(request: Request, context: { params: Promise<{ id: string }> }): Promise<Response> {
  const refused = await srePrelude(request, true);
  if (refused !== null) return refused;

  const parsed = await readJsonBody(request);
  if (parsed instanceof Response) return parsed;
  const text = soleString(parsed.body, "text");
  if (text === null) return sreError(400, ErrorCode.BadRequest);
  const { id } = await context.params;

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  const plan = await planTurnRefusal(request, agent);
  if (plan !== null) return plan;
  try {
    for await (const first of agent.client.sendMessage({ conversationId: id, text }, callOptions(agent.secret, SRE_SEND_TIMEOUT_MS))) {
      return sreJson(202, SendMessageResponseSchema, first);
    }
    return sreError(502, ErrorCode.BadGateway);
  } catch (err) {
    return sreFailure(err);
  }
}
