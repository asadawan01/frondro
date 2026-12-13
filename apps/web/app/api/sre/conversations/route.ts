import { create, fromJson, type JsonValue } from "@bufbuild/protobuf";

import { ErrorCode } from "@/lib/api/types";
import {
  CreateConversationRequestSchema,
  CreateConversationResponseSchema,
  ListConversationsResponseSchema,
} from "@/gen/observability/sre/v1/investigator_pb";
import {
  callOptions,
  planTurnRefusal,
  readJsonBody,
  SRE_UNARY_TIMEOUT_MS,
  sreAgent,
  sreError,
  sreFailure,
  sreJson,
  srePrelude,
} from "@/lib/sre/agent";

/** `ListConversationsRequest.page_size` is a `uint32` (spec §6.1 row 1). */
const PAGE_SIZE = /^[0-9]{1,10}$/;
const MAX_PAGE_SIZE = 4_294_967_295;

/**
 * The SRE conversation list and create (`L2-M3-W04` §6.1 row 1). Every handler runs the prelude
 * (D11: 404 while `SRE_AGENT_ADDR` is unset, then the session through `/me`); `POST` is refused
 * cross-origin first (D12). `GET` reads the first `pageSize` and `pageToken` and ignores other keys;
 * `POST` takes an empty body (a free conversation) or a `CreateConversationRequest` in proto JSON,
 * strictly (an unknown field is a 400). The agent judges everything else (D13). On `POST` the plan check
 * runs before the agent call (`L2-M4-W17` D3, D10); `GET` is unguarded (D11).
 */
export async function GET(request: Request): Promise<Response> {
  const refused = await srePrelude(request, false);
  if (refused !== null) return refused;

  const query = new URL(request.url).searchParams;
  const rawSize = query.get("pageSize");
  let pageSize = 0;
  if (rawSize !== null) {
    if (!PAGE_SIZE.test(rawSize) || Number(rawSize) > MAX_PAGE_SIZE) return sreError(400, ErrorCode.BadRequest);
    pageSize = Number(rawSize);
  }
  const pageToken = query.get("pageToken") ?? "";

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  try {
    const listed = await agent.client.listConversations({ pageSize, pageToken }, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return sreJson(200, ListConversationsResponseSchema, listed);
  } catch (err) {
    return sreFailure(err);
  }
}

export async function POST(request: Request): Promise<Response> {
  const refused = await srePrelude(request, true);
  if (refused !== null) return refused;

  const parsed = await readJsonBody(request);
  if (parsed instanceof Response) return parsed;
  let message = create(CreateConversationRequestSchema);
  if (parsed.body !== undefined) {
    try {
      message = fromJson(CreateConversationRequestSchema, parsed.body as JsonValue);
    } catch {
      return sreError(400, ErrorCode.BadRequest);
    }
  }

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  const plan = await planTurnRefusal(request, agent);
  if (plan !== null) return plan;
  try {
    const created = await agent.client.createConversation(message, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    return sreJson(201, CreateConversationResponseSchema, created);
  } catch (err) {
    return sreFailure(err);
  }
}
