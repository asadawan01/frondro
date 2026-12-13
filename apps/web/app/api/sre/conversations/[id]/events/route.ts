import { ErrorCode } from "@/lib/api/types";
import { callOptions, SRE_UNARY_TIMEOUT_MS, sreAgent, sreError, sreFailure, srePrelude } from "@/lib/sre/agent";
import { eventStream, resumeSeq } from "@/lib/sre/sse";
import { SreErrorCode } from "@/lib/sre/types";

/**
 * The conversation's events as Server-Sent Events (`L2-M3-W04` §6.1 row 4, §6.4; 🔶9 choice 8a).
 * The prelude checks the session once, at open (D11). `Last-Event-ID: n`, else `?after=n`, becomes
 * `from_seq = n + 1`, else 0; a malformed value is 400 (D17). One preflight `GetConversation` gives
 * an unknown id, a wrong secret or a down agent a real HTTP status, which an `EventSource` stops on,
 * and its `last_seq` gives 416 beyond `last_seq + 1`, the proto's own rule (:23). Only then does the
 * 200 stream start.
 */
export async function GET(request: Request, context: { params: Promise<{ id: string }> }): Promise<Response> {
  const refused = await srePrelude(request, false);
  if (refused !== null) return refused;

  const fromSeq = resumeSeq(request);
  if (fromSeq === "invalid") return sreError(400, ErrorCode.BadRequest);
  const { id } = await context.params;

  const agent = sreAgent();
  if (agent instanceof Response) return agent;
  let lastSeq: bigint;
  try {
    const got = await agent.client.getConversation({ conversationId: id }, callOptions(agent.secret, SRE_UNARY_TIMEOUT_MS));
    lastSeq = got.conversation?.lastSeq ?? 0n;
  } catch (err) {
    return sreFailure(err);
  }
  if (fromSeq > lastSeq + 1n) return sreError(416, SreErrorCode.OutOfRange);

  const { client, secret } = agent;
  return eventStream((req, opts) => client.attach(req, opts), id, fromSeq, secret);
}
