/**
 * The conversation event stream as Server-Sent Events (`L2-M3-W04` spec §6.4; 🔶9 choice 8a).
 * Server-only, and it logs nothing (D27).
 *
 * - `resumeSeq` turns `Last-Event-ID: n` (else `?after=n`, else nothing) into `from_seq = n + 1`
 *   (else 0), so a reconnect continues with no duplicate and no gap (D17, P02 D9).
 * - `eventStream` is pull-based: each `pull` awaits the next `Attach` message, so the route reads
 *   from the agent only as fast as the browser drains, and a slow browser overflows the agent's own
 *   bounded subscriber buffer instead of a web-side queue (invariant 5; scope :344).
 */

import { toJsonString } from "@bufbuild/protobuf";
import { type CallOptions, Code, ConnectError } from "@connectrpc/connect";

import { type AttachResponse, ConversationEventSchema } from "@/gen/observability/sre/v1/investigator_pb";

import { SSE_HEARTBEAT_MS, SSE_MAX_LIFETIME_MS, SSE_RETRY_MS, callOptions, sreFailureParts } from "./agent";

/** D17: a decimal seq with no sign and no leading zero, at most 20 digits; checked below `2^64 − 1` too. */
const SEQ = /^(0|[1-9][0-9]{0,19})$/;
const MAX_LAST_SEQ = (1n << 64n) - 1n;

/** D17: the `from_seq` for this request, or `"invalid"` (→ 400). An empty `Last-Event-ID` counts as absent. */
export function resumeSeq(request: Request): bigint | "invalid" {
  const header = request.headers.get("last-event-id");
  const raw = header !== null && header !== "" ? header : new URL(request.url).searchParams.get("after");
  if (raw === null) {
    return 0n;
  }
  if (!SEQ.test(raw)) {
    return "invalid";
  }
  const last = BigInt(raw);
  return last < MAX_LAST_SEQ ? last + 1n : "invalid";
}

/** The `Attach` call as `eventStream` needs it: the client method, or a test's generator. */
export type AttachFn = (req: { conversationId: string; fromSeq: bigint }, opts: CallOptions) => AsyncIterable<AttachResponse>;

const SSE_HEADERS = {
  "content-type": "text/event-stream; charset=utf-8",
  // Gotcha 3: one header value. `no-transform` makes Next's compression skip the stream (D14, §7 F9).
  "cache-control": "no-store, no-transform",
  "x-accel-buffering": "no",
} as const;

/**
 * The 200 `text/event-stream` response for one `Attach` from `fromSeq` (spec §6.4 step 5).
 *
 * Frames: `retry:` at once (it also makes Next flush the headers, gotcha 1); `id: <seq>` + one
 * `data:` line per event; `: keepalive` every `SSE_HEARTBEAT_MS` while the queue has room. Endings:
 * lag (`RESOURCE_EXHAUSTED`, D8), the lifetime cap (D11) or `Attach` ending OK close normally, so
 * the browser reconnects with `Last-Event-ID`; any other error sends one `event: end` frame with
 * no `id:`, then closes. A browser disconnect cancels the stream, which aborts `Attach`.
 */
export function eventStream(attach: AttachFn, conversationId: string, fromSeq: bigint, secret: string): Response {
  const encoder = new TextEncoder();
  const abort = new AbortController();
  let iterator: AsyncIterator<AttachResponse> | undefined;
  let heartbeat: ReturnType<typeof setInterval> | undefined;
  let lifetime: ReturnType<typeof setTimeout> | undefined;
  let closed = false;

  // Idempotent: a timer, an ending and a cancel can race, and only the first one acts.
  const stop = (): void => {
    closed = true;
    clearInterval(heartbeat);
    clearTimeout(lifetime);
    abort.abort();
  };
  const close = (controller: ReadableStreamDefaultController<Uint8Array>): void => {
    if (closed) return;
    stop();
    controller.close();
  };

  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(encoder.encode(`retry: ${SSE_RETRY_MS}\n\n`));
      heartbeat = setInterval(() => {
        // A full queue means the stream is not idle.
        if (!closed && (controller.desiredSize ?? 0) > 0) {
          controller.enqueue(encoder.encode(": keepalive\n\n"));
        }
      }, SSE_HEARTBEAT_MS);
      lifetime = setTimeout(() => close(controller), SSE_MAX_LIFETIME_MS);
    },
    async pull(controller) {
      // `Attach` starts on the first pull, which follows the first read at once (Next's pipe reads
      // eagerly). A call started before that could be aborted with no read pending, and connect would
      // reject its response promise with nobody awaiting it. No deadline (timeoutMs 0): it is bounded
      // by the lifetime cap and the disconnect.
      if (closed) return;
      iterator ??= attach({ conversationId, fromSeq }, { ...callOptions(secret, 0), signal: abort.signal })[Symbol.asyncIterator]();
      // Loop until one frame is enqueued: a pull that resolves with nothing queued is not called again.
      while (!closed) {
        let next: IteratorResult<AttachResponse>;
        try {
          next = await iterator.next();
        } catch (err) {
          if (closed) return; // our own abort (`Canceled`) is swallowed
          const failure = ConnectError.from(err);
          if (failure.code !== Code.ResourceExhausted) {
            controller.enqueue(encoder.encode(`event: end\ndata: ${JSON.stringify(sreFailureParts(failure).body)}\n\n`));
          }
          close(controller);
          return;
        }
        if (closed) return;
        if (next.done === true) {
          close(controller);
          return;
        }
        const event = next.value.event;
        if (event !== undefined) {
          controller.enqueue(encoder.encode(`id: ${event.seq.toString()}\ndata: ${toJsonString(ConversationEventSchema, event)}\n\n`));
          return;
        }
      }
    },
    cancel() {
      stop();
    },
  });

  return new Response(body, { status: 200, headers: SSE_HEADERS });
}
