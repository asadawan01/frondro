import { Centrifuge } from "centrifuge";

import type { BackfillOutcome } from "@/lib/api/logTail";
import type { LogBatch, LogEntry, StreamStatus, StreamStatusValueType, StreamWarning } from "@/types/envelopes";
import { EnvelopeType, StreamStatusValue } from "@/types/envelopes";

import { connectionLabel, type ConnectionFacts, type ConnectionLabel } from "./state";
import { fetchConnectionToken } from "./token";

/**
 * The Centrifugo log stream: one connection, one subscription, and one bounded join with the
 * caller's backfill — the container's last N Docker lines, fetched per open (`MVP-M5-W13`).
 *
 * `MVP-M4-W03` deletes the view above this, not this module — client, token fetch and state
 * mapping are written to survive (H2).
 *
 * **Nothing here constructs a `Centrifuge` at module or render scope (D17).** A `"use client"`
 * component is still pre-rendered on the server, where `WebSocket` does not exist, and
 * `next.config.ts:7` sets `reactStrictMode: true`, so every effect double-mounts in dev.
 * `createLogStream` is called from inside a `useEffect` and its `stop()` is the cleanup;
 * without that, each view opens two sockets and renders every line twice — indistinguishable
 * from the duplicate the M2 exit gate is testing for.
 *
 * `createClient` is the seam that keeps the whole `auto` suite off the network: tests pass a
 * fake and assert the lifecycle, which `vi.mock('centrifuge')` could not do.
 */

/**
 * Invariant 5 (`MVP-M5-W13` D7). The most live entries the join may buffer while the backfill is
 * in flight — log entries in buffered batches, plus 1 per control envelope. **Overflow policy:**
 * abort the backfill, report it as failed (`"overflow"`), and flush. **Counter:**
 * `LogCounters.backfillFailed`. 10 s at 1,000 lines/s, and 20% of the 50,000 store ceiling.
 */
export const JOIN_BUFFER_MAX_ENTRIES = 10_000;

/**
 * Invariant 5. Stated explicitly rather than inherited from the SDK's identical default, so
 * the reconnect bound is visible in the file where invariant 5 is audited (D15). A compile-time
 * constant, not an env key — no operator tunes it.
 */
export const MAX_RECONNECT_DELAY_MS = 20_000;

/**
 * The structural surface `createLogStream` uses. A fake satisfies it; so does `Centrifuge`.
 * `history()` is gone: the join no longer reads Centrifugo history (`MVP-M5-W13` D10).
 */
export type SubscriptionLike = {
  on(event: string, handler: (ctx: unknown) => void): unknown;
  subscribe(): void;
  unsubscribe(): void;
};

export type CentrifugeLike = {
  on(event: string, handler: (ctx: unknown) => void): unknown;
  newSubscription(channel: string): SubscriptionLike;
  removeSubscription(sub: SubscriptionLike): void;
  connect(): void;
  disconnect(): void;
  /** Only ever called with `""`, which makes the next connect attempt call `getToken` (D6). */
  setToken(token: string): void;
};

/** The two control envelopes the backend routes onto a container's own `logs:` channel. */
export type StreamControl = StreamStatus | StreamWarning;

/**
 * The client options, spelled as a closed type so the absence of `token` is a contract and not
 * an oversight (D7, D14): `getToken` is the only auth path, and a token supplied at
 * construction would also be inlined into the server-rendered document.
 */
export type LogStreamClientOptions = {
  getToken: () => Promise<string>;
  maxReconnectDelay: number;
};

export type LogStreamHandlers = {
  /** One accepted live `log_batch`. */
  onBatch(batch: LogBatch): void;
  /**
   * One `stream_status` or `stream_warning`, from a live or recovered publication — never from a
   * backfill, where an id-less warning would be applied twice (`MVP-M4-W10` D4).
   */
  onControl(envelope: StreamControl): void;
  /** The raw SDK client state string, verbatim, for `data-state` (`MVP-M2-W02` D11). */
  onState(state: string): void;
  /** The derived label (`MVP-M4-W10` D1), called only when it changes. */
  onConnection(label: ConnectionLabel): void;
  /** Exactly once per stream, before any live item; never after `stop()` (`MVP-M5-W13` D15). */
  onBackfill(outcome: BackfillOutcome): void;
  /**
   * `wasRecovering && !recovered`: the SDK itself says continuity was lost. The client does
   * **not** fetch fresh context — scope §10 (`MVP_SCOPE.md:598`) limits reconnect recovery to
   * Centrifugo history, with no tail fallback (D7); the view turns this into the missing-lines
   * indicator (`MVP-M4-W10` D3).
   */
  onRecoveryGap(): void;
  /** Not called for a subscription error of type `"subscribe"`: `degraded` reports those (D11). */
  onError(message: string): void;
};

/** What the caller holds: the cleanup, nothing else. */
export type LogStreamHandle = { stop(): void };

function defaultCreateClient(url: string, options: LogStreamClientOptions): CentrifugeLike {
  return new Centrifuge(url, options) as unknown as CentrifugeLike;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function asLogEntry(value: unknown): LogEntry | null {
  if (!isRecord(value)) {
    return null;
  }
  const { sequence, timestamp, stream, message } = value;
  if (typeof sequence !== "number" || typeof timestamp !== "string") {
    return null;
  }
  if (typeof message !== "string" || (stream !== "stdout" && stream !== "stderr")) {
    return null;
  }
  return { sequence, timestamp, stream, message };
}

/**
 * Narrow one publication payload to a `log_batch`, or `null`.
 *
 * The narrowing must be **total**: `logs:` also carries `stream_status` and `stream_warning`
 * (narrowed by `asStreamControl`), and an unexpected or malformed payload has to be ignored,
 * never thrown — a throw inside an event handler kills the stream for every later line.
 */
export function asLogBatch(data: unknown): LogBatch | null {
  if (!isRecord(data) || data.type !== EnvelopeType.LogBatch) {
    return null;
  }
  const { version, batchId, hostId, containerId, streamGeneration, entries } = data;
  if (typeof batchId !== "string" || typeof streamGeneration !== "string") {
    return null;
  }
  if (typeof hostId !== "string" || typeof containerId !== "string" || !Array.isArray(entries)) {
    return null;
  }
  const accepted: LogEntry[] = [];
  for (const entry of entries) {
    const parsed = asLogEntry(entry);
    if (parsed !== null) {
      accepted.push(parsed);
    }
  }
  return {
    version: typeof version === "number" ? version : 0,
    type: EnvelopeType.LogBatch,
    batchId,
    hostId,
    containerId,
    streamGeneration,
    entries: accepted,
  };
}

const STREAM_STATUS_VALUES: ReadonlySet<string> = new Set(Object.values(StreamStatusValue));

function isStreamStatusValue(value: unknown): value is StreamStatusValueType {
  return typeof value === "string" && STREAM_STATUS_VALUES.has(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value !== "";
}

/**
 * Narrow one publication payload to a `stream_status` or `stream_warning`, or `null` — total,
 * like `asLogBatch`: ignore, never throw.
 *
 * The identity fields must be **non-empty**: an empty `streamGeneration` would seed the store's
 * generation with `""` and fake a restart marker on the next batch. A warning's `count` must be a
 * positive integer, because it is added to a monotone counter and spent as a skip budget.
 */
export function asStreamControl(data: unknown): StreamControl | null {
  if (!isRecord(data)) {
    return null;
  }
  const { version, type, hostId, containerId, streamGeneration } = data;
  if (!isNonEmptyString(hostId) || !isNonEmptyString(containerId) || !isNonEmptyString(streamGeneration)) {
    return null;
  }
  const v = typeof version === "number" ? version : 0;
  if (type === EnvelopeType.StreamStatus) {
    const { status } = data;
    if (!isStreamStatusValue(status)) {
      return null;
    }
    return { version: v, type: EnvelopeType.StreamStatus, hostId, containerId, streamGeneration, status };
  }
  if (type === EnvelopeType.StreamWarning) {
    const { reason, count } = data;
    if (typeof reason !== "string" || typeof count !== "number" || !Number.isInteger(count) || count <= 0) {
      return null;
    }
    return { version: v, type: EnvelopeType.StreamWarning, hostId, containerId, streamGeneration, reason, count };
  }
  return null;
}

/**
 * Open the stream. The caller owns `stop()`.
 *
 * Shape of the join (`MVP-M5-W13` §6.3): on the **first** `subscribed` the client calls the
 * caller's `backfill(signal)` exactly once — a resubscribe never repeats it. Live publications
 * that land while it is in flight are buffered in arrival order, controls included; then
 * `onBackfill(outcome)` fires, and the buffer flushes. A failed or rejected backfill is still an
 * outcome, and live output flows either way — never a stalled page. The overlap between the reply
 * and live output is **not** judged here: the store's seam does that after W04's reorder (D15),
 * because the first viewer's replay can land after the response (D1).
 *
 * The buffer is bounded by `JOIN_BUFFER_MAX_ENTRIES` (D7). `stop()` aborts the backfill's signal.
 *
 * Connection label (`MVP-M4-W10` D1): the stream tracks its client and subscription states from
 * the SDK's own events and reports `connectionLabel(facts)` through `onConnection` on change.
 * Every reconnect clears the cached token so the next attempt calls `getToken` (D6).
 */
export function createLogStream(opts: {
  url: string;
  channel: string;
  handlers: LogStreamHandlers;
  /** The caller binds the host and container; the stream only knows its channel. Must never reject, but a rejection is `"unavailable"`. */
  backfill: (signal: AbortSignal) => Promise<BackfillOutcome>;
  createClient?: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
}): LogStreamHandle {
  const { url, channel, handlers } = opts;
  const createClient = opts.createClient ?? defaultCreateClient;

  let stopped = false;
  let backfillRequested = false;
  let finished = false;
  let joining = true;
  let buffered: (LogBatch | StreamControl)[] = [];
  let bufferedEntries = 0;
  const controller = new AbortController();

  // D1: seeded as the SDK's first synchronous states (F9); nothing is reported until `started`.
  const facts: ConnectionFacts = { client: "connecting", subscription: "subscribing", hasConnectedOnce: false, hasSubscribedOnce: false, subscribeFailing: false };
  let started = false;
  let last: ConnectionLabel | null = null;

  // No `token` key at all (D7, D14), and `maxReconnectDelay` stated rather than defaulted (D15).
  const client = createClient(url, {
    getToken: fetchConnectionToken,
    maxReconnectDelay: MAX_RECONNECT_DELAY_MS,
  });

  function publish(): void {
    if (!started || stopped) {
      return;
    }
    const next = connectionLabel(facts);
    if (next === last) {
      return;
    }
    last = next;
    handlers.onConnection(next);
  }

  function deliver(item: LogBatch | StreamControl): void {
    if (stopped) {
      return;
    }
    if (item.type === EnvelopeType.LogBatch) {
      handlers.onBatch(item);
    } else {
      handlers.onControl(item);
    }
  }

  /** At most once, and never after `stop()`: the outcome, then the buffer in arrival order. */
  function finish(outcome: BackfillOutcome): void {
    if (stopped || finished) {
      return;
    }
    finished = true;
    backfillRequested = true;
    handlers.onBackfill(outcome);
    while (buffered.length > 0 && !stopped) {
      const pending = buffered;
      buffered = [];
      bufferedEntries = 0;
      for (const item of pending) {
        deliver(item);
      }
    }
    joining = false;
  }

  async function runBackfill(): Promise<void> {
    let outcome: BackfillOutcome;
    try {
      outcome = await opts.backfill(controller.signal);
    } catch {
      outcome = { ok: false, reason: "unavailable" };
    }
    finish(outcome);
  }

  client.on("state", (ctx: unknown) => {
    if (stopped) {
      return;
    }
    const next = isRecord(ctx) ? ctx.newState : undefined;
    if (typeof next !== "string") {
      return;
    }
    handlers.onState(next);
    // D6: the SDK reuses a cached token on a plain reconnect (F5). The event fires inside
    // `_disconnect`, before the next attempt is scheduled, so an empty token here makes that
    // attempt call `getToken` (F6). Never on the first connect, and only ever `""`.
    if (next === "connecting" && facts.hasConnectedOnce) {
      client.setToken("");
    }
    facts.client = next;
    if (next === "connected") {
      facts.hasConnectedOnce = true;
    } else {
      // A subscribe failure is only meaningful while the socket is up (D2, F4).
      facts.subscribeFailing = false;
    }
    publish();
  });

  client.on("error", (ctx: unknown) => {
    if (stopped) {
      return;
    }
    handlers.onError(describeError(isRecord(ctx) ? ctx.error : ctx));
  });

  // No subscription token and no subscription `getToken` (D7) — `newSubscription` is called
  // with no options at all, and that is now load-bearing: since `MVP-M3-B10` the backend's
  // subscribe proxy authorizes every subscribe on the exact channel and answers an expiring
  // subscription, and a client that arrived with a subscription token would make Centrifugo skip
  // the proxy entirely. `allow_subscribe_for_client` is gone from the `logs` namespace (B10 D3);
  // authorization is a server-side decision the browser only makes a request against.
  const sub = client.newSubscription(channel);

  sub.on("publication", (ctx: unknown) => {
    if (stopped) {
      return;
    }
    const data = isRecord(ctx) ? ctx.data : undefined;
    const item = asLogBatch(data) ?? asStreamControl(data);
    if (item === null) {
      return;
    }
    if (joining) {
      buffered.push(item);
      bufferedEntries += item.type === EnvelopeType.LogBatch ? item.entries.length : 1;
      // D7: past the bound the backfill is abandoned, reported, and the buffer flushed.
      if (bufferedEntries > JOIN_BUFFER_MAX_ENTRIES) {
        controller.abort();
        finish({ ok: false, reason: "overflow" });
      }
      return;
    }
    deliver(item);
  });

  // The listener stays registered even where nothing is forwarded: the SDK's EventEmitter throws
  // on an `error` with no listener (F8).
  sub.on("error", (ctx: unknown) => {
    if (stopped) {
      return;
    }
    // D2, D11: a failed (re)subscribe while the socket is up is `degraded`, not a notice —
    // "internal server error" tells the user nothing the label does not.
    if (isRecord(ctx) && ctx.type === "subscribe") {
      facts.subscribeFailing = true;
      publish();
      return;
    }
    handlers.onError(describeError(isRecord(ctx) ? ctx.error : ctx));
  });

  // F1: the specific events, not the `state` event that accompanies each.
  sub.on("subscribing", () => {
    if (stopped) {
      return;
    }
    facts.subscription = "subscribing";
    publish();
  });

  sub.on("unsubscribed", () => {
    if (stopped) {
      return;
    }
    facts.subscription = "unsubscribed";
    publish();
  });

  sub.on("subscribed", (ctx: unknown) => {
    if (stopped) {
      return;
    }
    facts.subscription = "subscribed";
    facts.hasSubscribedOnce = true;
    facts.subscribeFailing = false;
    publish();
    const wasRecovering = isRecord(ctx) && ctx.wasRecovering === true;
    const recovered = isRecord(ctx) && ctx.recovered === true;
    if (wasRecovering && !recovered) {
      handlers.onRecoveryGap();
    }
    if (backfillRequested) {
      return;
    }
    backfillRequested = true;
    void runBackfill();
  });

  sub.subscribe();
  client.connect();
  // The first label is `connecting` for the fake and the real SDK alike (F9).
  started = true;
  publish();

  return {
    stop(): void {
      if (stopped) {
        return;
      }
      stopped = true;
      buffered = [];
      bufferedEntries = 0;
      // An in-flight backfill is abandoned with the view; its outcome is never delivered.
      controller.abort();
      // Order matters: leave the channel, drop it from the client's registry, then close the
      // socket. Skipping `removeSubscription` makes the next mount's `newSubscription` throw
      // ("already subscribed") instead of reconnecting.
      sub.unsubscribe();
      client.removeSubscription(sub);
      client.disconnect();
    },
  };
}

function describeError(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  if (typeof error === "string") {
    return error;
  }
  if (isRecord(error) && typeof error.message === "string") {
    return error.message;
  }
  return "unknown error";
}
