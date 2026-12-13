import { Centrifuge } from "centrifuge";

import type { Stats } from "@/types/envelopes";
import { EnvelopeType } from "@/types/envelopes";

import { MAX_RECONNECT_DELAY_MS, type CentrifugeLike, type LogStreamClientOptions } from "./client";
import { fetchConnectionToken } from "./token";

/**
 * The browser's `stats:` subscription (`MVP-M4-W09` D2): one connection, one bare subscription,
 * and nothing else.
 *
 * It is deliberately **not** `createLogStream`. Stats are current-state samples on Core NATS
 * (invariant 6): a newer one supersedes an older one and no missed live sample is replayed (arch
 * §40 `:2551-2553`). The `stats` namespace keeps no history and offers no recovery, so this module
 * passes no subscription option and requests no history. The 5-minute window is a separate
 * one-shot REST read that the stats owner makes on open (`L1-M5-W13`, 🔶19: `lib/api/statsWindow.ts`,
 * merged by `series.ts` `mergeWindow`), just as the log path loads its tail through a relay
 * (`MVP-M5-W13`).
 *
 * Like `createLogStream`, it constructs its client only when called (from an effect) and its
 * `stop()` is the cleanup, so a prerender opens nothing and StrictMode leaves one live client.
 * It publishes nothing to `src/lib/connection.ts` and surfaces no error (D3): a stats tile that
 * cannot be fed simply stays idle or goes stale.
 */

export type StatsStreamHandlers = { onSample(sample: Stats): void };
export type StatsStreamHandle = { stop(): void };

function defaultCreateClient(url: string, options: LogStreamClientOptions): CentrifugeLike {
  return new Centrifuge(url, options) as unknown as CentrifugeLike;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

const finite = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);

/** A rate the agent could not derive arrives as `null`; a missing or malformed one is the same absence, never 0. */
const rate = (value: unknown): number | null => (finite(value) ? value : null);

/**
 * Narrow one publication payload to a `stats` envelope, or `null`. **Total** — ignore, never
 * throw (`client.ts:109-115`): a throw inside the handler would end the stream for good.
 */
export function asStats(data: unknown): Stats | null {
  if (!isRecord(data) || data.type !== EnvelopeType.Stats) {
    return null;
  }
  const { version, hostId, containerId, timestamp, memoryUsedBytes, memoryLimitBytes } = data;
  if (typeof hostId !== "string" || typeof containerId !== "string" || typeof timestamp !== "string") {
    return null;
  }
  if (!Number.isFinite(Date.parse(timestamp)) || !finite(memoryUsedBytes) || !finite(memoryLimitBytes)) {
    return null;
  }
  return {
    version: typeof version === "number" ? version : 0,
    type: EnvelopeType.Stats,
    hostId,
    containerId,
    timestamp,
    cpuPercent: rate(data.cpuPercent),
    memoryUsedBytes,
    memoryLimitBytes,
    networkRxBytesPerSecond: rate(data.networkRxBytesPerSecond),
    networkTxBytesPerSecond: rate(data.networkTxBytesPerSecond),
  };
}

/** Open the stream. The caller owns `stop()`. */
export function createStatsStream(opts: {
  url: string;
  channel: string;
  handlers: StatsStreamHandlers;
  createClient?: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
}): StatsStreamHandle {
  const { url, channel, handlers } = opts;
  const createClient = opts.createClient ?? defaultCreateClient;
  let stopped = false;

  // Invariant 2: `getToken` is the only auth path and `maxReconnectDelay` bounds the retry — the
  // same two keys as the log client, and nothing else.
  const client = createClient(url, { getToken: fetchConnectionToken, maxReconnectDelay: MAX_RECONNECT_DELAY_MS });

  // Exactly one argument: a subscription token would skip the backend's subscribe proxy, which is
  // what authorizes the channel and acquires stats demand (`client.ts:216-222`).
  const sub = client.newSubscription(channel);

  sub.on("publication", (ctx: unknown) => {
    if (stopped) {
      return;
    }
    const sample = asStats(isRecord(ctx) ? ctx.data : undefined);
    if (sample !== null) {
      handlers.onSample(sample);
    }
  });

  // Listened to and dropped (D3). Not optional: the SDK's emitter throws on an `error` nobody
  // listens to, and a subscribe error throws *before* it schedules the resubscribe — so an
  // unheard 503 would end the stats stream instead of retrying it.
  sub.on("error", () => undefined);
  client.on("error", () => undefined);

  sub.subscribe();
  client.connect();

  return {
    stop(): void {
      if (stopped) {
        return;
      }
      stopped = true;
      // Leave the channel, drop it from the registry, close the socket (`client.ts:306-311`).
      sub.unsubscribe();
      client.removeSubscription(sub);
      client.disconnect();
    },
  };
}
