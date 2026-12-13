import { Centrifuge } from "centrifuge";

import { hostStatusFieldsOf } from "@/lib/api/hosts";
import type { DockerAction, DockerEvent, HostStatus } from "@/types/envelopes";
import { EnvelopeType } from "@/types/envelopes";

import { eventsChannel } from "./channel";
import { MAX_RECONNECT_DELAY_MS, type CentrifugeLike, type LogStreamClientOptions, type SubscriptionLike } from "./client";
import { fetchConnectionToken } from "./token";

/**
 * The fleet's events transport (`L1-M4-W01` D12): **one** Centrifuge client carrying one bare
 * `events:<hostId>` subscription per host, the set diffed by `setHosts`. Design §6.2: exactly one
 * client carries fleet status, and its only caller is the fleet status provider
 * (`src/lib/fleet/FleetProvider.tsx`). The per-host client of `MVP-M4-W11` (D-68) is gone.
 *
 * It is deliberately **not** `createLogStream`, which backfills every open from the Docker tail
 * relay; events have no backfill. The `events` namespace keeps history only for recovery and
 * grants no `history()` call to a subscriber. A publication recovered after a reconnect arrives
 * through the ordinary `publication` handler, after `subscribed`. It never calls `setToken` — the
 * SDK refreshes on 109 itself — and publishes nothing to `src/lib/connection.ts`, which is the log
 * streams' alone.
 *
 * Attribution is by subscription (D10): a publication belongs to the host whose subscription
 * delivered it, and one whose payload names another host is dropped, never re-routed.
 */

export type EventsStreamHandlers = {
  /** One narrowed `docker_event` for `hostId`, live or recovered, in arrival order. */
  onEvent(hostId: string, event: DockerEvent): void;
  /** One narrowed `host_status` for `hostId`, in arrival order. */
  onHostStatus(hostId: string, status: HostStatus): void;
  /** Every `subscribed`: the first join and each re-join after a drop (W11 D6). */
  onSubscribed(hostId: string): void;
  /** The server ended this host's subscription (`unsubscribed`, numeric code ≠ 0). */
  onEnded(hostId: string): void;
};

export type EventsStreamHandle = { setHosts(hostIds: readonly string[]): void; stop(): void };

/**
 * The seven actions the agent forwards (`envelopes.ts` `DockerAction`). The `Record` type makes the
 * list compile-time exhaustive; membership is tested with `Object.hasOwn`, never `in`, because
 * `"toString" in {}` is true (G3).
 */
const DOCKER_ACTIONS: Readonly<Record<DockerAction, true>> = {
  create: true,
  start: true,
  stop: true,
  die: true,
  destroy: true,
  restart: true,
  rename: true,
};

function defaultCreateClient(url: string, options: LogStreamClientOptions): CentrifugeLike {
  return new Centrifuge(url, options) as unknown as CentrifugeLike;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

const nonEmpty = (value: unknown): value is string => typeof value === "string" && value !== "";

const isAction = (value: unknown): value is DockerAction => typeof value === "string" && Object.hasOwn(DOCKER_ACTIONS, value);

/**
 * Narrow one publication payload to a `docker_event`, or `null`. **Total** — ignore, never throw:
 * a throw inside the handler would end the stream for good. The result is a fresh object with
 * exactly the nine keys, so nothing the wire adds reaches the store.
 */
export function asDockerEvent(data: unknown): DockerEvent | null {
  if (!isRecord(data) || data.type !== EnvelopeType.DockerEvent) {
    return null;
  }
  const { version, eventId, hostId, containerId, containerName, image, action, timestamp } = data;
  if (!nonEmpty(eventId) || !nonEmpty(hostId) || !nonEmpty(containerId)) {
    return null;
  }
  if (typeof containerName !== "string" || typeof image !== "string" || !isAction(action)) {
    return null;
  }
  if (typeof timestamp !== "string" || !Number.isFinite(Date.parse(timestamp))) {
    return null;
  }
  return {
    version: typeof version === "number" ? version : 0,
    type: EnvelopeType.DockerEvent,
    eventId,
    hostId,
    containerId,
    containerName,
    image,
    action,
    timestamp,
  };
}

/**
 * Narrow one publication payload to a `host_status`, or `null` (D14). Total, like `asDockerEvent`;
 * the six status fields go through the same `hostStatusFieldsOf` the REST list uses, so an
 * unknown status or reason degrades instead of dropping the envelope. Exactly nine keys.
 */
export function asHostStatus(data: unknown): HostStatus | null {
  if (!isRecord(data) || data.type !== EnvelopeType.HostStatus || !nonEmpty(data.hostId)) {
    return null;
  }
  return {
    version: typeof data.version === "number" ? data.version : 0,
    type: EnvelopeType.HostStatus,
    hostId: data.hostId,
    ...hostStatusFieldsOf(data),
  };
}

/** Open the stream. Nothing connects until `setHosts` names a host; the caller owns `stop()`. */
export function createEventsStream(opts: {
  url: string;
  handlers: EventsStreamHandlers;
  createClient?: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
}): EventsStreamHandle {
  const { url, handlers } = opts;
  const createClient = opts.createClient ?? defaultCreateClient;
  const entries = new Map<string, SubscriptionLike>();
  let client: CentrifugeLike | null = null;
  let stopped = false;

  function open(c: CentrifugeLike, hostId: string): void {
    // Exactly one argument: a subscription token would skip the subscribe proxy, which is what
    // authorizes `events:<hostId>` with `CanViewHost`.
    const sub = c.newSubscription(eventsChannel(hostId));
    entries.set(hostId, sub);
    // A listener of a subscription that has since been removed, or of a stopped stream, is inert.
    const current = (): boolean => !stopped && entries.get(hostId) === sub;

    sub.on("publication", (ctx: unknown) => {
      if (!current()) return;
      const data = isRecord(ctx) ? ctx.data : undefined;
      const event = asDockerEvent(data);
      if (event !== null) {
        if (event.hostId === hostId) handlers.onEvent(hostId, event);
        return;
      }
      const status = asHostStatus(data);
      if (status !== null && status.hostId === hostId) handlers.onHostStatus(hostId, status);
    });

    sub.on("subscribed", () => {
      if (current()) handlers.onSubscribed(hostId);
    });

    // Code 0 is our own `unsubscribe()`. Any other code is the server ending it for good (§7 F3,
    // F4: a removed host's `sub_refresh` is refused with 403); the SDK never retries, so the entry
    // is deregistered — the SDK sub is already unsubscribed, so this only frees the channel.
    sub.on("unsubscribed", (ctx: unknown) => {
      if (!current()) return;
      const code = isRecord(ctx) ? ctx.code : undefined;
      if (typeof code !== "number" || code === 0) return;
      entries.delete(hostId);
      c.removeSubscription(sub);
      handlers.onEnded(hostId);
    });

    // Listened to and dropped. Not optional: the SDK's emitter throws on an `error` nobody listens
    // to, before it schedules the resubscribe, so an unheard error would end the stream.
    sub.on("error", () => undefined);
    sub.subscribe();
  }

  function close(c: CentrifugeLike, hostId: string, sub: SubscriptionLike): void {
    entries.delete(hostId);
    sub.unsubscribe();
    c.removeSubscription(sub);
  }

  return {
    setHosts(hostIds: readonly string[]): void {
      if (stopped) return;
      const wanted = new Set(hostIds);
      if (client === null && wanted.size === 0) return;
      for (const [hostId, sub] of [...entries]) {
        if (!wanted.has(hostId) && client !== null) close(client, hostId, sub);
      }
      let fresh = false;
      if (client === null) {
        // Invariant 2: `getToken` is the only auth path and `maxReconnectDelay` bounds the retry.
        client = createClient(url, { getToken: fetchConnectionToken, maxReconnectDelay: MAX_RECONNECT_DELAY_MS });
        client.on("error", () => undefined);
        fresh = true;
      }
      for (const hostId of wanted) {
        if (!entries.has(hostId)) open(client, hostId);
      }
      if (fresh) client.connect();
    },

    stop(): void {
      if (stopped) return;
      stopped = true;
      if (client === null) return;
      for (const [hostId, sub] of [...entries]) close(client, hostId, sub);
      client.disconnect();
    },
  };
}
