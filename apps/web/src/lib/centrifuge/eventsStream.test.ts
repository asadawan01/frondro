import { afterEach, describe, expect, it, vi } from "vitest";

import { connection } from "@/lib/connection";
import { hostStatusData } from "@/lib/fleet/fixtures";
import type { DockerAction, DockerEvent, HostStatus } from "@/types/envelopes";

import { eventsChannel } from "./channel";
import { MAX_RECONNECT_DELAY_MS } from "./client";
import { fakeClientFactory, only } from "./fake";
import { asDockerEvent, asHostStatus, createEventsStream, type EventsStreamHandlers } from "./eventsStream";
import { fetchConnectionToken } from "./token";

const HOST = "host_01";
const URL = "ws://127.0.0.1:8000/connection/websocket";

/** The nine keys `envelope.go:124-134` marshals, as the backend sends them. */
const VALID: DockerEvent = {
  version: 1,
  type: "docker_event",
  eventId: "evt-1",
  hostId: HOST,
  containerId: "a".repeat(64),
  containerName: "web",
  image: "nginx:1.27",
  action: "stop",
  timestamp: "2026-09-24T10:00:00.5Z",
};

const without = (key: keyof DockerEvent): Record<string, unknown> => Object.fromEntries(Object.entries(VALID).filter(([k]) => k !== key));

afterEach(() => {
  vi.restoreAllMocks();
  connection.reset();
});

describe("asDockerEvent", () => {
  // W11-E1 (AC2) — the narrowing is total and yields exactly the nine frozen keys: an extra wire
  // key never reaches the store, and an action outside the seven (including an inherited
  // `toString`, G3) is dropped rather than half-applied.
  it("W11-E1 — accepts the nine-key envelope and the seven actions, rejects everything else without throwing", () => {
    expect(asDockerEvent({ ...VALID, exitCode: 137, extra: "x" })).toEqual(VALID);
    expect(asDockerEvent(without("version"))?.version, "a missing version reads 0").toBe(0);
    expect(asDockerEvent({ ...VALID, containerName: "", image: "" }), "empty name and image are allowed").not.toBeNull();
    for (const action of ["create", "start", "stop", "die", "destroy", "restart", "rename"] satisfies DockerAction[]) {
      expect(asDockerEvent({ ...VALID, action })?.action, action).toBe(action);
    }

    const rejected: [string, unknown][] = [
      ...["pause", "unpause", "kill", "toString"].map((action): [string, unknown] => [`action ${action}`, { ...VALID, action }]),
      ["an empty eventId", { ...VALID, eventId: "" }],
      ["no eventId", without("eventId")],
      ["an empty hostId", { ...VALID, hostId: "" }],
      ["an empty containerId", { ...VALID, containerId: "" }],
      ["a non-string containerName", { ...VALID, containerName: 7 }],
      ["an unparseable timestamp", { ...VALID, timestamp: "nope" }],
      ["a log batch", { ...VALID, type: "log_batch" }],
      ["null", null],
      ["a number", 42],
      ["an empty object", {}],
    ];
    for (const [why, payload] of rejected) {
      expect(() => asDockerEvent(payload), why).not.toThrow();
      expect(asDockerEvent(payload), why).toBeNull();
    }
  });
});

describe("asHostStatus", () => {
  // W01-N2 (AC3) — D14 on the envelope: total, a fresh nine-key object, and the six fields go
  // through the REST list's own `hostStatusFieldsOf` (one row per shared rule), so a newer
  // backend's unknown status or reason degrades instead of freezing the host's status.
  it("W01-N2 — narrows host_status totally to nine keys, sharing the REST field rules", () => {
    const valid = hostStatusData(HOST, "degraded", ["heartbeat_late", "clock_skew"]);
    const narrowed = asHostStatus({ ...valid, extra: "x" });
    expect(narrowed).toEqual(valid);
    expect(narrowed).not.toBe(valid);
    expect(Object.keys(narrowed ?? {}).sort()).toEqual(Object.keys(valid).sort());
    expect(asHostStatus({ ...valid, version: "1" })?.version, "a non-number version reads 0").toBe(0);

    const shared: [string, Record<string, unknown>, Partial<HostStatus>][] = [
      ["an out-of-domain status", { status: "melting" }, { status: "unknown", reasons: [] }],
      ["an unknown reason, order kept", { reasons: ["clock_skew", "gremlins", "heartbeat_late"] }, { reasons: ["clock_skew", "heartbeat_late"] }],
      ["a wrongly typed record field", { agentId: 7, lastSeenAt: null }, { agentId: null, lastSeenAt: null }],
      ["a non-finite clock offset", { clockOffsetMs: Number.NaN }, { clockOffsetMs: null }],
    ];
    for (const [why, patch, expected] of shared) {
      expect(asHostStatus({ ...valid, ...patch }), why).toEqual({ ...valid, ...expected });
    }

    for (const [why, payload] of [
      ["the wrong type", { ...valid, type: "docker_event" }],
      ["an empty hostId", { ...valid, hostId: "" }],
      ["null", null],
      ["a string", "x"],
    ] as [string, unknown][]) {
      expect(() => asHostStatus(payload), why).not.toThrow();
      expect(asHostStatus(payload), why).toBeNull();
    }
  });
});

describe("createEventsStream", () => {
  const handlers = () => ({
    onEvent: vi.fn<EventsStreamHandlers["onEvent"]>(),
    onHostStatus: vi.fn<EventsStreamHandlers["onHostStatus"]>(),
    onSubscribed: vi.fn<EventsStreamHandlers["onSubscribed"]>(),
    onEnded: vi.fn<EventsStreamHandlers["onEnded"]>(),
  });

  // W01-E2 (AC2) — supersedes W11-E2. Invariants 2 and 4 at the one place they can be broken: one
  // client for N hosts carrying only the token callback and the reconnect bound, one bare
  // subscription per host on the built channel (a token would bypass `CanViewHost`), no history or
  // token reset, nothing written to the log streams' connection store; the set diffs without ever
  // hitting the SDK's duplicate-channel throw (D15), and the stop is ordered and idempotent.
  it("W01-E2 — one client and one bare events:<hostId> subscription per host; setHosts diffs; an ordered idempotent stop", () => {
    const factory = fakeClientFactory();
    const h = handlers();
    const stream = createEventsStream({ url: URL, handlers: h, createClient: factory.createClient });
    stream.setHosts([]);
    expect(factory.clients, "an empty fleet opens no client").toEqual([]);

    const ids = Array.from({ length: 20 }, (_, i) => `host_${String(i + 1).padStart(2, "0")}`);
    stream.setHosts(ids);
    const client = only(factory.clients);
    expect(client.url).toBe(URL);
    expect(Object.keys(client.options).sort()).toEqual(["getToken", "maxReconnectDelay"]);
    expect(client.options.getToken).toBe(fetchConnectionToken);
    expect(client.options.maxReconnectDelay).toBe(MAX_RECONNECT_DELAY_MS);
    expect(client.subscriptions.map((s) => s.channel)).toEqual(ids.map(eventsChannel));
    expect(client.subscriptionOptions, "newSubscription gets the channel and nothing else").toEqual(ids.map(() => []));
    expect(client.trace).toEqual([...ids.map(() => "subscribe"), "connect"]);

    expect(() => {
      stream.setHosts(ids);
      stream.setHosts([...ids, ids[0] as string, ids[1] as string]);
    }, "repeats and duplicates never reach the SDK's duplicate throw").not.toThrow();
    expect(client.subscriptions).toHaveLength(20);

    const removed = client.subOn(eventsChannel("host_05"));
    stream.setHosts(ids.filter((id) => id !== "host_05"));
    expect(client.trace.slice(-2)).toEqual(["unsubscribe", "removeSubscription"]);
    expect(removed.unsubscribeCalls).toBe(1);
    expect(client.subscriptions.filter((s) => s.unsubscribeCalls > 0), "only that host's subscription").toEqual([removed]);
    stream.setHosts(ids);
    expect(client.subOn(eventsChannel("host_05")), "re-adding creates a fresh subscription").not.toBe(removed);
    expect(factory.clients).toHaveLength(1);
    expect(client.connectCalls).toBe(1);

    const before = client.trace.length;
    stream.stop();
    stream.stop();
    expect(client.trace.slice(before)).toEqual([...ids.flatMap(() => ["unsubscribe", "removeSubscription"]), "disconnect"]);
    client.subOn(eventsChannel("host_01")).emit("publication", { data: VALID });
    client.subOn(eventsChannel("host_01")).emit("subscribed", {});
    stream.setHosts(["host_99"]);
    expect(client.subscriptions, "setHosts after stop is a no-op").toHaveLength(21);
    for (const fn of Object.values(h)) expect(fn, "nothing reaches the handlers after stop").not.toHaveBeenCalled();
    expect(client.subscriptions.flatMap((s) => s.historyRequests), "the events namespace grants no history()").toEqual([]);
    expect(client.tokenResets).toEqual([]);
    expect(connection.get(), "the events client publishes nothing to the log streams' store").toBe("idle");
  });

  // W01-E3 (AC3, AC7) — attribution is by subscription (D10, invariant 8's browser analogue): a
  // payload naming another host is dropped, never re-routed. Every join is reported; a
  // server-ended subscription (403 from the refresh proxy, §7 F4) is reported once and
  // deregistered, while our own unsubscribe (code 0) reports nothing; unheard errors cannot throw.
  it("W01-E3 — routes by the delivering subscription; reports joins and server ends; errors never throw", () => {
    const factory = fakeClientFactory();
    const h = handlers();
    const stream = createEventsStream({ url: URL, handlers: h, createClient: factory.createClient });
    stream.setHosts(["h1", "h2"]);
    const client = only(factory.clients);
    const h1 = client.subOn(eventsChannel("h1"));

    const event = { ...VALID, hostId: "h1" };
    const status = hostStatusData("h1", "offline");
    h1.emit("publication", { data: event });
    h1.emit("publication", { data: status });
    h1.emit("publication", { data: { ...event, hostId: "h2", eventId: "evt-2" } });
    h1.emit("publication", { data: hostStatusData("h2", "online") });
    h1.emit("publication", { data: { ...event, type: "stats" } });
    h1.emit("publication", {});
    expect(h.onEvent.mock.calls).toEqual([["h1", event]]);
    expect(h.onHostStatus.mock.calls).toEqual([["h1", status]]);

    h1.emit("subscribed", { wasRecovering: false });
    h1.emit("subscribed", { wasRecovering: true, recovered: true });
    client.subOn(eventsChannel("h2")).emit("subscribed", {});
    expect(h.onSubscribed.mock.calls).toEqual([["h1"], ["h1"], ["h2"]]);

    h1.emit("unsubscribed", { code: 0, reason: "unsubscribe called" });
    expect(h.onEnded).not.toHaveBeenCalled();
    h1.emit("unsubscribed", { code: 403, reason: "permission denied" });
    h1.emit("unsubscribed", { code: 403, reason: "permission denied" });
    expect(h.onEnded.mock.calls).toEqual([["h1"]]);
    expect(client.trace.at(-1), "deregistered on the client").toBe("removeSubscription");
    h1.emit("publication", { data: event });
    expect(h.onEvent, "an ended subscription is inert").toHaveBeenCalledTimes(1);
    stream.setHosts(["h1", "h2"]);
    expect(client.subOn(eventsChannel("h1")), "a later setHosts creates it afresh").not.toBe(h1);

    expect(() => {
      client.subOn(eventsChannel("h2")).emit("error", { type: "subscribe", error: { code: 100, message: "internal server error", temporary: true } });
      client.emit("error", { type: "transport", error: { code: 2, message: "transport closed" } });
    }).not.toThrow();
  });
});
