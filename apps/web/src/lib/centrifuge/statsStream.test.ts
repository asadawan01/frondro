import { afterEach, describe, expect, it, vi } from "vitest";

import type { Stats } from "@/types/envelopes";

import { statsChannel } from "./channel";
import { MAX_RECONNECT_DELAY_MS } from "./client";
import { FakeCentrifuge, FakeSubscription, fakeClientFactory, only } from "./fake";
import { asStats, createStatsStream } from "./statsStream";
import { fetchConnectionToken } from "./token";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);
const CHANNEL = statsChannel(HOST, CONTAINER);
const URL = "ws://127.0.0.1:8000/connection/websocket";

/** The ten keys `envelope.go:108-119` marshals, as the backend sends them. */
const VALID: Stats = {
  version: 1,
  type: "stats",
  hostId: HOST,
  containerId: CONTAINER,
  timestamp: "2026-09-22T05:07:09.1Z",
  cpuPercent: 12.5,
  memoryUsedBytes: 256 * 1024 ** 2,
  memoryLimitBytes: 1024 ** 3,
  networkRxBytesPerSecond: 2048,
  networkTxBytesPerSecond: 512,
};

const without = (key: keyof Stats): Record<string, unknown> => Object.fromEntries(Object.entries(VALID).filter(([k]) => k !== key));

afterEach(() => {
  vi.restoreAllMocks();
});

describe("createStatsStream", () => {
  // S2 (MVP-M4-W09 T2, AC2) — invariants 2 and 6 at the one place they can be broken. The client
  // carries only the token callback and the reconnect bound (no credential, no token), the
  // subscription carries no option (a token would bypass the subscribe proxy), and no `subscribed`
  // — first join or reconnect — ever asks for history, which the `stats` namespace forbids (D1).
  // Both `error` events must be *listened to*: the SDK's emitter throws on an unheard `error`,
  // before it schedules the resubscribe, so a missing no-op would end the stream on the first 503.
  it("S2 — one bare subscription, no history on any join, errors swallowed, and an ordered idempotent stop", () => {
    const clientOn = vi.spyOn(FakeCentrifuge.prototype, "on");
    const subOn = vi.spyOn(FakeSubscription.prototype, "on");
    const factory = fakeClientFactory();
    const onSample = vi.fn();
    const stream = createStatsStream({ url: URL, channel: CHANNEL, handlers: { onSample }, createClient: factory.createClient });

    const client = only(factory.clients);
    expect(factory.clients).toHaveLength(1);
    expect(client.url).toBe(URL);
    expect(Object.keys(client.options).sort()).toEqual(["getToken", "maxReconnectDelay"]);
    expect(client.options.getToken).toBe(fetchConnectionToken);
    expect(client.options.maxReconnectDelay).toBe(MAX_RECONNECT_DELAY_MS);
    expect(client.subscriptionOptions, "newSubscription gets the channel and nothing else").toEqual([[]]);
    expect(client.sub.channel).toBe(CHANNEL);
    expect(client.trace).toEqual(["subscribe", "connect"]);

    client.sub.emit("subscribed", { channel: CHANNEL, wasRecovering: false });
    client.sub.emit("subscribed", { channel: CHANNEL, wasRecovering: false });
    expect(client.sub.historyRequests, "stats are never replayed").toEqual([]);

    expect(clientOn.mock.calls.map(([event]) => event)).toContain("error");
    expect(subOn.mock.calls.map(([event]) => event)).toContain("error");
    expect(() => {
      client.sub.emit("error", { channel: CHANNEL, type: "subscribe", error: { code: 100, message: "internal server error", temporary: true } });
      client.emit("error", { type: "transport", error: { code: 2, message: "transport closed" } });
    }).not.toThrow();

    client.sub.emit("publication", { channel: CHANNEL, data: VALID });
    expect(onSample).toHaveBeenCalledTimes(1);

    stream.stop();
    expect(client.trace.slice(-3)).toEqual(["unsubscribe", "removeSubscription", "disconnect"]);
    stream.stop();
    expect(client.trace).toHaveLength(5);
    client.sub.emit("publication", { channel: CHANNEL, data: { ...VALID, timestamp: "2026-09-22T05:07:10Z" } });
    expect(onSample, "nothing reaches the handler after stop").toHaveBeenCalledTimes(1);
  });
});

describe("asStats", () => {
  // S3 (MVP-M4-W09 T3, AC2, AC3) — the narrowing is total and a missing rate is *absent*, never 0
  // (D-52, `envelopes.ts:67-74`): a rate that turned into 0 here would draw a flat line where the
  // agent said "unknown". It is also the first code ever to read a real `stats` envelope (R1), so
  // anything the shape does not promise is dropped rather than half-rendered.
  it("S3 — accepts the envelope, keeps null rates null, and ignores every malformed payload without throwing", () => {
    expect(asStats(VALID)).toEqual(VALID);
    const nulls = asStats({ ...VALID, cpuPercent: null, networkRxBytesPerSecond: null, networkTxBytesPerSecond: null });
    expect(nulls?.cpuPercent).toBeNull();
    expect(nulls?.networkRxBytesPerSecond).not.toBe(0);
    expect(nulls?.networkTxBytesPerSecond).toBeNull();

    expect(asStats(without("networkRxBytesPerSecond"))?.networkRxBytesPerSecond, "a missing rate key reads as absent").toBeNull();
    expect(asStats({ ...VALID, cpuPercent: "12.5" })?.cpuPercent, "a string rate reads as absent").toBeNull();

    const rejected: [string, unknown][] = [
      ["a log batch", { ...VALID, type: "log_batch" }],
      ["a stream status", { ...VALID, type: "stream_status" }],
      ["no memoryUsedBytes", without("memoryUsedBytes")],
      ["a NaN memoryUsedBytes", { ...VALID, memoryUsedBytes: Number.NaN }],
      ["an unparseable timestamp", { ...VALID, timestamp: "not-a-date" }],
      ["undefined", undefined],
      ["a number", 42],
      ["a string", "x"],
    ];
    for (const [why, payload] of rejected) {
      expect(() => asStats(payload), why).not.toThrow();
      expect(asStats(payload), why).toBeNull();
    }

    // …and at the stream: a malformed publication is skipped, the next valid one still arrives.
    const factory = fakeClientFactory();
    const onSample = vi.fn();
    createStatsStream({ url: URL, channel: CHANNEL, handlers: { onSample }, createClient: factory.createClient });
    only(factory.clients).sub.emit("publication", { channel: CHANNEL, data: { ...VALID, timestamp: "not-a-date" } });
    only(factory.clients).sub.emit("publication", { channel: CHANNEL, data: VALID });
    expect(onSample).toHaveBeenCalledTimes(1);
    expect(onSample).toHaveBeenCalledWith(VALID);
  });
});
