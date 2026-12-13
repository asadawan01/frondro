import { render } from "@testing-library/react";
import { createElement, StrictMode } from "react";
import { describe, expect, it, vi } from "vitest";

// MVP-M4-W03: T9 rode on the deleted M2 page; it is re-pointed onto the copied viewer, which
// shapes its subscription identically. The copied viewer navigates with the App Router, which
// has no provider in jsdom.
vi.mock("next/navigation", () => ({ useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import { LogViewer } from "@/features/logs/LogViewer";

import type { BackfillOutcome } from "@/lib/api/logTail";

import { logsChannel } from "./channel";
import type { LogStreamHandlers } from "./client";
import { asStreamControl, createLogStream, JOIN_BUFFER_MAX_ENTRIES, MAX_RECONNECT_DELAY_MS } from "./client";
import type { FakeCentrifuge } from "./fake";
import { fakeClientFactory, fakeTail, only } from "./fake";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);
const URL = "ws://127.0.0.1:8000/connection/websocket";
const OK_EMPTY: BackfillOutcome = { ok: true, entries: [], truncated: false, until: "2027-01-01T00:00:00Z" };

function silentHandlers(): LogStreamHandlers {
  return {
    onBatch: () => {},
    onControl: () => {},
    onState: () => {},
    onConnection: () => {},
    onBackfill: () => {},
    onRecoveryGap: () => {},
    onError: () => {},
  };
}

/** Every handler call that matters to W10, in one ordered log. */
function recording(): { handlers: LogStreamHandlers; calls: string[] } {
  const calls: string[] = [];
  return {
    calls,
    handlers: {
      ...silentHandlers(),
      onBatch: (batch) => calls.push(`batch:${batch.batchId}`),
      onControl: (envelope) => calls.push(`control:${envelope.type === "stream_status" ? envelope.status : String(envelope.count)}`),
      onConnection: (label) => calls.push(label),
      onBackfill: (outcome) => calls.push(`backfill:${outcome.ok ? "ok" : outcome.reason}`),
      onRecoveryGap: () => calls.push("gap"),
      onError: (message) => calls.push(`error:${message}`),
    },
  };
}

function open(handlers: LogStreamHandlers): { client: FakeCentrifuge; stream: ReturnType<typeof createLogStream>; tail: ReturnType<typeof fakeTail> } {
  const factory = fakeClientFactory();
  const tail = fakeTail();
  const stream = createLogStream({ url: URL, channel: logsChannel(HOST, CONTAINER), handlers, backfill: tail.backfill, createClient: factory.createClient });
  return { client: only(factory.clients), stream, tail };
}

const control = (fields: Record<string, unknown>): Record<string, unknown> => ({ version: 1, hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_a", ...fields });
const status = (value: string): Record<string, unknown> => control({ type: "stream_status", status: value });
const warning = (count: unknown): Record<string, unknown> => control({ type: "stream_warning", reason: "messages_dropped", count });
const logBatch = (batchId: string, from: number, count = 1): Record<string, unknown> => ({
  ...control({ type: "log_batch", batchId }),
  entries: Array.from({ length: count }, (_, i) => ({ sequence: from + i, timestamp: "2027-01-01T00:00:00Z", stream: "stdout", message: `line ${String(from + i)}` })),
});
const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
/** The join's deliveries, without the connection labels. */
const joined = (calls: string[]): string[] => calls.filter((call) => /^(backfill|batch|control):/.test(call));

function live(clients: FakeCentrifuge[]): FakeCentrifuge[] {
  return clients.filter((client) => client.disconnectCalls === 0);
}

describe("createLogStream lifecycle", () => {
  // T8 (AC5) — the leak that would otherwise be invisible. A "use client" component is still
  // pre-rendered on the server and reactStrictMode double-mounts every effect in dev, so
  // without a cleanup that unsubscribes, removes the subscription and disconnects, each view
  // holds two sockets and renders every line twice — indistinguishable from the duplicate the
  // M2 exit gate is testing for. Order matters: skipping removeSubscription makes the next
  // mount's newSubscription throw instead of reconnecting.
  it("T8 — subscribes once, tears down in order, is idempotent, and leaves one live connection per mounted view", () => {
    const factory = fakeClientFactory();
    const stream = createLogStream({
      url: URL,
      channel: logsChannel(HOST, CONTAINER),
      handlers: silentHandlers(),
      backfill: fakeTail().backfill,
      createClient: factory.createClient,
    });
    const client = only(factory.clients);
    expect(client.subscriptions).toHaveLength(1);
    expect(client.sub.channel).toBe(logsChannel(HOST, CONTAINER));
    expect(client.sub.subscribeCalls).toBe(1);
    expect(client.connectCalls).toBe(1);

    stream.stop();
    expect(client.trace.slice(-3)).toEqual(["unsubscribe", "removeSubscription", "disconnect"]);

    stream.stop();
    expect(client.sub.unsubscribeCalls).toBe(1);
    expect(client.removeSubscriptionCalls).toBe(1);
    expect(client.disconnectCalls).toBe(1);

    // The StrictMode shape: the effect runs, is cleaned up, and runs again.
    const strict = fakeClientFactory();
    const view = render(
      createElement(
        StrictMode,
        null,
        createElement(LogViewer, {
          sources: [{ hostId: HOST, containerId: CONTAINER, name: "web", hostName: "host" }],
          centrifugoUrl: URL,
          createClient: strict.createClient,
        }),
      ),
    );
    // Observed: StrictMode builds the client twice — the leak this asserts against is real.
    expect(strict.clients.length, "effects ran twice under StrictMode").toBe(2);
    expect(live(strict.clients), "one live connection after a double-mount").toHaveLength(1);

    view.unmount();
    expect(live(strict.clients), "zero live connections after unmount").toHaveLength(0);
  });

  // T9 (AC4, AC5) — the two "no token here" rulings are absences, and an absence is only a
  // contract if something asserts it. D7/D14: the connection token is the only JWT, fetched by
  // getToken, never supplied at construction (where it would also be inlined into the rendered
  // document); and the subscription carries no token and no getToken at all, because 🔶1
  // replaced that flow with the subscribe proxy MVP-M3-B10 lands. The bounds are compile-time
  // constants (invariant 5), and the backfill is one call, not one per resubscribe — and, since
  // MVP-M5-W13 D10, never a Centrifugo history read.
  it("T9 — constructs with getToken and no token, subscribes with no options, and makes one backfill call and no history call", () => {
    const factory = fakeClientFactory();
    const tail = fakeTail();
    const stream = createLogStream({
      url: URL,
      channel: logsChannel(HOST, CONTAINER),
      handlers: silentHandlers(),
      backfill: tail.backfill,
      createClient: factory.createClient,
    });
    const client = only(factory.clients);

    expect(client.url).toBe(URL);
    expect(Object.keys(client.options).sort()).toEqual(["getToken", "maxReconnectDelay"]);
    expect("token" in client.options).toBe(false);
    expect(typeof client.options.getToken).toBe("function");
    expect(client.options.maxReconnectDelay).toBe(MAX_RECONNECT_DELAY_MS);
    expect(MAX_RECONNECT_DELAY_MS).toBe(20_000);

    // newSubscription was called with the channel and nothing else — no token, no getToken.
    expect(client.subscriptionOptions).toEqual([[]]);

    expect(tail.calls, "nothing is fetched before the first subscribed").toHaveLength(0);
    client.sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: false });
    expect(tail.calls, "one backfill on the first subscribed").toHaveLength(1);

    // A resubscribe after a reconnect must not re-run the backfill.
    client.sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: true, recovered: true });
    expect(tail.calls).toHaveLength(1);
    expect(client.sub.historyRequests, "the join never reads Centrifugo history").toEqual([]);

    stream.stop();
  });
});

describe("createLogStream connection state and control envelopes (MVP-M4-W10)", () => {
  type Step = ["client" | "sub", string, unknown?] | ["stop"];
  const subscribeError = { type: "subscribe", error: { code: 100, message: "internal server error", temporary: true } };
  const firstJoin: Step[] = [
    ["client", "state", { newState: "connected" }],
    ["sub", "subscribed", { wasRecovering: false }],
  ];
  const drop: Step[] = [
    ["client", "state", { newState: "connecting" }],
    ["sub", "subscribing", { code: 1 }],
    ["client", "state", { newState: "connected" }],
  ];

  // T10 (AC2, D1, D2, D11) — the labels come from the SDK's own client and subscription events, in
  // the order the SDK emits them (G1, F2, F3). Live needs a joined subscription; a subscribe-type
  // error is `degraded` and raises no notice; every other error still does; stop() silences all.
  it("T10 — derives the exact onConnection sequence from each event script", () => {
    const rows: { why: string; script: Step[]; expected: string[] }[] = [
      { why: "(a) an open socket with no joined subscription is not Live", script: [["client", "state", { newState: "connected" }]], expected: ["connecting"] },
      { why: "(a) first join", script: firstJoin, expected: ["connecting", "connected"] },
      {
        why: "(b) drop and recovered reconnect",
        script: [...firstJoin, ...drop, ["sub", "subscribed", { wasRecovering: true, recovered: true }]],
        expected: ["connecting", "connected", "reconnecting", "recovering", "connected"],
      },
      {
        why: "(b') the SDK reports the recovery failed",
        script: [...firstJoin, ...drop, ["sub", "subscribed", { wasRecovering: true, recovered: false }]],
        expected: ["connecting", "connected", "reconnecting", "recovering", "connected", "gap"],
      },
      {
        why: "(c) a refused resubscribe is degraded, and a later join clears it",
        script: [...firstJoin, ...drop, ["sub", "error", subscribeError], ["sub", "subscribed", { wasRecovering: true, recovered: true }]],
        expected: ["connecting", "connected", "reconnecting", "recovering", "degraded", "connected"],
      },
      {
        why: "(d) a refused first subscribe; leaving connected clears the failure",
        script: [["client", "state", { newState: "connected" }], ["sub", "error", subscribeError], ["client", "state", { newState: "connecting" }], ["client", "state", { newState: "connected" }]],
        expected: ["connecting", "degraded", "reconnecting", "connecting"],
      },
      {
        why: "(e) unsubscribed on an open socket, then the SDK gives up",
        script: [...firstJoin, ["sub", "unsubscribed", { code: 2 }], ["client", "state", { newState: "disconnected" }]],
        expected: ["connecting", "connected", "disconnected"],
      },
      {
        why: "(f) other errors notify and leave the label alone",
        script: [...firstJoin, ["sub", "error", { type: "refresh", error: { code: 100, message: "refresh failed" } }], ["client", "error", { type: "transport", error: { message: "transport closed" } }]],
        expected: ["connecting", "connected", "error:refresh failed", "error:transport closed"],
      },
      {
        why: "(g) nothing after stop()",
        script: [...firstJoin, ["stop"], ...drop, ["sub", "error", subscribeError], ["sub", "subscribed", { wasRecovering: true, recovered: false }], ["sub", "publication", { data: status("container_stopped") }]],
        expected: ["connecting", "connected"],
      },
    ];

    for (const row of rows) {
      const { handlers, calls } = recording();
      const { client, stream } = open(handlers);
      for (const step of row.script) {
        if (step[0] === "stop") stream.stop();
        else (step[0] === "client" ? client : client.sub).emit(step[1], step[2] ?? {});
      }
      expect(calls, row.why).toEqual(row.expected);
      stream.stop();
    }
  });

  // T11 (AC5, D6, invariant 2) — the SDK reuses a cached token on a plain reconnect (F5), so
  // "re-fetches its token after a dropped WebSocket" holds only because each drop clears it. The
  // clear is never a token: only "" may cross, and the options still carry getToken alone.
  it("T11 — clears the token once per drop, never on the first connect, only ever to the empty string", () => {
    const { client, stream } = open(silentHandlers());
    const state = (newState: string): void => client.emit("state", { newState });

    state("connecting");
    expect(client.tokenResets, "the first connect fetches through getToken anyway").toEqual([]);
    state("connected");
    state("connecting");
    expect(client.tokenResets).toEqual([""]);
    state("connected");
    state("connecting");
    expect(client.tokenResets, "one clear per drop").toEqual(["", ""]);
    expect(Object.keys(client.options).sort()).toEqual(["getToken", "maxReconnectDelay"]);

    stream.stop();
    state("connected");
    state("connecting");
    expect(client.tokenResets, "a stopped stream touches nothing").toEqual(["", ""]);
  });

  // T12 (AC3, D4) — the narrowing is total, like asLogBatch: a throw in the publication handler
  // kills every later line. An empty generation would fake a restart marker, and a non-positive or
  // fractional count would corrupt a monotone counter and the skip budget.
  it("T12 — asStreamControl accepts the four statuses and a valid warning, and returns null for everything else", () => {
    for (const value of ["connected", "ended", "container_stopped", "generation_changed"]) {
      expect(asStreamControl(status(value)), value).toEqual(status(value));
    }
    expect(asStreamControl(warning(250))).toEqual(warning(250));
    expect(asStreamControl({ ...warning(3), version: undefined, extra: "x" }), "version defaults to 0 and only the envelope's keys survive").toEqual({ ...warning(3), version: 0 });

    const rejected: [string, unknown][] = [
      ["status outside the domain", status("paused")],
      ["count 0", warning(0)],
      ["count -1", warning(-1)],
      ["count 1.5", warning(1.5)],
      ["count as a string", warning("3")],
      ["empty generation", { ...warning(3), streamGeneration: "" }],
      ["missing generation", { ...warning(3), streamGeneration: undefined }],
      ["missing hostId", { ...status("ended"), hostId: undefined }],
      ["stats", control({ type: "stats" })],
      ["log_batch", logBatch("b1", 0)],
      ["null", null],
      ["a number", 42],
      ["an empty object", {}],
    ];
    for (const [why, payload] of rejected) expect(asStreamControl(payload), why).toBeNull();
  });

  // T13 (AC3, D4) — live controls join the batches' arrival order during the join, and no backfill
  // ever carries one: a warning has no id, so a second backfill (Start Receiving) replaying one
  // would double-count counters.dropped.
  it("T13 — routes live controls in arrival order with batches after the backfill, and ignores malformed ones", async () => {
    const { handlers, calls } = recording();
    const { client, stream, tail } = open(handlers);
    client.sub.emit("subscribed", { wasRecovering: false });
    client.sub.emit("publication", { data: warning(4) });
    client.sub.emit("publication", { data: logBatch("B2", 1) });
    tail.resolve(OK_EMPTY);
    await settle();

    expect(joined(calls)).toEqual(["backfill:ok", "control:4", "batch:B2"]);

    calls.length = 0;
    client.sub.emit("publication", { data: status("container_stopped") });
    client.sub.emit("publication", { data: warning(0) });
    client.sub.emit("publication", { data: { type: "stream_status" } });
    expect(calls).toEqual(["control:container_stopped"]);
    stream.stop();
  });
});

describe("createLogStream backfill join (MVP-M5-W13)", () => {
  // BF4 (AC3, AC4; D7, D15) — one outcome per stream, ahead of every buffered live item, whatever
  // the backfill did, so a failed fetch never stalls live output. The buffer bound is a guard this
  // task builds (invariant 5): it fires one entry past the bound and not at it, and stop() silences all.
  it("BF4 — delivers one backfill outcome before the buffered live items, bounds the buffer, and goes silent on stop()", async () => {
    // (a) live items that land mid-fetch wait for the outcome; a resubscribe fetches nothing more.
    const a = recording();
    const opened = open(a.handlers);
    opened.client.sub.emit("subscribed", { wasRecovering: false });
    opened.client.sub.emit("publication", { data: warning(4) });
    opened.client.sub.emit("publication", { data: logBatch("B1", 0) });
    expect(joined(a.calls), "buffered while the fetch is in flight").toEqual([]);
    opened.tail.resolve(OK_EMPTY);
    await settle();
    opened.client.sub.emit("subscribed", { wasRecovering: true, recovered: true });
    expect(joined(a.calls)).toEqual(["backfill:ok", "control:4", "batch:B1"]);
    expect(opened.tail.calls).toHaveLength(1);
    opened.stream.stop();

    // (b) a rejected thunk is still an outcome, and the buffer still flushes.
    const b = recording();
    const factory = fakeClientFactory();
    const rejecting = createLogStream({ url: URL, channel: logsChannel(HOST, CONTAINER), handlers: b.handlers, backfill: () => Promise.reject(new Error("relay down")), createClient: factory.createClient });
    only(factory.clients).sub.emit("subscribed", { wasRecovering: false });
    only(factory.clients).sub.emit("publication", { data: logBatch("B1", 0) });
    await settle();
    expect(joined(b.calls)).toEqual(["backfill:unavailable", "batch:B1"]);
    rejecting.stop();

    // (c) the guard: exactly the bound is not an overflow; one entry past it aborts, reports, flushes.
    const c = recording();
    const full = open(c.handlers);
    full.client.sub.emit("subscribed", { wasRecovering: false });
    full.client.sub.emit("publication", { data: logBatch("FULL", 0, JOIN_BUFFER_MAX_ENTRIES) });
    expect(full.tail.calls[0]?.signal.aborted, "negative control: at the bound").toBe(false);
    expect(joined(c.calls)).toEqual([]);
    full.client.sub.emit("publication", { data: warning(4) });
    expect(full.tail.calls[0]?.signal.aborted, "one past the bound aborts the fetch").toBe(true);
    expect(joined(c.calls)).toEqual(["backfill:overflow", "batch:FULL", "control:4"]);
    full.tail.resolve(OK_EMPTY);
    await settle();
    full.client.sub.emit("publication", { data: logBatch("LIVE", JOIN_BUFFER_MAX_ENTRIES) });
    expect(joined(c.calls), "a late reply is ignored, and live flows unbuffered").toEqual(["backfill:overflow", "batch:FULL", "control:4", "batch:LIVE"]);
    full.stream.stop();

    // (d) stop() mid-join aborts the fetch, and nothing fires after it — not the outcome, not the buffer.
    const d = recording();
    const stopped = open(d.handlers);
    stopped.client.sub.emit("subscribed", { wasRecovering: false });
    stopped.client.sub.emit("publication", { data: logBatch("B1", 0) });
    stopped.stream.stop();
    expect(stopped.tail.calls[0]?.signal.aborted).toBe(true);
    stopped.tail.resolve(OK_EMPTY);
    await settle();
    expect(joined(d.calls)).toEqual([]);
  });
});
