import type { HistoryOutcome, LogHistogramQuery, LogPageQuery } from "@/lib/api/logHistory";
import type { BackfillOutcome } from "@/lib/api/logTail";
import type { StatsHistoryOutcome, StatsHistoryQuery } from "@/lib/api/statsHistory";
import type { FetchWindow, StatsWindowOutcome } from "@/lib/api/statsWindow";
import type { LogHistogram, LogPage, MetricsColumn, StatsHistory, StatsHistorySegment } from "@/lib/api/types";

import type {
  CentrifugeLike,
  LogStreamClientOptions,
  SubscriptionLike,
} from "./client";

/**
 * The fake that sits at D17's `createClient` seam. **Test-only** — no application module
 * imports it; it lives beside the interface it satisfies (`MVP_DESIGN.md` §8.1).
 *
 * It exists because no `auto` case may reach the network and jsdom is not a browser: every
 * lifecycle assertion in this task is made against this object, and a real WebSocket is only
 * ever exercised by the `manual` drills M1–M4 (R3, D10).
 *
 * It records order, not just counts, so `stop()`'s unsubscribe → removeSubscription →
 * disconnect sequence can be asserted rather than assumed.
 */

type Listener = (ctx: unknown) => void;

type HistoryResult = { publications: { data: unknown }[] };

/** The SDK's `history()` options. No stream calls `history()` any more (`MVP-M5-W13` D10); the fake keeps it so "never called" stays a behavioural assertion. */
type HistoryRequest = { limit: number; reverse: boolean };

export class FakeSubscription implements SubscriptionLike {
  readonly historyRequests: HistoryRequest[] = [];
  /** Every argument `newSubscription` was called with after the channel — must stay empty (D7). */
  subscribeCalls = 0;
  unsubscribeCalls = 0;

  private readonly listeners = new Map<string, Listener[]>();

  constructor(
    readonly channel: string,
    private readonly trace: string[],
  ) {}

  on(event: string, handler: Listener): unknown {
    const existing = this.listeners.get(event) ?? [];
    existing.push(handler);
    this.listeners.set(event, existing);
    return this;
  }

  subscribe(): void {
    this.subscribeCalls += 1;
    this.trace.push("subscribe");
  }

  unsubscribe(): void {
    this.unsubscribeCalls += 1;
    this.trace.push("unsubscribe");
  }

  /** Recorded and never settled. */
  history(options: HistoryRequest): Promise<HistoryResult> {
    this.historyRequests.push(options);
    return new Promise<HistoryResult>(() => {});
  }

  /** Drive a subscription event into the code under test. */
  emit(event: string, ctx: unknown): void {
    for (const listener of this.listeners.get(event) ?? []) {
      listener(ctx);
    }
  }
}

export class FakeCentrifuge implements CentrifugeLike {
  readonly subscriptions: FakeSubscription[] = [];
  /** Lifecycle calls in the order they happened. */
  readonly trace: string[] = [];
  /** Extra arguments passed to `newSubscription` beyond the channel — empty means no options. */
  readonly subscriptionOptions: unknown[][] = [];
  /**
   * Every `setToken` argument (`MVP-M4-W10` D6). Kept out of `trace` on purpose, so the lifecycle
   * order the T8/C7 cases assert keeps its shape.
   */
  readonly tokenResets: string[] = [];

  connectCalls = 0;
  disconnectCalls = 0;
  removeSubscriptionCalls = 0;

  private readonly listeners = new Map<string, Listener[]>();
  /** The SDK's channel registry: a channel is here from `newSubscription` until `removeSubscription`. */
  private readonly registered = new Map<string, FakeSubscription>();

  constructor(
    readonly url: string,
    readonly options: LogStreamClientOptions,
  ) {}

  on(event: string, handler: Listener): unknown {
    const existing = this.listeners.get(event) ?? [];
    existing.push(handler);
    this.listeners.set(event, existing);
    return this;
  }

  /**
   * Faithful to centrifuge 5.7.4 on duplicates (`L1-M4-W01` D15): one client cannot hold two
   * subscriptions to one channel, so a second `newSubscription` for a registered channel throws
   * the SDK's own error until `removeSubscription` deregisters the first.
   */
  newSubscription(channel: string, ...rest: unknown[]): SubscriptionLike {
    if (this.registered.has(channel)) {
      throw new Error("Subscription to the channel " + channel + " already exists");
    }
    this.subscriptionOptions.push(rest);
    const sub = new FakeSubscription(channel, this.trace);
    this.subscriptions.push(sub);
    this.registered.set(channel, sub);
    return sub;
  }

  removeSubscription(sub?: SubscriptionLike): void {
    this.removeSubscriptionCalls += 1;
    this.trace.push("removeSubscription");
    if (sub instanceof FakeSubscription && this.registered.get(sub.channel) === sub) {
      this.registered.delete(sub.channel);
    }
  }

  connect(): void {
    this.connectCalls += 1;
    this.trace.push("connect");
  }

  disconnect(): void {
    this.disconnectCalls += 1;
    this.trace.push("disconnect");
  }

  setToken(token: string): void {
    this.tokenResets.push(token);
  }

  /** Drive a client event into the code under test. */
  emit(event: string, ctx: unknown): void {
    for (const listener of this.listeners.get(event) ?? []) {
      listener(ctx);
    }
  }

  /** The one subscription this task ever opens. */
  get sub(): FakeSubscription {
    const sub = this.subscriptions[0];
    if (sub === undefined) {
      throw new Error("no subscription was created");
    }
    return sub;
  }

  /** The **latest** subscription created for `channel` — the multi-host form of `sub`. */
  subOn(channel: string): FakeSubscription {
    for (let i = this.subscriptions.length - 1; i >= 0; i -= 1) {
      const sub = this.subscriptions[i];
      if (sub !== undefined && sub.channel === channel) return sub;
    }
    throw new Error(`no subscription to ${channel} was created`);
  }
}

/**
 * A `createClient` implementation plus the clients it built. The array is how a test counts
 * live connections: one entry per constructed client, and `disconnectCalls` per closed one.
 */
export function fakeClientFactory(): {
  createClient: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
  clients: FakeCentrifuge[];
} {
  const clients: FakeCentrifuge[] = [];
  return {
    createClient: (url, options) => {
      const client = new FakeCentrifuge(url, options);
      clients.push(client);
      return client;
    },
    clients,
  };
}

export type TailCall = { hostId: string; containerId: string; signal: AbortSignal; lines: number };

/**
 * The backfill seam's fake (`MVP-M5-W13` §8 step 6): a `fetchTail` for `LogViewer`/`ContainerPage`
 * and a bound `backfill` thunk for `createLogStream`. Every call is recorded and stays pending
 * until `resolve` settles it, so a test decides what arrives while the join is buffering. Both
 * functions are created once, so they are referentially stable across renders.
 */
export function fakeTail(): {
  fetchTail: (hostId: string, containerId: string, signal: AbortSignal, lines: number) => Promise<BackfillOutcome>;
  backfill: (signal: AbortSignal) => Promise<BackfillOutcome>;
  calls: TailCall[];
  /** Settle call `index` (the latest by default); settling one twice is a no-op. */
  resolve(outcome: BackfillOutcome, index?: number): void;
} {
  const calls: TailCall[] = [];
  const settles: ((outcome: BackfillOutcome) => void)[] = [];
  const fetchTail = (hostId: string, containerId: string, signal: AbortSignal, lines: number): Promise<BackfillOutcome> =>
    new Promise<BackfillOutcome>((resolve) => {
      calls.push({ hostId, containerId, signal, lines });
      settles.push(resolve);
    });
  return {
    fetchTail,
    backfill: (signal) => fetchTail("", "", signal, 500),
    calls,
    resolve(outcome, index = settles.length - 1) {
      const settle = settles[index];
      if (settle === undefined) throw new Error(`no tail call at index ${String(index)}`);
      settle(outcome);
    },
  };
}

export type PageCall = { hostId: string; containerId: string; query: LogPageQuery; signal: AbortSignal };

/**
 * The history page seam's fake (`L1-M9-W18` D26), the `fakeTail` pattern: a `fetchPage` for
 * `LogViewer`/`ContainerPage`, created once so it is referentially stable. Every call is recorded
 * and stays pending until `resolve` settles it, so a test decides when a page lands.
 */
export function fakePages(): {
  fetchPage: (hostId: string, containerId: string, query: LogPageQuery, signal: AbortSignal) => Promise<HistoryOutcome<LogPage>>;
  calls: PageCall[];
  /** Settle call `index` (the latest by default); settling one twice is a no-op. */
  resolve(outcome: HistoryOutcome<LogPage>, index?: number): void;
} {
  const calls: PageCall[] = [];
  const settles: ((outcome: HistoryOutcome<LogPage>) => void)[] = [];
  return {
    fetchPage: (hostId, containerId, query, signal) =>
      new Promise<HistoryOutcome<LogPage>>((resolve) => {
        calls.push({ hostId, containerId, query, signal });
        settles.push(resolve);
      }),
    calls,
    resolve(outcome, index = settles.length - 1) {
      const settle = settles[index];
      if (settle === undefined) throw new Error(`no page call at index ${String(index)}`);
      settle(outcome);
    },
  };
}

export type HistogramCall = { hostId: string; containerId: string; query: LogHistogramQuery; signal: AbortSignal };

/**
 * The histogram seam's fake (`L1-M9-W19` D19), `fakePages`' pattern: created once so it is
 * referentially stable; every call is recorded and stays pending until `resolve` settles it.
 */
export function fakeHistograms(): {
  fetchHistogram: (hostId: string, containerId: string, query: LogHistogramQuery, signal: AbortSignal) => Promise<HistoryOutcome<LogHistogram>>;
  calls: HistogramCall[];
  /** Settle call `index` (the latest by default); settling one twice is a no-op. */
  resolve(outcome: HistoryOutcome<LogHistogram>, index?: number): void;
} {
  const calls: HistogramCall[] = [];
  const settles: ((outcome: HistoryOutcome<LogHistogram>) => void)[] = [];
  return {
    fetchHistogram: (hostId, containerId, query, signal) =>
      new Promise<HistoryOutcome<LogHistogram>>((resolve) => {
        calls.push({ hostId, containerId, query, signal });
        settles.push(resolve);
      }),
    calls,
    resolve(outcome, index = settles.length - 1) {
      const settle = settles[index];
      if (settle === undefined) throw new Error(`no histogram call at index ${String(index)}`);
      settle(outcome);
    },
  };
}

export type WindowCall = { hostId: string; containerId: string; signal: AbortSignal };

/**
 * The stats window seam's fake (`L1-M5-W13` D11), the `fakeTail` pattern: a `fetchWindow` for
 * `StatsProvider`, created once so it is referentially stable. Every call is recorded and stays
 * pending until `resolve` settles it, so a test decides whether the window or a live sample lands first.
 */
export function fakeWindow(): {
  fetchWindow: FetchWindow;
  calls: WindowCall[];
  /** Settle call `index` (the latest by default); settling one twice is a no-op. */
  resolve(outcome: StatsWindowOutcome, index?: number): void;
} {
  const calls: WindowCall[] = [];
  const settles: ((outcome: StatsWindowOutcome) => void)[] = [];
  const fetchWindow: FetchWindow = (hostId, containerId, signal) =>
    new Promise<StatsWindowOutcome>((resolve) => {
      calls.push({ hostId, containerId, signal });
      settles.push(resolve);
    });
  return {
    fetchWindow,
    calls,
    resolve(outcome, index = settles.length - 1) {
      const settle = settles[index];
      if (settle === undefined) throw new Error(`no window call at index ${String(index)}`);
      settle(outcome);
    },
  };
}

export type StatsHistoryCall = { hostId: string; containerId: string; query: StatsHistoryQuery; signal: AbortSignal };

/**
 * The stats-history seam's fake (`L2-M2-W02` D16), the `fakeWindow` pattern: a `fetchStatsHistory`
 * for the Stats tab and both container pages, created once so it is referentially stable. Every
 * call is recorded and stays pending until `resolve` settles it.
 */
export function fakeStatsHistory(): {
  fetchStatsHistory: (hostId: string, containerId: string, query: StatsHistoryQuery, signal: AbortSignal) => Promise<StatsHistoryOutcome>;
  calls: StatsHistoryCall[];
  /** Settle call `index` (the latest by default); settling one twice is a no-op. */
  resolve(outcome: StatsHistoryOutcome, index?: number): void;
} {
  const calls: StatsHistoryCall[] = [];
  const settles: ((outcome: StatsHistoryOutcome) => void)[] = [];
  return {
    fetchStatsHistory: (hostId, containerId, query, signal) =>
      new Promise<StatsHistoryOutcome>((resolve) => {
        calls.push({ hostId, containerId, query, signal });
        settles.push(resolve);
      }),
    calls,
    resolve(outcome, index = settles.length - 1) {
      const settle = settles[index];
      if (settle === undefined) throw new Error(`no stats history call at index ${String(index)}`);
      settle(outcome);
    },
  };
}

const MiB = 1024 ** 2;

/**
 * A narrowed `…/stats/history` body (`L2-M2-W02` §6.5): `n` window ends on a uniform grid ending
 * at `ceil(end / stepMs) · stepMs`. `seamIndex` k splits it into rollup `(times[0] − step,
 * times[k]]` and raw `(times[k], last]`; absent, it is raw only; `rollupOnly` makes one rollup
 * segment. An `unavailable` segment's points are null in every column, and `allNull` nulls them all.
 * Values are deterministic in the index: CPU 10 + i mod 7 (max + 5), memory 100 MiB + i KiB
 * (max + 1 MiB), the limit `limit ?? 512 MiB`, rx 1000 + i, tx 500 + i, 2 CPUs.
 */
export function statsHistoryFixture(o: { end: number; stepMs: number; n: number; seamIndex?: number; rollupOnly?: boolean; rollup?: "ok" | "unavailable"; raw?: "ok" | "unavailable"; allNull?: boolean; limit?: number }): StatsHistory {
  const last = Math.ceil(o.end / o.stepMs) * o.stepMs;
  const times = Array.from({ length: o.n }, (_, i) => last - (o.n - 1 - i) * o.stepMs);
  const first = (times[0] ?? last) - o.stepMs;
  const stepSeconds = o.stepMs / 1000;
  const segment = (tier: "raw" | "rollup", from: number, to: number, status: "ok" | "unavailable" = "ok"): StatsHistorySegment => ({ from, to, stepSeconds, tier, status });
  const seam = o.seamIndex === undefined ? undefined : times[o.seamIndex];
  const segments: StatsHistorySegment[] = o.rollupOnly
    ? [segment("rollup", first, last, o.rollup)]
    : seam === undefined
      ? [segment("raw", first, last, o.raw)]
      : [segment("rollup", first, seam, o.rollup), segment("raw", seam, last, o.raw)];
  const missing = (i: number): boolean => o.allNull === true || segments.some((s) => s.status === "unavailable" && (times[i] ?? 0) > s.from && (times[i] ?? 0) <= s.to);
  const column = (value: (i: number) => number): MetricsColumn => times.map((_, i) => (missing(i) ? null : value(i)));
  return {
    version: 1,
    from: first,
    to: last,
    stepSeconds,
    segments,
    times,
    cpuPercent: { avg: column((i) => 10 + (i % 7)), max: column((i) => 15 + (i % 7)) },
    memoryBytes: { avg: column((i) => 100 * MiB + i * 1024), max: column((i) => 101 * MiB + i * 1024) },
    memoryLimitBytes: column(() => o.limit ?? 512 * MiB),
    networkRxBytesPerSecond: column((i) => 1000 + i),
    networkTxBytesPerSecond: column((i) => 500 + i),
    onlineCpus: column(() => 2),
  };
}

/** The first client, or a readable failure instead of `undefined` under `noUncheckedIndexedAccess`. */
export function only(clients: FakeCentrifuge[]): FakeCentrifuge {
  const client = clients[0];
  if (client === undefined) {
    throw new Error("no client was created");
  }
  return client;
}
