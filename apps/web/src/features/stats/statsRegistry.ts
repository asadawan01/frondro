/**
 * The one stats owner's registry (`L1-M5-W11`; rewritten by `L1-M5-W13`, 🔶19): every container
 * whose strip or Stats tab is on screen in this tab, keyed by `statsChannel(hostId, containerId)` —
 * host-scoped by construction (invariant 9's browser analogue, W11 D10). An entry exists only while
 * a hook shows it: the last `leave` drops it at once (🔶19 5(a) — no hold, no cap, no sweep).
 *
 * Opening an entry (W13 D15): a running container subscribes first, then the entry fetches the
 * agent's 5-minute window once (`GET …/stats/window`, `L1-M5-B15`) and merges only the samples older
 * than the first live one (`mergeWindow`, arch §40). A container that is not running fetches with
 * no subscription (🔶19 4(a), D8); its window is the agent's until it ages out there (D6). A result
 * whose entry has closed changes nothing. The stale rule (D7): the merge never touches a stale timer
 * a live sample armed; a window that lands first on a subscribed entry arms the one timer; a
 * fetch-only series reads stale at once over a drawn window.
 *
 * **React-free** and no `"use client"`: `StatsProvider.tsx` builds one and injects `open` (the seam
 * over `createStatsStream`, so each stream still owns its client, W09 D3) and `fetchWindow`; the
 * tests drive it with fakes. Live samples are never replayed (invariant 6): the window is a separate
 * one-shot REST read, and nothing is stored in the browser.
 *
 * Invariant 5: entries only while on screen; per entry ≤ 1 stream, ≤ 1 fetch for its lifetime and
 * ≤ 1 stale timer; the series bounded by `series.ts`; listener sets only for keys a mounted hook reads.
 */

import type { FetchWindow, StatsWindowOutcome } from "@/lib/api/statsWindow";
import { statsChannel } from "@/lib/centrifuge/channel";
import type { Stats } from "@/types/envelopes";

import { appendSample, emptyStatsSeries, mergeWindow, STALE_AFTER_MS, type StatsSeries } from "./series";

export type StatsStreamLike = { stop(): void };
/** The provider's seam over `createStatsStream`. `null` = no Centrifugo URL: nothing opens or fetches (D9). */
export type OpenStats = (hostId: string, containerId: string, onSample: (sample: Stats) => void) => StatsStreamLike;

type Timer = ReturnType<typeof setTimeout>;

type Entry = {
  readonly hostId: string;
  readonly containerId: string;
  readonly series: StatsSeries;
  /** Subscribed: the container was running when the entry was created (D8; a mode change re-creates it, D21). */
  readonly live: boolean;
  stream: StatsStreamLike;
  /** This entry's one window fetch, aborted on drop. */
  readonly fetch: AbortController;
  /** Hooks showing this entry now. */
  viewers: number;
  /** D7: a live sample has been accepted. */
  liveSeen: boolean;
  staleTimer: Timer | undefined;
  version: number;
};

const NOT_OPEN: StatsStreamLike = { stop: () => undefined };

export class StatsRegistry {
  private readonly open: OpenStats | null;
  private readonly fetchWindow: FetchWindow;
  private readonly staleAfterMs: number;
  private readonly entries = new Map<string, Entry>();
  private readonly listeners = new Map<string, Set<() => void>>();
  /** One clock for every key's version, so a dropped-then-reopened key never repeats a version. */
  private clock = 0;

  constructor(opts: { open: OpenStats | null; fetchWindow: FetchWindow; staleAfterMs?: number }) {
    this.open = opts.open;
    this.fetchWindow = opts.fetchWindow;
    this.staleAfterMs = opts.staleAfterMs ?? STALE_AFTER_MS;
  }

  /** Per-key listeners for `useSyncExternalStore`. */
  readonly subscribe = (key: string, listener: () => void): (() => void) => {
    let set = this.listeners.get(key);
    if (set === undefined) {
      set = new Set();
      this.listeners.set(key, set);
    }
    set.add(listener);
    return () => {
      const current = this.listeners.get(key);
      current?.delete(listener);
      if (current?.size === 0) this.listeners.delete(key);
    };
  };

  /** Changes when the key's entry is created, accepts a sample, settles its window, turns stale, or is dropped. 0 when absent. */
  readonly version = (key: string): number => this.entries.get(key)?.version ?? 0;

  /** The entry's series, or `null`. Mutated in place (W09: one render per sample, not one copy per field). */
  series(hostId: string, containerId: string): StatsSeries | null {
    return this.entries.get(statsChannel(hostId, containerId))?.series ?? null;
  }

  /** A hook shows the container. A second viewer reuses the entry, whatever `running` is (D21). */
  show(hostId: string, containerId: string, running: boolean): void {
    const key = statsChannel(hostId, containerId);
    const shown = this.entries.get(key);
    if (shown !== undefined) {
      shown.viewers += 1;
      return;
    }
    if (this.open === null) return;
    const entry: Entry = { hostId, containerId, series: { ...emptyStatsSeries(), window: "loading" }, live: running, stream: NOT_OPEN, fetch: new AbortController(), viewers: 1, liveSeen: false, staleTimer: undefined, version: 0 };
    // D15: subscribe first, then fetch, in the same call.
    if (running) entry.stream = this.open(hostId, containerId, (sample) => this.accept(key, entry, sample));
    this.entries.set(key, entry);
    // Defensive rejection arm: the contract never rejects.
    void this.fetchWindow(hostId, containerId, entry.fetch.signal).then(
      (outcome) => this.settle(key, entry, outcome),
      () => this.settle(key, entry, { ok: false, reason: "unavailable" }),
    );
    entry.version = this.tick();
    this.notify(key);
  }

  /** A hook stops showing the container; the last one drops it at once (🔶19 5(a)). */
  leave(hostId: string, containerId: string): void {
    const key = statsChannel(hostId, containerId);
    const entry = this.entries.get(key);
    if (entry === undefined) return;
    entry.viewers -= 1;
    if (entry.viewers <= 0) this.drop(key);
  }

  /** The provider's unmount. The instance stays usable (a StrictMode re-mount shows again). */
  releaseAll(): void {
    for (const key of [...this.entries.keys()]) this.drop(key);
  }

  private settle(key: string, entry: Entry, outcome: StatsWindowOutcome): void {
    // The result's entry has closed (an abort included): nothing changes and no one is told.
    if (this.entries.get(key) !== entry) return;
    if (!outcome.ok) {
      // Live continues; the views say so (D18).
      entry.series.window = "failed";
    } else {
      const merged = mergeWindow(entry.series, outcome.samples);
      entry.series.window = "ready";
      // D7 (a): the batch is one arrival, until the first live sample replaces the timer.
      if (entry.live && !entry.liveSeen && merged > 0) this.armStale(key, entry);
      // D7 (b): no feed, so a drawn window is never fresh (D-66); an empty one stays idle.
      if (!entry.live && entry.series.latest !== null) entry.series.stale = true;
    }
    entry.version = this.tick();
    this.notify(key);
  }

  private accept(key: string, entry: Entry, sample: Stats): void {
    if (this.entries.get(key) !== entry || !appendSample(entry.series, sample)) return;
    entry.liveSeen = true;
    // W09 D5: arrival-based, re-armed only by an accepted sample.
    this.armStale(key, entry);
    entry.version = this.tick();
    this.notify(key);
  }

  /** The entry's one stale timer: a re-arm replaces it, never stacks. */
  private armStale(key: string, entry: Entry): void {
    clearTimeout(entry.staleTimer);
    entry.staleTimer = setTimeout(() => {
      entry.staleTimer = undefined;
      if (this.entries.get(key) !== entry) return;
      entry.series.stale = true;
      entry.version = this.tick();
      this.notify(key);
    }, this.staleAfterMs);
  }

  /** Stop the stream, abort the fetch, clear the timer, and forget the entry. Idempotent. */
  private drop(key: string): void {
    const entry = this.entries.get(key);
    if (entry === undefined) return;
    entry.stream.stop();
    entry.fetch.abort();
    clearTimeout(entry.staleTimer);
    entry.staleTimer = undefined;
    this.entries.delete(key);
    this.notify(key);
  }

  private tick(): number {
    this.clock += 1;
    return this.clock;
  }

  private notify(key: string): void {
    for (const listener of [...(this.listeners.get(key) ?? [])]) listener();
  }
}
