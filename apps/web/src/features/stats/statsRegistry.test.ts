import { afterEach, describe, expect, it, vi } from "vitest";

import type { FetchWindow, StatsWindowOutcome } from "@/lib/api/statsWindow";
import { statsChannel } from "@/lib/centrifuge/channel";
import { fakeWindow } from "@/lib/centrifuge/fake";
import type { Stats } from "@/types/envelopes";

import { StatsRegistry, type OpenStats } from "./statsRegistry";

const H1 = "host_01";
const H2 = "host_02";

/** A fake `open` and a fake window sharing one log: every open, fetch and stop in order, the most ever open at once, and each stream's feed. */
function fakes(): { open: OpenStats; fetchWindow: FetchWindow; log: string[]; feed: Map<string, (sample: Stats) => void>; peak: () => number; window: ReturnType<typeof fakeWindow> } {
  const log: string[] = [];
  const feed = new Map<string, (sample: Stats) => void>();
  const window = fakeWindow();
  const name = (hostId: string, containerId: string): string => (hostId === H1 ? containerId : `${hostId}/${containerId}`);
  let live = 0;
  let peak = 0;
  const open: OpenStats = (hostId, containerId, onSample) => {
    log.push(`open ${name(hostId, containerId)}`);
    live += 1;
    peak = Math.max(peak, live);
    feed.set(name(hostId, containerId), onSample);
    let stopped = false;
    return {
      stop: () => {
        if (stopped) return;
        stopped = true;
        live -= 1;
        log.push(`stop ${name(hostId, containerId)}`);
      },
    };
  };
  const fetchWindow: FetchWindow = (hostId, containerId, signal) => {
    log.push(`fetch ${name(hostId, containerId)}`);
    return window.fetchWindow(hostId, containerId, signal);
  };
  return { open, fetchWindow, log, feed, peak: () => peak, window };
}

const sample = (containerId: string, second: number, hostId = H1): Stats => ({
  version: 1,
  type: "stats",
  hostId,
  containerId,
  timestamp: new Date(Date.parse("2026-10-18T00:00:00Z") + second * 1000).toISOString(),
  cpuPercent: second,
  memoryUsedBytes: 1,
  memoryLimitBytes: 0,
  networkRxBytesPerSecond: null,
  networkTxBytesPerSecond: null,
});

const ok = (samples: Stats[]): StatsWindowOutcome => ({ ok: true, samples, truncated: false });
const stops = (log: string[]): string[] => log.filter((line) => line.startsWith("stop"));
/** The registry settles in the fake promise's reaction; a few microtasks, no timer. */
const settled = async (): Promise<void> => {
  for (let i = 0; i < 3; i++) await Promise.resolve();
};

/** Real timers, observed: the handles armed and neither fired nor cleared yet. */
function armedTimers(): Set<unknown> {
  const armed = new Set<unknown>();
  const realSet = globalThis.setTimeout;
  const realClear = globalThis.clearTimeout;
  vi.spyOn(globalThis, "setTimeout").mockImplementation(((fn: () => void, ms?: number) => {
    const handle = realSet(() => {
      armed.delete(handle);
      fn();
    }, ms);
    armed.add(handle);
    return handle;
  }) as unknown as typeof setTimeout);
  vi.spyOn(globalThis, "clearTimeout").mockImplementation((handle) => {
    armed.delete(handle);
    realClear(handle);
  });
  return armed;
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe("StatsRegistry", () => {
  // W11-H1 (rewritten by `L1-M5-W13`, AC4) — 🔶19 5(a): no hold and no cap. The last leave stops
  // the stream and aborts the fetch at once; a second viewer shares the one entry; and the bound on
  // entries is the hooks on screen, so five on screen are five open.
  it("W11-H1 — the last leave drops at once, a second viewer shares the entry, and five on screen are five open", () => {
    const f = fakes();
    const registry = new StatsRegistry({ open: f.open, fetchWindow: f.fetchWindow });
    let told = 0;
    registry.subscribe(statsChannel(H1, "a"), () => {
      told += 1;
    });
    registry.show(H1, "a", true);
    registry.leave(H1, "a");
    expect(f.log).toEqual(["open a", "fetch a", "stop a"]);
    expect([registry.series(H1, "a"), f.window.calls[0]?.signal.aborted, told], "dropped, aborted, and told twice").toEqual([null, true, 2]);

    f.log.length = 0;
    registry.show(H1, "b", true);
    registry.show(H1, "b", true);
    registry.leave(H1, "b");
    expect(f.log, "one open and one fetch, kept by the second viewer").toEqual(["open b", "fetch b"]);
    registry.leave(H1, "b");
    expect(f.log.at(-1)).toBe("stop b");

    for (const c of ["c", "d", "e", "f", "g"]) registry.show(H1, c, true);
    expect([f.peak(), stops(f.log)], "no cap evicts anything").toEqual([5, ["stop b"]]);
    registry.releaseAll();
  });

  // W11-H2 (rewritten by `L1-M5-W13`, AC3, AC5) — D15: subscribe first, then fetch, in one call.
  // D8: not running fetches with no subscription. D21: a mode change is a leave then a show.
  // D18: the window state. D9: no Centrifugo URL is inert — no subscription and no fetch.
  it("W11-H2 — opens before it fetches, fetches alone when not running, re-creates on a mode change, and is inert with no URL", async () => {
    const f = fakes();
    const registry = new StatsRegistry({ open: f.open, fetchWindow: f.fetchWindow });
    registry.show(H1, "a", true);
    expect([f.log, registry.series(H1, "a")?.window]).toEqual([["open a", "fetch a"], "loading"]);
    registry.show(H1, "b", false);
    expect(f.log.at(-1), "no open for b").toBe("fetch b");

    registry.leave(H1, "a");
    registry.show(H1, "a", false);
    expect(f.log.slice(-2)).toEqual(["stop a", "fetch a"]);
    expect(f.window.calls.map((c) => c.signal.aborted)).toEqual([true, false, false]);

    f.window.resolve(ok([]), 1);
    f.window.resolve({ ok: false, reason: "unavailable" }, 2);
    await settled();
    expect([registry.series(H1, "b")?.window, registry.series(H1, "a")?.window]).toEqual(["ready", "failed"]);
    registry.releaseAll();

    const inert = fakes();
    const none = new StatsRegistry({ open: null, fetchWindow: inert.fetchWindow });
    none.show(H1, "a", true);
    none.show(H1, "b", false);
    expect([inert.log, none.series(H1, "a"), none.series(H1, "b")]).toEqual([[], null, null]);
  });

  // W11-H3 (rewritten by `L1-M5-W13`, AC4) — invariant 9's browser analogue: keys are
  // `statsChannel(host, container)`, so the same id under two hosts is two entries, each with its
  // own stream, fetch and listeners; one host's pending or failed fetch never touches the other.
  it("W11-H3 — one container id under two hosts is two entries; each host's fetch settles only its own", async () => {
    const f = fakes();
    const registry = new StatsRegistry({ open: f.open, fetchWindow: f.fetchWindow });
    let other = 0;
    registry.subscribe(statsChannel(H2, "a"), () => {
      other += 1;
    });
    registry.show(H1, "a", true);
    registry.show(H2, "a", true);
    expect(f.log).toEqual(["open a", "fetch a", `open ${H2}/a`, `fetch ${H2}/a`]);

    const before = other;
    f.window.resolve(ok([sample("a", 1), sample("a", 2)]), 0);
    await settled();
    expect([registry.series(H1, "a")?.memory.times.length, registry.series(H1, "a")?.window, registry.series(H2, "a")?.window]).toEqual([2, "ready", "loading"]);
    expect(other, "host_01's window never notifies host_02's key").toBe(before);

    const version = registry.version(statsChannel(H1, "a"));
    f.window.resolve({ ok: false, reason: "busy" }, 1);
    await settled();
    expect([registry.series(H2, "a")?.window, registry.series(H1, "a")?.window, registry.version(statsChannel(H1, "a"))]).toEqual(["failed", "ready", version]);

    registry.leave(H1, "a");
    expect(stops(f.log)).toEqual(["stop a"]);
    expect(f.window.calls.map((c) => c.signal.aborted)).toEqual([true, false]);
    registry.releaseAll();
  });

  // W11-H4 (rewritten by `L1-M5-W13`, AC4) — invariant 5 on teardown: `releaseAll` stops every
  // stream, aborts every fetch and clears every timer, after which nothing fires; a late result for
  // a closed entry changes nothing and tells no one; the instance opens again (a StrictMode re-mount).
  it("W11-H4 — releaseAll stops, aborts and clears everything; a late result for a closed entry is dropped; the instance opens again", async () => {
    const armed = armedTimers();
    const f = fakes();
    const registry = new StatsRegistry({ open: f.open, fetchWindow: f.fetchWindow, staleAfterMs: 40 });
    registry.show(H1, "a", true);
    f.feed.get("a")?.(sample("a", 1));
    registry.show(H1, "b", false);
    registry.show(H1, "c", true);
    expect(armed.size, "one stale timer").toBe(1);
    let calls = 0;
    for (const c of ["a", "b", "c"])
      registry.subscribe(statsChannel(H1, c), () => {
        calls += 1;
      });
    registry.releaseAll();
    expect([stops(f.log).length, f.window.calls.filter((c) => c.signal.aborted).length, armed.size]).toEqual([2, 3, 0]);
    const after = calls;
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(calls, "nothing fires after teardown").toBe(after);

    const late = fakes();
    const again = new StatsRegistry({ open: late.open, fetchWindow: late.fetchWindow });
    again.show(H1, "a", true);
    again.leave(H1, "a");
    again.show(H1, "a", true);
    let told = 0;
    again.subscribe(statsChannel(H1, "a"), () => {
      told += 1;
    });
    late.window.resolve(ok([sample("a", 1)]), 0);
    await settled();
    expect([again.series(H1, "a")?.memory.times.length, again.series(H1, "a")?.window, told], "the closed entry's result").toEqual([0, "loading", 0]);
    late.window.resolve(ok([sample("a", 1)]), 1);
    await settled();
    expect([again.series(H1, "a")?.memory.times.length, again.series(H1, "a")?.window, told]).toEqual([1, "ready", 1]);
    again.releaseAll();

    registry.show(H1, "a", true);
    expect(f.log.slice(-2)).toEqual(["open a", "fetch a"]);
    registry.releaseAll();
  });

  // W13-H1 (AC5) — D7 and D-66, stale is shown, never zero: (a) a window that lands first on a
  // subscribed entry is one arrival and arms the one timer; (b) a merge never clears, re-arms or
  // extends a timer a live sample armed, and never un-stales; (c) a fetch-only window reads stale at
  // once and arms nothing, while an empty one stays idle.
  it("W13-H1 — a window first arms the one stale timer; it never touches a live-armed one; fetch-only reads stale at once", async () => {
    const armed = armedTimers();
    const f = fakes();
    const registry = new StatsRegistry({ open: f.open, fetchWindow: f.fetchWindow, staleAfterMs: 40 });

    registry.show(H1, "a", true);
    f.window.resolve(ok([sample("a", 1), sample("a", 2)]), 0);
    await settled();
    expect([registry.series(H1, "a")?.stale, armed.size], "(a) fresh, one timer").toEqual([false, 1]);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(registry.series(H1, "a")?.stale, "(a) the batch goes stale like a sample").toBe(true);

    const slow = new StatsRegistry({ open: f.open, fetchWindow: f.fetchWindow, staleAfterMs: 60_000 });
    slow.show(H1, "b", true);
    f.feed.get("b")?.(sample("b", 10));
    const live = [...armed];
    f.window.resolve(ok([sample("b", 1), sample("b", 2)]), 1);
    await settled();
    expect([[...armed], slow.series(H1, "b")?.memory.times.length], "(b) the live timer, untouched").toEqual([live, 3]);
    slow.releaseAll();

    registry.show(H1, "c", true);
    f.feed.get("c")?.(sample("c", 10));
    await new Promise((resolve) => setTimeout(resolve, 100));
    f.window.resolve(ok([sample("c", 1)]), 2);
    await settled();
    expect([registry.series(H1, "c")?.stale, registry.series(H1, "c")?.memory.times.length, armed.size], "(b) live, stale, then the window").toEqual([true, 2, 0]);

    registry.show(H1, "d", false);
    registry.show(H1, "e", false);
    f.window.resolve(ok([sample("d", 1)]), 3);
    f.window.resolve(ok([]), 4);
    await settled();
    const d = registry.series(H1, "d");
    const e = registry.series(H1, "e");
    expect([d?.stale, d?.latest?.cpuPercent, e?.latest, e?.stale, e?.window, armed.size], "(c)").toEqual([true, 1, null, false, "ready", 0]);
    registry.releaseAll();
  });
});
