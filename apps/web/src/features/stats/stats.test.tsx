import { act, fireEvent, render } from "@testing-library/react";
import { StrictMode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { FetchWindow, StatsWindowOutcome } from "@/lib/api/statsWindow";
import type { Container } from "@/lib/api/types";
import { statsChannel } from "@/lib/centrifuge/channel";
import { type FakeCentrifuge, fakeClientFactory, fakeWindow, only } from "@/lib/centrifuge/fake";
import type { Stats } from "@/types/envelopes";
import { xAtTime } from "@/ui/charts";

import { appendSample, emptyStatsSeries, mergeWindow, STRIP_WINDOW_MS, type StatsSeries } from "./series";
import { StatsStrip, StatsTab, useStats } from "./stats";
import { StatsProvider } from "./StatsProvider";
import { DEFAULT_LIVE_RANGE } from "./statsRange";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);
const URL = "ws://127.0.0.1:8000/connection/websocket";
const MiB = 1024 ** 2;
const GiB = 1024 ** 3;
/** Sample *n* is stamped this plus *n* seconds. */
const EPOCH = Date.parse("2026-09-22T05:07:00Z");
const at = (...seconds: number[]): number[] => seconds.map((t) => EPOCH + t * 1000);

const ROW: Container = { containerId: CONTAINER, name: "web", image: "nginx:1.27", state: "running", status: "Up 2 minutes", createdAt: null };

function sample(second: number, fields: Partial<Stats> = {}): Stats {
  return {
    version: 1,
    type: "stats",
    hostId: HOST,
    containerId: CONTAINER,
    timestamp: new Date(EPOCH + second * 1000).toISOString(),
    cpuPercent: 12.5,
    memoryUsedBytes: 256 * MiB,
    memoryLimitBytes: GiB,
    networkRxBytesPerSecond: 2048,
    networkTxBytesPerSecond: 512,
    ...fields,
  };
}

type SurfaceProps = { containerId?: string; onScreen?: boolean; running?: boolean; view?: "strip" | "tab"; onRender?: (containerId: string, series: StatsSeries) => void };

/** The route's shape: one hook, and the surface that draws it. */
function Surface({ containerId = CONTAINER, onScreen = true, running = true, view = "strip", onRender }: SurfaceProps): React.JSX.Element {
  const series = useStats(HOST, containerId, { onScreen, running });
  onRender?.(containerId, series);
  // The row follows `running`, as `ContainerPage` passes its live `current` (the W13 D18 copy reads it).
  const row: Container = running ? ROW : { ...ROW, state: "exited" };
  return view === "strip" ? <StatsStrip series={series} container={row} /> : <StatsTab series={series} container={row} hostId={HOST} range={DEFAULT_LIVE_RANGE} onRange={() => undefined} />;
}

/** Never settles: the window stays `loading` unless a case passes its own `fakeWindow()` (W13 D11, §7 F2). */
const NEVER: FetchWindow = () => new Promise(() => undefined);

/** The one owner around the surface, as `AppShell` mounts it; its seams are read once, at mount. */
function Harness({ createClient, staleAfterMs, fetchWindow = NEVER, ...surface }: SurfaceProps & { createClient: ReturnType<typeof fakeClientFactory>["createClient"]; staleAfterMs?: number; fetchWindow?: FetchWindow }): React.JSX.Element {
  return (
    <StatsProvider centrifugoUrl={URL} createClient={createClient} staleAfterMs={staleAfterMs} fetchWindow={fetchWindow}>
      <Surface {...surface} />
    </StatsProvider>
  );
}

const tiles = (host: HTMLElement): HTMLElement[] => [...host.querySelectorAll<HTMLElement>(".stats .stat")];
const values = (host: HTMLElement): string[] => tiles(host).map((t) => t.querySelector(".stat__value")?.textContent?.trim() ?? "");
const staleFlags = (host: HTMLElement): (string | null)[] => tiles(host).map((t) => t.getAttribute("data-stale"));
const headlines = (host: HTMLElement): string[] => [...host.querySelectorAll(".chartcard__value")].map((el) => el.textContent?.trim() ?? "");
/** The live `stats:` client a factory built for `containerId` — logs clients are never counted. */
const statsClients = (clients: FakeCentrifuge[], containerId = CONTAINER): FakeCentrifuge[] => clients.filter((c) => c.subscriptions[0]?.channel === statsChannel(HOST, containerId));
/** The CPU sparkline's line, drawn only once a width is stubbed (spec §7 F6). */
const cpuLine = (host: HTMLElement): string => tiles(host)[0]?.querySelector('svg path[fill="none"]')?.getAttribute("d") ?? "";
const subpaths = (d: string): number => d.split("M").length - 1;
/** jsdom has no layout (F6): a width on every element makes `useWidth` non-zero, so the charts draw. */
const stubWidth = (px: number): void => {
  Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => px });
};

function publish(client: FakeCentrifuge, data: Stats): void {
  act(() => client.sub.emit("publication", { channel: client.sub.channel, data }));
}

const wait = async (ms: number): Promise<void> => {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, ms));
  });
};

const ok = (samples: Stats[]): StatsWindowOutcome => ({ ok: true, samples, truncated: false });
/** Settle the latest window call inside `act` (§7 F5). */
const settle = async (w: ReturnType<typeof fakeWindow>, outcome: StatsWindowOutcome): Promise<void> => {
  await act(async () => {
    w.resolve(outcome);
  });
};
/** The window caption's state and text, or `[null, null]` when none is shown (D18). */
const note = (host: HTMLElement): [string | null, string | null] => {
  const el = host.querySelector('[data-testid="stats-window"]');
  return [el?.getAttribute("data-state") ?? null, el?.textContent ?? null];
};

beforeEach(() => {
  // jsdom has no ResizeObserver and the charts construct one (§7 G1); widths stay 0, so no SVG.
  vi.stubGlobal("ResizeObserver", class { observe(): void {} unobserve(): void {} disconnect(): void {} });
  vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "");
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
});

describe("appendSample", () => {
  // S5 (MVP-M4-W09 T5, AC3) — a `null` rate adds no point: never 0, never carried forward, and
  // each chart keeps its own time base so hover pairs every value with its own instant (D6).
  it("S5 — a null field adds no point, and every track keeps times and values aligned", () => {
    const series = emptyStatsSeries();
    const nulls = { cpuPercent: null, networkRxBytesPerSecond: null, networkTxBytesPerSecond: null };
    const s3 = sample(3, { networkRxBytesPerSecond: null, networkTxBytesPerSecond: 3 * MiB });
    expect([appendSample(series, sample(1, nulls)), appendSample(series, sample(2)), appendSample(series, s3)]).toEqual([true, true, true]);

    expect(series.cpu.values).toEqual([12.5, 12.5]);
    expect(series.memory.values).toHaveLength(3);
    expect(series.network.times).toEqual([EPOCH + 2000]);
    expect(series.cpu.times).toEqual([EPOCH + 2000, EPOCH + 3000]);
    expect(series.network.rx).toEqual([2048]);
    expect(series.network.tx).toEqual([512]);
    expect([...series.cpu.values, ...series.network.rx, ...series.network.tx], "no zero stands in for a null").not.toContain(0);
    expect(series.latest).toBe(s3);
    expect(series.units.tx, "a present rate sets its unit even when the pair is incomplete").toBe(2);
  });

  // S6 (MVP-M4-W09 T6; rewritten by `L1-M5-W11`, AC6) — supersede by timestamp (D7): a late old
  // sample, or one instant spelled twice (`RFC3339Nano` trims zeros), must not overwrite the newer
  // one. Invariant 5 (🔶18, D4): every track keeps 5 min by age, then at most 600, aligned.
  it("S6 — an older or same-instant sample is ignored; every track keeps 5 min by age and at most 600, aligned", () => {
    const series = emptyStatsSeries();
    const newest = { ...sample(10), timestamp: "2026-09-22T05:07:10.100Z" };
    appendSample(series, newest);
    expect(appendSample(series, sample(9)), "older").toBe(false);
    expect(appendSample(series, { ...newest, timestamp: "2026-09-22T05:07:10.1Z", cpuPercent: 99 }), "the same instant respelled").toBe(false);
    expect(series.latest).toBe(newest);
    expect(series.cpu.values).toEqual([12.5]);

    const fill = (count: number, stepMs: number, fields: (i: number) => Partial<Stats> = () => ({})): StatsSeries => {
      const s = emptyStatsSeries();
      for (let i = 1; i <= count; i++) appendSample(s, { ...sample(0, fields(i)), timestamp: new Date(EPOCH + i * stepMs).toISOString() });
      return s;
    };
    const rows = [
      { why: "1 s cadence for 400 s", s: fill(400, 1000), lengths: [301, 301, 301], oldest: EPOCH + 100_000 },
      { why: "250 ms cadence for 200 s", s: fill(800, 250), lengths: [600, 600, 600], oldest: EPOCH + 201 * 250 },
      { why: "CPU null for the last 310 s", s: fill(410, 1000, (i) => (i > 100 ? { cpuPercent: null } : {})), lengths: [0, 301, 301], oldest: EPOCH + 110_000 },
    ];
    for (const { why, s, lengths, oldest } of rows) {
      expect([s.cpu.times.length, s.memory.times.length, s.network.times.length], why).toEqual(lengths);
      expect([s.cpu.values.length, s.memory.values.length, s.network.rx.length, s.network.tx.length], `${why}: aligned`).toEqual([lengths[0], lengths[1], lengths[2], lengths[2]]);
      expect(s.memory.times[0], `${why}: the oldest kept`).toBe(oldest);
    }
  });
});

describe("mergeWindow (L1-M5-W13, 🔶19)", () => {
  const tracks = (s: StatsSeries): number[][] => [s.cpu.times, s.memory.times, s.network.times];
  const aligned = (s: StatsSeries): boolean => s.cpu.times.length === s.cpu.values.length && s.memory.times.length === s.memory.values.length && s.network.times.length === s.network.rx.length && s.network.times.length === s.network.tx.length;

  // W13-S1 (AC3; D16, arch §40) — order and overlap: only samples strictly older than the oldest
  // held are taken, in the agent's order, so a window overlapping live samples adds no duplicate and
  // replays nothing live missed; timestamps are parsed, never string-compared (B15 H1).
  it("W13-S1 — merges only what is older than the oldest held, in the agent's order, dropping duplicates, out-of-order and bad elements", () => {
    const live = emptyStatsSeries();
    const t5 = sample(5);
    appendSample(live, sample(4));
    appendSample(live, t5);
    // `…04.000000000Z` sorts before `…04.000Z` as a string, and is the same instant parsed.
    const nano4 = { ...sample(4), timestamp: "2026-09-22T05:07:04.000000000Z" };
    const rows = [
      { why: "into an empty series", s: emptyStatsSeries(), window: [1, 2, 3, 4, 5].map((t) => sample(t)), merged: 5, times: at(1, 2, 3, 4, 5), latest: sample(5).timestamp },
      { why: "after live t4, t5", s: live, window: [sample(1), sample(2), sample(3), nano4, sample(5), sample(6)], merged: 3, times: at(1, 2, 3, 4, 5), latest: t5.timestamp },
      { why: "out of order and unparseable", s: emptyStatsSeries(), window: [sample(1), sample(3), sample(2), { ...sample(2.5), timestamp: "not a time" }, sample(4)], merged: 3, times: at(1, 3, 4), latest: sample(4).timestamp },
    ];
    for (const row of rows) {
      expect(mergeWindow(row.s, row.window), row.why).toBe(row.merged);
      expect(tracks(row.s), row.why).toEqual([row.times, row.times, row.times]);
      expect([row.s.latest?.timestamp, aligned(row.s)], row.why).toEqual([row.latest, true]);
    }
    expect(live.latest, "live keeps `latest`").toBe(t5);
  });

  // W13-S2 (AC3; D17, W09 D6, invariant 5) — a rate-less first window sample (A05 H2) adds no rate
  // point and no zero; the sticky units re-fold over the combined order; and the age-then-`KEEP`
  // retention re-runs over the merged tracks.
  it("W13-S2 — a null adds no point, units re-fold over the combined order, and retention re-runs after the merge", () => {
    const nulls = emptyStatsSeries();
    mergeWindow(nulls, [sample(1, { cpuPercent: null, networkRxBytesPerSecond: null, networkTxBytesPerSecond: null }), sample(2)]);
    expect(tracks(nulls)).toEqual([at(2), at(1, 2), at(2)]);
    expect([...nulls.cpu.values, ...nulls.network.rx, ...nulls.network.tx], "no zero stands in for a null").not.toContain(0);

    const units = emptyStatsSeries();
    appendSample(units, sample(10, { memoryUsedBytes: 0.95 * GiB }));
    expect(units.units.memory, "0.95 GiB alone reads in MB").toBe(2);
    mergeWindow(units, [sample(1, { memoryUsedBytes: 2 * GiB })]);
    expect(units.units.memory, "after 2 GiB first, the sticky unit holds GB").toBe(3);

    const ms = (t: number): Stats => ({ ...sample(0), timestamp: new Date(EPOCH + t).toISOString() });
    const range = (from: number, to: number, step: number): number[] => Array.from({ length: Math.floor((to - from) / step) + 1 }, (_, i) => from + i * step);
    const rows = [
      // Age keeps ≥ 10 s, then `KEEP` the newest 600.
      { why: "600 at 0.5 s plus 20 live", window: range(500, 300_000, 500), live: range(300_500, 310_000, 500), length: 600, first: EPOCH + 10_500, newest: EPOCH + 310_000 },
      // Only the 300 s before the newest survive the merge, not the window's own 300 s.
      { why: "400 s at 1 s plus 10 live", window: range(0, 399_000, 1000), live: range(400_000, 409_000, 1000), length: 301, first: EPOCH + 109_000, newest: EPOCH + 409_000 },
    ];
    for (const row of rows) {
      const s = emptyStatsSeries();
      for (const t of row.live) appendSample(s, ms(t));
      mergeWindow(s, row.window.map(ms));
      expect(tracks(s).map((t) => [t.length, t[0], t.at(-1)]), row.why).toEqual(Array.from({ length: 3 }, () => [row.length, row.first, row.newest]));
      expect(aligned(s), row.why).toBe(true);
    }
  });
});

describe("the stats strip", () => {
  // S7 (MVP-M4-W09 T7, AC1, AC2, AC3) — end to end through the hook and the fake: every tile is the
  // envelope's own field, formatted and nothing else. A and B are 3 s apart with different
  // counters, so a rate the browser derived over time could not produce B's literal strings. A
  // `null` rate reads `— stale`, never 0, while memory — never null — stays fresh.
  it("S7 — tiles render the envelope's fields, idle before a sample and stale on a null, never zero", () => {
    const factory = fakeClientFactory();
    const { container } = render(<Harness createClient={factory.createClient} />);
    expect(values(container)).toEqual(["—", "—", "—", "—"]);
    expect(tiles(container).every((t) => t.classList.contains("is-idle"))).toBe(true);
    expect(staleFlags(container)).toEqual([null, null, null, null]);

    const [client] = statsClients(factory.clients);
    if (client === undefined) throw new Error("no stats client");
    publish(client, sample(0));
    expect(values(container)).toEqual(["12.5%", "256 MB of 1 GB", "2.0 KB/s", "512 B/s"]);
    publish(client, sample(3, { cpuPercent: 40, memoryUsedBytes: 300 * MiB, networkRxBytesPerSecond: 4096, networkTxBytesPerSecond: 1024 }));
    expect(values(container)).toEqual(["40.0%", "300 MB of 1 GB", "4.0 KB/s", "1.0 KB/s"]);
    expect(tiles(container).some((t) => t.classList.contains("is-idle"))).toBe(false);

    publish(client, sample(4, { cpuPercent: null, memoryUsedBytes: 310 * MiB, networkRxBytesPerSecond: null, networkTxBytesPerSecond: null }));
    const [cpu, memory, rx, tx] = values(container);
    for (const text of [cpu, rx, tx]) expect(text).toBe("— stale");
    expect(memory).toBe("310 MB of 1 GB");
    expect(staleFlags(container)).toEqual(["true", null, "true", "true"]);
  });

  // S8 (MVP-M4-W09 T8, AC1, AC3) — "a paused stats stream renders as stale rather than zero". No
  // producer announces a paused stats stream, so silence is the signal (D5): real timers, a 40 ms
  // threshold. Idle is not stale — a subscription with no sample yet has nothing to be stale about.
  it("S8 — silence after a sample turns every tile stale with no meter, and the next sample restores them", async () => {
    const factory = fakeClientFactory();
    const { container } = render(<Harness createClient={factory.createClient} staleAfterMs={40} />);
    await wait(120);
    expect(staleFlags(container), "idle is not stale").toEqual([null, null, null, null]);
    expect(container.textContent).not.toContain("stale");

    const [client] = statsClients(factory.clients);
    if (client === undefined) throw new Error("no stats client");
    publish(client, sample(1));
    expect(container.querySelector('[role="meter"]')).not.toBeNull();
    await wait(120);
    expect(staleFlags(container)).toEqual(["true", "true", "true", "true"]);
    expect(values(container)).toEqual(["— stale", "— stale", "— stale", "— stale"]);
    expect(container.querySelector('[role="meter"]'), "a stale meter would read as current").toBeNull();

    publish(client, sample(2));
    expect(staleFlags(container)).toEqual([null, null, null, null]);
    expect(values(container)[0]).toBe("12.5%");
  });

  // S10 (MVP-M4-W09 T10; rewritten by `L1-M5-W11`; rewritten by `L1-M5-W13`, AC4, AC5) — 🔶19
  // 5(a): nothing opens until stats are on screen; on screen opens one client and one window fetch;
  // leaving closes the client in order and aborts the fetch at once (no hold); not running fetches
  // with no client (D8). StrictMode's double mount must leave exactly one live client and one live fetch (F6).
  it("S10 — opens and fetches when shown, closes and aborts at once on leave, fetches alone when not running, and leaves one of each under StrictMode", () => {
    const factory = fakeClientFactory();
    const w = fakeWindow();
    const { container, rerender } = render(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} onScreen={false} />);
    expect([factory.clients.length, w.calls.length]).toEqual([0, 0]);

    rerender(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} />);
    const client = only(statsClients(factory.clients));
    expect(w.calls).toHaveLength(1);
    publish(client, sample(1));
    expect(values(container)[0]).toBe("12.5%");

    rerender(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} onScreen={false} />);
    expect(client.trace.slice(-3), "leaving closes at once").toEqual(["unsubscribe", "removeSubscription", "disconnect"]);
    expect(w.calls[0]?.signal.aborted, "…and aborts the fetch").toBe(true);
    expect(values(container)).toEqual(["—", "—", "—", "—"]);

    rerender(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} running={false} />);
    expect([factory.clients.length, w.calls.length], "not running: a fetch and no client").toEqual([1, 2]);
    expect(container.textContent).not.toContain("stale");

    const strict = fakeClientFactory();
    const sw = fakeWindow();
    render(
      <StrictMode>
        <Harness createClient={strict.createClient} fetchWindow={sw.fetchWindow} />
      </StrictMode>,
    );
    expect(strict.clients.filter((c) => c.disconnectCalls === 0)).toHaveLength(1);
    expect(sw.calls.filter((c) => !c.signal.aborted)).toHaveLength(1);
  });

  // W11-S2 (rewritten by `L1-M5-W13`, AC1, AC4) — 🔶19 5(a): leaving closes A's client in order at
  // once, and a return is a fresh open — a new client and a new fetch — whose window renders fresh
  // on the render after it settles, not idle (the merge is one arrival, D7).
  it("W11-S2 — leaving closes A at once; a return opens a new client and fetch, and its window renders fresh", async () => {
    const factory = fakeClientFactory();
    const w = fakeWindow();
    const { container, rerender } = render(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} />);
    const a = only(statsClients(factory.clients));
    await settle(w, ok([1, 2, 3].map((t) => sample(t, { cpuPercent: t * 10 }))));
    publish(a, sample(4, { cpuPercent: 40 }));
    expect(values(container)[0]).toBe("40.0%");

    rerender(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} onScreen={false} />);
    expect(a.trace.slice(-3)).toEqual(["unsubscribe", "removeSubscription", "disconnect"]);

    rerender(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} />);
    expect([statsClients(factory.clients).length, w.calls.length], "a new client and a new fetch").toEqual([2, 2]);
    expect(values(container), "loading reads idle").toEqual(["—", "—", "—", "—"]);
    await settle(w, ok([1, 2, 3, 4, 5].map((t) => sample(t, { cpuPercent: t * 10 }))));
    expect([values(container)[0], staleFlags(container)]).toEqual(["50.0%", [null, null, null, null]]);
  });

  // W11-S3 (AC1, AC7) — by time through the strip: a gap over `STALE_AFTER_MS` breaks the line and
  // exactly 5 s does not; samples stamped an hour ahead of the browser clock still end at the
  // right edge, because the edge is the newest sample, never `Date.now()`.
  it("W11-S3 — a gap over 5 s breaks the strip's line, exactly 5 s does not, and the newest sample sits at the right edge", () => {
    stubWidth(200);
    const ahead = Date.now() + 3_600_000;
    for (const row of [
      { why: "a 5 s gap", seconds: [1, 2, 3, 8, 9], lines: 1 },
      { why: "a 6 s gap", seconds: [1, 2, 3, 9, 10], lines: 2 },
    ]) {
      const factory = fakeClientFactory();
      const { container, unmount } = render(<Harness createClient={factory.createClient} />);
      const client = only(statsClients(factory.clients));
      for (const s of row.seconds) publish(client, { ...sample(s), timestamp: new Date(ahead + s * 1000).toISOString() });
      expect(subpaths(cpuLine(container)), row.why).toBe(row.lines);
      expect(tiles(container)[0]?.querySelector("svg circle")?.getAttribute("cx"), `${row.why}: the end dot`).toBe("195");
      unmount();
    }
  });
});

describe("the stats window on open (L1-M5-W13, 🔶19)", () => {
  // W13-S3 (AC1, AC3) — the card's "a first open and a reload both show the window": the window
  // draws at once (a rate-less first sample adds no CPU point), hover reads a fetched sample, live
  // samples continue with no duplicate and no break at the seam, and a fresh provider — a reload or
  // a new tab — fetches and draws the same window again, with nothing stored in the browser.
  it("W13-S3 — a first open draws the window with hover; live continues with no duplicate and no break; a reload draws it again", async () => {
    stubWidth(200);
    const window5 = [sample(1, { cpuPercent: null, networkRxBytesPerSecond: null, networkTxBytesPerSecond: null }), ...[2, 3, 4, 5].map((t) => sample(t, { cpuPercent: t * 10 }))];
    let seen = emptyStatsSeries();
    const onRender = (_: string, s: StatsSeries): void => {
      seen = s;
    };
    const factory = fakeClientFactory();
    const w = fakeWindow();
    const { container, unmount } = render(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} onRender={onRender} />);
    await settle(w, ok(window5));
    expect([values(container)[0], seen.cpu.times, subpaths(cpuLine(container))], "drawn at once").toEqual(["50.0%", at(2, 3, 4, 5), 1]);

    const svg = tiles(container)[0]?.querySelector<SVGSVGElement>(".chart svg");
    if (svg === null || svg === undefined) throw new Error("the CPU tile drew no sparkline");
    fireEvent.mouseMove(svg, { clientX: xAtTime(EPOCH + 3000, EPOCH + 5000, STRIP_WINDOW_MS, 5, 190) });
    const tip = container.querySelector(".stats .chart__tip");
    expect([tip?.firstElementChild?.textContent, tip?.querySelector("b")?.textContent], "hover over a fetched sample").toEqual([new Date(EPOCH + 3000).toLocaleTimeString(), "30.0%"]);
    fireEvent.mouseLeave(svg);

    const client = only(statsClients(factory.clients));
    publish(client, sample(5, { cpuPercent: 99 }));
    publish(client, sample(6, { cpuPercent: 60 }));
    expect([seen.memory.times, subpaths(cpuLine(container)), values(container)[0]], "no duplicate, no break").toEqual([at(1, 2, 3, 4, 5, 6), 1, "60.0%"]);
    unmount();

    const reload = fakeClientFactory();
    const w2 = fakeWindow();
    const again = render(<Harness createClient={reload.createClient} fetchWindow={w2.fetchWindow} onRender={onRender} />);
    expect(w2.calls, "a reload fetches again").toHaveLength(1);
    await settle(w2, ok(window5));
    expect([seen.memory.times, subpaths(cpuLine(again.container)), localStorage.length]).toEqual([at(1, 2, 3, 4, 5), 1, 0]);
  });

  // W13-S4 (AC1, AC6; D18) — the card's loading and failed states, in the strip and the tab: the
  // caption names no cause, promises live samples only for a running container, and live samples
  // still render after a failure; an empty window is `ready`, with no caption and idle tiles.
  it("W13-S4 — loading and failed captions in the strip and the tab, live continues after a failure, and an empty window shows none", async () => {
    const LOADING = "Loading the last 5 minutes…";
    const FAILED = "The last 5 minutes could not be loaded";
    for (const view of ["strip", "tab"] as const) {
      const factory = fakeClientFactory();
      const w = fakeWindow();
      const { container, unmount } = render(<Harness createClient={factory.createClient} fetchWindow={w.fetchWindow} view={view} />);
      expect(note(container), view).toEqual(["loading", LOADING]);
      await settle(w, { ok: false, reason: "busy" });
      expect(note(container), view).toEqual(["failed", `${FAILED} · new samples appear as they arrive`]);
      publish(only(statsClients(factory.clients)), sample(1));
      expect((view === "strip" ? values(container) : headlines(container))[0], `${view}: live continues`).toBe("12.5%");
      if (view === "strip") expect(container.querySelector(".stats > .stats__note:last-child"), "a full-width last row, not a tile").not.toBeNull();
      else expect(container.querySelector("h2 + p")?.textContent, "the tab says where the 5 minutes come from").toBe("The last 5 minutes come from the agent on this container's host, and live samples continue on the right. A reload or a new tab shows them again, and an agent restart empties them. Longer ranges read the history recorded on the server.");
      unmount();
    }

    const stopped = fakeWindow();
    const s = render(<Harness createClient={fakeClientFactory().createClient} fetchWindow={stopped.fetchWindow} running={false} />);
    await settle(stopped, { ok: false, reason: "unavailable" });
    expect(note(s.container), "no live clause when not running").toEqual(["failed", FAILED]);
    s.unmount();

    const empty = fakeWindow();
    const e = render(<Harness createClient={fakeClientFactory().createClient} fetchWindow={empty.fetchWindow} />);
    await settle(empty, ok([]));
    expect([note(e.container), values(e.container), staleFlags(e.container)], "starts empty").toEqual([[null, null], ["—", "—", "—", "—"], [null, null, null, null]]);
  });
});

describe("the stats strip's hover (L1-M5-W12, 🔶18)", () => {
  /** Width 200 → pad 5, plot 190 (spec §7 G3); sample 1 of seconds 1–3, ending at sample 3. */
  const HOVER_X = xAtTime(EPOCH + 1000, EPOCH + 3000, STRIP_WINDOW_MS, 5, 190);
  const KiB = 1024;

  /** Seconds 1–3; each tile's sticky unit ends a step above sample 1's natural one (tx stays in B/s). */
  function hoverStrip(): HTMLElement {
    stubWidth(200);
    const factory = fakeClientFactory();
    const { container } = render(<Harness createClient={factory.createClient} />);
    const client = only(statsClients(factory.clients));
    const rows: [number, number, number][] = [
      [3.457, 512 * MiB, 512 * KiB],
      [50, 2 * GiB, 2 * MiB],
      [40, 1.5 * GiB, 1.5 * MiB],
    ];
    rows.forEach(([cpuPercent, memoryUsedBytes, networkRxBytesPerSecond], i) => publish(client, sample(i + 1, { cpuPercent, memoryUsedBytes, memoryLimitBytes: 4 * GiB, networkRxBytesPerSecond })));
    return container;
  }
  const svgOf = (host: HTMLElement, k: number): SVGSVGElement => {
    const svg = tiles(host)[k]?.querySelector<SVGSVGElement>(".chart svg");
    if (svg === null || svg === undefined) throw new Error(`tile ${String(k)} drew no sparkline`);
    return svg;
  };

  // W12-S1 (AC1, AC2) — card case 1: a hovered sample's own time, and its value through the
  // tile's own formatter in the tile's current unit — 0.5 GB under a GB tile, never 512 MB.
  it("W12-S1 — hovering a tile's sparkline shows that sample's time and its value in the tile's unit", () => {
    const container = hoverStrip();
    const rows = [
      { tile: "CPU", text: "3.46%" },
      { tile: "Memory", text: "0.5 GB" },
      { tile: "Network in", text: "0.5 MB/s" },
      { tile: "Network out", text: "512 B/s" },
    ];
    rows.forEach((row, k) => {
      const svg = svgOf(container, k);
      fireEvent.mouseMove(svg, { clientX: HOVER_X });
      const tips = container.querySelectorAll(".stats .chart__tip");
      expect(tips, row.tile).toHaveLength(1);
      expect(tips[0]?.parentElement, `${row.tile}: in its own chart`).toBe(tiles(container)[k]?.querySelector(".chart"));
      expect(tips[0]?.firstElementChild?.textContent, `${row.tile}: time`).toBe(new Date(EPOCH + 1000).toLocaleTimeString());
      expect(tips[0]?.querySelector("b")?.textContent, `${row.tile}: value`).toBe(row.text);
      expect([svg.querySelectorAll("line").length, svg.querySelectorAll("circle").length], `${row.tile}: one line, one dot`).toEqual([1, 1]);
      expect(Number(svg.querySelector("circle")?.getAttribute("cx")).toFixed(1), `${row.tile}: the dot at the sample`).toBe(HOVER_X.toFixed(1));
      expect(values(container), `${row.tile}: tiles keep the latest`).toEqual(["40.0%", "1.5 GB of 4 GB", "1.5 MB/s", "512 B/s"]);
      fireEvent.mouseLeave(svg);
    });
  });

  // W12-S2 (AC1, AC3) — card case 2: leaving restores the exact non-hover drawing.
  it("W12-S2 — leaving the chart hides the tip and the line and brings the end dot back", () => {
    const container = hoverStrip();
    const svg = svgOf(container, 1);
    fireEvent.mouseMove(svg, { clientX: HOVER_X });
    expect(container.querySelector(".stats .chart__tip")).not.toBeNull();
    fireEvent.mouseLeave(svg);
    expect(container.querySelector(".stats .chart__tip")).toBeNull();
    expect(svg.querySelector("line")).toBeNull();
    expect([...svg.querySelectorAll("circle")].map((c) => c.getAttribute("cx"))).toEqual(["195"]);
  });

  // W12-S3 (AC1, AC4) — card case 3: while any tile is hovered, no tile's label, value, foot, child
  // count or line moves; the tip is the one new child, of the hovered chart, positioned by CSS only.
  it("W12-S3 — hovering changes no tile's value or layout, and the tip is the hovered chart's only new child", () => {
    const container = hoverStrip();
    const snapshot = (): unknown[] =>
      tiles(container).map((t) => [
        ...[".stat__label", ".stat__value", ".stat__foot"].map((sel) => t.querySelector(sel)?.outerHTML ?? null),
        t.children.length,
        t.querySelector('.chart svg path[fill="none"]')?.getAttribute("d"),
      ]);
    const before = snapshot();
    for (let k = 0; k < 4; k++) {
      const chart = tiles(container)[k]?.querySelector(".chart");
      expect(chart?.children.length).toBe(1);
      fireEvent.mouseMove(svgOf(container, k), { clientX: HOVER_X });
      expect(snapshot(), `hovering tile ${String(k)}`).toEqual(before);
      const tip = chart?.lastElementChild;
      expect([chart?.children.length, tip?.getAttribute("class"), tip?.getAttribute("style")], `tile ${String(k)}'s tip`).toEqual([2, "chart__tip chart__tip--below", null]);
      fireEvent.mouseLeave(svgOf(container, k));
    }
  });

  // W12-S4 (AC1, AC3) — nothing to point at, nothing shown: no sample, one sample, or the hidden
  // strip (width 0 as `useWidth` sees `display: none`, W12-F5; jsdom loads no CSS, G2).
  it("W12-S4 — no samples, one sample, or a hidden strip shows no sparkline and no hover", () => {
    for (const row of [
      { why: "no sample", seconds: [], width: 200 },
      { why: "one sample", seconds: [1], width: 200 },
      { why: "hidden (width 0)", seconds: [1, 2, 3], width: 0 },
    ]) {
      if (row.width > 0) stubWidth(row.width);
      else Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
      const factory = fakeClientFactory();
      const { container, unmount } = render(<Harness createClient={factory.createClient} />);
      const client = only(statsClients(factory.clients));
      for (const s of row.seconds) publish(client, sample(s));
      for (const chart of container.querySelectorAll(".stats .chart")) fireEvent.mouseMove(chart, { clientX: HOVER_X });
      expect([container.querySelector(".stats .chart svg"), container.querySelector(".stats .chart__tip"), container.querySelector(".stats line")], row.why).toEqual([null, null, null]);
      unmount();
    }
  });
});

describe("the Stats tab", () => {
  // S9 (MVP-M4-W09 T9, AC3, AC5) — the tab is judged by the strip's clauses (card :373). An
  // unknown limit (`0`, proto :68) must not reach the one ratio the browser draws (D9), and the
  // cut block I/O and process cards render nothing — not even a `—` — with the switch off (D10).
  it("S9 — headlines match the strip's states, an unknown limit draws no ratio, and no cut figure renders", () => {
    const factory = fakeClientFactory();
    const { container } = render(<Harness createClient={factory.createClient} view="tab" />);
    const [client] = statsClients(factory.clients);
    if (client === undefined) throw new Error("no stats client");

    publish(client, sample(1));
    expect(headlines(container)).toEqual(["12.5%", "256 MB · 25.0% of limit", "2.0 KB/s in · 512 B/s out"]);
    expect(container.textContent).toContain("Limit 1 GB");

    publish(client, sample(2, { cpuPercent: null, networkRxBytesPerSecond: null, networkTxBytesPerSecond: null }));
    expect(headlines(container)).toEqual(["— stale", "256 MB · 25.0% of limit", "— stale in · — stale out"]);

    publish(client, sample(3, { memoryLimitBytes: 0 }));
    const text = container.textContent ?? "";
    for (const bad of ["NaN", "Infinity", "of limit"]) expect(text).not.toContain(bad);
    expect(text).toContain("Limit —");
    expect(headlines(container)[1]).toBe("256 MB");
    expect(text).not.toContain("Block I/O");
    expect(text).not.toContain("Processes");
  });
});

describe("v0's metric series (L2-M3-W11)", () => {
  // W11-V4 (L2-M3-W11 AC2, AC4; D6, §6.1 S1, T1) — the strip's sparklines and the live tab's charts,
  // legend and tooltip keys draw v0's cpu / memory / rx / tx roles, and no ordinal slot is left.
  it("W11-V4 — the strip and the live tab draw --series-cpu, -memory, -rx and -tx, and the tab keeps its header", () => {
    const strokes = (root: Element | null | undefined): (string | null)[] => [...(root?.querySelectorAll('path[fill="none"]') ?? [])].map((p) => p.getAttribute("stroke"));
    const [cpu, memory, rx, tx] = ["cpu", "memory", "rx", "tx"].map((r) => `var(--series-${r})`);
    stubWidth(470);
    for (const view of ["strip", "tab"] as const) {
      const factory = fakeClientFactory();
      const { container, unmount } = render(<Harness createClient={factory.createClient} view={view} />);
      const client = only(statsClients(factory.clients));
      for (const s of [1, 2, 3]) publish(client, sample(s, { cpuPercent: 10 * s }));
      if (view === "strip") {
        expect(tiles(container).map((t) => t.querySelector('path[fill="none"]')?.getAttribute("stroke")), view).toEqual([cpu, memory, rx, tx]);
      } else {
        expect(["CPU percent", "Memory used", "Network throughput"].map((label) => strokes(container.querySelector(`svg[aria-label="${label}"]`))), view).toEqual([[cpu], [memory], [rx, tx]]);
        expect([...container.querySelectorAll<HTMLElement>(".legend .chart__key")].map((k) => k.style.background), view).toEqual([rx, tx]);
        expect(container.querySelector(".statshead h2")?.textContent, view).toBe("Resource usage");
      }
      expect(container.innerHTML, view).not.toMatch(/--series-[12]\b/);
      unmount();
    }
  });
});
