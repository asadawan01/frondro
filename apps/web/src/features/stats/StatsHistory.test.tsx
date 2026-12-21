import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { StatsHistoryFailure, StatsHistoryOutcome } from "@/lib/api/statsHistory";
import type { ArchivedContainer, StatsHistory } from "@/lib/api/types";
import { fakeStatsHistory, statsHistoryFixture } from "@/lib/centrifuge/fake";
import { formatBytes } from "@/lib/format";
import { historyTipTime } from "@/ui/charts";

import { parseClockInput } from "../logs/HistorySheets";
import { StatsHistoryPanel, StatsRangeMenu, StatsRangeSheet } from "./StatsHistory";
import { customRange, HISTORY_PRESETS, lifetimeRange, type HistoryRange } from "./statsRange";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);
const NOW = Date.parse("2026-11-25T10:00:00Z");
const MIN = 60_000;
const H = 3_600_000;
const D = 24 * H;
const MiB = 1024 ** 2;
const iso = (ms: number): string => new Date(ms).toISOString();
const preset = (token: string): HistoryRange => {
  const found = HISTORY_PRESETS.find((r) => r.token === token);
  if (found === undefined) throw new Error(`no preset ${token}`);
  return found;
};
const RECORD: ArchivedContainer = { id: CONTAINER, name: "web-old", image: "nginx:1.27", composeProject: "", composeService: "", composeNumber: 0, composeOneoff: false, createdAt: iso(NOW - 2 * D), startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt: iso(NOW) };
const LIFETIME = lifetimeRange(RECORD);

const ok = (value: StatsHistory): StatsHistoryOutcome => ({ ok: true, value });
const fail = (reason: StatsHistoryFailure, code: string | null = null): StatsHistoryOutcome => ({ ok: false, reason, code });
/** The last grid index at or before `NOW − 24 h`: where the rollup tier hands over to raw (B05 D22). */
const seamOf = (stepMs: number, n: number): number => statsHistoryFixture({ end: NOW, stepMs, n }).times.filter((t) => t <= NOW - D).length - 1;
/** §6.6's header copy, dated as the tooltip dates (W01 D22: never hard-coded). */
const copy = (from: number, to: number): string => `Recorded history from ${historyTipTime(from, MIN)} to ${historyTipTime(to, MIN)}. Drag across a chart to zoom in, or click a point to open the logs from that time.`;

function panel(range: HistoryRange, menu: "live" | "archive" = "live"): ReturnType<typeof render> & { h: ReturnType<typeof fakeStatsHistory>; onRange: ReturnType<typeof vi.fn>; onPick: ReturnType<typeof vi.fn> } {
  const h = fakeStatsHistory();
  const onRange = vi.fn();
  const onPick = vi.fn();
  const view = render(<StatsHistoryPanel hostId={HOST} containerId={CONTAINER} range={range} menu={menu} onRange={onRange} onPick={onPick} fetchHistory={h.fetchStatsHistory} lifetime={menu === "archive" ? LIFETIME : undefined} />);
  return { ...view, h, onRange, onPick };
}

const settle = async (h: ReturnType<typeof fakeStatsHistory>, outcome: StatsHistoryOutcome, index?: number): Promise<void> => {
  await act(async () => {
    h.resolve(outcome, index);
  });
};
const caption = (host: HTMLElement): Element | null => host.querySelector('[data-testid="stats-history"]');
const cards = (host: HTMLElement): Element[] => [...host.querySelectorAll(".chartcard")];
const lines = (host: HTMLElement, kind: "avg" | "max"): number[] => cards(host).map((c) => c.querySelectorAll(`path[data-line="${kind}"]`).length);
const cpuSvg = (host: HTMLElement): Element => {
  const svg = host.querySelector('svg[aria-label="CPU percent"]');
  if (svg === null) throw new Error("no CPU chart");
  return svg;
};

beforeEach(() => {
  vi.stubGlobal("ResizeObserver", class { observe(): void {} unobserve(): void {} disconnect(): void {} });
  // W01 §7: width 470 → plot 400 px from x = 58.
  Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 470 });
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(NOW);
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
});

describe("StatsHistoryPanel", () => {
  // W02-H1 (AC1, AC3, AC4; D1, D4, D17, D20) — every history range renders from fixtures with no
  // stats owner in the tree, so nothing live can open: one read asking only what the range fixes,
  // the window-dated header copy, the trigger's label, avg and max lines per card, the memory head
  // from the recorded limit, no live headline, and no caption for a range with data.
  it("W02-H1 — every history range reads once and draws three charts with the window copy", async () => {
    const rows: { label: string; range: HistoryRange; menu?: "archive"; window: { from: number; to: number }; stepMs: number; n: number; seam: boolean }[] = [
      { label: "1 h", range: preset("1h"), window: { from: NOW - H, to: NOW }, stepMs: 15_000, n: 240, seam: false },
      { label: "6 h", range: preset("6h"), window: { from: NOW - 6 * H, to: NOW }, stepMs: 120_000, n: 180, seam: false },
      { label: "24 h", range: preset("24h"), window: { from: NOW - D, to: NOW }, stepMs: 300_000, n: 288, seam: false },
      { label: "7 d", range: preset("7d"), window: { from: NOW - 7 * D, to: NOW }, stepMs: H, n: 168, seam: true },
      { label: "30 d", range: preset("30d"), window: { from: NOW - 30 * D, to: NOW }, stepMs: 3 * H, n: 240, seam: true },
      { label: "90 d", range: preset("90d"), window: { from: NOW - 90 * D, to: NOW }, stepMs: 12 * H, n: 180, seam: true },
      { label: "1 y", range: preset("1y"), window: { from: NOW - 365 * D, to: NOW }, stepMs: 2 * D, n: 183, seam: true },
      { label: "Custom", range: customRange(NOW - 2 * H, NOW), window: { from: NOW - 2 * H, to: NOW }, stepMs: 30_000, n: 240, seam: false },
      { label: "Lifetime", range: LIFETIME, menu: "archive", window: { from: NOW - 2 * D, to: NOW }, stepMs: 600_000, n: 288, seam: true },
    ];
    for (const row of rows) {
      const { container: host, h, unmount } = panel(row.range, row.menu);
      const query = row.range.kind === "preset" ? { from: iso(row.window.from) } : { from: iso(row.window.from), to: iso(row.window.to) };
      expect(h.calls.map((c) => [c.hostId, c.containerId, c.query]), row.label).toEqual([[HOST, CONTAINER, query]]);
      await settle(h, ok(statsHistoryFixture({ end: NOW, stepMs: row.stepMs, n: row.n, seamIndex: row.seam ? seamOf(row.stepMs, row.n) : undefined })));
      expect(host.querySelector("h2")?.textContent, row.label).toBe("Resource usage");
      expect(host.querySelector("h2 + p")?.textContent, row.label).toBe(copy(row.window.from, row.window.to));
      expect(host.querySelector('[data-testid="stats-range"]')?.textContent, row.label).toBe(row.label);
      expect([lines(host, "avg"), lines(host, "max")], row.label).toEqual([
        [1, 1, 2],
        [1, 1, 0],
      ]);
      expect(cards(host)[1]?.textContent, row.label).toContain(`Limit ${formatBytes(512 * MiB, 0)}`);
      expect([host.querySelector(".chartcard__value"), caption(host)], `${row.label}: no live headline, no caption`).toEqual([null, null]);
      unmount();
    }
  });

  // W02-H2 (AC4; D7; invariant 11) — every outcome is one worded `role="status"` caption, never
  // colour alone; charts only for ok, empty and partial; "Try Again" only where a retry can work,
  // and it re-resolves the preset at the new now. `denied` and `host_not_found` are rendered as the
  // backend's judgement.
  it("W02-H2 — each outcome's caption state, words, charts and retry, and Try Again re-resolves now", async () => {
    const seam = seamOf(H, 168);
    const partial = statsHistoryFixture({ end: NOW, stepMs: H, n: 168, seamIndex: seam, raw: "unavailable" });
    const tip = (t: number | undefined): string => historyTipTime(t ?? 0, H);
    const rows: { why: string; outcome: StatsHistoryOutcome | null; state: string; text: string; charts: boolean; retry: boolean }[] = [
      { why: "pending", outcome: null, state: "loading", text: "Loading the recorded history…", charts: false, retry: false },
      { why: "metrics_disabled", outcome: fail("metrics_disabled", "metrics_disabled"), state: "not-recorded", text: "Not recorded. No metrics history is stored for this container. Its host may have metrics turned off, run an older agent, sample more containers than its limit, or not have recorded it yet.", charts: false, retry: false },
      { why: "all null", outcome: ok(statsHistoryFixture({ end: NOW, stepMs: 15_000, n: 240, allNull: true })), state: "empty", text: "Nothing was recorded for this container in this range.", charts: true, retry: false },
      { why: "raw unavailable", outcome: ok(partial), state: "partial", text: `Points from ${tip(partial.times[seam])} to ${tip(partial.times[167])} couldn't be read right now, so they are missing.`, charts: true, retry: false },
      ...(["metrics_unavailable", "unavailable", "timeout"] as const).map((reason) => ({ why: reason, outcome: fail(reason), state: "unavailable", text: "The metrics history can't be read right now.", charts: false, retry: true })),
      { why: "busy", outcome: fail("busy", "busy"), state: "busy", text: "The metrics history is busy. Try again in a moment.", charts: false, retry: true },
      { why: "invalid_range", outcome: fail("invalid_request", "invalid_range"), state: "invalid", text: "This range can't be shown. Pick a shorter range.", charts: false, retry: false },
      { why: "invalid_from", outcome: fail("invalid_request", "invalid_from"), state: "invalid", text: "This range can't be shown. Pick another range.", charts: false, retry: false },
      { why: "host_not_found", outcome: fail("host_not_found", "host_not_found"), state: "host-not-found", text: "This host is no longer registered.", charts: false, retry: false },
      { why: "denied", outcome: fail("denied", "forbidden"), state: "denied", text: "You can't view this container's metrics history.", charts: false, retry: false },
    ];
    for (const row of rows) {
      const { container: host, h, unmount } = panel(preset("1h"));
      if (row.outcome !== null) await settle(h, row.outcome);
      const el = caption(host);
      const retry = el?.querySelector("button") ?? null;
      expect([el?.getAttribute("role"), el?.getAttribute("data-state"), el?.textContent?.replace(/\s*Try Again$/, ""), cards(host).length, retry?.textContent ?? null], row.why).toEqual(["status", row.state, row.text, row.charts ? 3 : 0, row.retry ? "Try Again" : null]);

      if (row.why === "busy") {
        vi.setSystemTime(NOW + MIN);
        fireEvent.click(screen.getByRole("button", { name: "Try Again" }));
        expect([h.calls.length, h.calls[1]?.query], "a second read, resolved at the new now").toEqual([2, { from: iso(NOW + MIN - H) }]);
        expect(caption(host)?.getAttribute("data-state")).toBe("loading");
        vi.setSystemTime(NOW);
      }
      unmount();
    }
  });

  // W02-H3 (AC4; D6, D-223) — the segment note comes from the segments alone and carries no
  // configured figure: before the handover when raw follows, for the whole range when it is all
  // summaries, never for raw only, and never over a rollup segment that could not be read.
  it("W02-H3 — the segment note per D6 on the 30 d chart", async () => {
    const stepMs = 3 * H;
    const seam = seamOf(stepMs, 240);
    const base = { end: NOW, stepMs, n: 240 };
    const at = statsHistoryFixture(base).times[seam] ?? 0;
    const rows: { why: string; fixture: StatsHistory; note: string | null; state: string | null }[] = [
      { why: "rollup then raw", fixture: statsHistoryFixture({ ...base, seamIndex: seam }), note: `Points before ${historyTipTime(at, stepMs)} come from long-term summaries; zooming in there may show less detail.`, state: null },
      { why: "rollup only", fixture: statsHistoryFixture({ ...base, rollupOnly: true }), note: "Points in this range come from long-term summaries; zooming in may show less detail.", state: null },
      { why: "raw only", fixture: statsHistoryFixture(base), note: null, state: null },
      { why: "rollup unavailable", fixture: statsHistoryFixture({ ...base, seamIndex: seam, rollup: "unavailable" }), note: null, state: "partial" },
    ];
    for (const row of rows) {
      const { container: host, h, unmount } = panel(preset("30d"));
      await settle(h, ok(row.fixture));
      expect([host.querySelector('[data-testid="stats-segment-note"]')?.textContent ?? null, caption(host)?.getAttribute("data-state") ?? null], row.why).toEqual([row.note, row.state]);
      unmount();
    }
  });

  // W02-H4 (AC2, AC3; D10, D18, D20; invariants 5 and 9) — a drag is one Custom range (never
  // narrower than 60 s, centred on the drag); a new range aborts the read in flight and drops its
  // late answer; an unmount aborts the last one.
  it("W02-H4 — a drag writes one Custom range of at least 60 s; a range change or unmount aborts the read and drops its answer", async () => {
    const zoomed = async (range: HistoryRange, stepMs: number, n: number, from: number, to: number): Promise<{ onRange: ReturnType<typeof vi.fn>; tAt: (px: number) => number }> => {
      const { h, container: host, onRange, unmount } = panel(range);
      const f = statsHistoryFixture({ end: NOW, stepMs, n });
      await settle(h, ok(f));
      const [d0, d1] = [(f.times[0] ?? 0) - stepMs, f.times[n - 1] ?? 0];
      const svg = cpuSvg(host);
      fireEvent.mouseDown(svg, { clientX: from });
      fireEvent.mouseMove(svg, { clientX: to });
      fireEvent.mouseUp(svg, { clientX: to });
      unmount();
      return { onRange, tAt: (px) => Math.round(d0 + ((px - 58) / 400) * (d1 - d0)) };
    };
    const wide = await zoomed(customRange(NOW - 2 * H, NOW), 30_000, 240, 158, 358);
    expect(wide.onRange.mock.calls, "a 200 px drag").toEqual([[{ kind: "custom", from: wide.tAt(158), to: wide.tAt(358) }]]);
    const narrow = await zoomed(customRange(NOW - 5 * MIN, NOW), 1_000, 300, 158, 178);
    const centre = (narrow.tAt(158) + narrow.tAt(178)) / 2;
    expect(narrow.onRange.mock.calls, "a 15 s drag widens to 60 s about its centre").toEqual([[{ kind: "custom", from: centre - 30_000, to: centre + 30_000 }]]);

    const h = fakeStatsHistory();
    const mountAt = (range: HistoryRange): React.JSX.Element => <StatsHistoryPanel hostId={HOST} containerId={CONTAINER} range={range} menu="live" onRange={() => undefined} fetchHistory={h.fetchStatsHistory} />;
    const { container: host, rerender, unmount } = render(mountAt(preset("1h")));
    rerender(mountAt(preset("6h")));
    expect([h.calls.length, h.calls[0]?.signal.aborted, h.calls[1]?.query], "superseded").toEqual([2, true, { from: iso(NOW - 6 * H) }]);
    await settle(h, ok(statsHistoryFixture({ end: NOW, stepMs: 15_000, n: 240 })), 0);
    expect([caption(host)?.getAttribute("data-state"), cards(host).length], "the late answer is dropped").toEqual(["loading", 0]);
    unmount();
    expect(h.calls[1]?.signal.aborted, "unmount aborts").toBe(true);
  });

  // W11-V5 (L2-M3-W11 AC2, AC4; D6, D15, §6.1 H2, H4, H5) — the history charts draw v0's series with
  // each max line in its avg's role, and the caption's class carries the Not-recorded and failed looks.
  it("W11-V5 — avg and max lines in v0's series, and the caption hooks for Not recorded and a failed read", async () => {
    const stroke = (host: HTMLElement, line: "avg" | "max", series: string): string | null | undefined => host.querySelector(`path[data-line="${line}"][data-series="${series}"]`)?.getAttribute("stroke");
    const data = panel(preset("24h"));
    await settle(data.h, ok(statsHistoryFixture({ end: NOW, stepMs: 300_000, n: 288 })));
    expect(["CPU", "Used"].flatMap((s) => [stroke(data.container, "avg", s), stroke(data.container, "max", s)])).toEqual(["var(--series-cpu)", "var(--series-cpu)", "var(--series-memory)", "var(--series-memory)"]);
    expect([stroke(data.container, "avg", "Received"), stroke(data.container, "avg", "Sent")]).toEqual(["var(--series-rx)", "var(--series-tx)"]);
    expect([...data.container.querySelectorAll<HTMLElement>(".legend .chart__key")].map((k) => k.style.background)).toEqual(["var(--series-rx)", "var(--series-tx)"]);
    expect([data.container.querySelector(".statshead h2")?.textContent, data.container.querySelector(".stats-caption")]).toEqual(["Resource usage", null]);
    data.unmount();

    const off = panel(preset("24h"));
    await settle(off.h, fail("metrics_disabled", "metrics_disabled"));
    const recorded = off.container.querySelector('.statshead .stats-caption[data-state="not-recorded"]');
    expect([recorded?.firstChild?.nodeName, recorded?.querySelector("strong")?.textContent, recorded?.textContent?.startsWith("Not recorded. No metrics history is stored for this container."), cards(off.container).length]).toEqual(["STRONG", "Not recorded.", true, 0]);
    off.unmount();

    const down = panel(preset("24h"));
    await settle(down.h, fail("unavailable"));
    const failed = down.container.querySelector('.statshead .stats-caption[data-state="unavailable"]');
    expect([failed?.firstChild?.textContent, failed?.querySelector("button")?.textContent, cards(down.container).length]).toEqual(["The metrics history can't be read right now.", "Try Again", 0]);
    down.unmount();
  });

  // W22-H1 (AC1, AC3; W22 D2, D5–D8, D10) — Done-when core: a two-container `24 h` answer, read once,
  // draws on each chart a labelled divider at the redeploy and the stop at the chain's start; the
  // tooltip names the earlier container before the divider only; the header carries the stop's
  // full line; a click before the divider picks that point's window start. No chain → none of it.
  it("W22-H1 — a two-container chain draws dividers, tooltip names and the stop, and a click before the divider picks", async () => {
    const stepMs = 300_000;
    const f = statsHistoryFixture({ end: NOW, stepMs, n: 288 });
    const t = (i: number): number => f.times[i] ?? Number.NaN;
    const created = t(100) + MIN;
    const start = t(20) + 1;
    const OLD = "894dcb33909f".padEnd(64, "0");
    const chained: StatsHistory = {
      ...f,
      chain: {
        members: [
          { containerId: CONTAINER, name: "gostream", from: created, to: null },
          { containerId: OLD, name: "gostream", from: start, to: created },
        ],
        startReason: "container-start",
        candidates: [],
      },
    };
    const [d0, d1] = [t(0) - stepMs, t(287)];
    const xOf = (ms: number): number => 58 + (400 * (ms - d0)) / (d1 - d0);

    const { container: host, h, onPick, unmount } = panel(preset("24h"));
    expect(h.calls.map((c) => c.query)).toEqual([{ from: iso(NOW - D) }]);
    await settle(h, ok(chained));
    for (const svg of host.querySelectorAll("svg[role=img]")) {
      const boundaries = [...svg.querySelectorAll("g[data-boundary]")];
      expect(boundaries.map((g) => [g.getAttribute("data-boundary"), Math.abs(Number(g.querySelector("line")?.getAttribute("x1")) - xOf(created)) < 0.5, g.querySelector("text")?.textContent]), svg.getAttribute("aria-label") ?? "").toEqual([[OLD, true, "Earlier container gostream (894dcb33909f)"]]);
      expect(svg.querySelector("g[data-stop] text")?.textContent).toBe("Start of this service's history");
    }
    expect(host.querySelector('[data-testid="stats-chain-start"]')?.textContent).toBe(`${historyTipTime(start, stepMs)} · Start of this service's history`);
    const svg = cpuSvg(host);
    fireEvent.mouseMove(svg, { clientX: xOf(t(200)) });
    expect(host.querySelector("[data-tip-label]"), "a point after the divider").toBeNull();
    fireEvent.mouseMove(svg, { clientX: xOf(t(50)) });
    expect(host.querySelector("[data-tip-label]")?.textContent, "a point before it").toBe("Earlier container gostream (894dcb33909f)");
    fireEvent.mouseDown(svg, { clientX: xOf(t(50)), button: 0 });
    fireEvent.mouseUp(svg, { clientX: xOf(t(50)) });
    expect(onPick.mock.calls).toEqual([[iso(t(50) - stepMs)]]);
    expect(h.calls, "one read").toHaveLength(1);
    unmount();

    const plain = panel(preset("24h"));
    await settle(plain.h, ok(f));
    expect(plain.container.querySelectorAll('[data-boundary], [data-stop], [data-testid="stats-chain-start"]'), "no chain").toHaveLength(0);
    plain.unmount();
  });

  // W22-H2 (AC5; W22 D12) — over more than two segments the caption names every failed span (merging
  // contiguous ones) and the segment note shows when any summary piece was read, dated by the last.
  it("W22-H2 — the caption and segment note over more than two segments", async () => {
    const stepMs = 3 * H;
    const f = statsHistoryFixture({ end: NOW, stepMs, n: 240 });
    const t = (i: number): number => f.times[i] ?? Number.NaN;
    const first = t(0) - stepMs;
    const seg = (tier: "rollup" | "raw", from: number, to: number, status: "ok" | "unavailable" = "ok"): StatsHistory["segments"][number] => ({ from, to, stepSeconds: stepMs / 1000, tier, status });
    const tip = (ms: number): string => historyTipTime(ms, stepMs);
    const note = `Points before ${tip(t(120))} come from long-term summaries; zooming in there may show less detail.`;
    const rows: { why: string; segments: StatsHistory["segments"]; caption: string; note: string | null }[] = [
      { why: "(a) one failed member piece", segments: [seg("rollup", first, t(50)), seg("rollup", t(50), t(80), "unavailable"), seg("rollup", t(80), t(120)), seg("raw", t(120), t(239))], caption: `Points from ${tip(t(50))} to ${tip(t(80))} couldn't be read right now, so they are missing.`, note },
      { why: "(b) two failed spans", segments: [seg("rollup", first, t(50)), seg("rollup", t(50), t(80), "unavailable"), seg("rollup", t(80), t(120)), seg("raw", t(120), t(150)), seg("raw", t(150), t(239), "unavailable")], caption: `Points from ${tip(t(50))} to ${tip(t(80))} and from ${tip(t(150))} to ${tip(t(239))} couldn't be read right now, so they are missing.`, note },
      { why: "(c) first rollup piece failed", segments: [seg("rollup", first, t(50), "unavailable"), seg("rollup", t(50), t(120)), seg("raw", t(120), t(239))], caption: `Points from ${tip(first)} to ${tip(t(50))} couldn't be read right now, so they are missing.`, note },
      { why: "(d) contiguous failures merge", segments: [seg("rollup", first, t(50)), seg("rollup", t(50), t(120), "unavailable"), seg("raw", t(120), t(150), "unavailable"), seg("raw", t(150), t(239))], caption: `Points from ${tip(t(50))} to ${tip(t(150))} couldn't be read right now, so they are missing.`, note },
    ];
    for (const row of rows) {
      const { container: host, h, unmount } = panel(preset("30d"));
      await settle(h, ok({ ...f, segments: row.segments }));
      expect([caption(host)?.textContent, host.querySelector('[data-testid="stats-segment-note"]')?.textContent ?? null], row.why).toEqual([row.caption, row.note]);
      unmount();
    }
  });
});

describe("StatsRangeMenu and StatsRangeSheet", () => {
  // W02-H5 (AC2, AC6; D8, D10, D12) — the menu's items per page (no live range in archive mode),
  // the current item checked, a preset written as itself, Custom… opening the sheet; the sheet
  // reads both inputs in the viewer's clock and applies only an ordered pair, as a Custom range.
  it("W02-H5 — menu items per page, selection, Custom… opens the sheet, and the sheet validates and applies", async () => {
    const items = (): Element[] => [...document.querySelectorAll('[role="menu"] .menu__item')];
    /** A plain click on a menu that has rendered once since mounting (owner hotfix 2026-11-30: `Menu` opens on any click). */
    const open = async (): Promise<void> => {
      await act(async () => {
        fireEvent.click(screen.getByTestId("stats-range"));
      });
    };
    const presets = ["1 h", "6 h", "24 h", "7 d", "30 d", "90 d", "1 y"];
    const rows: { menu: "live" | "archive"; range: HistoryRange; want: string[]; checked: string }[] = [
      { menu: "live", range: preset("7d"), want: ["1 min", "5 min", ...presets, "Custom…"], checked: "7 d" },
      { menu: "archive", range: LIFETIME, want: ["Lifetime", ...presets, "Custom…"], checked: "Lifetime" },
    ];
    for (const row of rows) {
      const onRange = vi.fn();
      const { unmount } = render(<StatsRangeMenu range={row.range} menu={row.menu} onRange={onRange} lifetime={LIFETIME} />);
      await open();
      expect(items().map((i) => i.textContent), row.menu).toEqual(row.want);
      expect(items().filter((i) => i.getAttribute("aria-checked") === "true").map((i) => i.textContent), row.menu).toEqual([row.checked]);
      fireEvent.click(items().find((i) => i.textContent === "30 d") ?? document.body);
      expect(onRange.mock.calls, row.menu).toEqual([[preset("30d")]]);
      await open();
      fireEvent.click(items().find((i) => i.textContent === "Custom…") ?? document.body);
      expect(screen.getByRole("dialog", { name: "Custom Range" }), row.menu).toBeTruthy();
      unmount();
    }

    for (const utc of [false, true]) {
      const zone = utc ? "UTC" : "local time";
      const onApply = vi.fn();
      const { unmount } = render(<StatsRangeSheet open onClose={() => undefined} utc={utc} onApply={onApply} />);
      const apply = screen.getByRole("button", { name: "Apply" });
      expect([apply.hasAttribute("disabled"), screen.queryByRole("alert")], `${zone}: empty`).toEqual([true, null]);
      fireEvent.change(screen.getByLabelText(`From (${zone})`), { target: { value: "2026-11-25T10:00" } });
      fireEvent.change(screen.getByLabelText(`To (${zone})`), { target: { value: "2026-11-25T09:00" } });
      expect([apply.hasAttribute("disabled"), screen.getByRole("alert").textContent], `${zone}: reversed`).toEqual([true, "From must be earlier than To"]);
      fireEvent.change(screen.getByLabelText(`To (${zone})`), { target: { value: "2026-11-25T12:30" } });
      fireEvent.click(apply);
      expect(onApply.mock.calls, zone).toEqual([[customRange(parseClockInput("2026-11-25T10:00", utc) ?? 0, parseClockInput("2026-11-25T12:30", utc) ?? 0)]]);
      unmount();
    }
  });
});
