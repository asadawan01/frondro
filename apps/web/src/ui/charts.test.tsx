import { act, fireEvent, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { HistoryChart, historyRuns, historyTickText, historyTicks, historyTipTime, LineChart, Sparkline, timeRuns, timeTicks, xAtTime, type HistoryTick } from "./charts";

/** 470 px wide: `LineChart`'s plot runs from x = 58 to x = 458 (400 px). */
const WIDTH = 470;
const PLOT = { left: 58, width: 400 };

beforeEach(() => {
  vi.stubGlobal("ResizeObserver", class { observe(): void {} unobserve(): void {} disconnect(): void {} });
  // jsdom has no layout (spec §7 F6): a width makes `useWidth` non-zero, so the chart draws.
  Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => WIDTH });
});

afterEach(() => {
  vi.unstubAllGlobals();
  Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
});

/** The x of every point on the chart's (first) line, in drawing order. */
function lineXs(host: HTMLElement): string[] {
  const d = host.querySelector('path[fill="none"]')?.getAttribute("d") ?? "";
  return d
    .split(/[ML]/)
    .filter(Boolean)
    .map((point) => point.split(" ")[0] ?? "");
}

describe("placement by time (🔶18)", () => {
  // W11-T1 (AC7) — the window is `[end − windowMs, end]`, both ends inclusive; a gap breaks only
  // when it is longer than `breakAfterMs`; and `end` is the right edge whatever the epoch, so a
  // chart never depends on the browser's clock.
  it("W11-T1 — timeRuns keeps end − window inclusive, breaks only past breakAfterMs, and xAtTime pins end to the right edge", () => {
    const end = 1_000_000;
    const rows: { why: string; times: number[]; breakAfterMs?: number; runs: [number, number][] }[] = [
      { why: "the window's left edge is in, one ms before is out", times: [end - 60_001, end - 60_000, end - 30_000, end], runs: [[1, 4]] },
      { why: "a gap of exactly 5 s does not break", times: [end - 10_000, end - 5_000, end], breakAfterMs: 5_000, runs: [[0, 3]] },
      { why: "a gap of 5.001 s breaks", times: [end - 10_001, end - 5_000, end], breakAfterMs: 5_000, runs: [[0, 1], [1, 3]] },
      { why: "no breakAfterMs never splits", times: [end - 50_000, end], runs: [[0, 2]] },
      { why: "no samples", times: [], runs: [] },
    ];
    for (const row of rows) expect(timeRuns(row.times, end, 60_000, row.breakAfterMs), row.why).toEqual(row.runs);
    for (const epoch of [0, Date.parse("2026-10-18T00:00:00Z"), Date.now() + 3_600_000]) expect(xAtTime(epoch, epoch, 60_000, 5, 190)).toBe(195);
  });

  // W11-T2 (AC8) — D12's labels, and the claim behind them: a timestamp lands on the same x
  // whether the agent samples every 500 ms or every 2 s (index placement fails this).
  it("W11-T2 — timeTicks labels are true at 1 and 5 min, and a timestamp lands on the same x at a 500 ms or a 2 s cadence", () => {
    expect(timeTicks(60_000)).toEqual([
      { offsetMs: 60_000, text: "−60 s" },
      { offsetMs: 45_000, text: "−45 s" },
      { offsetMs: 30_000, text: "−30 s" },
      { offsetMs: 15_000, text: "−15 s" },
      { offsetMs: 0, text: "now" },
    ]);
    expect(timeTicks(300_000).map((t) => [t.offsetMs, t.text])).toEqual([
      [300_000, "−5 min"],
      [240_000, "−4 min"],
      [180_000, "−3 min"],
      [120_000, "−2 min"],
      [60_000, "−1 min"],
      [0, "now"],
    ]);

    const end = Date.parse("2026-10-18T00:01:00Z");
    const placed = (stepMs: number): Map<number, string> => {
      const times = Array.from({ length: 60_000 / stepMs + 1 }, (_, i) => end - 60_000 + i * stepMs);
      const { container, unmount } = render(<LineChart label="cadence" series={[{ label: "v", color: "red", values: times.map(() => 1) }]} times={times} end={end} windowMs={60_000} format={String} />);
      const xs = lineXs(container);
      unmount();
      return new Map(times.map((t, i) => [t, xs[i] ?? "missing"]));
    };
    const fast = placed(500);
    const slow = placed(2_000);
    expect(slow.size).toBe(31);
    for (const [t, x] of slow) expect(fast.get(t), `t = end − ${String(end - t)} ms`).toBe(x);
  });

  // W11-T3 (AC8) — D13: hover resolves the nearest sample **by time**. At t = 2.9 s on uneven
  // spacing the 3 s sample is nearest; an index-based hover would land on the 1 s one.
  it("W11-T3 — LineChart's hover picks the nearest sample by time on uneven spacing, and leaving hides it", () => {
    const base = Date.parse("2026-10-18T00:00:00Z");
    const times = [0, 500, 1_000, 3_000, 5_000].map((ms) => base + ms);
    const { container } = render(<LineChart label="uneven" series={[{ label: "v", color: "red", values: [10, 20, 30, 40, 50] }]} times={times} end={base + 5_000} windowMs={5_000} format={(v) => `${String(v)} u`} />);
    const svg = container.querySelector("svg");
    if (svg === null) throw new Error("no chart drawn");

    fireEvent.mouseMove(svg, { clientX: PLOT.left + (PLOT.width * 2_900) / 5_000 });
    expect(container.querySelector(".chart__tip b")?.textContent).toBe("40 u");
    fireEvent.mouseLeave(svg);
    expect(container.querySelector(".chart__tip")).toBeNull();
  });
});

describe("Sparkline hover (L1-M5-W12, 🔶18)", () => {
  // The W11-T3 fixture: uneven spacing, so nearest-by-time and nearest-by-index disagree at 2.9 s.
  const base = Date.parse("2026-10-18T00:00:00Z");
  const fixture = (): { times: number[]; values: number[] } => ({ times: [0, 500, 1_000, 3_000, 5_000].map((ms) => base + ms), values: [10, 20, 30, 40, 50] });
  const unit = (v: number): string => `${String(v)} u`;
  /** Pad 5, plot 460 at `WIDTH` 470 (spec §7 G3). */
  const xOf = (t: number, end = base + 5_000): number => xAtTime(t, end, 5_000, 5, WIDTH - 10);
  const svgOf = (host: HTMLElement): SVGSVGElement => {
    const svg = host.querySelector("svg");
    if (svg === null) throw new Error("no sparkline drawn");
    return svg;
  };
  const tipText = (host: HTMLElement): [string | undefined, string | undefined] => [host.querySelector(".chart__tip > div")?.textContent ?? undefined, host.querySelector(".chart__tip b")?.textContent ?? undefined];

  // W12-T1 (AC2) — the hovered sample is the nearest **by time** (an index-based hover gives 30 u at
  // 2.9 s), a pointer in the pad clamps to the edge sample, and the time is that sample's own.
  it("W12-T1 — hover picks the nearest sample by time, clamps in the pad, and prints that sample's time", () => {
    const { times, values } = fixture();
    const { container } = render(<Sparkline times={times} values={values} end={base + 5_000} windowMs={5_000} format={unit} label="s" />);
    const rows = [
      { why: "t = 2.9 s on uneven spacing", clientX: xOf(base + 2_900), t: 3_000, text: "40 u" },
      { why: "inside the left pad", clientX: 0, t: 0, text: "10 u" },
      { why: "past the right edge", clientX: WIDTH + 20, t: 5_000, text: "50 u" },
    ];
    for (const row of rows) {
      fireEvent.mouseMove(svgOf(container), { clientX: row.clientX });
      expect(tipText(container), row.why).toEqual([new Date(base + row.t).toLocaleTimeString(), row.text]);
    }
  });

  // W12-T2 (AC3, D4) — HealthPage's call: without `format` there is no hover at all.
  it("W12-T2 — without format, moving over the sparkline draws no tip and no line, and the end dot stays", () => {
    const { times, values } = fixture();
    const { container } = render(<Sparkline times={times} values={values} end={base + 5_000} windowMs={5_000} label="s" />);
    fireEvent.mouseMove(svgOf(container), { clientX: xOf(base + 2_900) });
    expect(container.querySelector(".chart__tip")).toBeNull();
    expect(container.querySelector("line")).toBeNull();
    expect(container.querySelectorAll("circle")).toHaveLength(1);
  });

  // W12-T3 (AC3, D7) — the ≤ 440 px strip reaches `useWidth` as width 0 (W12-F5). A hover cleared
  // by hiding must not come back as a ghost when the chart reappears with no pointer on it.
  it("W12-T3 — a hover cleared by width 0 does not return when the chart reappears, until the pointer moves again", () => {
    let resize: (width: number) => void = () => undefined;
    vi.stubGlobal(
      "ResizeObserver",
      class {
        constructor(callback: (entries: { contentRect: { width: number } }[]) => void) {
          resize = (width) => {
            act(() => callback([{ contentRect: { width } }]));
          };
        }
        observe(): void {}
        unobserve(): void {}
        disconnect(): void {}
      },
    );
    const { times, values } = fixture();
    const { container } = render(<Sparkline times={times} values={values} end={base + 5_000} windowMs={5_000} format={unit} label="s" />);
    fireEvent.mouseMove(svgOf(container), { clientX: xOf(base + 2_900) });
    expect(tipText(container)[1]).toBe("40 u");

    resize(0);
    expect(container.querySelector("svg"), "hidden: nothing drawn").toBeNull();
    expect(container.querySelector(".chart__tip"), "hidden: no tip").toBeNull();

    resize(WIDTH);
    expect(svgOf(container).querySelectorAll("circle"), "the end dot is back").toHaveLength(1);
    expect(container.querySelector(".chart__tip"), "no ghost tip").toBeNull();
    expect(container.querySelector("line"), "no ghost line").toBeNull();
    fireEvent.mouseMove(svgOf(container), { clientX: xOf(base + 2_900) });
    expect(tipText(container)[1]).toBe("40 u");
  });

  // W12-T4 (AC2, W11 D13) — hover is an offset from the right edge, resolved per render: after
  // `series.ts`-style in-place trimming and a new sample, the same place reads 40 u (an index-held
  // hover would read 50 u).
  it("W12-T4 — the hovered sample survives in-place trimming and a new sample", () => {
    const { times, values } = fixture();
    const { container, rerender } = render(<Sparkline times={times} values={values} end={base + 5_000} windowMs={5_000} format={unit} label="s" />);
    fireEvent.mouseMove(svgOf(container), { clientX: xOf(base + 2_900) });
    expect(tipText(container)[1]).toBe("40 u");

    times.shift();
    values.shift();
    times.push(base + 6_000);
    values.push(60);
    rerender(<Sparkline times={times} values={values} end={base + 6_000} windowMs={5_000} format={unit} label="s" />);
    expect(tipText(container)).toEqual([new Date(base + 3_000).toLocaleTimeString(), "40 u"]);
  });
});

describe("HistoryChart (L2-M2-W01, 🔶8)", () => {
  const MIN = 60_000;
  const HOUR = 3_600_000;
  const DAY = 86_400_000;
  const RIGHT = PLOT.left + PLOT.width;
  type Fixture = { times: number[]; values: (number | null)[]; stepMs: number; d0: number; d1: number };
  /** D11: `n` points at `stepMs`, the last on the grid at or after `end`; a rollup level up to `seamIndex`, a raw level after it. */
  function historyFixture({ stepMs, n, seamIndex = -1, trailingNulls = 0 }: { stepMs: number; n: number; seamIndex?: number; trailingNulls?: number }): Fixture {
    const last = Math.ceil(Date.parse("2026-11-25T10:00:00Z") / stepMs) * stepMs;
    const times = Array.from({ length: n }, (_, i) => last - (n - 1 - i) * stepMs);
    const values = times.map((_, i) => (i >= n - trailingNulls ? null : i <= seamIndex ? 40 + (i % 3) : 20 + (i % 5)));
    return { times, values, stepMs, d0: last - n * stepMs, d1: last };
  }
  const xOf = (f: Fixture, t: number): number => PLOT.left + (PLOT.width * (t - f.d0)) / (f.d1 - f.d0);
  const tOf = (f: Fixture, px: number): number => Math.round(f.d0 + ((Math.min(Math.max(px, PLOT.left), RIGHT) - PLOT.left) / PLOT.width) * (f.d1 - f.d0));
  const subpaths = (host: HTMLElement, line: "avg" | "max"): number => (host.querySelector(`path[data-line="${line}"]`)?.getAttribute("d") ?? "").split("M").length - 1;
  const svgOf = (host: HTMLElement): SVGSVGElement => {
    const svg = host.querySelector("svg");
    if (svg === null) throw new Error("no history chart drawn");
    return svg;
  };
  const fmt = (v: number): string => `${v.toFixed(1)} %`;

  // HC1 (AC1; D16, D22) — the ladder picks each preset's unit and lands on local wall-clock,
  // midnight, Monday and month-start instants, with the date or year under the first tick and where
  // it changes; the spring-forward duplicate is dropped. The zone is pinned in-process (R3).
  it("HC1 — historyTicks gives absolute, dated, viewer-local ticks for every preset, DST included", () => {
    const previous = process.env.TZ;
    process.env.TZ = "America/New_York";
    try {
      expect(Intl.DateTimeFormat().resolvedOptions().timeZone, "precondition: the zone took effect").toBe("America/New_York");
      const z = (s: string): number => Date.parse(`${s}Z`);
      const rows: { why: string; from: string; to: string; at: string[]; label: HistoryTick["label"]; subs: number[] }[] = [
        { why: "1 h", from: "2026-11-25T14:07", to: "2026-11-25T15:07", at: ["2026-11-25T14:15", "2026-11-25T14:30", "2026-11-25T14:45", "2026-11-25T15:00"], label: "time", subs: [0] },
        { why: "6 h", from: "2026-11-25T09:00", to: "2026-11-25T15:00", at: ["2026-11-25T09:00", "2026-11-25T11:00", "2026-11-25T13:00", "2026-11-25T15:00"], label: "time", subs: [0] },
        { why: "24 h", from: "2026-11-24T15:00", to: "2026-11-25T15:00", at: ["2026-11-24T17:00", "2026-11-24T23:00", "2026-11-25T05:00", "2026-11-25T11:00"], label: "time", subs: [0, 2] },
        { why: "7 d", from: "2026-11-18T15:00", to: "2026-11-25T15:00", at: ["2026-11-19T05:00", "2026-11-21T05:00", "2026-11-23T05:00", "2026-11-25T05:00"], label: "day", subs: [0] },
        { why: "30 d, Mondays", from: "2026-10-26T15:00", to: "2026-11-25T15:00", at: ["2026-11-02T05:00", "2026-11-09T05:00", "2026-11-16T05:00", "2026-11-23T05:00"], label: "day", subs: [0] },
        { why: "90 d", from: "2026-08-27T15:00", to: "2026-11-25T15:00", at: ["2026-09-01T04:00", "2026-10-01T04:00", "2026-11-01T04:00"], label: "month", subs: [0] },
        { why: "1 y, quarters", from: "2025-11-25T15:00", to: "2026-11-25T15:00", at: ["2026-01-01T05:00", "2026-04-01T04:00", "2026-07-01T04:00", "2026-10-01T04:00"], label: "month", subs: [0] },
        { why: "spring forward", from: "2026-03-08T05:00", to: "2026-03-08T09:00", at: ["2026-03-08T05:00", "2026-03-08T06:00", "2026-03-08T07:00", "2026-03-08T08:00", "2026-03-08T09:00"], label: "time", subs: [0] },
        { why: "a zoomed 90 s", from: "2026-11-25T14:59:00", to: "2026-11-25T15:00:30", at: ["2026-11-25T14:59:00", "2026-11-25T14:59:30", "2026-11-25T15:00:00", "2026-11-25T15:00:30"], label: "second", subs: [0] },
      ];
      for (const row of rows) {
        const sub = row.label === "time" || row.label === "second" ? "date" : "year";
        const expected = row.at.map((at, i) => ({ at: z(at), label: row.label, sub: row.subs.includes(i) ? sub : null }));
        expect(historyTicks(z(row.from), z(row.to), 5), row.why).toEqual(expected);
      }
    } finally {
      if (previous === undefined) Reflect.deleteProperty(process.env, "TZ");
      else process.env.TZ = previous;
    }
  });

  // HC2 (AC1; D9) — a line breaks at a null, a non-finite value or a missing grid point, and nowhere else.
  it("HC2 — historyRuns splits at nulls, NaN and a missing grid point only", () => {
    const grid = [0, 1, 2, 3, 4].map((k) => k * MIN);
    const rows: { why: string; times?: number[]; values: (number | null)[]; runs: [number, number][] }[] = [
      { why: "all finite", values: [1, 2, 3, 4, 5], runs: [[0, 5]] },
      { why: "an interior null", values: [1, null, 3, 4, 5], runs: [[0, 1], [2, 5]] },
      { why: "trailing nulls", values: [1, 2, 3, null, null], runs: [[0, 3]] },
      { why: "one isolated value", values: [null, 2, null, null, null], runs: [[1, 2]] },
      { why: "a missing grid point (Δt = 2·step)", times: [0, MIN, 3 * MIN, 4 * MIN], values: [1, 2, 3, 4], runs: [[0, 2], [2, 4]] },
      { why: "all null", values: [null, null, null, null, null], runs: [] },
      { why: "NaN", values: [1, Number.NaN, 3, 4, 5], runs: [[0, 1], [2, 5]] },
    ];
    for (const row of rows) expect(historyRuns(row.times ?? grid, row.values, MIN), row.why).toEqual(row.runs);
  });

  // HC3 (AC1; D9, D11, D17) — each preset renders its own dated ticks and one unbroken line across
  // the tier seam, with nothing drawn at the seam; the trailing nulls end the 1 h line short of the
  // edge. An `unavailable` raw segment ends the line at the seam; an interior hole breaks it.
  it("HC3 — the presets 1 h … 1 y render their ticks and join the tiers with no mark", () => {
    const presets: { why: string; stepMs: number; n: number; seamIndex?: number; trailingNulls?: number }[] = [
      { why: "1 h", stepMs: 15_000, n: 240, trailingNulls: 2 },
      { why: "6 h", stepMs: 2 * MIN, n: 180, seamIndex: 178 },
      { why: "24 h", stepMs: 5 * MIN, n: 288, seamIndex: 143 },
      { why: "7 d", stepMs: HOUR, n: 168, seamIndex: 83 },
      { why: "30 d", stepMs: 3 * HOUR, n: 240, seamIndex: 119 },
      { why: "90 d", stepMs: 12 * HOUR, n: 180, seamIndex: 89 },
      { why: "1 y", stepMs: 2 * DAY, n: 183, seamIndex: 91 },
    ];
    for (const preset of presets) {
      const f = historyFixture(preset);
      const { container, unmount } = render(<HistoryChart label={preset.why} series={[{ label: "CPU", color: "red", values: f.values }]} times={f.times} stepMs={f.stepMs} format={fmt} />);
      const ticks = [...container.querySelectorAll("text[data-tick]")].map((text) => [text.children[0]?.textContent ?? null, text.children[1]?.textContent ?? null]);
      expect(ticks, `${preset.why}: ticks`).toEqual(historyTicks(f.d0, f.d1, 5).map(historyTickText));
      expect(ticks.length, `${preset.why}: tick count`).toBeGreaterThanOrEqual(2);
      expect(ticks.length, `${preset.why}: tick count`).toBeLessThanOrEqual(5);
      expect(subpaths(container, "avg"), `${preset.why}: one line across the seam`).toBe(1);
      const marks = ["line", "rect", "circle", "path"].map((tag) => container.querySelectorAll(`svg ${tag}`).length);
      expect(marks, `${preset.why}: the grid, one end dot, the wash and the line — nothing at the seam`).toEqual([3, 0, 1, 2]);
      if (preset.trailingNulls !== undefined) expect(Number(lineXs(container).at(-1)), "1 h: the trailing gap").toBeLessThan(RIGHT - 3);
      unmount();
    }

    const month = historyFixture({ stepMs: 3 * HOUR, n: 240, seamIndex: 119 });
    const rows: { why: string; values: (number | null)[]; subpaths: number; lastX?: string }[] = [
      { why: "raw segment unavailable", values: month.values.map((v, i) => (i > 119 ? null : v)), subpaths: 1, lastX: xOf(month, month.times[119] ?? 0).toFixed(1) },
      { why: "an interior rollup hole", values: month.values.map((v, i) => (i === 50 ? null : v)), subpaths: 2 },
    ];
    for (const row of rows) {
      const { container, unmount } = render(<HistoryChart label="30 d" series={[{ label: "CPU", color: "red", values: row.values }]} times={month.times} stepMs={month.stepMs} format={fmt} />);
      expect(subpaths(container, "avg"), row.why).toBe(row.subpaths);
      if (row.lastX !== undefined) expect(lineXs(container).at(-1), `${row.why}: the line ends at the seam`).toBe(row.lastX);
      unmount();
    }
  });

  // HC4 (AC5; D8) — the max line is lighter, drawn under the avg and broken by its own nulls; a
  // series without max has none; the wash is for a single series only.
  it("HC4 — draws a lighter max line under the avg only where max exists, and one wash for one series", () => {
    const f = historyFixture({ stepMs: MIN, n: 40 });
    const max = f.values.map((v, i) => (i === 10 || v === null ? null : v + 5));
    const cpu = render(<HistoryChart label="cpu" series={[{ label: "CPU", color: "red", values: f.values, max }]} times={f.times} stepMs={f.stepMs} format={fmt} />);
    const lines = [...cpu.container.querySelectorAll("path[data-line]")];
    expect(lines.map((p) => p.getAttribute("data-line")), "max first, so it sits under the avg").toEqual(["max", "avg"]);
    expect([lines[0]?.getAttribute("opacity"), lines[0]?.getAttribute("stroke-width")]).toEqual(["0.5", "1.5"]);
    expect([subpaths(cpu.container, "max"), subpaths(cpu.container, "avg")], "max breaks on its own null").toEqual([2, 1]);
    expect(cpu.container.querySelectorAll('path[opacity="0.1"]'), "one wash").toHaveLength(1);
    cpu.unmount();

    const net = render(<HistoryChart label="net" series={[{ label: "rx", color: "red", values: f.values }, { label: "tx", color: "blue", values: f.values }]} times={f.times} stepMs={f.stepMs} format={fmt} />);
    expect([...net.container.querySelectorAll("path[data-line]")].map((p) => p.getAttribute("data-line"))).toEqual(["avg", "avg"]);
    expect(net.container.querySelectorAll('path[opacity="0.1"]'), "no wash for two series").toHaveLength(0);
  });

  // HC5 (AC5; D18) — the tooltip is dated, with seconds only below a 1-min step; its rows name avg
  // and max in text, and a null reads "No data". Leaving hides it.
  it("HC5 — the tooltip header is dated, rows read avg and max, and a null reads No data", () => {
    const f = historyFixture({ stepMs: 15_000, n: 40 });
    const avg = f.values.map((v, i) => (i === 30 ? null : v));
    const max = f.values.map((v) => (v === null ? null : v + 5));
    const { container } = render(<HistoryChart label="cpu" series={[{ label: "CPU", color: "red", values: avg, max }]} times={f.times} stepMs={f.stepMs} format={fmt} />);
    const rowsText = (): (string | null)[] => [...container.querySelectorAll(".chart__tip-row")].map((row) => row.textContent);
    const t = f.times[16] ?? 0;
    expect(new Date(t).getUTCSeconds(), "precondition").toBe(15);

    fireEvent.mouseMove(svgOf(container), { clientX: xOf(f, t) });
    const header = container.querySelector(".chart__tip > div")?.textContent;
    expect(header).toBe(historyTipTime(t, 15_000));
    expect(header).toContain("2026");
    expect(header, "seconds only below a 1-min step").not.toBe(historyTipTime(t, 300_000));
    expect(rowsText()).toEqual([`CPU avg${fmt(avg[16] ?? 0)}`, `CPU max${fmt(max[16] ?? 0)}`]);

    fireEvent.mouseMove(svgOf(container), { clientX: xOf(f, f.times[30] ?? 0) });
    expect(rowsText()).toEqual(["CPU avgNo data", `CPU max${fmt(max[30] ?? 0)}`]);
    fireEvent.mouseLeave(svgOf(container));
    expect(container.querySelector(".chart__tip")).toBeNull();
  });

  // HC6 (AC6; D4, D21) — a drag of ≥ 8 px is one zoom over the sorted, clamped interval; a shorter
  // press is a pick at the hovered point; leaving mid-drag does neither; no onZoom, no selection.
  it("HC6 — a drag zooms, a short press picks, leaving cancels, and no onZoom draws no selection", () => {
    const f = historyFixture({ stepMs: MIN, n: 40 });
    const onZoom = vi.fn();
    const onPick = vi.fn();
    const { container, unmount } = render(<HistoryChart label="z" series={[{ label: "CPU", color: "red", values: f.values }]} times={f.times} stepMs={f.stepMs} format={fmt} onZoom={onZoom} onPick={onPick} />);
    const drag = (from: number, to: number, leave = false): void => {
      fireEvent.mouseMove(svgOf(container), { clientX: from });
      fireEvent.mouseDown(svgOf(container), { clientX: from });
      fireEvent.mouseMove(svgOf(container), { clientX: to });
      if (leave) fireEvent.mouseLeave(svgOf(container));
      fireEvent.mouseUp(svgOf(container), { clientX: to });
    };

    const rows: { why: string; from: number; to: number; zoom: { from: number; to: number } }[] = [
      { why: "left to right", from: 158, to: 358, zoom: { from: tOf(f, 158), to: tOf(f, 358) } },
      { why: "right to left, sorted", from: 358, to: 158, zoom: { from: tOf(f, 158), to: tOf(f, 358) } },
      { why: "into the right margin, clamped", from: 158, to: WIDTH - 5, zoom: { from: tOf(f, 158), to: f.d1 } },
    ];
    for (const row of rows) {
      onZoom.mockClear();
      fireEvent.mouseMove(svgOf(container), { clientX: row.from });
      fireEvent.mouseDown(svgOf(container), { clientX: row.from });
      fireEvent.mouseMove(svgOf(container), { clientX: row.to });
      expect(container.querySelector("rect[data-zoom]"), `${row.why}: the selection`).not.toBeNull();
      fireEvent.mouseUp(svgOf(container), { clientX: row.to });
      expect(onZoom.mock.calls, row.why).toEqual([[row.zoom]]);
    }
    expect(onPick, "a drag never picks").not.toHaveBeenCalled();

    onZoom.mockClear();
    drag(200, 203);
    const at = tOf(f, 203);
    const nearest = f.times.reduce((best, t) => (Math.abs(t - at) < Math.abs(best - at) ? t : best));
    expect([onZoom.mock.calls, onPick.mock.calls], "a 3 px press picks").toEqual([[], [[nearest]]]);

    onPick.mockClear();
    drag(158, 358, true);
    expect([onZoom.mock.calls, onPick.mock.calls], "leaving mid-drag").toEqual([[], []]);
    unmount();

    const pickOnly = render(<HistoryChart label="p" series={[{ label: "CPU", color: "red", values: f.values }]} times={f.times} stepMs={f.stepMs} format={fmt} onPick={onPick} />);
    const svg = svgOf(pickOnly.container);
    fireEvent.mouseDown(svg, { clientX: 158 });
    fireEvent.mouseMove(svg, { clientX: 358 });
    expect(pickOnly.container.querySelector("rect[data-zoom]"), "no onZoom, no selection").toBeNull();
  });

  // W07-T10 (AC5, AC9; `L2-M3-W07` D2, D14, K7, K12) — the overlay draws on the chart's own x mapping,
  // clipped to the domain and never interactive; a missing band hatches through a same-document
  // pattern whose id is the chart's own; and no overlay, or an empty one, changes nothing.
  it("W07-T10 — HistoryChart's overlay: clipped bands, per-chart hatch ids, markers, and no change without one", () => {
    const f = historyFixture({ stepMs: MIN, n: 40 });
    const series = [{ label: "CPU", color: "red", values: f.values }];
    const overlay = {
      bands: [
        { from: f.d0 - 10 * MIN, to: f.d0 + 10 * MIN, kind: "looked" as const, label: "Looked: e3" },
        { from: f.d0 + 20 * MIN, to: f.d0 + 25 * MIN, kind: "missing" as const, label: "No data recorded" },
      ],
      markers: [
        { key: "e6", at: f.d0 + 30 * MIN, label: "Memory · e6" },
        { key: "e9", at: f.d1 + 5 * MIN, label: "Logs · e9" },
      ],
    };
    const { container } = render(<HistoryChart label="cpu" series={series} times={f.times} stepMs={f.stepMs} format={fmt} overlay={overlay} />);
    const looked = container.querySelector("rect[data-band=looked]");
    expect([Number(looked?.getAttribute("x")), Number(looked?.getAttribute("width"))]).toEqual([PLOT.left, xOf(f, f.d0 + 10 * MIN) - PLOT.left]);
    const missing = container.querySelector("rect[data-band=missing]");
    const id = /^url\(#(.+)\)$/.exec(missing?.getAttribute("fill") ?? "")?.[1] ?? "";
    expect(container.querySelector(`pattern[id="${id}"]`)?.getAttribute("patternUnits")).toBe("userSpaceOnUse");
    const markers = [...container.querySelectorAll("g[data-marker]")];
    expect(markers.map((g) => [g.getAttribute("data-marker"), Number(g.querySelector("line")?.getAttribute("x1"))])).toEqual([["e6", xOf(f, f.d0 + 30 * MIN)]]);
    for (const el of [looked, missing, ...markers]) expect(el?.getAttribute("pointer-events")).toBe("none");
    fireEvent.mouseMove(svgOf(container), { clientX: xOf(f, f.times[16] ?? 0) });
    expect(container.querySelector(".chart__tip"), "the overlay does not block hover").not.toBeNull();

    const pair = render(
      <>
        <HistoryChart label="a" series={series} times={f.times} stepMs={f.stepMs} format={fmt} overlay={overlay} />
        <HistoryChart label="b" series={series} times={f.times} stepMs={f.stepMs} format={fmt} overlay={overlay} />
      </>,
    );
    const ids = [...pair.container.querySelectorAll("svg")].map((s) => [s.querySelector("pattern")?.id, s.querySelector("rect[data-band=missing]")?.getAttribute("fill")]);
    expect(ids[0]?.[0]).not.toBe(ids[1]?.[0]);
    for (const [patternId, fill] of ids) expect(fill).toBe(`url(#${patternId ?? ""})`);

    const none = render(<HistoryChart label="cpu" series={series} times={f.times} stepMs={f.stepMs} format={fmt} />);
    const empty = render(<HistoryChart label="cpu" series={series} times={f.times} stepMs={f.stepMs} format={fmt} overlay={{ bands: [], markers: [] }} />);
    for (const host of [none.container, empty.container]) expect(host.querySelectorAll("defs, [data-band], [data-marker]")).toHaveLength(0);
    expect(empty.container.innerHTML).toBe(none.container.innerHTML);
  });

  // W22-T1 (AC3; `L2-M4-W22` D5, D7, D10) — redeploy boundaries and the chain's stop draw on the
  // chart's own x mapping inside the domain only, each with visible text on the roomier side and a
  // `<title>`, never interactive: a click on a boundary still picks the point under it.
  it("W22-T1 — HistoryChart draws labelled boundaries and the stop, clipped and non-interactive", () => {
    const f = historyFixture({ stepMs: MIN, n: 40 });
    const series = [{ label: "CPU", color: "red", values: f.values }];
    const onPick = vi.fn();
    const overlay = {
      bands: [],
      markers: [],
      boundaries: [
        { key: "old", at: f.d0 + 10.4 * MIN, label: "Earlier container old (aaaaaaaaaaaa)" },
        { key: "mid", at: f.d0 + 30.4 * MIN, label: "Earlier container mid (bbbbbbbbbbbb)" },
        { key: "out", at: f.d1 + 5 * MIN, label: "outside" },
      ],
      stop: { at: f.d0 + 5 * MIN, label: "History stops here", title: "History stops here · more" },
    };
    const { container } = render(<HistoryChart label="cpu" series={series} times={f.times} stepMs={f.stepMs} format={fmt} overlay={overlay} onPick={onPick} />);
    const drawn = [...container.querySelectorAll("g[data-boundary]")].map((g) => {
      const text = g.querySelector("text[data-boundary-label]");
      return [g.getAttribute("data-boundary"), Number(g.querySelector("line")?.getAttribute("x1")), text?.textContent, text?.getAttribute("text-anchor"), g.querySelector("title")?.textContent, g.getAttribute("pointer-events")];
    });
    expect(drawn.map(([key, x, ...rest]) => [key, Math.round(Number(x) * 2) / 2, ...rest])).toEqual([
      ["old", Math.round(xOf(f, f.d0 + 10.4 * MIN) * 2) / 2, "Earlier container old (aaaaaaaaaaaa)", "start", "Earlier container old (aaaaaaaaaaaa)", "none"],
      ["mid", Math.round(xOf(f, f.d0 + 30.4 * MIN) * 2) / 2, "Earlier container mid (bbbbbbbbbbbb)", "end", "Earlier container mid (bbbbbbbbbbbb)", "none"],
    ]);
    const stop = container.querySelector("g[data-stop]");
    expect([stop?.querySelector("text[data-stop-label]")?.textContent, stop?.querySelector("title")?.textContent, stop?.getAttribute("pointer-events")]).toEqual(["History stops here", "History stops here · more", "none"]);
    expect(Number(stop?.querySelector("line")?.getAttribute("x1"))).toBeCloseTo(xOf(f, f.d0 + 5 * MIN), 1);
    const svg = svgOf(container);
    const x = xOf(f, f.d0 + 10.4 * MIN);
    fireEvent.mouseMove(svg, { clientX: x });
    fireEvent.mouseDown(svg, { clientX: x, button: 0 });
    fireEvent.mouseUp(svg, { clientX: x });
    expect(onPick.mock.calls).toEqual([[f.times[9]]]);

    const none = render(<HistoryChart label="cpu" series={series} times={f.times} stepMs={f.stepMs} format={fmt} />);
    expect(none.container.querySelectorAll("[data-boundary], [data-stop]")).toHaveLength(0);
  });

  // W22-T2 (AC3; `L2-M4-W22` D6) — a point's label adds one line under the tooltip's time; a null
  // entry or no prop adds none.
  it("W22-T2 — HistoryChart's tooltip shows the hovered point's label, and nothing for null or no prop", () => {
    const f = historyFixture({ stepMs: MIN, n: 40 });
    const series = [{ label: "CPU", color: "red", values: f.values }];
    const pointLabels = f.times.map((_, i) => (i < 10 ? "Earlier container old (aaaaaaaaaaaa)" : null));
    const rows: { why: string; labels?: (string | null)[]; at: number; tip: string | null }[] = [
      { why: "a labelled point", labels: pointLabels, at: 4, tip: "Earlier container old (aaaaaaaaaaaa)" },
      { why: "a null entry", labels: pointLabels, at: 20, tip: null },
      { why: "no prop", at: 4, tip: null },
    ];
    for (const row of rows) {
      const { container, unmount } = render(<HistoryChart label="cpu" series={series} times={f.times} stepMs={f.stepMs} format={fmt} pointLabels={row.labels} />);
      fireEvent.mouseMove(svgOf(container), { clientX: xOf(f, f.times[row.at] ?? 0) });
      expect(container.querySelector(".chart__tip"), row.why).not.toBeNull();
      expect(container.querySelector("[data-tip-label]")?.textContent ?? null, row.why).toBe(row.tip);
      unmount();
    }
  });
});
