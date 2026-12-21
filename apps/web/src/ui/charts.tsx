"use client";

/**
 * Charts, hand-drawn in SVG so the marks follow one spec everywhere: 2px round-joined lines, a
 * ~10% area wash, an 8px end dot with a 2px surface ring, hairline grid, and labels in text
 * tokens — the mark beside them carries the colour. One y-axis per chart, always.
 *
 * `L1-M5-W11` (🔶18): `Sparkline` and `LineChart` place samples **by time** — the window ends at
 * the `end` the caller passes (the newest sample's timestamp, never the browser's clock), and a gap
 * between two samples longer than `breakAfterMs` breaks the line.
 *
 * `L1-M5-W12` (🔶18): given `format`, `Sparkline` takes `LineChart`'s hover — a line and a dot at
 * the nearest sample by time, and a tooltip below the chart with its time and formatted value.
 *
 * `L2-M2-W01` (🔶8): `HistoryChart`, the history mode, is a new component beside the live ones,
 * which it leaves unchanged (D10). Absolute, dated, viewer-local ticks (D16); a dated tooltip
 * (D18); a line that breaks at a null or a missing grid point and nowhere else, so the tier seam
 * never shows (D9); an avg line with a lighter max line (D8); drag to zoom, click to pick (D4).
 *
 * `L2-M3-W07` (D2): `HistoryChart` takes an optional `overlay` of caller annotations — bands (a
 * "looked" wash, or a "missing" hatch from a same-document `<pattern>` whose id comes from `useId`)
 * and dashed markers — drawn inside its own SVG on its own x mapping, clipped to the domain, never
 * interactive. Without one, or with empty arrays, the markup is exactly as before; the chart's own
 * nulls stay absence with no mark (D-223), and a missing-data band is only ever the caller's word.
 *
 * `L2-M4-W22` (D10, 🔶18): the overlay also takes redeploy `boundaries` (a dashed `--label-3` line
 * with a visible label naming the earlier container) and a chain `stop` (a solid line with a short
 * label and the full text as `<title>`), and the chart takes `pointLabels`, a line under the
 * tooltip's time per point. All optional, plain data (D-317), non-interactive; absent = as before.
 */

import { useId, useLayoutEffect, useRef, useState } from "react";

import type { MetricsColumn } from "@/lib/api/types";

export function useWidth<T extends HTMLElement>(): [React.RefObject<T | null>, number] {
  const ref = useRef<T | null>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    setWidth(el.clientWidth);
    const observer = new ResizeObserver(([entry]) => entry && setWidth(Math.round(entry.contentRect.width)));
    observer.observe(el);
    return () => observer.disconnect();
  }, []);
  return [ref, width];
}

function niceMax(value: number): number {
  if (value <= 0) return 1;
  const pow = 10 ** Math.floor(Math.log10(value));
  const n = value / pow;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * pow;
}

/** Byte axes read better on binary steps (256 MB, 1 GB) than on decimal ones. */
function niceMaxBytes(value: number): number {
  if (value <= 0) return 1024;
  const pow = 1024 ** Math.floor(Math.log(value) / Math.log(1024));
  const n = value / pow;
  const step = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024].find((s) => n <= s) ?? 1024;
  return step * pow;
}

// ---------------------------------------------------------------- placement by time (🔶18)
/** Index range `[from, to)` into `times`. */
export type TimeRun = readonly [from: number, to: number];

/**
 * Runs of samples with `end − windowMs ≤ t ≤ end`, split where `times[i] − times[i−1] > breakAfterMs`.
 * `times` ascends strictly (supersede). `breakAfterMs` undefined = never split.
 */
export function timeRuns(times: readonly number[], end: number, windowMs: number, breakAfterMs?: number): TimeRun[] {
  const runs: TimeRun[] = [];
  const start = end - windowMs;
  let from = -1;
  let to = -1;
  for (let i = 0; i < times.length; i++) {
    const t = times[i] ?? Number.NaN;
    if (!(t >= start && t <= end)) continue;
    if (from >= 0 && breakAfterMs !== undefined && t - (times[to - 1] ?? t) > breakAfterMs) {
      runs.push([from, to]);
      from = -1;
    }
    if (from < 0) from = i;
    to = i + 1;
  }
  if (from >= 0) runs.push([from, to]);
  return runs;
}

/** `end` sits at `left + width`, `end − windowMs` at `left`, whatever the absolute epoch. */
export const xAtTime = (t: number, end: number, windowMs: number, left: number, width: number): number => left + width * (1 - (end - t) / windowMs);

/** D12: true labels at any sample interval — quarters in seconds up to 1 min, whole minutes past 2. */
export function timeTicks(windowMs: number): { offsetMs: number; text: string }[] {
  const ticks: { offsetMs: number; text: string }[] = [];
  if (windowMs >= 120_000) {
    for (let k = Math.floor(windowMs / 60_000); k >= 1; k--) ticks.push({ offsetMs: k * 60_000, text: `−${k} min` });
  } else {
    for (let q = 4; q >= 1; q--) ticks.push({ offsetMs: (windowMs * q) / 4, text: `−${Math.round((windowMs * q) / 4000)} s` });
  }
  ticks.push({ offsetMs: 0, text: "now" });
  return ticks;
}

/** One `M…L…` subpath per run; a one-sample run is `M x y L x y`, a round-capped dot. */
function runPath(runs: readonly TimeRun[], x: (i: number) => number, y: (i: number) => number): string {
  return runs
    .map(([from, to]) => {
      let d = "";
      for (let i = from; i < to; i++) d += `${i === from ? "M" : "L"}${x(i).toFixed(1)} ${y(i).toFixed(1)}`;
      return to - from === 1 ? `${d}L${x(from).toFixed(1)} ${y(from).toFixed(1)}` : d;
    })
    .join("");
}

/** One closed wash per run of two or more samples, down to `base`. */
function runAreas(runs: readonly TimeRun[], x: (i: number) => number, y: (i: number) => number, base: number): string[] {
  return runs.filter(([from, to]) => to - from > 1).map((run) => `${runPath([run], x, y)}L${x(run[1] - 1).toFixed(1)} ${base}L${x(run[0]).toFixed(1)} ${base}Z`);
}

const indicesOf = (runs: readonly TimeRun[]): number[] => runs.flatMap(([from, to]) => Array.from({ length: to - from }, (_, k) => from + k));

// ---------------------------------------------------------------- Sparkline
type SparklineProps = {
  times: readonly number[];
  values: readonly number[];
  /** The right edge (epoch ms); default = the last of `times`; `null` = draw nothing. */
  end?: number | null;
  windowMs?: number;
  breakAfterMs?: number;
  height?: number;
  color?: string;
  max?: number;
  /** Without `max`, the y top is the highest value shown times this (owner 2026-11-29: memory passes 2). */
  headroom?: number;
  label: string;
  /** `L1-M5-W12` (🔶18): the tile's own formatter. Given → mouse hover with a tooltip; absent → no hover (HealthPage). */
  format?: (value: number) => string;
};

/** Fills from the right: the window ends at `end`, and an empty stretch leaves air on the left. */
export function Sparkline({ times, values, end, windowMs = 60_000, breakAfterMs, height = 32, color = "var(--series-1)", max, headroom = 1.15, label, format }: SparklineProps): React.JSX.Element {
  const [ref, width] = useWidth<HTMLDivElement>();
  // W11 D13: the pointer's place as ms before the right edge; the sample is resolved per render.
  const [hoverAgo, setHoverAgo] = useState<number | null>(null);
  const pad = 5;
  const plotW = width - pad * 2;
  const right = end === undefined ? (times[times.length - 1] ?? null) : end;
  const runs = right === null ? [] : timeRuns(times, right, windowMs, breakAfterMs);
  const visible = indicesOf(runs);
  const top = max ?? niceMax(Math.max(0, ...visible.map((i) => values[i] ?? 0)) * headroom);
  const x = (i: number): number => xAtTime(times[i] ?? 0, right ?? 0, windowMs, pad, plotW);
  const y = (i: number): number => height - pad - (Math.min(values[i] ?? 0, top) / top) * (height - pad * 2);
  const last = visible[visible.length - 1];
  const drawn = width > 0 && visible.length > 1 && last !== undefined;

  // W12 D7: hover lives only while the line is drawn; clearing it here (guarded) means a chart
  // hidden mid-hover (width 0) never brings a ghost tip back when it reappears.
  if ((!drawn || format === undefined) && hoverAgo !== null) setHoverAgo(null);

  let hover: number | undefined;
  if (drawn && format !== undefined && hoverAgo !== null && right !== null) {
    const at = right - hoverAgo;
    for (const i of visible) if (hover === undefined || Math.abs((times[i] ?? 0) - at) < Math.abs((times[hover] ?? 0) - at)) hover = i;
  }
  const hoverTime = hover === undefined ? undefined : times[hover];

  const onMove = (e: React.MouseEvent<SVGSVGElement>): void => {
    const rect = e.currentTarget.getBoundingClientRect();
    // W12 D9: clamped to the plot, not dropped — a 5 px pad on a ≤ 150 px chart must not lose hover.
    const px = Math.min(Math.max(e.clientX - rect.left, pad), pad + plotW);
    setHoverAgo(plotW > 0 ? windowMs * (1 - (px - pad) / plotW) : null);
  };
  const handlers = format === undefined ? {} : { onMouseMove: onMove, onMouseLeave: () => setHoverAgo(null) };

  return (
    <div ref={ref} className="chart" style={{ height }} role="img" aria-label={label}>
      {drawn && (
        <svg height={height} viewBox={`0 0 ${width} ${height}`} {...handlers}>
          {runAreas(runs, x, y, height - pad).map((d, k) => (
            <path key={k} d={d} fill={color} opacity={0.1} />
          ))}
          <path d={runPath(runs, x, y)} fill="none" stroke={color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
          {hover === undefined && last !== undefined && <circle cx={x(last)} cy={y(last)} r={4} fill={color} stroke="var(--bg-elevated)" strokeWidth={2} />}
          {hover !== undefined && (
            <g pointerEvents="none">
              <line x1={x(hover)} x2={x(hover)} y1={0} y2={height} stroke="var(--label-3)" strokeWidth={1} />
              <circle cx={x(hover)} cy={y(hover)} r={4} fill={color} stroke="var(--bg-elevated)" strokeWidth={2} />
            </g>
          )}
        </svg>
      )}
      {/* W12 D6/D10: placed by CSS only (below the chart, right edges aligned); the tile names the metric. */}
      {hover !== undefined && hoverTime !== undefined && format !== undefined && (
        <div className="chart__tip chart__tip--below">
          <div className="t-caption t-secondary" style={{ marginBottom: 3 }}>
            {new Date(hoverTime).toLocaleTimeString()}
          </div>
          <div className="chart__tip-row">
            <span className="chart__key" style={{ background: color }} />
            <b>{format(values[hover] ?? 0)}</b>
          </div>
        </div>
      )}
    </div>
  );
}

// ---------------------------------------------------------------- LineChart
export type Series = { label: string; color: string; values: readonly number[] };

type LineChartProps = {
  series: Series[];
  /** Epoch ms for each sample; shared by every series. */
  times: readonly number[];
  /** The right edge (epoch ms), the newest sample's timestamp; `null` = no samples drawn. */
  end: number | null;
  windowMs: number;
  breakAfterMs?: number;
  height?: number;
  format: (value: number) => string;
  unit?: "bytes" | "number";
  max?: number;
  /** Without `max`, the y top is the highest value shown times this (owner 2026-11-29: memory passes 2). */
  headroom?: number;
  label: string;
};

export function LineChart({ series, times, end, windowMs, breakAfterMs, height = 180, format, unit = "number", max, headroom = 1.1, label }: LineChartProps): React.JSX.Element {
  const [ref, width] = useWidth<HTMLDivElement>();
  // D13: the pointer's place on the axis, as ms before the right edge; the sample is resolved per render.
  const [hoverAgo, setHoverAgo] = useState<number | null>(null);
  const m = { top: 10, right: 12, bottom: 22, left: 58 };
  const innerW = Math.max(0, width - m.left - m.right);
  const innerH = height - m.top - m.bottom;

  // Computed per render, never memoised on `times`/`values`: they are mutated in place (spec R3).
  const right = end ?? 0;
  const runs = end === null ? [] : timeRuns(times, end, windowMs, breakAfterMs);
  const visible = indicesOf(runs);
  const peak = Math.max(0, ...series.flatMap((s) => visible.map((i) => s.values[i] ?? 0)));
  const top = max ?? (unit === "bytes" ? niceMaxBytes(peak * headroom) : niceMax(peak * headroom));
  const xAt = (i: number): number => xAtTime(times[i] ?? right, right, windowMs, m.left, innerW);
  const yAt = (v: number): number => m.top + innerH - (Math.min(v, top) / top) * innerH;
  const paths = series.map((s) => runPath(runs, xAt, (i) => yAt(s.values[i] ?? 0)));
  const last = visible[visible.length - 1];

  let hover: number | undefined;
  if (hoverAgo !== null) {
    const at = right - hoverAgo;
    for (const i of visible) if (hover === undefined || Math.abs((times[i] ?? 0) - at) < Math.abs((times[hover] ?? 0) - at)) hover = i;
  }

  const onMove = (e: React.MouseEvent<SVGSVGElement>): void => {
    const rect = e.currentTarget.getBoundingClientRect();
    const x = e.clientX - rect.left;
    setHoverAgo(visible.length === 0 || innerW <= 0 || x < m.left || x > m.left + innerW ? null : windowMs * (1 - (x - m.left) / innerW));
  };

  const ticks = [0, 0.5, 1];
  const tipLeft = hover === undefined ? 0 : Math.min(Math.max(xAt(hover) + 12, 0), Math.max(0, width - 170));

  return (
    <div ref={ref} className="chart" style={{ height }}>
      {width > 0 && (
        <svg height={height} viewBox={`0 0 ${width} ${height}`} onMouseMove={onMove} onMouseLeave={() => setHoverAgo(null)} role="img" aria-label={label}>
          {ticks.map((t) => (
            <g key={t}>
              <line x1={m.left} x2={m.left + innerW} y1={yAt(top * t)} y2={yAt(top * t)} stroke={t === 0 ? "var(--chart-axis)" : "var(--chart-grid)"} strokeWidth={1} />
              <text x={m.left - 8} y={yAt(top * t) + 3.5} fontSize={10} fill="var(--label-3)" textAnchor="end">
                {format(top * t)}
              </text>
            </g>
          ))}
          {timeTicks(windowMs).map(({ offsetMs, text }) => (
            <text key={offsetMs} x={xAtTime(right - offsetMs, right, windowMs, m.left, innerW)} y={height - 5} fontSize={10} fill="var(--label-3)" textAnchor={offsetMs === 0 ? "end" : offsetMs === windowMs ? "start" : "middle"}>
              {text}
            </text>
          ))}
          {series.length === 1 &&
            runAreas(runs, xAt, (i) => yAt(series[0]!.values[i] ?? 0), m.top + innerH).map((d, k) => <path key={k} d={d} fill={series[0]!.color} opacity={0.1} />)}
          {paths.map((d, i) => (
            <path key={series[i]!.label} d={d} fill="none" stroke={series[i]!.color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
          ))}
          {hover === undefined &&
            last !== undefined &&
            series.map((s) => <circle key={s.label} cx={xAt(last)} cy={yAt(s.values[last] ?? 0)} r={4} fill={s.color} stroke="var(--chart-surface)" strokeWidth={2} />)}
          {hover !== undefined && (
            <g pointerEvents="none">
              <line x1={xAt(hover)} x2={xAt(hover)} y1={m.top} y2={m.top + innerH} stroke="var(--label-3)" strokeWidth={1} />
              {series.map((s) => (
                <circle key={s.label} cx={xAt(hover)} cy={yAt(s.values[hover] ?? 0)} r={4} fill={s.color} stroke="var(--chart-surface)" strokeWidth={2} />
              ))}
            </g>
          )}
        </svg>
      )}
      {hover !== undefined && times[hover] !== undefined && (
        <div className="chart__tip" style={{ left: tipLeft }}>
          <div className="t-caption t-secondary" style={{ marginBottom: 3 }}>
            {new Date(times[hover]!).toLocaleTimeString()}
          </div>
          {series.map((s) => (
            <div key={s.label} className="chart__tip-row">
              <span className="chart__key" style={{ background: s.color }} />
              {s.label}
              <b>{format(s.values[hover] ?? 0)}</b>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

export function Legend({ series }: { series: { label: string; color: string }[] }): React.JSX.Element {
  return (
    <div className="legend">
      {series.map((s) => (
        <span key={s.label}>
          <i className="chart__key" style={{ background: s.color }} />
          {s.label}
        </span>
      ))}
    </div>
  );
}

// ---------------------------------------------------------------- Meter
export function Meter({ value, max, label, size }: { value: number; max: number; label: string; size?: "lg" }): React.JSX.Element {
  const ratio = max > 0 ? Math.min(1, value / max) : 0;
  const tone = ratio > 0.9 ? "meter--crit" : ratio > 0.75 ? "meter--warn" : "";
  return (
    <div className={`meter ${tone} ${size === "lg" ? "meter--lg" : ""}`} role="meter" aria-label={label} aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(ratio * 100)}>
      <div className="meter__fill" style={{ width: `${ratio === 0 ? 0 : Math.max(ratio * 100, 1.5)}%` }} />
    </div>
  );
}

// ---------------------------------------------------------------- StackedBars
export type Bucket = { start: number; parts: number[] };

type StackedBarsProps = { buckets: Bucket[]; colors: string[]; labels: string[]; height?: number; bucketMs: number; label: string; onSelect?: (bucket: Bucket) => void };

/** Volume-over-time histogram: capped bar width, 4px rounded tops, a 2px surface gap between segments. */
export function StackedBars({ buckets, colors, labels, height = 120, bucketMs, label, onSelect }: StackedBarsProps): React.JSX.Element {
  const [ref, width] = useWidth<HTMLDivElement>();
  const [hover, setHover] = useState<number | null>(null);
  const m = { top: 8, bottom: 20, left: 0, right: 0 };
  const innerH = height - m.top - m.bottom;
  const top = niceMax(Math.max(1, ...buckets.map((b) => b.parts.reduce((a, c) => a + c, 0))));
  const slot = buckets.length > 0 ? (width - m.left - m.right) / buckets.length : 0;
  const barW = Math.min(24, Math.max(2, slot - 3));
  const long = bucketMs * buckets.length > 36 * 3_600_000;
  const fmt = (ms: number): string => (long ? new Date(ms).toLocaleDateString(undefined, { month: "short", day: "numeric" }) : new Date(ms).toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit" }));
  const hovered = hover === null ? undefined : buckets[hover];

  return (
    <div ref={ref} className="chart" style={{ height }}>
      {width > 0 && (
        <svg height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={label} onMouseLeave={() => setHover(null)}>
          <line x1={0} x2={width} y1={m.top + innerH} y2={m.top + innerH} stroke="var(--chart-axis)" strokeWidth={1} />
          <line x1={0} x2={width} y1={m.top} y2={m.top} stroke="var(--chart-grid)" strokeWidth={1} />
          <text x={2} y={m.top + 11} fontSize={10} fill="var(--label-3)">
            {top.toLocaleString()}
          </text>
          {buckets.map((b, i) => {
            const x = m.left + i * slot + (slot - barW) / 2;
            let y = m.top + innerH;
            const lastPart = b.parts.reduce((acc, v, idx) => (v > 0 ? idx : acc), -1);
            return (
              <g key={b.start} opacity={hover === null || hover === i ? 1 : 0.45} style={{ transition: "opacity 120ms" }}>
                {b.parts.map((v, part) => {
                  if (v <= 0) return null;
                  const h = Math.max(1.5, (v / top) * innerH);
                  y -= h;
                  const gap = part > 0 ? 2 : 0;
                  const r = part === lastPart ? Math.min(4, barW / 2, h) : 0;
                  const hh = Math.max(0.5, h - gap);
                  // Rounded at the data end only; square where it meets the baseline or the segment below.
                  const d = `M${x} ${y + hh}V${y + r}Q${x} ${y} ${x + r} ${y}H${x + barW - r}Q${x + barW} ${y} ${x + barW} ${y + r}V${y + hh}Z`;
                  return <path key={part} d={d} fill={colors[part]} />;
                })}
                <rect x={m.left + i * slot} y={m.top} width={slot} height={innerH} fill="transparent" onMouseEnter={() => setHover(i)} onClick={() => onSelect?.(b)} style={{ cursor: onSelect ? "pointer" : "default" }} />
              </g>
            );
          })}
          {[0, 0.25, 0.5, 0.75, 1].map((f) => {
            const b = buckets[Math.min(buckets.length - 1, Math.round(f * (buckets.length - 1)))];
            return b ? (
              <text key={f} x={f * width} y={height - 5} fontSize={10} fill="var(--label-3)" textAnchor={f === 0 ? "start" : f === 1 ? "end" : "middle"}>
                {f === 1 ? "now" : fmt(b.start)}
              </text>
            ) : null;
          })}
        </svg>
      )}
      {hovered && hover !== null && (
        <div className="chart__tip" style={{ left: Math.min(Math.max(hover * slot - 60, 0), Math.max(0, width - 170)) }}>
          <div className="t-caption t-secondary" style={{ marginBottom: 3 }}>
            {fmt(hovered.start)} – {fmt(hovered.start + bucketMs)}
          </div>
          {labels.map((name, part) => (
            <div key={name} className="chart__tip-row">
              <span className="chart__key" style={{ background: colors[part], height: 8, width: 8 }} />
              {name}
              <b>{(hovered.parts[part] ?? 0).toLocaleString()}</b>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

// ---------------------------------------------------------------- HistoryChart (L2-M2-W01, 🔶8)
/** `L2-M2-W01` (🔶8): a history series; `values` (the avg) and the optional lighter `max` line, each aligned with `times`. */
export type HistorySeries = { label: string; color: string; values: MetricsColumn; max?: MetricsColumn };

export type HistoryChartProps = {
  series: HistorySeries[];
  /** Epoch ms window ends, strictly ascending, shared by every series (`StatsHistory.times`). */
  times: readonly number[];
  /** The grid step, `stepSeconds × 1000`. A run breaks at a null or where Δt > stepMs (D9). */
  stepMs: number;
  height?: number;
  format: (value: number) => string;
  /** The y nice-max: binary steps for bytes, as `LineChart`. */
  unit?: "bytes" | "number";
  /** A fixed y top. W02 passed the memory limit; since the owner's change of 2026-11-29 memory passes `headroom` instead. */
  max?: number;
  /** Without `max`, the y top is the highest value shown times this (owner 2026-11-29: memory passes 2). */
  headroom?: number;
  label: string;
  /** D4: a drag of ≥ 8 px → the selected interval, epoch ms, sorted, clamped to the domain. */
  onZoom?: (range: { from: number; to: number }) => void;
  /** D4: a click (< 8 px of travel) → the hovered point's time (W02: the Logs tab). */
  onPick?: (time: number) => void;
  /** `L2-M3-W07` D2: caller annotations; absent or empty draws nothing extra. */
  overlay?: HistoryOverlay;
  /** `L2-M4-W22` D6: per point, aligned with `times`; a string adds a line under the tooltip's time. Absent = today. */
  pointLabels?: readonly (string | null)[];
};

/** `L2-M3-W07` (D2): caller annotations over a history chart, epoch ms; drawn inside the SVG, never interactive. */
export type HistoryBand = { from: number; to: number; kind: "looked" | "missing"; label: string };
export type HistoryMarker = { key: string; at: number; label: string };
/** `L2-M4-W22` D5: a redeploy at `at`; `label` names the EARLIER container (drawn, and as `<title>`). */
export type HistoryBoundary = { key: string; at: number; label: string };
/** `L2-M4-W22` D7: where a chain stops; `label` drawn, `title` (the full text) as `<title>`. */
export type HistoryStop = { at: number; label: string; title: string };
export type HistoryOverlay = { bands: readonly HistoryBand[]; markers: readonly HistoryMarker[]; boundaries?: readonly HistoryBoundary[]; stop?: HistoryStop };

/** D4: travel below this is a click, never a zoom. */
const ZOOM_MIN_DRAG_PX = 8;

const isValue = (v: number | null | undefined): v is number => typeof v === "number" && Number.isFinite(v);

/** D9: runs of indices with a finite value, split at a null and where `times[i] − times[i−1] > stepMs`. */
export function historyRuns(times: readonly number[], values: MetricsColumn, stepMs: number): TimeRun[] {
  const runs: TimeRun[] = [];
  let from = -1;
  for (let i = 0; i < times.length; i++) {
    if (!isValue(values[i])) {
      if (from >= 0) runs.push([from, i]);
      from = -1;
      continue;
    }
    if (from >= 0 && (times[i] ?? 0) - (times[i - 1] ?? 0) > stepMs) {
      runs.push([from, i]);
      from = -1;
    }
    if (from < 0) from = i;
  }
  if (from >= 0) runs.push([from, times.length]);
  return runs;
}

export type HistoryTick = { at: number; label: "second" | "time" | "day" | "month"; sub: "date" | "year" | null };

const MINUTE = 60_000;
const HOUR = 3_600_000;
const DAY = 86_400_000;

/** D16's ladder; `nominalMin` is the shortest an interval of the rung can be. */
type Rung = { unit: "clock"; ms: number; label: "second" | "time"; nominalMin: number } | { unit: "day" | "month"; n: number; nominalMin: number };

const LADDER: readonly Rung[] = [
  ...[1, 2, 5, 10, 15, 30].map((s): Rung => ({ unit: "clock", ms: s * 1_000, label: "second", nominalMin: s * 1_000 })),
  ...[1, 2, 5, 10, 15, 30].map((m): Rung => ({ unit: "clock", ms: m * MINUTE, label: "time", nominalMin: m * MINUTE })),
  ...[1, 2, 3, 6, 12].map((h): Rung => ({ unit: "clock", ms: h * HOUR, label: "time", nominalMin: h * HOUR })),
  ...[1, 2, 7, 14].map((n): Rung => ({ unit: "day", n, nominalMin: n * 23 * HOUR })),
  ...(
    [
      [1, 28],
      [2, 59],
      [3, 89],
      [6, 181],
      [12, 365],
    ] as const
  ).map(([n, days]): Rung => ({ unit: "month", n, nominalMin: days * DAY })),
];

/** Candidate instants of a rung from the local calendar day of `from`, ascending, until past `to`. */
function* rungInstants(rung: Rung, from: number, to: number): Generator<number> {
  const start = new Date(from);
  const [y, mo, d] = [start.getFullYear(), start.getMonth(), start.getDate()];
  if (rung.unit === "clock") {
    // Wall-clock stepping from local midnight: the spring-forward hour repeats an instant (dropped by
    // the caller) and the fall-back hour is never repeated. Start one step before `from`'s wall time.
    const wall = ((start.getHours() * 60 + start.getMinutes()) * 60 + start.getSeconds()) * 1_000 + start.getMilliseconds();
    for (let k = Math.max(0, Math.floor(wall / rung.ms) - 1); ; k++) {
      const t = new Date(y, mo, d, 0, 0, 0, k * rung.ms).getTime();
      if (t > to) return;
      yield t;
    }
  }
  for (let j = 0; ; j++) {
    const date = rung.unit === "day" ? new Date(y, mo, d + j) : new Date(y, mo + j, 1);
    if (date.getTime() > to) return;
    if (rung.unit === "day") {
      const dayNumber = Date.UTC(date.getFullYear(), date.getMonth(), date.getDate()) / DAY;
      // 7 and 14 d land on Mondays: Unix day 0 was a Thursday.
      if (rung.n === 1 || (rung.n === 2 ? dayNumber % 2 === 0 : (dayNumber + 3) % rung.n === 0)) yield date.getTime();
    } else if ((date.getFullYear() * 12 + date.getMonth()) % rung.n === 0) {
      yield date.getTime();
    }
  }
}

/** D16. Viewer-local; ascending; every `at` in [from, to]; at most `maxTicks` (DST aside, R5). */
export function historyTicks(from: number, to: number, maxTicks: number): HistoryTick[] {
  const span = to - from;
  const rung = LADDER.find((r) => span / r.nominalMin < maxTicks) ?? LADDER[LADDER.length - 1];
  if (rung === undefined || !(span >= 0)) return [];
  const label = rung.unit === "clock" ? rung.label : rung.unit;
  const ticks: HistoryTick[] = [];
  let previous: Date | undefined;
  for (const at of rungInstants(rung, from, to)) {
    if (at < from || (previous !== undefined && at <= previous.getTime())) continue;
    const date = new Date(at);
    const changed = rung.unit === "clock" ? previous?.toDateString() !== date.toDateString() : previous?.getFullYear() !== date.getFullYear();
    ticks.push({ at, label, sub: changed ? (rung.unit === "clock" ? "date" : "year") : null });
    previous = date;
  }
  return ticks;
}

/** [primary, second line | null], via `toLocale{Time,Date}String(undefined, …)`. */
export function historyTickText(tick: HistoryTick): [string, string | null] {
  const date = new Date(tick.at);
  const primary =
    tick.label === "second"
      ? date.toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit", second: "2-digit" })
      : tick.label === "time"
        ? date.toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit" })
        : tick.label === "day"
          ? date.toLocaleDateString(undefined, { month: "short", day: "numeric" })
          : date.toLocaleDateString(undefined, { month: "short" });
  const second = tick.sub === "date" ? date.toLocaleDateString(undefined, { month: "short", day: "numeric" }) : tick.sub === "year" ? date.toLocaleDateString(undefined, { year: "numeric" }) : null;
  return [primary, second];
}

/** D18: the tooltip header — year, month (short), day, hour, 2-digit minute; + 2-digit second when stepMs < 60_000. */
export function historyTipTime(t: number, stepMs: number): string {
  return new Date(t).toLocaleString(undefined, { year: "numeric", month: "short", day: "numeric", hour: "numeric", minute: "2-digit", ...(stepMs < MINUTE ? { second: "2-digit" } : {}) });
}

/**
 * The history mode (`L2-M2-W01` §6.3). The x domain is the covered interval `[times[0] − stepMs,
 * times[n−1]]` (D17), each point at its window end. Every null is absence (D9): no seam, gap or
 * outage mark. Hover resolves the nearest grid index by time, nulls included (D18). Given `onZoom`
 * or `onPick`, a press-and-release is a zoom (≥ 8 px) or a pick (D4; mouse events, D21).
 */
export function HistoryChart({ series, times, stepMs, height = 180, format, unit = "number", max, headroom = 1.1, label, onZoom, onPick, overlay, pointLabels }: HistoryChartProps): React.JSX.Element {
  // W07 D2: one hatch pattern id per chart instance, so several charts on a page never share one.
  const hatchId = `${useId()}hatch`;
  const [ref, width] = useWidth<HTMLDivElement>();
  const [hoverAt, setHoverAt] = useState<number | null>(null);
  /** The drag's ends in svg px, clamped to the plot; `null` = no button down. */
  const [drag, setDrag] = useState<{ from: number; to: number } | null>(null);
  const m = { top: 10, right: 12, bottom: 34, left: 58 };
  const innerW = Math.max(0, width - m.left - m.right);
  const innerH = height - m.top - m.bottom;
  const n = times.length;
  const drawn = width > 0 && n > 0;

  // Hover and drag live only while the chart is drawn, so a hidden chart brings back no ghost (W12 D7).
  if (!drawn && (hoverAt !== null || drag !== null)) {
    setHoverAt(null);
    setDrag(null);
  }

  const d0 = (times[0] ?? 0) - stepMs;
  const d1 = times[n - 1] ?? 0;
  const xAtT = (t: number): number => m.left + (d1 > d0 ? (innerW * (t - d0)) / (d1 - d0) : 0);
  const xAt = (i: number): number => xAtT(times[i] ?? d0);
  const clampPx = (px: number): number => Math.min(Math.max(px, m.left), m.left + innerW);
  const tAt = (px: number): number => Math.round(d0 + (innerW > 0 ? ((clampPx(px) - m.left) / innerW) * (d1 - d0) : 0));

  const peak = Math.max(0, ...series.flatMap((s) => [...s.values, ...(s.max ?? [])].filter(isValue)));
  const top = max ?? (unit === "bytes" ? niceMaxBytes(peak * headroom) : niceMax(peak * headroom));
  const yAt = (v: number): number => m.top + innerH - (Math.min(v, top) / top) * innerH;
  const yOf =
    (column: MetricsColumn) =>
    (i: number): number =>
      yAt(column[i] ?? 0);

  let hover: number | undefined;
  if (drawn && hoverAt !== null) {
    for (let i = 0; i < n; i++) if (hover === undefined || Math.abs((times[i] ?? 0) - hoverAt) < Math.abs((times[hover] ?? 0) - hoverAt)) hover = i;
  }
  const hoverTime = hover === undefined ? undefined : times[hover];

  const interactive = onZoom !== undefined || onPick !== undefined;
  const svgX = (e: React.MouseEvent<SVGSVGElement>): number => e.clientX - e.currentTarget.getBoundingClientRect().left;
  const inPlot = (x: number): boolean => innerW > 0 && x >= m.left && x <= m.left + innerW;

  const onMove = (e: React.MouseEvent<SVGSVGElement>): void => {
    const x = svgX(e);
    setHoverAt(inPlot(x) ? tAt(x) : null);
    if (drag !== null) setDrag({ from: drag.from, to: clampPx(x) });
  };
  const onDown = (e: React.MouseEvent<SVGSVGElement>): void => {
    const x = svgX(e);
    if (e.button !== 0 || !inPlot(x)) return;
    setHoverAt(tAt(x));
    setDrag({ from: clampPx(x), to: clampPx(x) });
  };
  const onUp = (e: React.MouseEvent<SVGSVGElement>): void => {
    if (drag === null) return;
    const end = clampPx(svgX(e));
    const [a, b] = [Math.min(drag.from, end), Math.max(drag.from, end)];
    setDrag(null);
    if (onZoom !== undefined && b - a >= ZOOM_MIN_DRAG_PX) onZoom({ from: tAt(a), to: tAt(b) });
    else if (hoverTime !== undefined) onPick?.(hoverTime);
  };
  const onLeave = (): void => {
    setHoverAt(null);
    setDrag(null);
  };

  const maxTicks = Math.max(2, Math.floor(innerW / 80));
  const tipLeft = hover === undefined ? 0 : Math.min(Math.max(xAt(hover) + 12, 0), Math.max(0, width - 170));
  const selection = onZoom !== undefined && drag !== null && Math.abs(drag.to - drag.from) >= 1 ? drag : null;
  const only = series.length === 1 ? series[0] : undefined;
  const tipRows = (s: HistorySeries): { text: string; column: MetricsColumn; light: boolean }[] =>
    s.max === undefined
      ? [{ text: s.label, column: s.values, light: false }]
      : [
          { text: `${s.label} avg`, column: s.values, light: false },
          { text: `${s.label} max`, column: s.max, light: true },
        ];
  // W07 D2: the caller's bands, clipped to the domain (an empty one is skipped), and the markers inside it.
  const bands = (overlay?.bands ?? []).flatMap((band) => {
    const a = Math.max(band.from, d0);
    const b = Math.min(band.to, d1);
    return b > a ? [{ band, a, b }] : [];
  });
  const markers = (overlay?.markers ?? []).filter((marker) => marker.at >= d0 && marker.at <= d1);
  const hatched = bands.some(({ band }) => band.kind === "missing");
  // W22 D10: redeploy boundaries and the chain's stop, inside the domain only, as the markers.
  const inDomain = (at: number): boolean => at >= d0 && at <= d1;
  const boundaries = (overlay?.boundaries ?? []).filter((b) => inDomain(b.at));
  const stop = overlay?.stop !== undefined && inDomain(overlay.stop.at) ? overlay.stop : undefined;
  /** A label on the side of `x` with more room. */
  const labelAt = (x: number): { x: number; textAnchor: "start" | "end" } => (x - m.left >= m.left + innerW - x ? { x: x - 4, textAnchor: "end" } : { x: x + 4, textAnchor: "start" });
  const tipLabel = hover === undefined ? undefined : pointLabels?.[hover];

  return (
    <div ref={ref} className="chart" style={{ height }}>
      {drawn && (
        <svg
          height={height}
          viewBox={`0 0 ${width} ${height}`}
          onMouseMove={onMove}
          onMouseDown={interactive ? onDown : undefined}
          onMouseUp={interactive ? onUp : undefined}
          onMouseLeave={onLeave}
          style={onZoom === undefined ? undefined : { cursor: "crosshair" }}
          role="img"
          aria-label={label}
        >
          {hatched && (
            <defs>
              <pattern id={hatchId} width={6} height={6} patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
                <line x1={0} y1={0} x2={0} y2={6} stroke="var(--label-3)" strokeWidth={1.5} />
              </pattern>
            </defs>
          )}
          {[0, 0.5, 1].map((f) => (
            <g key={f}>
              <line x1={m.left} x2={m.left + innerW} y1={yAt(top * f)} y2={yAt(top * f)} stroke={f === 0 ? "var(--chart-axis)" : "var(--chart-grid)"} strokeWidth={1} />
              <text x={m.left - 8} y={yAt(top * f) + 3.5} fontSize={10} fill="var(--label-3)" textAnchor="end">
                {format(top * f)}
              </text>
            </g>
          ))}
          {bands.map(({ band, a, b }, k) => (
            <rect
              key={`band:${String(k)}`}
              data-band={band.kind}
              x={xAtT(a)}
              y={m.top}
              width={xAtT(b) - xAtT(a)}
              height={innerH}
              fill={band.kind === "missing" ? `url(#${hatchId})` : "var(--accent-wash)"}
              opacity={band.kind === "missing" ? 0.6 : undefined}
              pointerEvents="none"
            >
              <title>{band.label}</title>
            </rect>
          ))}
          {historyTicks(d0, d1, maxTicks).map((tick) => {
            const [primary, second] = historyTickText(tick);
            const x = xAtT(tick.at);
            const anchor = x - m.left < 24 ? "start" : m.left + innerW - x < 24 ? "end" : "middle";
            return (
              <text key={tick.at} data-tick={tick.at} x={x} y={height - 17} fontSize={10} fill="var(--label-3)" textAnchor={anchor}>
                <tspan>{primary}</tspan>
                {second !== null && (
                  <tspan x={x} dy={12}>
                    {second}
                  </tspan>
                )}
              </text>
            );
          })}
          {only !== undefined && runAreas(historyRuns(times, only.values, stepMs), xAt, yOf(only.values), m.top + innerH).map((d, k) => <path key={k} d={d} fill={only.color} opacity={0.1} />)}
          {series.map((s) => (
            <g key={s.label}>
              {s.max !== undefined && <path d={runPath(historyRuns(times, s.max, stepMs), xAt, yOf(s.max))} data-line="max" data-series={s.label} fill="none" stroke={s.color} strokeWidth={1.5} opacity={0.5} strokeLinejoin="round" strokeLinecap="round" />}
              <path d={runPath(historyRuns(times, s.values, stepMs), xAt, yOf(s.values))} data-line="avg" data-series={s.label} fill="none" stroke={s.color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
            </g>
          ))}
          {markers.map((marker) => {
            const x = xAtT(marker.at);
            return (
              <g key={`marker:${marker.key}`} data-marker={marker.key} pointerEvents="none">
                <line x1={x} x2={x} y1={m.top} y2={m.top + innerH} stroke="var(--series-4)" strokeWidth={1} strokeDasharray="3 3" />
                <path d={`M ${x} ${m.top - 5} L ${x + 5} ${m.top} L ${x} ${m.top + 5} L ${x - 5} ${m.top} Z`} fill="var(--series-4)" />
                <title>{marker.label}</title>
              </g>
            );
          })}
          {boundaries.map((boundary) => {
            const x = xAtT(boundary.at);
            return (
              <g key={`boundary:${boundary.key}`} data-boundary={boundary.key} pointerEvents="none">
                <line x1={x} x2={x} y1={m.top} y2={m.top + innerH} stroke="var(--label-3)" strokeWidth={1} strokeDasharray="4 3" />
                <text data-boundary-label y={m.top + 10} {...labelAt(x)} fontSize={10} fill="var(--label-2)" stroke="var(--chart-surface)" strokeWidth={3} paintOrder="stroke">
                  {boundary.label}
                </text>
                <title>{boundary.label}</title>
              </g>
            );
          })}
          {stop !== undefined && (
            <g data-stop pointerEvents="none">
              <line x1={xAtT(stop.at)} x2={xAtT(stop.at)} y1={m.top} y2={m.top + innerH} stroke="var(--label-3)" strokeWidth={1.5} />
              <text data-stop-label y={m.top + 22} {...labelAt(xAtT(stop.at))} fontSize={10} fill="var(--label-2)" stroke="var(--chart-surface)" strokeWidth={3} paintOrder="stroke">
                {stop.label}
              </text>
              <title>{stop.title}</title>
            </g>
          )}
          {hover === undefined &&
            series.map((s) => {
              let last = n - 1;
              while (last >= 0 && !isValue(s.values[last])) last--;
              return last < 0 ? null : <circle key={s.label} cx={xAt(last)} cy={yAt(s.values[last] ?? 0)} r={4} fill={s.color} stroke="var(--chart-surface)" strokeWidth={2} />;
            })}
          {hover !== undefined && (
            <g pointerEvents="none">
              <line x1={xAt(hover)} x2={xAt(hover)} y1={m.top} y2={m.top + innerH} stroke="var(--label-3)" strokeWidth={1} />
              {series.flatMap((s) =>
                tipRows(s).map(({ text, column, light }) => {
                  const v = column[hover];
                  return isValue(v) ? <circle key={text} cx={xAt(hover)} cy={yAt(v)} r={4} fill={s.color} opacity={light ? 0.5 : 1} stroke="var(--chart-surface)" strokeWidth={2} /> : null;
                }),
              )}
            </g>
          )}
          {selection !== null && <rect data-zoom x={Math.min(selection.from, selection.to)} y={m.top} width={Math.abs(selection.to - selection.from)} height={innerH} fill="var(--accent-wash)" pointerEvents="none" />}
        </svg>
      )}
      {hover !== undefined && hoverTime !== undefined && (
        <div className="chart__tip" style={{ left: tipLeft }}>
          <div className="t-caption t-secondary" style={{ marginBottom: 3 }}>
            {historyTipTime(hoverTime, stepMs)}
          </div>
          {typeof tipLabel === "string" && (
            <div className="t-caption t-secondary chart__tip-label" data-tip-label>
              {tipLabel}
            </div>
          )}
          {series.flatMap((s) =>
            tipRows(s).map(({ text, column, light }) => {
              const v = column[hover];
              return (
                <div key={text} className="chart__tip-row">
                  <span className="chart__key" style={{ background: s.color, opacity: light ? 0.5 : 1 }} />
                  {text}
                  <b>{isValue(v) ? format(v) : "No data"}</b>
                </div>
              );
            }),
          )}
        </div>
      )}
    </div>
  );
}
