/**
 * The Stats tab's ranges (`L2-M2-W02`, 🔶8 choice 9a; scope §3.5.8): the `?statsRange=` grammar,
 * the window each range stands for, and the container pages' query string. Pure — no React, no
 * `"use client"` — the `series.ts` precedent.
 *
 * `1 min` and `5 min` are **live**: the live feed plus the agent's window, as before 🔶8 (D4).
 * `1 h` … `1 y`, a Custom range and the archive page's Lifetime are **history**: one read of
 * `…/stats/history` (D17). The URL holds a token (`1m 5m 1h 6h 24h 7d 30d 90d 1y`) or a Custom
 * pair `<fromMs>_<toMs>`; a page's default is never written, and anything else reads as it (D3).
 * Nothing narrower than `MIN_RANGE_MS` is asked for (D10); the 366 d cap is the backend's (B05
 * D10), never checked here.
 */

import type { StatsHistoryQuery } from "@/lib/api/statsHistory";
import type { ArchivedContainer } from "@/lib/api/types";
import { parseTimestampNanos } from "@/lib/timestamp";

/** D10: the narrowest range any zoom, sheet, URL or Lifetime asks for; the shortest live range. */
export const MIN_RANGE_MS = 60_000;
const H = 3_600_000;
const D = 24 * H;

export type LiveToken = "1m" | "5m";
export type PresetToken = "1h" | "6h" | "24h" | "7d" | "30d" | "90d" | "1y";

export type LiveRange = { kind: "live"; token: LiveToken; label: string; windowMs: number };
export type PresetRange = { kind: "preset"; token: PresetToken; label: string; ms: number };
export type HistoryRange =
  | PresetRange
  /** Epoch ms, `to − from ≥ MIN_RANGE_MS`. */
  | { kind: "custom"; from: number; to: number }
  /** The archive page's default only (D5); never in the URL. */
  | { kind: "lifetime"; from: number; to: number };
export type StatsRange = LiveRange | HistoryRange;

const ONE_MIN: LiveRange = { kind: "live", token: "1m", label: "1 min", windowMs: 60_000 };
const FIVE_MIN: LiveRange = { kind: "live", token: "5m", label: "5 min", windowMs: 300_000 };
const THIRTY_DAYS: PresetRange = { kind: "preset", token: "30d", label: "30 d", ms: 30 * D };

export const LIVE_RANGES: readonly LiveRange[] = [ONE_MIN, FIVE_MIN];
/** Scope §3.5.8's short labels (D12); `1 y` is 365 d (D17). */
export const HISTORY_PRESETS: readonly PresetRange[] = [
  { kind: "preset", token: "1h", label: "1 h", ms: H },
  { kind: "preset", token: "6h", label: "6 h", ms: 6 * H },
  { kind: "preset", token: "24h", label: "24 h", ms: 24 * H },
  { kind: "preset", token: "7d", label: "7 d", ms: 7 * D },
  THIRTY_DAYS,
  { kind: "preset", token: "90d", label: "90 d", ms: 90 * D },
  { kind: "preset", token: "1y", label: "1 y", ms: 365 * D },
];
/** The container page's default: today's `1 min` (D3). */
export const DEFAULT_LIVE_RANGE: LiveRange = ONE_MIN;

const CUSTOM = /^(\d{1,16})_(\d{1,16})$/;

export const isHistoryRange = (range: StatsRange): range is HistoryRange => range.kind !== "live";

/** D10: whole ms; a span under `MIN_RANGE_MS` widens to exactly that about its centre, floored at 0. */
function widen(from: number, to: number): { from: number; to: number } {
  const [a, b] = [Math.round(from), Math.round(to)];
  if (b - a >= MIN_RANGE_MS) return { from: a, to: b };
  const start = Math.max(0, Math.round((a + b) / 2 - MIN_RANGE_MS / 2));
  return { from: start, to: start + MIN_RANGE_MS };
}

/** D10: a Custom range from a sorted pair (a zoom, the sheet, the URL). */
export function customRange(from: number, to: number): HistoryRange {
  return { kind: "custom", ...widen(from, to) };
}

const instantMs = (value: string | null): number | null => {
  if (value === null) return null;
  const ns = parseTimestampNanos(value);
  return ns === null ? null : Number(ns / 1_000_000n);
};

/**
 * D5: a removed container's whole life, `createdAt ?? startedAt ?? firstArchivedAt` to `removedAt`
 * — the day before removal when no start parses or it is not earlier — at most 365 d, widened as
 * D10. A `removedAt` that does not parse (never on the archive page) gives the `30 d` preset.
 */
export function lifetimeRange(record: ArchivedContainer): HistoryRange {
  const to = instantMs(record.removedAt);
  if (to === null) return THIRTY_DAYS;
  const start = [record.createdAt, record.startedAt, record.firstArchivedAt].map(instantMs).find((ms) => ms !== null) ?? null;
  const from = start === null || start >= to ? to - D : start;
  return { kind: "lifetime", ...widen(Math.max(from, to - 365 * D), to) };
}

/** D3: `null`/"" → the fallback; live tokens only when `live`; a valid pair → Custom; anything else → the fallback. */
export function parseStatsRange(value: string | null, opts: { live: boolean; fallback: StatsRange }): StatsRange {
  if (value === null || value === "") return opts.fallback;
  if (opts.live) {
    const live = LIVE_RANGES.find((r) => r.token === value);
    if (live !== undefined) return live;
  }
  const preset = HISTORY_PRESETS.find((r) => r.token === value);
  if (preset !== undefined) return preset;
  const m = CUSTOM.exec(value);
  if (m === null) return opts.fallback;
  const [from, to] = [Number(m[1]), Number(m[2])];
  if (!Number.isSafeInteger(from) || !Number.isSafeInteger(to) || from >= to) return opts.fallback;
  return customRange(from, to);
}

/** D3: the URL value, or `null` for a page's default (`1m`, Lifetime). `parseStatsRange` round-trips it. */
export function statsRangeParam(range: StatsRange): string | null {
  switch (range.kind) {
    case "live":
      return range.token === DEFAULT_LIVE_RANGE.token ? null : range.token;
    case "preset":
      return range.token;
    case "custom":
      return `${String(range.from)}_${String(range.to)}`;
    case "lifetime":
      return null;
  }
}

const iso = (ms: number): string => new Date(ms).toISOString();

/** D17: what one read sends — a preset only `from` (the backend's now is the right edge), no `points` — and the window it stands for. */
export function historyQuery(range: HistoryRange, now: number): { query: StatsHistoryQuery; window: { from: number; to: number } } {
  if (range.kind === "preset") return { query: { from: iso(now - range.ms) }, window: { from: now - range.ms, to: now } };
  return { query: { from: iso(range.from), to: iso(range.to) }, window: { from: range.from, to: range.to } };
}

/** D18: the fetch key; the same range is the same key, whatever object carries it. */
export function rangeKey(range: HistoryRange): string {
  switch (range.kind) {
    case "preset":
      return range.token;
    case "custom":
      return `${String(range.from)}_${String(range.to)}`;
    case "lifetime":
      return `life:${String(range.from)}_${String(range.to)}`;
  }
}

/** D12: the menu trigger's label. */
export function rangeLabel(range: StatsRange): string {
  return range.kind === "custom" ? "Custom" : range.kind === "lifetime" ? "Lifetime" : range.label;
}

/** D19: `?`, `?tab=x`, `?statsRange=y` or `?tab=x&statsRange=y`; Logs is the default tab, never written. */
export function containerQuery(tab: string, param: string | null): string {
  const parts = [...(tab === "logs" ? [] : [`tab=${tab}`]), ...(param === null ? [] : [`statsRange=${param}`])];
  return `?${parts.join("&")}`;
}
