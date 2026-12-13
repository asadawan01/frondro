/**
 * One container's stats series (`MVP-M4-W09`; moved out of `stats.tsx` by `L1-M5-W11` D17).
 * Samples are current-state: a newer one supersedes an older one (D7), a `null` field adds no
 * point (D6), and no missed live sample is replayed. `L1-M5-W13` (🔶19): on open, the agent's
 * 5-minute window (`GET …/stats/window`) is merged in front of the live samples — only the ones
 * older than the first live sample (`mergeWindow`, arch §40). Nothing is stored in the browser.
 *
 * **Pure** — no React, no DOM, no timer — and so no `"use client"` directive: `statsRegistry.ts`
 * owns the series and the timers, the tests call it directly.
 *
 * Invariant 5 (🔶18, D4): every track keeps samples by **age** — `t ≥ newest − LONGEST_WINDOW_MS`
 * — and then by **count**, at most `KEEP` per array, whatever the sample rate.
 */

import { stickyByteUnit } from "@/lib/format";
import type { Stats } from "@/types/envelopes";

/**
 * W09 D5 — no accepted sample for this long reads as a paused stream (arrival-based, browser
 * clock). Twice the agent's widest interval (2 s) plus one, so one dropped sample does not flicker.
 * D6: also the line break — two consecutive sample timestamps (agent clock) further apart than
 * this draw as a break. Neither use compares one clock with the other. Not an env key.
 */
export const STALE_AFTER_MS = 5_000;

/** The Stats tab's 5 min window: age retention (D4), the same span as the agent's window (A04). */
export const LONGEST_WINDOW_MS = 300_000;

/** The strip's 1 min window. */
export const STRIP_WINDOW_MS = 60_000;

/** Invariant 5: per track array, after age retention. 5 min at the agent's fastest 500 ms (D4). */
export const KEEP = 600;

export type Track = { times: number[]; values: number[] };

/** `L1-M5-W13` D18 — the window fetch's state for this entry; set by the owner, like `stale`. */
export type WindowState = "idle" | "loading" | "ready" | "failed";

export type StatsSeries = {
  /** Samples whose `cpuPercent` is not `null`. */
  cpu: Track;
  /** Every accepted sample. */
  memory: Track;
  /** Samples where both rates are present, so hover pairs rx and tx with one time. */
  network: { times: number[]; rx: number[]; tx: number[] };
  /** The newest accepted sample. */
  latest: Stats | null;
  /** D5 — set when no sample has been accepted for `staleAfterMs`. */
  stale: boolean;
  /** D8 — the unit each byte tile is drawn in, held with hysteresis. */
  units: { memory: number | null; rx: number | null; tx: number | null };
  /** `L1-M5-W13` D18 — `idle` with no fetch, `loading` while it is in flight, then `ready` or `failed`. */
  window: WindowState;
};

export const emptyStatsSeries = (): StatsSeries => ({
  cpu: { times: [], values: [] },
  memory: { times: [], values: [] },
  network: { times: [], rx: [], tx: [] },
  latest: null,
  stale: false,
  units: { memory: null, rx: null, tx: null },
  window: "idle",
});

/** Drop the leading samples older than `oldest`, then trim to `KEEP` — every aligned array by the same count. */
function retain(times: number[], aligned: number[][], oldest: number): void {
  let drop = 0;
  while (drop < times.length && (times[drop] ?? oldest) < oldest) drop += 1;
  drop = Math.max(drop, times.length - KEEP);
  if (drop <= 0) return;
  times.splice(0, drop);
  for (const values of aligned) values.splice(0, drop);
}

/**
 * Accept one sample, or return `false` for one that is not strictly newer than `latest` (D7 — a
 * slow Centrifugo can deliver out of order, and a late old sample must not overwrite a newer one).
 * A `null` field adds **no point** to its track: never 0, never the last value carried forward.
 * The accepted sample's own time ages every track, so a long-null track empties. Mutates `series`.
 */
export function appendSample(series: StatsSeries, sample: Stats): boolean {
  const t = Date.parse(sample.timestamp);
  if (!Number.isFinite(t) || (series.latest !== null && t <= Date.parse(series.latest.timestamp))) {
    return false;
  }
  const { cpuPercent, memoryUsedBytes, networkRxBytesPerSecond: rx, networkTxBytesPerSecond: tx } = sample;
  series.memory.times.push(t);
  series.memory.values.push(memoryUsedBytes);
  series.units.memory = stickyByteUnit(series.units.memory, memoryUsedBytes);
  if (cpuPercent !== null) {
    series.cpu.times.push(t);
    series.cpu.values.push(cpuPercent);
  }
  if (rx !== null) series.units.rx = stickyByteUnit(series.units.rx, rx);
  if (tx !== null) series.units.tx = stickyByteUnit(series.units.tx, tx);
  if (rx !== null && tx !== null) {
    series.network.times.push(t);
    series.network.rx.push(rx);
    series.network.tx.push(tx);
  }
  const oldest = t - LONGEST_WINDOW_MS;
  retain(series.cpu.times, [series.cpu.values], oldest);
  retain(series.memory.times, [series.memory.values], oldest);
  retain(series.network.times, [series.network.rx, series.network.tx], oldest);
  series.latest = sample;
  series.stale = false;
  return true;
}

/** Epoch ms of `series.latest`, or `null`. The right edge of every chart of this container (D7). */
export function seriesEnd(series: StatsSeries): number | null {
  return series.latest === null ? null : Date.parse(series.latest.timestamp);
}

const fold = (unit: number | null, values: readonly number[]): number | null => values.reduce<number | null>((u, v) => stickyByteUnit(u, v), unit);

/**
 * `L1-M5-W13` (🔶19) — merge a fetched window (the agent's order, oldest first) into `series` in
 * place; returns the number of samples merged. Only samples strictly older than the oldest sample
 * `series` holds are taken (D16): every such sample is live, because the owner merges once per
 * entry, so nothing live missed is replayed (arch §40). Each goes through `appendSample`, so an
 * unparseable, duplicate or out-of-order element is dropped and a `null` field adds no point (A05
 * H2: a window may begin rate-less). The units are re-folded over the combined order (D17), and the
 * age-then-`KEEP` retention re-runs (invariant 5). Never touches `stale` or `window`.
 */
export function mergeWindow(series: StatsSeries, samples: readonly Stats[]): number {
  const cutoff = series.memory.times[0] ?? Infinity;
  const head = emptyStatsSeries();
  for (const sample of samples) {
    // Parsed, never string-compared (B15 H1); `NaN < cutoff` is false.
    if (Date.parse(sample.timestamp) < cutoff) appendSample(head, sample);
  }
  const merged = head.memory.times.length;
  if (merged === 0) return 0;

  // D17: snapshot the live values before the prepend, or the fold would count the window twice.
  const live = { memory: [...series.memory.values], rx: [...series.network.rx], tx: [...series.network.tx] };
  series.cpu.times.unshift(...head.cpu.times);
  series.cpu.values.unshift(...head.cpu.values);
  series.memory.times.unshift(...head.memory.times);
  series.memory.values.unshift(...head.memory.values);
  series.network.times.unshift(...head.network.times);
  series.network.rx.unshift(...head.network.rx);
  series.network.tx.unshift(...head.network.tx);
  series.units = { memory: fold(head.units.memory, live.memory), rx: fold(head.units.rx, live.rx), tx: fold(head.units.tx, live.tx) };
  // Live is newer by construction, so it keeps `latest`.
  series.latest ??= head.latest;

  const oldest = Date.parse(series.latest?.timestamp ?? "") - LONGEST_WINDOW_MS;
  retain(series.cpu.times, [series.cpu.values], oldest);
  retain(series.memory.times, [series.memory.values], oldest);
  retain(series.network.times, [series.network.rx, series.network.tx], oldest);
  return merged;
}
