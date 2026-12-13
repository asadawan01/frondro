"use client";

/**
 * Container stats (§5.3, §40). Samples are current-state: a newer one supersedes an older one, and
 * no missed live sample is replayed. The UI says where the history comes from rather than implying
 * more than it has.
 *
 * **Wired by `MVP-M4-W09`; owned by `L1-M5-W11`; filled on open by `L1-M5-W13` (🔶19).** One bare
 * `stats:<hostId>:<containerId>` subscription per container feeds both the strip above the logs
 * and the Stats tab. `useStats` is a consumer of the one owner, `StatsProvider`: while the strip or
 * the tab is on screen it shows the container, which subscribes and then fetches the agent's
 * 5-minute window once (`GET …/stats/window`), merging only the samples older than the first live
 * one, so a first open, a reload and a new tab all start full and live samples continue on the
 * right. The window lives in the agent's memory: an agent restart empties it, and nothing is stored
 * in this browser. A subscription is open only while stats are on screen; a container that is not
 * running shows its window with no subscription. Every number is the agent's (arch §21) — the
 * browser derives nothing across samples or over time; the one ratio it draws, memory used of
 * limit, is two fields of the same sample, and is not drawn at all when the limit is unknown (D9).
 * The charts place samples by time, ending at the newest sample (`seriesEnd`).
 *
 * Each tile has three states (D6): **idle** `—` before any sample; **stale** `—` plus the word
 * "stale" when its field is `null` (D-52) or no sample has arrived for `STALE_AFTER_MS` (D5);
 * otherwise the value. Stale is never zero and never the last value carried forward.
 *
 * **Ranges, `L2-M2-W02` (🔶8 choice 9a).** The tab's range menu and `?statsRange=` come from the
 * page (`statsRange.ts`). `1 min` and `5 min` are this live tab, unchanged; `1 h` … `1 y` and
 * Custom return `StatsHistoryPanel`, which reads the recorded history and nothing live — the page
 * then keeps no `stats:` subscription open for the tab (D4). Only the live copy changed (D1).
 */

import { ArrowDownLeft, ArrowUpRight, Cpu, MemoryStick } from "lucide-react";
import { useCallback, useContext, useEffect, useSyncExternalStore, type ReactNode } from "react";

import type { Container } from "@/lib/api/types";
import { statsChannel } from "@/lib/centrifuge/channel";
import { formatBytes, formatBytesIn, formatPercent, formatRate, formatRateIn, naturalByteUnit } from "@/lib/format";
import { Roadmap } from "@/lib/roadmap";
import type { Stats } from "@/types/envelopes";
import { Legend, LineChart, Meter, Sparkline } from "@/ui/charts";
import { ScopeTag } from "@/ui/feedback";

import { emptyStatsSeries, seriesEnd, STALE_AFTER_MS, STRIP_WINDOW_MS, type StatsSeries } from "./series";
import { StatsHistoryPanel, StatsRangeMenu, type FetchStatsHistory } from "./StatsHistory";
import { StatsRegistryContext } from "./StatsProvider";
import type { StatsRange } from "./statsRange";

export type StatsOptions = {
  /** The strip or the Stats tab is on screen for this container (`ContainerPage` decides). */
  onScreen: boolean;
  /** Live state (`MVP-M4-W11` D5). `false` opens no subscription; the window is still fetched (`L1-M5-W13` D8). */
  running: boolean;
};

/** What a hook reads with no entry: never mutated; its `window` is `"idle"`. */
const IDLE: StatsSeries = emptyStatsSeries();
const unsubscribed = (): void => undefined;

/**
 * One container's series from the one owner (`L1-M5-W11` D3). On screen shows it — subscribed and
 * fetched when running, fetched only when not (`L1-M5-W13` D8); leaving the screen drops it at once
 * (the effect's cleanup, 🔶19 5(a)). A `die` or `start` on screen is a leave then a show (D21).
 * Outside a provider it opens nothing and reads idle (W11 D2).
 */
export function useStats(hostId: string, containerId: string, options: StatsOptions): StatsSeries {
  const { onScreen, running } = options;
  const registry = useContext(StatsRegistryContext);
  const key = statsChannel(hostId, containerId);
  const subscribe = useCallback((listener: () => void) => registry?.subscribe(key, listener) ?? unsubscribed, [registry, key]);
  // The snapshot is the key's version, not the series it mutates in place; the server's is 0, so
  // the prerender and hydration agree.
  useSyncExternalStore(
    subscribe,
    () => registry?.version(key) ?? 0,
    () => 0,
  );

  useEffect(() => {
    if (registry === null || !onScreen) return;
    registry.show(hostId, containerId, running);
    return () => registry.leave(hostId, containerId);
  }, [registry, hostId, containerId, onScreen, running]);

  return registry?.series(hostId, containerId) ?? IDLE;
}

const WINDOW_LOADING_TEXT = "Loading the last 5 minutes…";
const WINDOW_FAILED_LIVE_TEXT = "The last 5 minutes could not be loaded · new samples appear as they arrive";
/** Not running: there is no live feed to promise. */
const WINDOW_FAILED_TEXT = "The last 5 minutes could not be loaded";

/**
 * `L1-M5-W13` D18 — the window fetch's caption, shared by the strip and the tab: shown while it is
 * in flight and after it failed, never for `ready` (an empty window starts empty, with no copy). It
 * names no cause (`logStore.ts` precedent), and the state is words, never colour alone.
 */
function WindowNote({ series, container, className = "" }: { series: StatsSeries; container: Container; className?: string }): React.JSX.Element | null {
  if (series.window !== "loading" && series.window !== "failed") return null;
  const text = series.window === "loading" ? WINDOW_LOADING_TEXT : container.state === "running" ? WINDOW_FAILED_LIVE_TEXT : WINDOW_FAILED_TEXT;
  return (
    <p className={`${className} t-caption t-tertiary`.trim()} role="status" data-testid="stats-window" data-state={series.window}>
      {text}
    </p>
  );
}

/** One field's reading (D6). `value` is non-null only when the tile is fresh. */
type Reading = { state: "idle" | "stale" | "fresh"; value: number | null };

function read(series: StatsSeries, pick: (sample: Stats) => number | null): Reading {
  const s = series.latest;
  if (s === null) return { state: "idle", value: null };
  const value = series.stale ? null : pick(s);
  return { state: value === null ? "stale" : "fresh", value };
}

/** The value, or `—` — with the word when it is stale, so the state is never colour alone. */
function show(reading: Reading, format: (value: number) => string): ReactNode {
  if (reading.value !== null) return format(reading.value);
  return reading.state === "stale" ? (
    <>
      — <small>stale</small>
    </>
  ) : (
    "—"
  );
}

const tile = (reading: Reading): { className: string; "data-stale"?: "true" } => ({
  className: `stat ${reading.state === "fresh" ? "" : "is-idle"}`,
  ...(reading.state === "stale" ? { "data-stale": "true" as const } : {}),
});

/** A unit is always set once its field has been seen; the fallback only satisfies the type. */
const unitFor = (unit: number | null, value: number): number => unit ?? naturalByteUnit(value);

function readings(series: StatsSeries): { cpu: Reading; memory: Reading; rx: Reading; tx: Reading; limit: number } {
  return {
    cpu: read(series, (s) => s.cpuPercent),
    memory: read(series, (s) => s.memoryUsedBytes),
    rx: read(series, (s) => s.networkRxBytesPerSecond),
    tx: read(series, (s) => s.networkTxBytesPerSecond),
    // Quasi-static, so it is read from the latest sample even when that sample is stale. `0`
    // means unknown (proto `:68`): no percent, no "of", no meter (D9).
    limit: series.latest?.memoryLimitBytes ?? 0,
  };
}

export function StatsStrip({ series, container }: { series: StatsSeries; container: Container }): React.JSX.Element {
  const { cpu, memory, rx, tx, limit } = readings(series);
  const { units } = series;
  // D7: one right edge for every chart of this container, the newest sample's timestamp.
  const end = seriesEnd(series);
  // L1-M5-W12 D2: one function per tile, shared by its value and its sparkline, so the tooltip
  // reads in the tile's current sticky unit.
  const fmt = {
    cpu: formatPercent,
    memory: (v: number): string => formatBytesIn(v, unitFor(units.memory, v)),
    rx: (v: number): string => formatRateIn(v, unitFor(units.rx, v)),
    tx: (v: number): string => formatRateIn(v, unitFor(units.tx, v)),
  };
  return (
    <div className="stats" aria-label="Live resource usage">
      <div {...tile(cpu)}>
        <div>
          <div className="stat__label">
            <Cpu /> CPU
          </div>
          <div className="stat__value">{show(cpu, fmt.cpu)}</div>
        </div>
        <Sparkline times={series.cpu.times} values={series.cpu.values} end={end} color="var(--series-cpu)" windowMs={STRIP_WINDOW_MS} breakAfterMs={STALE_AFTER_MS} format={fmt.cpu} label="CPU, 1 minute to the latest sample" />
        <Roadmap>
          <div className="stat__foot t-caption t-tertiary">CPU limit</div>
        </Roadmap>
      </div>

      <div {...tile(memory)}>
        <div>
          <div className="stat__label">
            <MemoryStick /> Memory
          </div>
          <div className="stat__value">
            {show(memory, fmt.memory)} {memory.value !== null && limit > 0 && <small>of {formatBytes(limit, 0)}</small>}
          </div>
        </div>
        <Sparkline times={series.memory.times} values={series.memory.values} end={end} windowMs={STRIP_WINDOW_MS} breakAfterMs={STALE_AFTER_MS} color="var(--series-memory)" headroom={2} format={fmt.memory} label="Memory, 1 minute to the latest sample" />
        <div className="stat__foot">{memory.value !== null && limit > 0 && <Meter value={memory.value} max={limit} label="Memory used of limit" />}</div>
      </div>

      <div {...tile(rx)}>
        <div>
          <div className="stat__label">
            <ArrowDownLeft /> Network in
          </div>
          <div className="stat__value">{show(rx, fmt.rx)}</div>
        </div>
        <Sparkline times={series.network.times} values={series.network.rx} end={end} color="var(--series-rx)" windowMs={STRIP_WINDOW_MS} breakAfterMs={STALE_AFTER_MS} format={fmt.rx} label="Received bytes per second, 1 minute to the latest sample" />
        <div className="stat__foot t-caption t-tertiary">Received</div>
      </div>

      <div {...tile(tx)}>
        <div>
          <div className="stat__label">
            <ArrowUpRight /> Network out
          </div>
          <div className="stat__value">{show(tx, fmt.tx)}</div>
        </div>
        <Sparkline times={series.network.times} values={series.network.tx} end={end} color="var(--series-tx)" windowMs={STRIP_WINDOW_MS} breakAfterMs={STALE_AFTER_MS} format={fmt.tx} label="Sent bytes per second, 1 minute to the latest sample" />
        <div className="stat__foot t-caption t-tertiary">Sent</div>
      </div>

      {/* D18: not a `.stat` — a full-width last row, so the tiles' layout and borders are unaffected. */}
      <WindowNote className="stats__note" series={series} container={container} />
    </div>
  );
}

const NET = [
  { label: "Received", color: "var(--series-rx)" },
  { label: "Sent", color: "var(--series-tx)" },
];

/** `L2-M2-W02` D1: what the live ranges show; "nothing is stored" stopped being true of the server. */
const LIVE_COPY = "The last 5 minutes come from the agent on this container's host, and live samples continue on the right. A reload or a new tab shows them again, and an agent restart empties them. Longer ranges read the history recorded on the server.";

export function StatsTab({
  series,
  container,
  hostId,
  range,
  onRange,
  onPick,
  fetchHistory,
}: {
  series: StatsSeries;
  container: Container;
  hostId: string;
  /** `L2-M2-W02` D3: the page's `?statsRange=`. */
  range: StatsRange;
  onRange: (next: StatsRange) => void;
  /** `L2-M2-W02` D2: a history chart's clicked window start, RFC 3339. */
  onPick?: (at: string) => void;
  /** `L2-M2-W02` D16: test-only seam, forwarded to the history panel. */
  fetchHistory?: FetchStatsHistory;
}): React.JSX.Element {
  if (range.kind !== "live") return <StatsHistoryPanel hostId={hostId} containerId={container.containerId} range={range} menu="live" onRange={onRange} onPick={onPick} fetchHistory={fetchHistory} />;
  const { cpu, memory, rx, tx, limit } = readings(series);
  const { units } = series;
  const windowMs = range.windowMs;
  const end = seriesEnd(series);
  return (
    <div className="tabbody">
      <div className="tabbody__inner page-enter">
        <div className="row statshead" style={{ marginBottom: "var(--s-4)" }}>
          <div className="col grow">
            <h2 className="t-title3">Resource usage</h2>
            <p className="t-secondary t-footnote">{LIVE_COPY}</p>
            <WindowNote series={series} container={container} />
          </div>
          <StatsRangeMenu range={range} menu="live" onRange={onRange} />
        </div>

        <div className="card chartcard">
          <div className="chartcard__head">
            <span className="stat__label">
              <Cpu /> CPU
            </span>
            <span className="spacer" />
            <span className="t-footnote t-secondary">100% is one core</span>
          </div>
          <div className="chartcard__value">{show(cpu, formatPercent)}</div>
          <LineChart label="CPU percent" series={[{ label: "CPU", color: "var(--series-cpu)", values: series.cpu.values }]} times={series.cpu.times} end={end} windowMs={windowMs} breakAfterMs={STALE_AFTER_MS} format={(v) => `${v.toFixed(v < 10 ? 1 : 0)}%`} />
        </div>

        <div className="card chartcard" style={{ marginTop: "var(--s-4)" }}>
          <div className="chartcard__head">
            <span className="stat__label">
              <MemoryStick /> Memory
            </span>
            <span className="spacer" />
            <span className="t-footnote t-secondary">Limit {limit > 0 ? formatBytes(limit, 0) : "—"}</span>
          </div>
          <div className="chartcard__value">
            {show(memory, (v) => formatBytesIn(v, unitFor(units.memory, v)))} {memory.value !== null && limit > 0 && <small>· {formatPercent((memory.value / limit) * 100)} of limit</small>}
          </div>
          <LineChart label="Memory used" unit="bytes" headroom={2} series={[{ label: "Used", color: "var(--series-memory)", values: series.memory.values }]} times={series.memory.times} end={end} windowMs={windowMs} breakAfterMs={STALE_AFTER_MS} format={(v) => formatBytes(v)} />
        </div>

        <div className="card chartcard" style={{ marginTop: "var(--s-4)" }}>
          <div className="chartcard__head">
            <span className="stat__label">Network</span>
            <span className="spacer" />
            <Legend series={NET} />
          </div>
          <div className="chartcard__value">
            {show(rx, (v) => formatRateIn(v, unitFor(units.rx, v)))} <small>in</small> · {show(tx, (v) => formatRateIn(v, unitFor(units.tx, v)))} <small>out</small>
          </div>
          <LineChart
            label="Network throughput"
            unit="bytes"
            series={[
              { ...NET[0]!, values: series.network.rx },
              { ...NET[1]!, values: series.network.tx },
            ]}
            times={series.network.times}
            end={end}
            windowMs={windowMs}
            breakAfterMs={STALE_AFTER_MS}
            format={(v) => formatRate(v)}
          />
        </div>

        {/* Block I/O and process count are cut (MVP_SCOPE.md §4): roadmap, and never fed an invented figure (D10). */}
        <Roadmap>
          <div className="grid grid--2" style={{ marginTop: "var(--s-4)" }}>
            <div className="card card--pad">
              <div className="row">
                <span className="stat__label">Block I/O</span>
                <span className="spacer" />
                <ScopeTag scope="later" section="§5.3" />
              </div>
              <div className="chartcard__value" style={{ marginTop: 4 }}>
                — <small>read</small> · — <small>write</small>
              </div>
            </div>
            <div className="card card--pad">
              <div className="row">
                <span className="stat__label">Processes</span>
                <span className="spacer" />
                <ScopeTag scope="later" section="§5.3" />
              </div>
              <div className="chartcard__value" style={{ marginTop: 4 }}>
                — <small>running</small>
              </div>
            </div>
          </div>
        </Roadmap>
      </div>
    </div>
  );
}
