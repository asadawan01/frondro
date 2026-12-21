"use client";

/**
 * The Stats tab's history mode (`L2-M2-W02`, 🔶8 choice 9a; scope §3.5.8): the range menu, the
 * Custom sheet, one bounded read of `…/stats/history`, and the three charts over it. The container
 * page's `StatsTab` returns this panel for `1 h` … `1 y` and Custom; the archive page mounts it as a
 * removed container's whole Stats tab (D5).
 *
 * **History only.** It reads through `fetchStatsHistory` alone (D-225), so `BACKEND_ORIGIN` and the
 * cookie stay on the server (invariant 2). It imports nothing from `stats.tsx`, `series.ts`,
 * `statsRegistry.ts` or `StatsProvider.tsx`, so it opens no `stats:` subscription and no window
 * fetch, and a store that is down never reaches the live view (invariant 6, D4). One read is in
 * flight per panel; a newer range or an unmount aborts it, and a superseded answer is never drawn
 * (D18; invariants 5 and 9). A relative preset is resolved once, when its read starts (D10).
 *
 * `HistoryChart` is W01's, fed by props (D-222); every null is drawn as absence and the words here
 * say why (D-223): one status caption per outcome (D7) and a segment note when part of the chart
 * comes from the long-term summaries (D6). A drag zooms to a Custom range and a click hands the
 * point's window start to the page, which opens the Logs tab there (D-224; D2). Times read in the
 * viewer's zone (W01 D16); only the Custom sheet's inputs follow the UTC preference (D8).
 *
 * `L2-M4-W22` (🔶18): the backend follows a recreated container's chain by default, so the panel
 * never sends `chain` (D2). `statsChain.ts` turns the body's chain into each chart's redeploy
 * dividers, the tooltip's earlier-container names and the stop marker, whose full text is also a
 * header line (D5–D8); a click before a divider opens the Logs tab there through the same `pick`.
 * The status caption names every failed span and the segment note dates the last summary piece
 * (D12). The marks take no colour from here: the chart chooses them (D10).
 */

import { CalendarRange, ChevronDown, Clock, Cpu, MemoryStick } from "lucide-react";
import { useEffect, useMemo, useState, type ReactNode } from "react";

import { fetchStatsHistory, type StatsHistoryOutcome, type StatsHistoryQuery } from "@/lib/api/statsHistory";
import type { MetricsColumn, StatsHistory } from "@/lib/api/types";
import { formatBytes, formatRate } from "@/lib/format";
import { prefs, useStore } from "@/lib/store";
import { HistoryChart, Legend, historyTipTime, type HistoryStop } from "@/ui/charts";
import { Menu, MenuItem, MenuSeparator, MenuTitle, Sheet } from "@/ui/overlay";

import { MAX_INPUT, MIN_INPUT, parseClockInput, zoneOf } from "../logs/HistorySheets";
import { chainView } from "./statsChain";
import { customRange, HISTORY_PRESETS, historyQuery, LIVE_RANGES, rangeKey, rangeLabel, type HistoryRange, type StatsRange } from "./statsRange";

/** D16: the read, as `fetchStatsHistory` (its `opts` are optional) or a test's fake. */
export type FetchStatsHistory = (hostId: string, containerId: string, query: StatsHistoryQuery, signal: AbortSignal) => Promise<StatsHistoryOutcome>;

// ---- wording (§6.6): a data instant at the chart's step, the header's window to the minute

const tip = (t: number, stepMs: number): string => historyTipTime(t, stepMs);
const day = (t: number): string => historyTipTime(t, 60_000);

const HISTORY_COPY = (from: number, to: number): string => `Recorded history from ${day(from)} to ${day(to)}. Drag across a chart to zoom in, or click a point to open the logs from that time.`;
const NOTE_BEFORE = (date: string): string => `Points before ${date} come from long-term summaries; zooming in there may show less detail.`;
const NOTE_ALL = "Points in this range come from long-term summaries; zooming in may show less detail.";
const LOADING = "Loading the recorded history…";
const EMPTY = "Nothing was recorded for this container in this range.";
/** W22 D12: every failed span, in time order; one span reads exactly as before. */
const PARTIAL = (spans: readonly (readonly [string, string])[]): string => {
  const parts = spans.map(([from, to]) => `from ${from} to ${to}`);
  const listed = parts.length > 1 ? `${parts.slice(0, -1).join(", ")} and ${parts[parts.length - 1] ?? ""}` : (parts[0] ?? "");
  return `Points ${listed} couldn't be read right now, so they are missing.`;
};
const NOT_RECORDED = " No metrics history is stored for this container. Its host may have metrics turned off, run an older agent, sample more containers than its limit, or not have recorded it yet.";
const UNAVAILABLE = "The metrics history can't be read right now.";
const BUSY = "The metrics history is busy. Try again in a moment.";
const INVALID_RANGE = "This range can't be shown. Pick a shorter range.";
const INVALID = "This range can't be shown. Pick another range.";
const HOST_GONE = "This host is no longer registered.";
const DENIED = "You can't view this container's metrics history.";
const RETRY = "Try Again";
const ORDER_HINT = "From must be earlier than To";
/** W22 D7: the header line of the chain's stop — its time, then the full stop text (`statsChain.ts`). */
const CHAIN_STOP = (stop: HistoryStop, stepMs: number): string => `${tip(stop.at, stepMs)} · ${stop.title}`;

/** D20: the live tab's network labels and colours, declared here so nothing is imported from it. */
const NET = [
  { label: "Received", color: "var(--series-rx)" },
  { label: "Sent", color: "var(--series-tx)" },
];

// ---- the Custom sheet (D8, D10)

/** D8, D10: both inputs in the viewer's clock; Apply only for a parsed, ordered pair. */
export function StatsRangeSheet({ open, onClose, utc, onApply }: { open: boolean; onClose: () => void; utc: boolean; onApply: (range: HistoryRange) => void }): React.JSX.Element | null {
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const zone = zoneOf(utc);
  const fromMs = parseClockInput(from, utc);
  const toMs = parseClockInput(to, utc);
  const both = fromMs !== null && toMs !== null;
  const ordered = both && fromMs < toMs;
  return (
    <Sheet
      open={open}
      onClose={onClose}
      title="Custom Range"
      icon={<CalendarRange />}
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="btn btn--primary"
            disabled={!ordered}
            onClick={() => {
              if (fromMs === null || toMs === null || fromMs >= toMs) return;
              onApply(customRange(fromMs, toMs));
              onClose();
            }}
          >
            Apply
          </button>
        </>
      }
    >
      <label className="field">
        <span className="field__label">{`From (${zone})`}</span>
        <input type="datetime-local" className="input" aria-label={`From (${zone})`} step="0.001" min={MIN_INPUT} max={MAX_INPUT} value={from} onChange={(e) => setFrom(e.target.value)} />
      </label>
      <label className="field">
        <span className="field__label">{`To (${zone})`}</span>
        <input type="datetime-local" className="input" aria-label={`To (${zone})`} step="0.001" min={MIN_INPUT} max={MAX_INPUT} value={to} onChange={(e) => setTo(e.target.value)} />
      </label>
      {both && !ordered && (
        <p className="field__hint adm-hint--error" role="alert">
          {ORDER_HINT}
        </p>
      )}
    </Sheet>
  );
}

// ---- the range menu (D12)

/**
 * D12: one menu for every range. The container page lists the live pair, then the history
 * presets and Custom…; the archive page lists Lifetime (its default, `lifetime`), the presets and
 * Custom…, and never a live range (D5). Every item is checked or not, so it reads as a checkbox.
 */
export function StatsRangeMenu({ range, menu, onRange, lifetime }: { range: StatsRange; menu: "live" | "archive"; onRange: (next: StatsRange) => void; lifetime?: HistoryRange }): React.JSX.Element {
  const p = useStore(prefs);
  const [sheet, setSheet] = useState(false);
  const same = (r: StatsRange): boolean => (r.kind === "live" || r.kind === "preset") && range.kind === r.kind && range.token === r.token;
  return (
    <>
      <Menu
        align="right"
        width={180}
        trigger={(props) => (
          <button type="button" className="btn" data-testid="stats-range" {...props}>
            <Clock />
            {rangeLabel(range)}
            <ChevronDown />
          </button>
        )}
      >
        {menu === "live" ? (
          <>
            <MenuTitle>Live</MenuTitle>
            {LIVE_RANGES.map((r) => (
              <MenuItem key={r.token} checked={same(r)} onSelect={() => onRange(r)}>
                {r.label}
              </MenuItem>
            ))}
          </>
        ) : (
          lifetime !== undefined && (
            <MenuItem checked={range.kind === "lifetime"} onSelect={() => onRange(lifetime)}>
              Lifetime
            </MenuItem>
          )
        )}
        <MenuSeparator />
        <MenuTitle>History</MenuTitle>
        {HISTORY_PRESETS.map((r) => (
          <MenuItem key={r.token} checked={same(r)} onSelect={() => onRange(r)}>
            {r.label}
          </MenuItem>
        ))}
        <MenuSeparator />
        <MenuItem checked={range.kind === "custom"} onSelect={() => setSheet(true)}>
          Custom…
        </MenuItem>
      </Menu>
      <StatsRangeSheet open={sheet} onClose={() => setSheet(false)} utc={p.utc} onApply={onRange} />
    </>
  );
}

// ---- the read (D18)

type HistoryView = {
  /** The requested window (D17), fixed when the read started; `null` before the first one starts. */
  window: { from: number; to: number } | null;
  /** `null` while pending. */
  outcome: StatsHistoryOutcome | null;
  retry: () => void;
};

/**
 * D18: one read in flight per panel, keyed on the container, the range's key and the retry count.
 * A new key aborts the previous read before the next starts, as does an unmount; an answer for an
 * aborted read is dropped, and the state carries its key, so a render never shows another range's.
 */
function useStatsHistory(hostId: string, containerId: string, range: HistoryRange, fetchHistory: FetchStatsHistory): HistoryView {
  const [attempt, setAttempt] = useState(0);
  const key = `${hostId}|${containerId}|${rangeKey(range)}|${String(attempt)}`;
  const [view, setView] = useState<{ key: string; window: { from: number; to: number }; outcome: StatsHistoryOutcome | null } | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    // D10: a relative preset is resolved now, when its read starts, and its window is shown at once.
    const { query, window } = historyQuery(range, Date.now());
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setView({ key, window, outcome: null });
    void fetchHistory(hostId, containerId, query, controller.signal).then((outcome) => {
      // D7: an abort is a superseded read, never a state of this one.
      if (controller.signal.aborted || (!outcome.ok && outcome.reason === "aborted")) return;
      setView({ key, window, outcome });
    });
    return () => controller.abort();
    // `range` is read through its key: the same range in a new object must not read again.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, fetchHistory]);

  const current = view?.key === key ? view : null;
  return { window: current?.window ?? null, outcome: current?.outcome ?? null, retry: () => setAttempt((a) => a + 1) };
}

// ---- the words (D6, D7)

type CaptionState = "loading" | "empty" | "partial" | "not-recorded" | "unavailable" | "busy" | "invalid" | "host-not-found" | "denied";
type Caption = { state: CaptionState; text: ReactNode; retry: boolean };

const finite = (v: number | null | undefined): boolean => typeof v === "number" && Number.isFinite(v);
const allMissing = (columns: MetricsColumn[]): boolean => columns.every((column) => !column.some(finite));

/** W22 D12: the `unavailable` segments in time order, contiguous ones (`a.to === b.from`) merged. */
function failedSpans(value: StatsHistory): [number, number][] {
  const spans: [number, number][] = [];
  for (const s of [...value.segments].sort((a, b) => a.from - b.from)) {
    if (s.status !== "unavailable") continue;
    const last = spans[spans.length - 1];
    if (last !== undefined && last[1] === s.from) last[1] = s.to;
    else spans.push([s.from, s.to]);
  }
  return spans;
}

/** D7: the one caption, first match wins; `null` for an ok range with data and no failed segment. */
function captionFor(outcome: StatsHistoryOutcome | null): Caption | null {
  if (outcome === null) return { state: "loading", text: LOADING, retry: false };
  if (outcome.ok) {
    const value = outcome.value;
    const stepMs = value.stepSeconds * 1000;
    const spans = failedSpans(value);
    if (spans.length > 0) return { state: "partial", text: PARTIAL(spans.map(([from, to]) => [tip(from, stepMs), tip(to, stepMs)] as const)), retry: false };
    const drawn = [value.cpuPercent.avg, value.cpuPercent.max, value.memoryBytes.avg, value.memoryBytes.max, value.networkRxBytesPerSecond, value.networkTxBytesPerSecond];
    return allMissing(drawn) ? { state: "empty", text: EMPTY, retry: false } : null;
  }
  switch (outcome.reason) {
    case "metrics_disabled":
      return {
        state: "not-recorded",
        text: (
          <>
            <strong>Not recorded.</strong>
            {NOT_RECORDED}
          </>
        ),
        retry: false,
      };
    case "busy":
      return { state: "busy", text: BUSY, retry: true };
    case "invalid_request":
      return { state: "invalid", text: outcome.code === "invalid_range" ? INVALID_RANGE : INVALID, retry: false };
    case "host_not_found":
      return { state: "host-not-found", text: HOST_GONE, retry: false };
    case "denied":
      return { state: "denied", text: DENIED, retry: false };
    case "aborted":
      return { state: "loading", text: LOADING, retry: false };
    default:
      // `metrics_unavailable`, `unavailable` and `timeout`: the remedy is the same.
      return { state: "unavailable", text: UNAVAILABLE, retry: true };
  }
}

/**
 * D6: what the long-term summaries cover on this chart, from its segments alone; no configured
 * figure. W22 D12: shown when any summary piece was read; dated by the last one's end (the seam).
 */
function segmentNote(value: StatsHistory): string | null {
  const rollup = value.segments.filter((s) => s.tier === "rollup");
  const last = rollup[rollup.length - 1];
  if (last === undefined || !rollup.some((s) => s.status === "ok")) return null;
  return value.segments.some((s) => s.tier === "raw") ? NOTE_BEFORE(tip(last.to, value.stepSeconds * 1000)) : NOTE_ALL;
}

/** D4: the largest recorded limit in the range — a selection, never arithmetic — or `undefined`. */
function largestLimit(column: MetricsColumn): number | undefined {
  let top: number | undefined;
  for (const v of column) if (typeof v === "number" && Number.isFinite(v) && v > 0 && (top === undefined || v > top)) top = v;
  return top;
}

const cpuText = (v: number): string => `${v.toFixed(v < 10 ? 1 : 0)}%`;

// ---- the panel

/** The whole history-mode tab body: header, note, caption, and the three cards for ok, empty and partial (D7). */
export function StatsHistoryPanel({
  hostId,
  containerId,
  range,
  menu,
  onRange,
  onPick,
  fetchHistory = fetchStatsHistory,
  lifetime,
}: {
  hostId: string;
  containerId: string;
  range: HistoryRange;
  menu: "live" | "archive";
  onRange: (next: StatsRange) => void;
  /** D2: the window start of a clicked point, RFC 3339. Absent → the charts are not clickable. */
  onPick?: (at: string) => void;
  /** D16: test-only seam; `fetchStatsHistory` otherwise; must be referentially stable. */
  fetchHistory?: FetchStatsHistory;
  /** D5: the archive page's Lifetime, offered by its menu. */
  lifetime?: HistoryRange;
}): React.JSX.Element {
  const view = useStatsHistory(hostId, containerId, range, fetchHistory);
  const { window, outcome } = view;
  const caption = captionFor(outcome);
  const value = outcome?.ok === true ? outcome.value : null;
  const note = value === null ? null : segmentNote(value);
  const stepMs = value === null ? 0 : value.stepSeconds * 1000;
  const limit = value === null ? undefined : largestLimit(value.memoryLimitBytes);
  const zoom = ({ from, to }: { from: number; to: number }): void => onRange(customRange(from, to));
  const pick = onPick === undefined ? undefined : (t: number): void => onPick(new Date(t - stepMs).toISOString());
  // W22 D5–D8: the chain's marks; `null` → no overlay and no labels, so the charts draw as before.
  const chain = useMemo(() => (value === null ? null : chainView(value)), [value]);
  const overlay = chain === null ? undefined : { bands: [], markers: [], boundaries: chain.boundaries, stop: chain.stop ?? undefined };
  const pointLabels = chain?.pointLabels;

  return (
    <div className="tabbody">
      <div className="tabbody__inner page-enter">
        <div className="row statshead" style={{ marginBottom: "var(--s-4)" }}>
          <div className="col grow">
            <h2 className="t-title3">Resource usage</h2>
            <p className="t-secondary t-footnote">{window === null ? "" : HISTORY_COPY(window.from, window.to)}</p>
            {note !== null && (
              <p className="t-caption t-tertiary" data-testid="stats-segment-note">
                {note}
              </p>
            )}
            {chain?.stop && (
              <p className="t-caption t-tertiary" data-testid="stats-chain-start">
                {CHAIN_STOP(chain.stop, stepMs)}
              </p>
            )}
            {caption !== null && (
              <p className="t-caption t-tertiary stats-caption" role="status" data-testid="stats-history" data-state={caption.state}>
                {caption.text}
                {caption.retry && (
                  <>
                    {" "}
                    <button type="button" className="btn" onClick={view.retry}>
                      {RETRY}
                    </button>
                  </>
                )}
              </p>
            )}
          </div>
          <StatsRangeMenu range={range} menu={menu} onRange={onRange} lifetime={lifetime} />
        </div>

        {value !== null && (
          <>
            <div className="card chartcard">
              <div className="chartcard__head">
                <span className="stat__label">
                  <Cpu /> CPU
                </span>
                <span className="spacer" />
                <span className="t-footnote t-secondary">100% is one core</span>
              </div>
              <HistoryChart label="CPU percent" series={[{ label: "CPU", color: "var(--series-cpu)", values: value.cpuPercent.avg, max: value.cpuPercent.max }]} times={value.times} stepMs={stepMs} format={cpuText} onZoom={zoom} onPick={pick} overlay={overlay} pointLabels={pointLabels} />
            </div>

            <div className="card chartcard" style={{ marginTop: "var(--s-4)" }}>
              <div className="chartcard__head">
                <span className="stat__label">
                  <MemoryStick /> Memory
                </span>
                <span className="spacer" />
                <span className="t-footnote t-secondary">Limit {limit === undefined ? "—" : formatBytes(limit, 0)}</span>
              </div>
              <HistoryChart label="Memory used" unit="bytes" headroom={2} series={[{ label: "Used", color: "var(--series-memory)", values: value.memoryBytes.avg, max: value.memoryBytes.max }]} times={value.times} stepMs={stepMs} format={(v) => formatBytes(v)} onZoom={zoom} onPick={pick} overlay={overlay} pointLabels={pointLabels} />
            </div>

            <div className="card chartcard" style={{ marginTop: "var(--s-4)" }}>
              <div className="chartcard__head">
                <span className="stat__label">Network</span>
                <span className="spacer" />
                <Legend series={NET} />
              </div>
              <HistoryChart
                label="Network throughput"
                unit="bytes"
                series={[
                  { ...NET[0]!, values: value.networkRxBytesPerSecond },
                  { ...NET[1]!, values: value.networkTxBytesPerSecond },
                ]}
                times={value.times}
                stepMs={stepMs}
                format={(v) => formatRate(v)}
                onZoom={zoom}
                onPick={pick}
                overlay={overlay}
                pointLabels={pointLabels}
              />
            </div>
          </>
        )}
      </div>
    </div>
  );
}
