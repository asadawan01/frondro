/**
 * The evidence timeline's model (`L2-M3-W07` §6.3; D1, D3, D11(c), D14, D-311): which containers the
 * selected turn charts, each one's axis, and what is drawn on it — the "looked" band of the windows
 * the agent read, markers for signals and instant records, and the missing-data hatching from wire
 * gaps (except `coverage` ones, which are only listed) and from the history read itself. The metric
 * series come from the dashboard's own history
 * read (`fetchStatsHistory`, D-311); everything drawn over them comes from wire data.
 *
 * The axis is the incident, not the union of every range: recon's baselines are the same windows a
 * day and a week earlier, so the latest cluster of the container's ranges is the incident (D3). At
 * most `TIMELINE_MAX_CHARTS` containers are charted (the subject and S06's three neighbours); nothing
 * is dropped silently — every record not drawn is listed as "off" the timeline. Pure, no directive.
 */

import type { Evidence, Gap } from "@/gen/observability/sre/v1/investigator_pb";
import type { StatsHistory } from "@/lib/api/types";
import type { HistoryBand, HistoryMarker, HistoryOverlay } from "@/ui/charts";

import type { TurnView } from "./chatState";
import { evidenceKind, gapWords, lookedLabel, markerLabel, NO_DATA_RECORDED, nsToMs, signalKind } from "./present";

export const TIMELINE_MAX_CHARTS = 4;
export const TIMELINE_POINTS = 120;
export const TIMELINE_MIN_SPAN_MS = 600_000;
export const TIMELINE_MAX_SPAN_MS = 31 * 86_400_000;
export const TIMELINE_CLUSTER_GAP_MS = 6 * 3_600_000;

const MINUTE = 60_000;

/** `ids` without repeats, first occurrence kept. */
const distinct = (ids: readonly string[]): string[] => [...new Set(ids)];

/** D11(c): the turn's evidence ids, then the ids its answer, dropped claims and case file cite; its gap ids, then the case file's blind spots. */
export function turnSets(turn: TurnView): { evidenceIds: string[]; gapIds: string[] } {
  const cited = [
    ...(turn.answer ?? []).flatMap((s) => s.evidenceIds),
    ...turn.rejected.flatMap((r) => r.evidenceIds),
    ...(turn.caseFile?.timeline ?? []).flatMap((e) => e.evidenceIds),
    ...(turn.caseFile?.rejected ?? []).flatMap((r) => r.evidenceIds),
  ];
  return { evidenceIds: distinct([...turn.panel.evidenceIds, ...cited]), gapIds: distinct([...turn.panel.gapIds, ...(turn.caseFile?.blindSpotGapIds ?? [])]) };
}

export type TimelineMarker = { id: string; at: number; evidence: Evidence; kind: "signal" | "record" };
export type TimelineChart = {
  /** `${hostId}|${containerId}|${from}|${to}`: the read's cache key (D15). */
  key: string;
  hostId: string;
  containerId: string;
  /** Epoch ms, minute-aligned (D3). */
  from: number;
  to: number;
  looked: { id: string; from: number; to: number; tool: string }[];
  markers: TimelineMarker[];
  gaps: { id: string; from: number; to: number; gap: Gap }[];
};
export type TimelineView = {
  /** ≤ `TIMELINE_MAX_CHARTS`, the context container first. */
  charts: TimelineChart[];
  /** Containers beyond the cap. */
  notCharted: number;
  /** Not drawn: no container, no range or start ≤ 0, outside the axis, beyond the cap, or absent from the ledger. */
  off: { evidenceIds: string[]; gaps: Gap[] };
};

type Item = { from: number; to: number } & ({ kind: "evidence"; id: string; evidence: Evidence } | { kind: "gap"; id: string; gap: Gap });

/** D3: the latest cluster of `ranges`, widened to ≥ 10 min, clamped to ≤ 31 d, aligned to the minute. */
function axisOf(ranges: { from: number; to: number }[]): { from: number; to: number } {
  const sorted = [...ranges].sort((a, b) => a.from - b.from || a.to - b.to);
  const clusters: { from: number; to: number }[] = [];
  for (const r of sorted) {
    const last = clusters.at(-1);
    if (last !== undefined && r.from <= last.to + TIMELINE_CLUSTER_GAP_MS) last.to = Math.max(last.to, r.to);
    else clusters.push({ ...r });
  }
  let best = clusters[0] ?? { from: 0, to: 0 };
  for (const c of clusters) if (c.to > best.to || (c.to === best.to && c.from > best.from)) best = c;
  let { from, to } = best;
  if (to - from < TIMELINE_MIN_SPAN_MS) {
    const mid = (from + to) / 2;
    from = mid - TIMELINE_MIN_SPAN_MS / 2;
    to = mid + TIMELINE_MIN_SPAN_MS / 2;
  }
  if (to - from > TIMELINE_MAX_SPAN_MS) from = to - TIMELINE_MAX_SPAN_MS;
  return { from: Math.floor(from / MINUTE) * MINUTE, to: Math.ceil(to / MINUTE) * MINUTE };
}

/** D3, D14, D18: the charted containers, their axes and what each one draws; the rest listed as off. */
export function timelineView(input: {
  evidenceIds: readonly string[];
  gapIds: readonly string[];
  ledger: ReadonlyMap<string, Evidence>;
  gaps: ReadonlyMap<string, Gap>;
  context: { hostId: string; containerId: string; fromMs: number; toMs: number } | null;
}): TimelineView {
  const byContainer = new Map<string, Item[]>();
  const place = (hostId: string, containerId: string, item: Item): void => {
    const key = `${hostId}|${containerId}`;
    const list = byContainer.get(key);
    if (list === undefined) byContainer.set(key, [item]);
    else list.push(item);
  };
  for (const id of input.evidenceIds) {
    const evidence = input.ledger.get(id);
    const range = evidence?.range;
    const container = evidence?.container;
    if (evidence === undefined || container === undefined || container.containerId === "" || range === undefined || range.startUnixNano <= 0n) continue;
    const from = nsToMs(range.startUnixNano);
    place(container.hostId, container.containerId, { kind: "evidence", id, evidence, from, to: Math.max(from, nsToMs(range.endUnixNano)) });
  }
  for (const id of input.gapIds) {
    const gap = input.gaps.get(id);
    const range = gap?.range;
    const container = gap?.container;
    if (gap === undefined || container === undefined || container.containerId === "" || range === undefined || range.startUnixNano <= 0n) continue;
    const from = nsToMs(range.startUnixNano);
    place(container.hostId, container.containerId, { kind: "gap", id, gap, from, to: Math.max(from, nsToMs(range.endUnixNano)) });
  }

  const ctx = input.context;
  const ctxKey = ctx === null ? null : `${ctx.hostId}|${ctx.containerId}`;
  const keys = [...byContainer.keys()];
  const ordered = ctxKey !== null && byContainer.has(ctxKey) ? [ctxKey, ...keys.filter((k) => k !== ctxKey)] : keys;

  const drawn = new Set<string>();
  const charts: TimelineChart[] = ordered.slice(0, TIMELINE_MAX_CHARTS).map((key) => {
    const items = byContainer.get(key) ?? [];
    const [hostId = "", containerId = ""] = key.split("|");
    const ranges = items.map(({ from, to }) => ({ from, to }));
    if (ctx !== null && key === ctxKey) ranges.push({ from: ctx.fromMs, to: Math.max(ctx.fromMs, ctx.toMs) });
    const { from, to } = axisOf(ranges);
    const chart: TimelineChart = { key: `${key}|${String(from)}|${String(to)}`, hostId, containerId, from, to, looked: [], markers: [], gaps: [] };
    for (const item of items) {
      if (item.from > to || item.to < from) continue;
      if (item.kind === "gap") {
        if (item.to <= item.from) continue;
        chart.gaps.push({ id: item.id, from: item.from, to: item.to, gap: item.gap });
      } else if (item.evidence.signal !== "") {
        chart.markers.push({ id: item.id, at: item.from, evidence: item.evidence, kind: "signal" });
      } else if (item.to > item.from) {
        chart.looked.push({ id: item.id, from: item.from, to: item.to, tool: item.evidence.tool });
      } else {
        chart.markers.push({ id: item.id, at: item.from, evidence: item.evidence, kind: "record" });
      }
      drawn.add(`${item.kind}:${item.id}`);
    }
    chart.markers.sort((a, b) => a.at - b.at || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    return chart;
  });

  const offGaps = distinct(input.gapIds).flatMap((id) => {
    const gap = input.gaps.get(id);
    return gap === undefined || drawn.has(`gap:${id}`) ? [] : [gap];
  });
  return {
    charts,
    notCharted: Math.max(0, ordered.length - TIMELINE_MAX_CHARTS),
    off: { evidenceIds: distinct(input.evidenceIds).filter((id) => !drawn.has(`evidence:${id}`)), gaps: offGaps },
  };
}

/** D14 source 2: maximal runs of grid points where memory avg and CPU avg are both null, as `[times[i] − step, times[j]]`. */
export function missingRuns(history: StatsHistory): { from: number; to: number }[] {
  const step = history.stepSeconds * 1000;
  const runs: { from: number; to: number }[] = [];
  let start = -1;
  history.times.forEach((t, i) => {
    const hole = (history.memoryBytes.avg[i] ?? null) === null && (history.cpuPercent.avg[i] ?? null) === null;
    if (hole && start < 0) start = i;
    if (!hole && start >= 0) {
      runs.push({ from: (history.times[start] ?? t) - step, to: history.times[i - 1] ?? t });
      start = -1;
    }
  });
  if (start >= 0) runs.push({ from: (history.times[start] ?? 0) - step, to: history.times.at(-1) ?? 0 });
  return runs;
}

/**
 * HOTFIX `sre-timeline-coverage-hatch` (2026-11-29): a `coverage` gap reports how much of a stats read
 * had data ("coverage 0.59 over 30 points"), but its range is the whole read, so drawing it hatched
 * the points that were there as well. Such a gap is listed under the chart, not drawn; the chart's
 * own read of the same history hatches exactly where points are missing (D14 source 2).
 */
const bandless = (gap: Gap): boolean => gap.kind === "coverage";

/** The chart's overlay (D2, D14, §6.8 labels): looked bands, wire gaps except `coverage` ones, read-derived holes when `history` is given, and markers. */
export function overlayFor(chart: TimelineChart, history: StatsHistory | null): HistoryOverlay {
  const bands: HistoryBand[] = [
    ...chart.looked.map((l): HistoryBand => ({ from: l.from, to: l.to, kind: "looked", label: lookedLabel(l.id, l.tool) })),
    ...chart.gaps.filter((g) => !bandless(g.gap)).map((g): HistoryBand => ({ from: g.from, to: g.to, kind: "missing", label: gapWords(g.gap) })),
    ...(history === null ? [] : missingRuns(history).map((r): HistoryBand => ({ ...r, kind: "missing", label: NO_DATA_RECORDED }))),
  ];
  const markers = chart.markers.map((m): HistoryMarker => ({ key: m.id, at: m.at, label: markerLabel(markerKind(m).word, m.id) }));
  return { bands, markers };
}

/** §6.8: a signal's kind from its name; an instant tool record's from its link. */
export const markerKind = (m: TimelineMarker): ReturnType<typeof signalKind> => (m.kind === "signal" ? signalKind(m.evidence.signal) : evidenceKind(m.evidence.link));

/** The largest non-null `memoryLimitBytes`, else undefined. */
export function memoryLimit(history: StatsHistory): number | undefined {
  const limits = history.memoryLimitBytes.filter((v): v is number => v !== null);
  return limits.length === 0 ? undefined : Math.max(...limits);
}
