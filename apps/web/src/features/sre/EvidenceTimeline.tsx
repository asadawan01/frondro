"use client";

/**
 * The evidence timeline (`L2-M3-W07` §6.3; D1, D3, D14, D15, D18; D-311): for each container the
 * selected turn read (at most four, the conversation's context first), memory with its limit and
 * CPU from the dashboard's own history read over the incident's axis, reusing `src/ui`'s
 * `HistoryChart` with an overlay of wire data — the "looked" band, markers, and the missing-data
 * hatching. Beneath each chart, the markers as a list whose chips open the dashboard at that point
 * (a derived record adds "From" and its sources, D18), and the chart's gaps in words; then every
 * record not drawn, under "Not on the timeline".
 *
 * **Reads are bounded** (invariant 5, D15): only the selected turn's charts read; one read is in
 * flight per panel, taken in chart order; every settled outcome but `aborted` is cached per window
 * for the life of the page (this component is not keyed by turn), so switching back does not read
 * again; a superseded or unmounted read is aborted and never drawn. Reads go only through
 * `fetchStatsHistory` (D-225) with 120 points; nothing polls. `busy` and the other transient
 * failures offer **Read again**, which queues that one window again.
 *
 * `L2-M3-W09` (§6.6, D6–D8): this is the case view's incident canvas, restyled — the reads, cache,
 * overlay and lists are unchanged. The first chart spans the canvas and the rest follow under "Other
 * containers in this turn"; the series take v0's memory and CPU roles; the scope line names the first
 * chart's window in the viewer's clock, as every time in the chat.
 *
 * `L2-M4-W22` D1: each read sends `chain: false`, so a chart shows the evidence's own container only
 * (its missing-data hatching included), never its earlier containers (D-311; owner review R1).
 */

import { Box, Cpu, MemoryStick } from "lucide-react";
import { memo, useEffect, useMemo, useState } from "react";

import type { FetchStatsHistory } from "@/features/stats/StatsHistory";
import type { StatsHistoryFailure, StatsHistoryOutcome } from "@/lib/api/statsHistory";
import type { StatsHistory } from "@/lib/api/types";
import { formatBytes, formatClock, formatDateTime } from "@/lib/format";
import { HistoryChart } from "@/ui/charts";

import type { ChatState, TurnView } from "./chatState";
import { Citations, useContainerName, useHostName } from "./chips";
import { excerptTitle, FROM, gapWords, historyText, LEGEND_LOOKED, LEGEND_MISSING, notCharted, nsToIso, OFF_TIMELINE, OTHER_CONTAINERS, READ_AGAIN, TIMELINE_EMPTY } from "./present";
import { markerKind, memoryLimit, overlayFor, TIMELINE_POINTS, timelineView, turnSets, type TimelineChart } from "./timelineModel";

export type TimelineContext = { hostId: string; containerId: string; fromMs: number; toMs: number };

/** The failures a second read may cure. */
const RETRYABLE: ReadonlySet<StatsHistoryFailure> = new Set(["busy", "metrics_unavailable", "unavailable", "timeout"]);

const cpuText = (v: number): string => `${v.toFixed(v < 10 ? 1 : 0)}%`;

/** What a chart draws over its read: its window and the ids on it (records and gaps never change once folded). */
const drawnOn = (c: TimelineChart): string => [c.key, ...c.looked.map((l) => l.id), "|", ...c.markers.map((m) => m.id), "|", ...c.gaps.map((g) => g.id)].join(",");

/** R10: memoised on the read and what is drawn, so a work event elsewhere in the turn does not redraw two 120-point charts. */
const Charts = memo(function Charts({ chart, history, name }: { chart: TimelineChart; history: StatsHistory; name: string }): React.JSX.Element {
  const short = name;
  const limit = memoryLimit(history);
  const overlay = overlayFor(chart, history);
  const stepMs = history.stepSeconds * 1000;
  return (
    <>
      <div className="sre-timeline__card">
        <div className="sre-timeline__cardhead">
          <span className="stat__label">
            <MemoryStick /> Memory
          </span>
          <span className="t-footnote t-secondary">{limit === undefined ? "No limit" : `Limit ${formatBytes(limit, 0)}`}</span>
        </div>
        <HistoryChart label={`Memory used · ${short}`} unit="bytes" headroom={2} series={[{ label: "Used", color: "var(--series-memory)", values: history.memoryBytes.avg, max: history.memoryBytes.max }]} times={history.times} stepMs={stepMs} format={(v) => formatBytes(v)} overlay={overlay} />
      </div>
      <div className="sre-timeline__card">
        <div className="sre-timeline__cardhead">
          <span className="stat__label">
            <Cpu /> CPU
          </span>
          <span className="t-footnote t-secondary">100% is one core</span>
        </div>
        <HistoryChart label={`CPU percent · ${short}`} series={[{ label: "CPU", color: "var(--series-cpu)", values: history.cpuPercent.avg, max: history.cpuPercent.max }]} times={history.times} stepMs={stepMs} format={cpuText} overlay={overlay} />
      </div>
    </>
  );
}, (before, after) => before.history === after.history && before.name === after.name && drawnOn(before.chart) === drawnOn(after.chart));

function ChartBlock({ chart, outcome, ledger, onReadAgain }: { chart: TimelineChart; outcome: StatsHistoryOutcome | undefined; ledger: ChatState["ledger"]; onReadAgain: () => void }): React.JSX.Element {
  const hostName = useHostName(chart.hostId);
  const containerName = useContainerName(chart.hostId, chart.containerId);
  let body: React.JSX.Element;
  if (outcome === undefined) {
    body = <p className="t-secondary sre-timeline__status">{historyText("loading")}</p>;
  } else if (outcome.ok) {
    body = <Charts chart={chart} history={outcome.value} name={containerName} />;
  } else if (outcome.reason === "metrics_disabled") {
    body = (
      <div className="sre-timeline__none" data-state="not_recorded">
        {historyText("metrics_disabled")}
      </div>
    );
  } else {
    body = (
      <p className="t-secondary sre-timeline__status" data-state={outcome.reason}>
        {historyText(outcome.reason)}
        {RETRYABLE.has(outcome.reason) && (
          <>
            {" "}
            <button type="button" className="btn" onClick={onReadAgain}>
              {READ_AGAIN}
            </button>
          </>
        )}
      </p>
    );
  }
  return (
    <div className="sre-timeline__chart" data-chart-key={chart.key} data-container-id={chart.containerId}>
      <div className="sre-timeline__head">
        <Box />
        {`${hostName} · ${containerName}`}
      </div>
      {body}
      <div className="sre-timeline__legend">
        <span>
          <i className="sre-timeline__swatch sre-timeline__swatch--looked" />
          {LEGEND_LOOKED}
        </span>
        <span>
          <i className="sre-timeline__swatch sre-timeline__swatch--missing" />
          {LEGEND_MISSING}
        </span>
      </div>
      {chart.markers.length > 0 && (
        <ol className="sre-timeline__markers">
          {chart.markers.map((m) => {
            const kind = markerKind(m);
            return (
              <li key={m.id} data-marker-id={m.id}>
                <time>{formatDateTime(nsToIso(m.evidence.range?.startUnixNano ?? 0n))}</time>{" "}
                <span className="sre-timeline__kind">
                  <kind.icon />
                  {kind.word}
                </span>{" "}
                <span className="sre-timeline__excerpt">{excerptTitle(m.evidence.excerpt)}</span> <Citations ids={[m.id]} ledger={ledger} />
                {m.evidence.derivedFrom.length > 0 && (
                  <>
                    {" "}
                    <span className="t-secondary">{FROM}</span> <Citations ids={m.evidence.derivedFrom} ledger={ledger} />
                  </>
                )}
              </li>
            );
          })}
        </ol>
      )}
      {chart.gaps.length > 0 && (
        <ul className="sre-timeline__gaps">
          {chart.gaps.map((g) => (
            <li key={g.id} data-gap-id={g.id}>
              {gapWords(g.gap)}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

export function EvidenceTimeline({ turn, chat, context, fetchHistory }: { turn: TurnView; chat: ChatState; context: TimelineContext | null; fetchHistory: FetchStatsHistory }): React.JSX.Element {
  const view = useMemo(() => timelineView({ ...turnSets(turn), ledger: chat.ledger, gaps: chat.gaps, context }), [turn, chat.ledger, chat.gaps, context]);
  const [results, setResults] = useState<ReadonlyMap<string, StatsHistoryOutcome>>(new Map());

  // D15: the first chart without a settled result reads next; one read in flight per panel.
  const next = view.charts.find((c) => !results.has(c.key));
  const [key, hostId, containerId, from, to] = [next?.key, next?.hostId, next?.containerId, next?.from, next?.to];
  useEffect(() => {
    if (key === undefined || hostId === undefined || containerId === undefined || from === undefined || to === undefined) return;
    const controller = new AbortController();
    void fetchHistory(hostId, containerId, { from: new Date(from).toISOString(), to: new Date(to).toISOString(), points: TIMELINE_POINTS, chain: false }, controller.signal).then((outcome) => {
      if (controller.signal.aborted || (!outcome.ok && outcome.reason === "aborted")) return;
      setResults((before) => new Map(before).set(key, outcome));
    });
    return () => controller.abort();
  }, [key, hostId, containerId, from, to, fetchHistory]);

  const readAgain = (chartKey: string): void =>
    setResults((before) => {
      const after = new Map(before);
      after.delete(chartKey);
      return after;
    });

  const offCount = view.off.evidenceIds.length + view.off.gaps.length;
  if (view.charts.length === 0 && offCount === 0) return <p className="t-secondary sre-canvas__body">{TIMELINE_EMPTY}</p>;
  const first = view.charts[0];
  const block = (chart: TimelineChart): React.JSX.Element => <ChartBlock key={chart.key} chart={chart} outcome={results.get(chart.key)} ledger={chat.ledger} onReadAgain={() => readAgain(chart.key)} />;
  return (
    <div className="sre-timeline sre-canvas__body">
      {first !== undefined && <p className="sre-canvas__scope">{`${formatClock(new Date(first.from).toISOString())}–${formatClock(new Date(first.to).toISOString())}`}</p>}
      {view.charts.slice(0, 1).map(block)}
      {view.charts.length > 1 && <h3 className="sre-canvas__sub">{OTHER_CONTAINERS}</h3>}
      {view.charts.slice(1).map(block)}
      {view.notCharted > 0 && <p className="t-secondary">{notCharted(view.notCharted)}</p>}
      {offCount > 0 && (
        <div className="sre-timeline__off">
          <h4 className="t-section">{OFF_TIMELINE}</h4>
          <Citations ids={view.off.evidenceIds} ledger={chat.ledger} />
          {view.off.gaps.length > 0 && (
            <ul className="sre-timeline__gaps">
              {view.off.gaps.map((g) => (
                <li key={g.gapId} data-gap-id={g.gapId}>
                  {gapWords(g)}
                </li>
              ))}
            </ul>
          )}
        </div>
      )}
    </div>
  );
}
