"use client";

/**
 * `/history`: search stored logs across hosts and containers (`L1_SCOPE.md` §3.5.11; 🔶22 choice 6c;
 * `L1-M9-W22`). It reads the log store through the two search relays and a host's archived list
 * through `logHistory.ts`, never a Docker stream; nothing on it is mock-backed (D13). The rows borrow
 * the live viewer's grammar (timestamp, stderr bar + tag) so a line looks the same in both places.
 *
 * Each search freezes its window at submit, so *Load More* pages one consistent selection by its
 * cursor (D12, R12). Invariant 5: the page holds at most `bufferMax` rows and says so when it stops;
 * each request is bounded by `logHistory.ts`'s deadline and aborted by a new search or on unmount.
 * Every outcome is worded and live views are untouched (D9); `aborted` is silent.
 */

import { ArrowUpRight, ChevronDown, Clock, Database, SearchX } from "lucide-react";
import Link from "next/link";
import { useEffect, useMemo, useRef, useState } from "react";

import type { FetchArchived } from "@/features/hosts/RemovedContainers";
import { escapeRegExp } from "@/features/logs/useHistoryView";
import {
  fetchArchivedContainers,
  fetchLogSearch,
  fetchLogSearchHistogram,
  type HistoryFailure,
  type HistoryOutcome,
  type LogSearchHistogramQuery,
  type LogSearchQuery,
} from "@/lib/api/logHistory";
import type { LogSearchHistogram, LogSearchPage, SearchContainer, SearchLine, UnsearchedHost } from "@/lib/api/types";
import { useFleet } from "@/lib/fleet/FleetProvider";
import { formatCount, formatLogTime } from "@/lib/format";
import { prefs, useStore } from "@/lib/store";
import { Toolbar } from "@/shell/AppShell";
import { Legend, StackedBars, type Bucket } from "@/ui/charts";
import { SearchField, Segmented, Select } from "@/ui/controls";
import { Banner, Empty, SkeletonRows } from "@/ui/feedback";
import { Menu, MenuItem } from "@/ui/overlay";

/** Invariant 5 (D12): rows asked for per request; compile-time, never an env key. */
export const SEARCH_PAGE_LINES = 200;
/** D11: the histogram's buckets, the mock's 48. */
export const HISTOGRAM_BUCKETS = 48;

/** The search seam (W20 D17): `fetchLogSearch`, or a test's fake; referentially stable. */
export type FetchSearch = (query: LogSearchQuery, signal: AbortSignal) => Promise<HistoryOutcome<LogSearchPage>>;
/** The histogram seam: `fetchLogSearchHistogram`, or a test's fake. */
export type FetchSearchHistogram = (query: LogSearchHistogramQuery, signal: AbortSignal) => Promise<HistoryOutcome<LogSearchHistogram>>;

const MIN = 60_000;
const RANGES = [
  { ms: 15 * MIN, label: "Last 15 minutes" },
  { ms: 60 * MIN, label: "Last hour" },
  { ms: 6 * 60 * MIN, label: "Last 6 hours" },
  { ms: 24 * 60 * MIN, label: "Last 24 hours" },
  { ms: 7 * 24 * 60 * MIN, label: "Last 7 days" },
] as const;

const SERIES = [
  { label: "stdout", color: "var(--series-stdout)" },
  { label: "stderr", color: "var(--log-stderr-bar)" },
];

type Stream = "all" | "stdout" | "stderr";
type Range = { kind: "relative"; ms: number } | { kind: "absolute"; from: string; to: string };
type Params = { q: string; hostId: string; name: string; stream: Stream; range: Range };
/** One search: its parameters and the window frozen when it was submitted (D12). */
type Submit = { params: Params; window: { from: string; to: string } };

type Found =
  | { ok: true; lines: SearchLine[]; containers: ReadonlyMap<string, SearchContainer>; older: string | null; scannedTo: string | null; searched: number; notSearched: number; unsearched: UnsearchedHost[] }
  | { ok: false; reason: HistoryFailure; code: string | null };
type More = { submit: Submit; failed: { reason: HistoryFailure; code: string | null } | null };

const INITIAL: Params = { q: "", hostId: "all", name: "all", stream: "all", range: { kind: "relative", ms: 60 * MIN } };

function submitOf(params: Params, now: number): Submit {
  if (params.range.kind === "absolute") return { params, window: { from: params.range.from, to: params.range.to } };
  return { params, window: { from: new Date(now - params.range.ms).toISOString(), to: new Date(now).toISOString() } };
}

/** The selection, filter and window one submit sends with every request. */
function queryOf({ params, window }: Submit): LogSearchHistogramQuery {
  const q = params.q.trim();
  return {
    ...(params.hostId === "all" ? {} : { hosts: [params.hostId] }),
    ...(params.name === "all" ? {} : { names: [params.name] }),
    ...(q === "" ? {} : { q }),
    ...(params.stream === "all" ? {} : { stream: params.stream }),
    from: window.from,
    to: window.to,
  };
}

const recordKey = (hostId: string, id: string): string => `${hostId}/${id}`;

function withPage(containers: ReadonlyMap<string, SearchContainer>, page: LogSearchPage): Map<string, SearchContainer> {
  const merged = new Map(containers);
  for (const c of page.containers) merged.set(recordKey(c.hostId, c.id), c);
  return merged;
}

/** §6.8's wording for a failed read; `aborted` never reaches it. */
function failureText(reason: HistoryFailure, code: string | null): string {
  switch (reason) {
    case "busy":
      return "The log store is busy with your other searches. Try again in a moment.";
    case "invalid_request":
      return code === "invalid_q" ? "Search text is limited to 256 characters." : "That search isn’t valid.";
    case "invalid_cursor":
      return "Couldn’t load older results. Search again.";
    case "host_not_found":
      return "That host is no longer registered.";
    case "denied":
      return "Your session can’t search history. Sign in again.";
    case "archive_disabled":
      return "No host archives its logs, so there is nothing to search. Live views are not affected.";
    default:
      return "The log store didn’t answer. Live views are not affected.";
  }
}

/** D15: the viewer's own rule, `escapeRegExp(q)` under `giu`, so a highlight agrees with the match. */
function Highlight({ text, q }: { text: string; q: string }): React.JSX.Element {
  if (q === "") return <>{text}</>;
  const parts: React.ReactNode[] = [];
  let from = 0;
  for (const m of text.matchAll(new RegExp(escapeRegExp(q), "giu"))) {
    const at = m.index;
    if (at > from) parts.push(text.slice(from, at));
    parts.push(<mark key={at}>{m[0]}</mark>);
    from = at + m[0].length;
  }
  parts.push(text.slice(from));
  return <>{parts}</>;
}

type Props = {
  bufferMax: number;
  search?: FetchSearch;
  histogram?: FetchSearchHistogram;
  archived?: FetchArchived;
  now?: () => number;
};

export function HistoryPage({ bufferMax, search = fetchLogSearch, histogram = fetchLogSearchHistogram, archived = fetchArchivedContainers, now = Date.now }: Props): React.JSX.Element {
  const p = useStore(prefs);
  const fleet = useFleet();
  const [draft, setDraft] = useState<Params>(INITIAL);
  const [submit, setSubmit] = useState<Submit>(() => submitOf(INITIAL, now()));
  const [found, setFound] = useState<{ submit: Submit; outcome: Found } | null>(null);
  const [counts, setCounts] = useState<{ submit: Submit; outcome: HistoryOutcome<LogSearchHistogram> } | null>(null);
  const [more, setMore] = useState<More | null>(null);
  const [names, setNames] = useState<{ key: string; names: string[] } | null>(null);
  const run = useRef<AbortController | null>(null);

  // One controller per search covers both reads and its Load Mores (§6.8).
  useEffect(() => {
    const controller = new AbortController();
    run.current = controller;
    const query = queryOf(submit);
    const live = (o: HistoryOutcome<unknown>): boolean => !controller.signal.aborted && (o.ok || o.reason !== "aborted");
    void search({ ...query, limit: Math.min(SEARCH_PAGE_LINES, bufferMax) }, controller.signal).then((o) => {
      if (!live(o)) return;
      const outcome: Found = o.ok
        ? { ok: true, lines: o.value.entries, containers: withPage(new Map(), o.value), older: o.value.older, scannedTo: o.value.scannedTo, searched: o.value.searched, notSearched: o.value.notSearched, unsearched: o.value.unsearched }
        : { ok: false, reason: o.reason, code: o.code };
      setFound({ submit, outcome });
    });
    void histogram({ ...query, buckets: HISTOGRAM_BUCKETS }, controller.signal).then((o) => {
      if (live(o)) setCounts({ submit, outcome: o });
    });
    return () => controller.abort();
  }, [submit, search, histogram, bufferMax]);

  // D13: the container names are the union of the archived lists of the selected host, or of every fleet host.
  const fleetIds = fleet.hosts.map((h) => h.host.hostId).join(",");
  const namesKey = `${draft.hostId}|${fleetIds}`;
  useEffect(() => {
    const controller = new AbortController();
    const ids = draft.hostId === "all" ? (fleetIds === "" ? [] : fleetIds.split(",")) : [draft.hostId];
    void Promise.all(ids.map((id) => archived(id, controller.signal))).then((outcomes) => {
      if (controller.signal.aborted) return;
      const all = new Set<string>();
      for (const o of outcomes) if (o.ok) for (const r of o.value) all.add(r.name.replace(/^\//, ""));
      setNames({ key: namesKey, names: [...all].filter((n) => n !== "").sort() });
    });
    return () => controller.abort();
  }, [draft.hostId, fleetIds, namesKey, archived]);
  const containerNames = names?.key === namesKey ? names.names : [];

  const current = found?.submit === submit ? found.outcome : null;
  const hist = counts?.submit === submit ? counts.outcome : null;
  const loadingMore = more?.submit === submit && more.failed === null;
  const moreFailed = more?.submit === submit ? more.failed : null;

  const patch = (next: Partial<Params>): void => setDraft((d) => ({ ...d, ...next }));
  const start = (params: Params): void => {
    setMore(null);
    setSubmit(submitOf(params, now()));
  };
  const draftRange = draft.range;
  const rangeLabel = draftRange.kind === "relative" ? (RANGES.find((r) => r.ms === draftRange.ms)?.label ?? "Custom") : "Custom";
  const needle = submit.params.q.trim();
  const hostName = (id: string): string => fleet.hosts.find((h) => h.host.hostId === id)?.host.name ?? id;

  // L1-M5-W09 D12: the shared formatter dates the stamp; history spans days, so its date is always on.
  const stamp = (iso: string): string => formatLogTime(Date.parse(iso), { ...p, showDate: true });

  const histValue = hist?.ok === true ? hist.value : null;
  const buckets: Bucket[] = useMemo(() => (histValue === null ? [] : histValue.buckets.map((b) => ({ start: Date.parse(b.start), parts: [b.stdout, b.stderr] }))), [histValue]);
  const bucketMs = (histValue?.stepSeconds ?? 0) * 1000;

  const zoom = (b: Bucket): void => {
    const from = new Date(Math.max(b.start, Date.parse(submit.window.from))).toISOString();
    const to = new Date(Math.min(b.start + bucketMs, Date.parse(submit.window.to))).toISOString();
    const next: Params = { ...submit.params, range: { kind: "absolute", from, to } };
    setDraft((d) => ({ ...d, range: next.range }));
    start(next);
  };

  const loadMore = (): void => {
    const controller = run.current;
    if (current === null || !current.ok || current.older === null || controller === null) return;
    const before = current.older;
    setMore({ submit, failed: null });
    void search({ ...queryOf(submit), before, limit: Math.min(SEARCH_PAGE_LINES, bufferMax - current.lines.length) }, controller.signal).then((o) => {
      if (controller.signal.aborted || (!o.ok && o.reason === "aborted")) return;
      if (!o.ok) {
        setMore({ submit, failed: { reason: o.reason, code: o.code } });
        return;
      }
      setFound((f) =>
        f === null || f.submit !== submit || !f.outcome.ok
          ? f
          : { submit, outcome: { ...f.outcome, lines: [...f.outcome.lines, ...o.value.entries], containers: withPage(f.outcome.containers, o.value), older: o.value.older, scannedTo: o.value.scannedTo } },
      );
      setMore(null);
    });
  };

  const held = current?.ok === true ? current.lines.length : 0;
  const total = histValue?.total ?? null;
  const unsearchedNote = (hosts: UnsearchedHost[]): string =>
    hosts.map((h) => `${hostName(h.hostId)} (${h.error === "archive_disabled" ? "archiving is off" : "the log store did not answer"})`).join(", ");

  return (
    <>
      <Toolbar title="History" subtitle="Search stored logs across hosts and time" />
      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <div className="col grow">
              <div className="row">
                <h1 className="t-title1">History</h1>
              </div>
              <p className="page__lede">Find what a container said earlier today or last week. Filtering happens in the log store, so the whole retention window is searchable.</p>
            </div>
          </div>

          <form
            className="card ins-query"
            onSubmit={(e) => {
              e.preventDefault();
              start({ ...draft });
            }}
          >
            <div className="ins-query__main">
              <SearchField value={draft.q} onChange={(q) => patch({ q })} placeholder="Search log text" autoFocus />
              <button type="submit" className="btn btn--primary btn--lg">
                Search
              </button>
            </div>
            <div className="ins-query__filters">
              <Menu
                width={210}
                trigger={(props) => (
                  <button type="button" className="btn ins-range" {...props}>
                    <Clock />
                    {rangeLabel}
                    <ChevronDown />
                  </button>
                )}
              >
                {RANGES.map((r) => (
                  <MenuItem key={r.ms} checked={draft.range.kind === "relative" && draft.range.ms === r.ms} onSelect={() => patch({ range: { kind: "relative", ms: r.ms } })}>
                    {r.label}
                  </MenuItem>
                ))}
              </Menu>
              <Select
                label="Host"
                value={draft.hostId}
                onChange={(hostId) => patch({ hostId, name: "all" })}
                options={[{ value: "all", label: "All hosts" }, ...fleet.hosts.map((h) => ({ value: h.host.hostId, label: h.host.name }))]}
              />
              <Select
                label="Container"
                value={draft.name}
                onChange={(name) => patch({ name })}
                options={[{ value: "all", label: "All containers" }, ...containerNames.map((name) => ({ value: name, label: name }))]}
              />
              <span className="spacer" />
              <Segmented<Stream>
                label="Stream"
                value={draft.stream}
                onChange={(stream) => patch({ stream })}
                options={[
                  { value: "all", label: "All" },
                  { value: "stdout", label: "stdout" },
                  { value: "stderr", label: "stderr" },
                ]}
              />
            </div>
          </form>

          {current === null && (
            <div className="card" style={{ marginTop: "var(--s-6)" }}>
              <SkeletonRows rows={8} />
            </div>
          )}

          {current?.ok === false && current.reason === "archive_disabled" && (
            <Empty icon={Database} title="Log history is off">
              {failureText("archive_disabled", null)}
            </Empty>
          )}

          {current?.ok === false && current.reason !== "archive_disabled" && (
            <div className="card" style={{ marginTop: "var(--s-6)", overflow: "hidden" }}>
              <Banner
                tone={current.reason === "busy" ? "warn" : "error"}
                action={current.reason === "host_not_found" || current.reason === "denied" || current.code === "invalid_q" ? undefined : { label: "Try Again", onClick: () => start(submit.params) }}
              >
                {failureText(current.reason, current.code)}
              </Banner>
            </div>
          )}

          {current?.ok === true && (
            <>
              {(current.unsearched.length > 0 || current.notSearched > 0 || current.scannedTo !== null) && (
                <div className="card" style={{ marginTop: "var(--s-6)", overflow: "hidden" }}>
                  {current.unsearched.length > 0 && <Banner tone="warn">{`Not searched: ${unsearchedNote(current.unsearched)}.`}</Banner>}
                  {current.notSearched > 0 && (
                    <Banner tone="warn">{`Searched the ${formatCount(current.searched)} containers with the newest lines; ${formatCount(current.notSearched)} older ones were not searched. Pick a host or container to narrow the search.`}</Banner>
                  )}
                  {current.scannedTo !== null && <Banner tone="warn">{`Searched back to ${stamp(current.scannedTo)}. Load More continues further back.`}</Banner>}
                </div>
              )}

              {current.lines.length === 0 && current.older === null && (
                <Empty icon={SearchX} title="No matching lines">
                  Nothing in {rangeLabel.toLowerCase()} matches{needle ? ` “${needle}”` : " these filters"}. Widen the time range or remove a filter.
                </Empty>
              )}

              {(current.lines.length > 0 || current.older !== null) && (
                <>
                  <div className="ins-summary">
                    <h2 className="t-title3">
                      {total === null ? `Showing ${formatCount(held)} lines` : `${histValue !== null && histValue.scannedTo !== null ? "at least " : ""}${formatCount(total)} matching lines`}
                    </h2>
                  </div>

                  <div className="card ins-volume">
                    <div className="ins-volume__head">
                      <span className="t-body-strong">Volume over time</span>
                      <span className="t-tertiary t-footnote">Click a bar to zoom into that window</span>
                      <span className="spacer" />
                      <Legend series={SERIES} />
                    </div>
                    {hist === null && <SkeletonRows rows={2} />}
                    {hist?.ok === false && <p className="t-secondary t-footnote">Volume over time is unavailable right now.</p>}
                    {histValue !== null && (
                      <StackedBars label="Matching lines over time, split by stream" buckets={buckets} bucketMs={bucketMs} labels={SERIES.map((s) => s.label)} colors={SERIES.map((s) => s.color)} onSelect={zoom} />
                    )}
                  </div>

                  <div className="card ins-results">
                    <div className="ins-results__head">
                      <span>{total === null ? `Showing the newest ${formatCount(held)}` : `Showing the newest ${formatCount(held)} of ${formatCount(total)}`}</span>
                      <span className="spacer" />
                      <span>{p.utc ? "Times in UTC" : "Times in your time zone"}</span>
                    </div>
                    {current.lines.length === 0 && (
                      <p className="t-secondary t-footnote" style={{ padding: "var(--s-3)" }}>
                        {`No matches yet. Searched back to ${current.scannedTo === null ? "the window’s start" : stamp(current.scannedTo)}.`}
                      </p>
                    )}
                    <div role="list">
                      {current.lines.map((line) => {
                        const record = current.containers.get(recordKey(line.hostId, line.containerId));
                        const open = record === undefined ? "Open" : record.removedAt === null ? "Open live" : "Open archive";
                        return (
                          <div key={`${line.hostId}/${line.cursor}`} role="listitem" className={`ins-hit ${line.stream === "stderr" ? "ins-hit--stderr" : ""}`}>
                            <time className="ins-hit__time" dateTime={line.timestamp} title={line.timestamp}>
                              {stamp(line.timestamp)}
                            </time>
                            <span className="ins-hit__src" title={hostName(line.hostId)}>
                              <i className="dot dot--blue" />
                              <span className="t-truncate">{record?.name ?? line.containerId.slice(0, 12)}</span>
                            </span>
                            <span className="ins-hit__tag">{line.kind === "gap" ? "GAP" : line.stream === "stderr" ? "ERR" : ""}</span>
                            <span className="ins-hit__msg">
                              <Highlight text={line.message} q={needle} />
                            </span>
                            <Link className="ins-hit__open" href={`/hosts/${encodeURIComponent(line.hostId)}/containers/${encodeURIComponent(line.containerId)}`}>
                              {open}
                              <ArrowUpRight />
                            </Link>
                          </div>
                        );
                      })}
                    </div>
                    {current.older !== null && (
                      <div className="ins-results__foot">
                        {held >= bufferMax ? (
                          <span className="t-secondary t-footnote">{`Showing the newest ${formatCount(bufferMax)} lines, the most this page holds. Narrow the time range or zoom the chart to see older lines.`}</span>
                        ) : moreFailed !== null ? (
                          <>
                            <span className="t-secondary t-footnote">{failureText(moreFailed.reason, moreFailed.code)}</span>
                            {moreFailed.reason !== "invalid_cursor" && (
                              <button type="button" className="btn" onClick={loadMore}>
                                Try Again
                              </button>
                            )}
                          </>
                        ) : (
                          <button type="button" className="btn" onClick={loadMore} disabled={loadingMore}>
                            Load More
                          </button>
                        )}
                      </div>
                    )}
                  </div>
                </>
              )}
            </>
          )}

          <p className="ins-footnote">
            <Database />
            History is served from the log store, which keeps lines until its disk limit (<code>LOGSTORE_MAX_DISK</code>) or its retention period (<code>LOGSTORE_RETENTION</code>) displaces the oldest. An
            admin sees both under Settings → Archive status. Live views stream from the hosts and keep working when the store is down.
          </p>
        </div>
      </div>
    </>
  );
}
