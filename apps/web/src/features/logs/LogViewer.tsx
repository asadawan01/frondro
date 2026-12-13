"use client";

/**
 * The log viewer (§22). One component serves a single container and the combined view (§26).
 *
 * Behaviour worth knowing before changing it:
 *  - rows are virtualised; the DOM holds a screenful however large the buffer is;
 *  - follow-tail turns itself off when the viewer scrolls up and back on at the bottom;
 *  - Pause freezes the *rendering* on a snapshot while lines keep arriving (§24's default);
 *    "Stop receiving" is the explicit, different action that unsubscribes;
 *  - the filter hides non-matching lines, Find keeps them and steps through matches;
 *  - severity comes from the line, never the stream (`L1-M5-W08`, 🔶16): the row's parsed level
 *    drives its bar, wash, named glyph and dimming, and stderr is only the neutral `stderr` word;
 *    the Level filter narrows the loaded buffer the way the Stream filter does.
 *
 * `MVP-M4-W03` re-pointed the one thing that was a mock: the subscription. Each source now opens
 * `createLogStream` on `logsChannel(hostId, containerId)` — one subscription per source, created
 * inside the effect and stopped by its cleanup, because `reactStrictMode` double-invokes every
 * effect in dev and a second live socket renders every line twice. `onConnection` publishes the
 * stream's derived label into `@/lib/connection`; `onBatch` and `onControl` go straight to the
 * store, and a failed recovery reported by the SDK goes to `store.recoveryFailed` (`MVP-M4-W10`).
 * Every stream open also fetches the container's last N Docker lines through the same-origin tail
 * relay; `onBackfill` hands the outcome to `store.backfill`, ahead of any live item (`MVP-M5-W13`).
 *
 * The status line carries the **raw** SDK state in `data-state` beside the derived label in
 * `data-connection`, which is the shape the M2 exit gate reads (`MVP-M2-W02` D11). A container that
 * was not running at load opens no subscription and reads "Ended" (`MVP-M4-W10` D5).
 *
 * Scroll-back (`L1-M9-W18`, 🔶22): the open path is unchanged, and nothing loads until the reader
 * moves up inside the top band. Then `useScrollBack` prepends B26's history pages above the oldest
 * loaded line; once archive rows are loaded the virtualizer anchors by key (`anchorTo: "end"`), the
 * store evicts the end farther from the reader, and evicting the newest end detaches from live
 * until *Jump to latest* builds a new store and reopens tail-then-live.
 *
 * Search over all history (`L1-M9-W19`, 🔶22 choice 6): `useHistoryView` decides which window the
 * pane shows. A Filter text, Stream or Level shows a filter window derived from the live one at
 * once — the pre-🔶22 narrowing, and the fallback when the archive cannot answer — then pages B26's
 * filtered history above it; live matches append. A find step past the loaded matches, or *Jump to
 * Time…*, opens a context window that pages both ways until *Jump to latest*. Counts come from
 * the histogram while a query is active, from the loaded buffer otherwise (D2).
 *
 * Archive mode (`L1-M9-W20`, 🔶22 choice 5a) is a removed container's history only. There is no
 * stream and no tail, whatever `centrifugoUrl` says (`live`, D10); `main` is seeded `before
 * endCursor()` with the removed end marker as its only row (D5), and its first page is kicked on
 * open, on every new main and on a return to a main with nothing loaded (D6). Scroll-back, the
 * filter and context windows, Jump to Time… and Download Range… are W18's and W19's, unchanged.
 * What acts on arrivals — Pause and Space, Stop/Start Receiving, Clear View — is not rendered, the
 * status reads "Archived", and every notice and marker is worded without live (D9).
 *
 * `jumpTo` (`L2-M2-W02` D2) is the one way in from outside: a stats chart's click mounts the viewer
 * with an instant, and the viewer runs exactly what *Jump to Time…* runs, once per distinct value.
 */

import { useVirtualizer } from "@tanstack/react-virtual";
import { ArchiveX, ArrowDown, ArrowDownToLine, CalendarClock, ChevronDown, ChevronUp, CircleStop, Clock, Copy, Download, Ellipsis, Eraser, FileDown, History, Hourglass, ListFilter, Milestone, OctagonAlert, Pause, Play, RefreshCw, ScanSearch, Settings2, TriangleAlert, WrapText, type LucideIcon } from "lucide-react";
import { useRouter } from "next/navigation";
import { memo, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore, type MouseEvent as ReactMouseEvent, type ReactNode } from "react";

import { fetchLogHistogram, fetchLogPage } from "@/lib/api/logHistory";
import { fetchLogTail, type BackfillOutcome } from "@/lib/api/logTail";
import type { ArchivedContainer } from "@/lib/api/types";
import { logsChannel } from "@/lib/centrifuge/channel";
import { createLogStream, type CentrifugeLike, type LogStreamClientOptions } from "@/lib/centrifuge/client";
import { CONNECTION_TEXT } from "@/lib/centrifuge/state";
import { connection, useConnectionState, type ConnectionLabel } from "@/lib/connection";
import { formatCount, formatLogTime, logTimeParts, shortId, type ClockPrefs } from "@/lib/format";
import { modKey, useHotkey } from "@/lib/hooks";
import type { LogLevel } from "@/lib/logLevel";
import { findLinks } from "@/lib/logLinks";
import { prefs, useStore } from "@/lib/store";
import { IconButton, SearchField, Segmented } from "@/ui/controls";
import { Banner, copyText, toast } from "@/ui/feedback";
import { Menu, MenuItem, MenuSeparator } from "@/ui/overlay";

import { endCursor } from "./historyCursor";
import { DownloadRangeSheet, JumpToTimeSheet } from "./HistorySheets";
import { BROWSER_LOG_BUFFER_MAX, LogStore, clampBufferMax, type EntryRow, type FillState, type MarkerKind, type MarkerRow, type Row, type Source } from "./logStore";
import { escapeRegExp, useHistoryView, type FetchHistogram, type LevelFilter } from "./useHistoryView";
import { useScrollBack, type ArchiveState, type FetchPage, type HistoryNotice, type ScrollBack } from "./useScrollBack";

/**
 * The unwrapped row pitch, the 1 px hairline included (`L1-M5-W09` D3). Mirrors `--log-row-h` in
 * `tokens.css` (`:root` and both density overrides); W09-V4 fails if the two drift. The
 * virtualizer's estimate, the eviction correction and the follow band all read it.
 */
export const ROW_HEIGHT = { compact: 19, regular: 21, roomy: 25 } as const;

/**
 * Design §6.8 "never colour alone" (`MVP-M6-W16`; re-keyed by `L1-M5-W08`, 🔶16): shape and name
 * carry severity on the row's gutter; colour stays the tint's own role. Keyed by the row's parsed
 * level, so info, debug, trace and a line with no level carry none.
 */
const SEVERITY_GLYPH: Partial<Record<LogLevel, { Icon: LucideIcon; label: "Error" | "Warning"; tone: "error" | "warn" }>> = {
  error: { Icon: OctagonAlert, label: "Error", tone: "error" },
  warn: { Icon: TriangleAlert, label: "Warning", tone: "warn" },
};
/** The level word's tint, the one cue Colour log levels governs. Trace shares debug's (D6). */
const TINT: Record<LogLevel, string> = { error: "lv-error", warn: "lv-warn", info: "lv-info", debug: "lv-debug", trace: "lv-debug" };

const MARKER_ICON: Record<MarkerKind, LucideIcon> = { gap: TriangleAlert, dropped: TriangleAlert, generation: RefreshCw, stopped: CircleStop, "from-here": ArrowDown, "ingest-paused": Pause, "ingest-resumed": Play, divider: History, "history-start": Milestone, "archive-behind": Hourglass, "history-off": ArchiveX, "history-end": ArrowDownToLine };
const MARKER_TONE: Record<MarkerKind, string> = { gap: "warn", dropped: "warn", generation: "info", stopped: "neutral", "from-here": "neutral", "ingest-paused": "neutral", "ingest-resumed": "neutral", divider: "info", "history-start": "neutral", "archive-behind": "warn", "history-off": "neutral", "history-end": "neutral" };

/**
 * `L1-M9-W18` D3, §6.7: a divider names the EARLIER container — its name, short id (the full id in
 * the title), image and archived span — through the one time formatter, always dated (D-124).
 * `archive.proto` has no exit code or finish time, so `lastArchivedAt` stands in for "finished".
 */
function dividerText(container: ArchivedContainer, clock: ClockPrefs): ReactNode {
  const when = (at: string | null): string => (at === null ? "—" : formatLogTime(Date.parse(at), { ...clock, showDate: true }));
  return (
    <>
      {`Earlier container ${container.name} · `}
      <span title={container.id}>{shortId(container.id)}</span>
      {` · ${container.image} · ${when(container.startedAt ?? container.createdAt ?? container.firstArchivedAt)} → ${when(container.lastArchivedAt)}${container.removedAt !== null ? " · removed" : ""}`}
    </>
  );
}

/** `L1-M9-W18` D13, §6.7: the suffix a recovery gap marker carries once a fill has run. */
function fillSuffix(fill: FillState): string {
  if (fill.state === "done") return ` · filled from the archive (${formatCount(fill.filled)} lines)`;
  if (fill.state === "off") return " · not archived";
  if (fill.state === "partial" || (fill.state === "loading" && fill.filled > 0)) return ` · ${formatCount(fill.filled)} lines filled`;
  return "";
}

/**
 * Every state but Live, as the status line draws it (`MVP-M4-W10` §6.6). Each scope state differs
 * from the others by word **and** by shape or wash (`MVP_DESIGN.md` §6.8): reconnecting pulses,
 * recovering is solid, degraded is hollow on the error wash — never colour alone.
 */
const CONNECTION_STATUS: Record<Exclude<ConnectionLabel, "connected">, { cls: string; dot: string }> = {
  idle: { cls: "", dot: "dot--hollow" },
  connecting: { cls: "conn--warn", dot: "dot--orange dot--pulse" },
  reconnecting: { cls: "conn--warn", dot: "dot--orange dot--pulse" },
  recovering: { cls: "conn--warn", dot: "dot--orange" },
  degraded: { cls: "conn--error", dot: "dot--hollow" },
  disconnected: { cls: "conn--error", dot: "dot--red" },
};

/**
 * The banner each state raises; `idle` raises none. `degraded` names the causes because the
 * browser cannot tell them apart (D2), and `disconnected` is terminal, so it says what to do.
 */
const CONNECTION_BANNER: Partial<Record<ConnectionLabel, { tone: "warn" | "error"; text: string }>> = {
  connecting: { tone: "warn", text: "Connecting to the log stream…" },
  reconnecting: { tone: "warn", text: "Connection lost. Reconnecting…" },
  recovering: { tone: "warn", text: "Reconnected. Recovering the lines sent while you were away…" },
  degraded: { tone: "error", text: "Your connection is fine, but the server can't reach this container's log stream: its host or agent may be down, or the container may have stopped. Retrying…" },
  disconnected: { tone: "error", text: "Not connected to the log stream. Reload the page to try again." },
};

/**
 * Where `Space` belongs to something else. A focused native control takes `Space` on key **up**,
 * so a window-level `keydown` that toggles pause would toggle twice — once here and once through
 * the control's own activation (`MVP-M4-W07` D5). Wider than `End`'s `INPUT` check for that reason.
 * A row link never takes Space (a link activates on Enter only), so Space keeps pausing after a
 * link click has focused one (`L1-M5-W10` D6).
 */
const SPACE_BELONGS_TO = 'input, textarea, select, button, a[href]:not(.lrow__link), [role="menuitem"], [contenteditable]';

/** `L1-M5-W10` D5: never the row's selection toggle; the browser's default for modified and non-primary clicks; no navigation at the end of a drag-select inside the link. */
function onLinkClick(e: ReactMouseEvent<HTMLAnchorElement>): void {
  e.stopPropagation();
  if (e.button !== 0 || e.ctrlKey || e.metaKey || e.shiftKey || e.altKey) return;
  const sel = window.getSelection();
  if (sel && !sel.isCollapsed && (e.currentTarget.contains(sel.anchorNode) || e.currentTarget.contains(sel.focusNode))) e.preventDefault();
}

/**
 * Level tint and search highlight share one pass so the two never fight over a span. `level` is
 * the span of the row's cached level word (`L1-M5-W08` D1), or `null` when the tint is off or the
 * word has no known position.
 */
function renderMessage(message: string, needle: RegExp | null, level: { from: number; to: number; cls: string } | null, activeMatch: boolean): ReactNode {
  type Span = { from: number; to: number; cls: string };
  const spans: Span[] = [];
  if (needle) {
    // `L1-M9-W19` D9: Unicode simple folding, as the server's RE2 `(?i)` folds.
    const re = new RegExp(needle.source, "giu");
    for (let m = re.exec(message); m && spans.length < 40; m = re.exec(message)) {
      if (m[0].length === 0) break;
      spans.push({ from: m.index, to: m.index + m[0].length, cls: activeMatch ? "hit hit--active" : "hit" });
    }
  }
  if (level && !spans.some((s) => s.from < level.to && s.to > level.from)) spans.push(level);
  // `L1-M5-W10` (🔶17): links found at render time, for rendered rows only (D7). The 40 cap above
  // bounds hits alone; the finder bounds links (D3). Hits and the tint are clipped at each link's
  // edges, so they nest inside it and a hit across an edge splits (D13). The text is unchanged.
  const links = findLinks(message);
  if (spans.length === 0 && links.length === 0) return message;
  spans.sort((a, b) => a.from - b.from);
  let next = 0; // the first span not yet wholly emitted; pieces are asked for in order
  const pieces = (from: number, to: number): ReactNode[] => {
    const part: ReactNode[] = [];
    let at = from;
    for (; next < spans.length; next++) {
      const s = spans[next]!;
      if (s.from >= to) break;
      const a = Math.max(s.from, from);
      const b = Math.min(s.to, to);
      if (a > at) part.push(message.slice(at, a));
      if (a < b) {
        part.push(
          <span key={`s${String(next)}-${String(a)}`} className={s.cls}>
            {message.slice(a, b)}
          </span>,
        );
        at = b;
      }
      if (s.to > to) break; // it continues past this piece
    }
    if (at < to) part.push(message.slice(at, to));
    return part;
  };
  const out: ReactNode[] = [];
  let at = 0;
  links.forEach((link, i) => {
    out.push(...pieces(at, link.from));
    out.push(
      <a key={`l${String(i)}`} className="lrow__link" href={link.href} target="_blank" rel="noopener noreferrer" tabIndex={-1} draggable={false} title={link.href} onClick={onLinkClick}>
        {pieces(link.from, link.to)}
      </a>,
    );
    at = link.to;
  });
  out.push(...pieces(at, message.length));
  return out;
}

type Props = {
  sources: Source[];
  /** Show which container each line came from (§26). */
  combined?: boolean;
  /**
   * Whether the container is running (`MVP-M4-W10` D5). `false` opens no subscription — it
   * would only retry against a stream that cannot start — and reads "Ended". Live state from the
   * host layout's events inventory (`MVP-M4-W11` D5), so a `die`/`stop` closes the stream and a
   * `start` reopens it.
   */
  running?: boolean;
  emptyHint?: string;
  /**
   * A plain server-rendered string (`MVP-M2-W02` D4): client code cannot read `process.env`, so
   * `CENTRIFUGO_BROWSER_URL` arrives as a prop. Absent means "no stream" — the combined view is
   * roadmap and has no server page to read it.
   */
  centrifugoUrl?: string;
  /**
   * The configured `BROWSER_LOG_BUFFER_MAX`, read on the server and handed down as a plain number
   * (`MVP-M4-W05` D1) — the same shape as `centrifugoUrl`, and for the same reason. Absent means
   * the compiled default: the combined view is roadmap and has no server page to read it.
   */
  bufferMax?: number;
  /** The `createClient` seam (`client.ts:160`), injected only by tests. */
  createClient?: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
  /**
   * The backfill seam (`MVP-M5-W13` D19), injected only by tests; `fetchLogTail` otherwise. It is
   * a stream-effect dependency, so it must be referentially stable, like `createClient`.
   */
  fetchTail?: (hostId: string, containerId: string, signal: AbortSignal, lines: number) => Promise<BackfillOutcome>;
  /**
   * The history page seam (`L1-M9-W18` D26), injected only by tests; `fetchLogPage` otherwise.
   * Like `fetchTail` it must be referentially stable, and no view test may reach the default.
   */
  fetchPage?: FetchPage;
  /**
   * The histogram seam (`L1-M9-W19` D19), injected only by tests; `fetchLogHistogram` otherwise.
   * Like `fetchPage` it must be referentially stable, and no view test may reach the default.
   */
  fetchHistogram?: FetchHistogram;
  /** `L1-M9-W20` D5, D6, D9, D10: a removed container's history only. Constant for a mounted viewer. */
  archiveMode?: boolean;
  /**
   * `L2-M2-W02` D2: an RFC 3339 instant to jump to once per distinct value, as *Jump to Time…*
   * does; only when `scrollSource` is defined.
   */
  jumpTo?: string;
};

export const LogViewer = memo(function LogViewer({ sources, combined = false, running = true, emptyHint, centrifugoUrl, bufferMax, createClient, fetchTail, fetchPage, fetchHistogram, archiveMode = false, jumpTo }: Props): React.JSX.Element {
  const p = useStore(prefs);
  const router = useRouter();
  const connectionState = useConnectionState();
  const [rawState, setRawState] = useState("connecting");
  const [backfillEmpty, setBackfillEmpty] = useState(false);
  const sourcesKey = sources.map((s) => `${s.hostId}:${s.containerId}`).join("|");
  // `L1-M9-W18` D12: *Jump to latest* from a detached window builds a new store, which reopens the
  // stream tail-then-live and resets follow, freeze, selection and notice through `[store]`.
  const [reattach, setReattach] = useState(0);

  // A stored preference wins over the server-configured default, which wins over the compiled
  // one; the 50,000 ceiling wins over all three (`MVP-M4-W05` D1, D2).
  const resolvedMax = clampBufferMax(p.bufferMax ?? bufferMax ?? BROWSER_LOG_BUFFER_MAX);

  // `main` is the live window (`L1-M9-W19` D10): the stream, the tail and the open path feed it
  // alone; what the pane shows is `active`, which is main or a window over history. In archive
  // mode it is seeded here, not in an effect, so the first render already shows the end marker (G13).
  const main = useMemo(() => {
    const store = new LogStore(clampBufferMax(prefs.get().bufferMax ?? bufferMax ?? BROWSER_LOG_BUFFER_MAX));
    if (archiveMode) store.seedOlder(endCursor());
    return store;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [sourcesKey, reattach, archiveMode]);
  // The third argument is `MVP-M4-W03` D5(a)'s server snapshot. `"use client"` does not remove the
  // server prerender, so without it React throws "Missing getServerSnapshot" and discards the SSR
  // pass for this subtree. `logStore.ts` touches no browser API and `version` starts at 0, so the
  // server renders a fresh, empty store — the same shape as `connection.ts:70` and `store.ts:54`.
  const mainVersion = useSyncExternalStore(main.subscribe, main.getVersion, main.getVersion);

  const [query, setQuery] = useState("");
  const [mode, setMode] = useState<"filter" | "find">("filter");
  const [streamFilter, setStreamFilter] = useState<"all" | "stdout" | "stderr">("all");
  // Session state like the Stream filter, never persisted (`L1-M5-W08` D9): a remembered "Errors"
  // would silently hide most of a container's output on the next visit.
  const [levelFilter, setLevelFilter] = useState<LevelFilter>("all");
  const [following, setFollowing] = useState(true);
  const [frozen, setFrozen] = useState<{ rows: Row[]; received: number } | null>(null);
  const [ingestPaused, setIngestPaused] = useState(false);
  const [selectedId, setSelectedId] = useState<number | null>(null);
  // `L1-M9-W19` D13: the active match is a row id, chosen by a step or a find landing; with none
  // chosen for this text it is the newest loaded match.
  const [chosen, setChosen] = useState<{ key: string; id: number } | null>(null);
  const [notice, setNotice] = useState<{ tone: "warn"; text: string; jumpToGap?: boolean; action?: HistoryNotice["action"] } | null>(null);
  const [unfollowedAt, setUnfollowedAt] = useState(0);
  const [sheet, setSheet] = useState<"jump" | "download" | null>(null);
  // D20: what this view has learned about the archive; it belongs to one main and resets with it.
  const [archive, setArchive] = useState<{ main: LogStore; state: ArchiveState } | null>(null);

  const scrollRef = useRef<HTMLDivElement | null>(null);
  const searchRef = useRef<HTMLInputElement | null>(null);
  const rowH = ROW_HEIGHT[p.logDensity];
  const paused = frozen !== null;

  // D19: history reads one container; the combined view (roadmap) and several sources never ask.
  const scrollSource = !combined && sources.length === 1 ? sources[0] : undefined;
  // `L1-M9-W20` D10: archive mode opens no stream and no tail, whatever the props say.
  const live = running && !archiveMode;
  const streamOpen = !ingestPaused && live && centrifugoUrl !== undefined && centrifugoUrl !== "";
  const archiveState = archive?.main === main ? archive.state : "unknown";
  const onArchive = useCallback((state: ArchiveState) => setArchive((prev) => (prev?.main === main && prev.state === state ? prev : { main, state })), [main]);
  const scrollBackRef = useRef<ScrollBack | null>(null);
  const history = useHistoryView({ main, source: scrollSource, mode, query, streamFilter, levelFilter, streamOpen, archive: archiveState, fetchHistogram: fetchHistogram ?? fetchLogHistogram, scrollBack: scrollBackRef, onNotice: setNotice, onArchive });
  const active = history.active;
  const version = useSyncExternalStore(active.subscribe, active.getVersion, active.getVersion);
  // A filter window takes its bound from main (`filterWindowBound`, R1); a context window has its own.
  useEffect(() => {
    main.setMax(resolvedMax);
    if (active.kind === "context") active.setMax(resolvedMax);
  }, [main, active, resolvedMax]);

  // ---- subscriptions: one channel per source, dropped entirely while ingestion is paused
  useEffect(() => {
    // D5: a container that was not running at load has no stream to join; the store stays `idle`.
    if (ingestPaused || !live || centrifugoUrl === undefined || centrifugoUrl === "") return;
    setBackfillEmpty(false);
    const tail = fetchTail ?? fetchLogTail;
    // Read once per open, and never a dependency: a change while open re-fetches nothing, and the
    // next open sends the new value (`MVP-M6-W14` D4, 🔶10).
    const lines = prefs.get().tailLines;
    const streams = sources.map((s, i) =>
      createLogStream({
        url: centrifugoUrl,
        channel: logsChannel(s.hostId, s.containerId),
        createClient,
        // Every open backfills the viewer's Initial tail — first open, Start Receiving and a
        // `running` flip alike (`MVP-M5-W13` D3).
        backfill: (signal) => tail(s.hostId, s.containerId, signal, lines),
        handlers: {
          onBatch: (batch) => main.ingest(i, batch),
          // D4: live `stream_status` / `stream_warning` land in the store's existing branches.
          onControl: (envelope) => main.ingest(i, envelope),
          onState: (state) => setRawState(state),
          onConnection: (label) => connection.set(label),
          // D6: a failed backfill is an inline marker only — never a banner, never a notice.
          onBackfill: (outcome) => {
            main.backfill(i, outcome);
            if (outcome.ok && outcome.entries.length === 0) setBackfillEmpty(true);
          },
          // D3: the SDK's own `recovered: false`, never an inferred diff.
          onRecoveryGap: () => main.recoveryFailed(i),
          onError: (message) => setNotice({ tone: "warn", text: message }),
        },
      }),
    );
    return () => {
      streams.forEach((stream) => stream.stop());
      // With no log view mounted nothing is connecting and nothing is wrong (`MVP-M4-W10` D7).
      connection.reset();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [main, ingestPaused, live, centrifugoUrl, createClient, fetchTail, sourcesKey]);

  // Stop Receiving belongs to main alone (`L1-M9-W19` D20): a new main starts receiving.
  useEffect(() => {
    setIngestPaused(false);
  }, [main]);

  // `L1-M9-W19` D20: a change of the active window — a new main, a filter change, a find step that
  // opens context, a jump, Jump to latest — resets follow, freeze, selection and notice. A find
  // landing becomes the active match; a jump landing is selected.
  const findKey = `${mode}\u0000${query}`;
  const landing = history.context;
  useEffect(() => {
    setFollowing(!active.detached);
    setFrozen(null);
    setNotice(null);
    const here = landing !== null && landing.store === active ? landing : null;
    setSelectedId(here?.kind === "jump" ? here.id : null);
    if (here?.kind === "find" && here.id !== null) setChosen({ key: findKey, id: here.id });
    // Only a new active window resets; the landing and key are read from the render that made it.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [active]);

  // ---- what is on screen. There is no client narrowing left here: the filter window is the
  // narrowing (`L1-M9-W19` D10), so `filtering` only picks the empty state and the readouts.
  const needle = useMemo(() => (query ? new RegExp(escapeRegExp(query), "iu") : null), [query]);
  const filtering = streamFilter !== "all" || levelFilter !== "all" || (needle !== null && mode === "filter");
  const visible = frozen?.rows ?? active.rows;

  /**
   * What the *loaded buffer* holds, as opposed to what this session has ever received
   * (`MVP-M4-W08` D6, D9). `store.counters` is monotone by design (`MVP-M4-W05` D5), so it cannot
   * answer either question: a count rendered inside the control that narrows *this buffer* has to
   * describe *this buffer*, and a status bar that counts separator rows against entries is
   * comparing two different things. One bounded pass over main's rows per version bump — bounded
   * by `max` (`MVP-M4-W05` D9), so it is the shape invariant 5 already permits and not a second
   * structure that outlives a render. The Level control's count is a third term of the same loop,
   * fused rather than stacked (`L1-M5-W08` D10). Since `L1-M9-W19` D2 these are the counts shown
   * while no query is active or the histogram cannot answer, titled "In the loaded lines".
   */
  const pausedOnMain = frozen !== null && active === main;
  const mainRows = pausedOnMain ? frozen.rows : main.rows;
  const bufferCounts = useMemo(() => {
    let entries = 0;
    let stderr = 0;
    let warnOrError = 0;
    for (const row of mainRows) {
      if (row.kind !== "entry") continue;
      entries++;
      if (row.stream === "stderr") stderr++;
      if (row.level?.level === "error" || row.level?.level === "warn") warnOrError++;
    }
    return { entries, stderr, warnOrError };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mainRows, pausedOnMain ? 0 : mainVersion]);

  // Entries, never marker rows (D9), of the window on screen; main's own pass already counted them.
  const entryCount = useMemo(
    () => (active === main && frozen === null ? bufferCounts.entries : visible.reduce((n, r) => (r.kind === "entry" ? n + 1 : n), 0)),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [visible, active, main, frozen, bufferCounts, frozen ? 0 : version],
  );

  const matches = useMemo(() => {
    if (!needle || mode !== "find") return [];
    const found: number[] = [];
    visible.forEach((row, i) => {
      if (row.kind === "entry" && needle.test(row.message)) found.push(i);
    });
    return found;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [visible, needle, mode, frozen ? 0 : version]);
  const chosenPos = chosen !== null && chosen.key === findKey ? matches.findIndex((i) => visible[i]?.id === chosen.id) : -1;
  const activePos = chosenPos >= 0 ? chosenPos : matches.length - 1;
  const activeMatchIndex = mode === "find" && activePos >= 0 ? (matches[activePos] ?? -1) : -1;

  // eslint-disable-next-line react-hooks/exhaustive-deps
  const getItemKey = useCallback((index: number) => visible[index]?.id ?? index, [visible, version]);
  // `L1-M9-W18` D22: once archive rows are loaded, every count or edge-key change — a prepend, a
  // fill above the viewport, eviction at either end, a resume — re-anchors the first visible row
  // by key inside `setOptions`, for fixed and measured heights alike. Before that, `"start"` keeps
  // the open path and the head-eviction compensation below exactly as they were (D1).
  const virtualizer = useVirtualizer({ count: visible.length, getScrollElement: () => scrollRef.current, estimateSize: () => rowH, overscan: 16, getItemKey, anchorTo: active.historyLoaded ? "end" : "start" });
  useEffect(() => virtualizer.measure(), [virtualizer, rowH, p.wrapLines]);
  const totalSize = virtualizer.getTotalSize();

  const scrollBack = useScrollBack({ store: active, source: scrollSource, paused, version, fetchPage: fetchPage ?? fetchLogPage, scrollRef, rowH, filter: history.filter, filtered: active.kind === "filter", onNotice: setNotice, onArchive, archiveMode });
  // Read by `useHistoryView` from effects and timers only, so the latest committed slot is enough.
  useLayoutEffect(() => {
    scrollBackRef.current = scrollBack;
  });

  // `L1-M9-W20` D6 (G14): archive mode's first page — on open, on every new main, and on a return
  // to a main with nothing loaded. One page plus W18's allowance; the ref was written by the layout
  // effect above, and `kick` holds a store the hook has not armed yet (W19 G7).
  useEffect(() => {
    if (archiveMode && active === main && !main.historyLoaded && main.olderRequest() !== null) scrollBackRef.current?.kick(main);
  }, [archiveMode, main, active]);

  // `L2-M2-W02` D2: a stats chart's click, as *Jump to Time…*'s `onJump` below (D20: it ends a
  // pause). After the kick above, so in archive mode the jump supersedes the first page (§7).
  useEffect(() => {
    if (jumpTo === undefined || scrollSource === undefined) return;
    setFrozen(null);
    history.jump(jumpTo);
    // `history` is rebuilt every render; only a new instant jumps again.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jumpTo]);

  // ---- follow-tail
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (el && following && !paused) el.scrollTop = el.scrollHeight;
  }, [following, paused, totalSize, version]);

  // `L1-M9-W19` D13, D15: a context window opens centred on its landing row, once.
  const landed = useRef<LogStore | null>(null);
  useLayoutEffect(() => {
    if (landing === null || landing.store !== active || landing.id === null || landed.current === active) return;
    landed.current = active;
    const index = visible.findIndex((row) => row.id === landing.id);
    if (index >= 0) virtualizer.scrollToIndex(index, { align: "center" });
  }, [active, landing, visible, virtualizer]);

  // When the buffer is full and the viewer has scrolled up, evictions would slide the text
  // under them. Shift the scroll position by the same amount so the lines they are reading stay put.
  const evictedSeen = useRef<{ store: LogStore; n: number }>({ store: main, n: 0 });
  useLayoutEffect(() => {
    // While paused the delta must **accrue**, not be read and thrown away (`MVP-M4-W07` D2): the
    // frozen snapshot keeps the evicted lines on screen, so the correction is owed on resume —
    // where `base` flips back to `store.rows` and an uncompensated `scrollTop` points at
    // different lines. Behaviour outside pause is unchanged.
    if (paused) return;
    // `L1-M9-W19` D20: a new active window re-bases the count; its evictions are its own.
    if (evictedSeen.current.store !== active) {
      evictedSeen.current = { store: active, n: active.counters.evicted };
      return;
    }
    const delta = active.counters.evicted - evictedSeen.current.n;
    evictedSeen.current.n = active.counters.evicted;
    const el = scrollRef.current;
    // The `filtering` term is **kept** (`MVP-M4-W08` D7b, closing `MVP-M4-W06` H2). `delta` counts
    // rows evicted from the *store*; under a filter the number of *visible* rows that went with
    // them is different and not derivable without a per-filter evicted count — the accumulator
    // invariant 5 forbids (`MVP_DESIGN.md:78`, the shape `MVP-M4-W06` D5 already rejected).
    // Removing the term would compensate by the wrong amount on every filtered eviction, which is
    // worse than not compensating; the accepted cost is that a filtered head eviction still moves
    // the reader's lines (R5). `rowH` is the pitch with the hairline (`L1-M5-W09` D3, D4); markers share it.
    // `L1-M9-W18` D22: once history is loaded the virtualizer's own anchor does this, by key and at
    // either end, so the manual shift stands down; `evictedSeen` still advances above.
    if (el && delta > 0 && !following && !filtering && !p.wrapLines && !active.historyLoaded) el.scrollTop = Math.max(0, el.scrollTop - delta * rowH);
  }, [version, active, following, paused, filtering, p.wrapLines, rowH]);

  const onScroll = (): void => {
    const el = scrollRef.current;
    if (!el || paused) return;
    // D12: a detached window's bottom is not the live tail, so it never re-follows.
    const atBottom = !active.detached && el.scrollHeight - el.scrollTop - el.clientHeight < rowH * 2;
    if (atBottom !== following) {
      setFollowing(atBottom);
      if (!atBottom) setUnfollowedAt(active.counters.received);
    }
    // D1: the row the reader is centred on decides which end an overflow evicts.
    const centre = virtualizer.getVirtualItemForOffset(el.scrollTop + el.clientHeight / 2);
    active.setFocus(atBottom ? null : (centre === undefined ? undefined : visible[centre.index]?.id) ?? null);
    scrollBack.onScroll(el.scrollTop);
  };

  // `L1-M9-W19` D14 (W18 D12): back to a live-attached window. A context window is dropped onto the
  // filter window (rebuilt and kicked) or main; a detached filter window is rebuilt; a detached
  // main reloads the tail and live in a new store. Otherwise, as before.
  const jumpToLatest = (): void => {
    if (history.context !== null) {
      history.leaveContext();
      if (main.detached) setReattach((n) => n + 1);
    } else if (active.kind === "filter" && active.detached) {
      if (main.detached) setReattach((n) => n + 1);
      else history.rebuild();
    } else if (main.detached) {
      setReattach((n) => n + 1);
    }
    setFrozen(null);
    setFollowing(true);
  };

  // Resume restores the *pre-pause* follow state rather than forcing follow on (`MVP-M4-W07` D1,
  // the defect `MVP-M4-W06` handed forward): a reader who deliberately scrolled up before pausing
  // must not be yanked back down by resuming. No snapshot is needed — `onScroll` early-returns
  // while paused and the follow effect is `!paused`-gated, so `following` is already inert.
  // `jumpToLatest` stays the deliberate way back down.
  const togglePause = (): void => {
    // `L1-M9-W20` D9: nothing arrives in archive mode, so there is nothing to pause (Space included).
    if (archiveMode) return;
    setFrozen((current) => (current ? null : { rows: active.rows.slice(), received: active.counters.received }));
  };

  // ---- find (`L1-M9-W19` D13): loaded matches first, no wrap; past them the server steps, which
  // ends a pause (D20) because it opens a context window.
  const stepMatch = (direction: 1 | -1): void => {
    if (mode !== "find" || query === "") return;
    history.clearFindStatus();
    const target = activePos + direction;
    const index = activePos >= 0 ? matches[target] : undefined;
    const row = index === undefined ? undefined : visible[index];
    if (index !== undefined && row !== undefined) {
      setChosen({ key: findKey, id: row.id });
      setFollowing(false);
      setUnfollowedAt(active.counters.received);
      virtualizer.scrollToIndex(index, { align: "center" });
      return;
    }
    setFrozen(null);
    history.stepFind(direction);
  };

  useHotkey(
    (e) => (e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "f",
    () => {
      setMode("find");
      searchRef.current?.focus();
      searchRef.current?.select();
    },
  );

  // The toolbar advertises both shortcuts in its accessible names ("Follow latest (End)",
  // "Pause (Space)") and the status bar repeats them, so they have to fire wherever focus sits:
  // `.logpane` is `tabIndex={-1}` and nothing in the tree focuses it, which left each advertised
  // key dead on arrival — `End` until `MVP-M4-W06` D3, `Space` until `MVP-M4-W07` D5.
  useHotkey(
    (e) => e.key === "End" && (e.target as HTMLElement).tagName !== "INPUT",
    () => jumpToLatest(),
  );
  useHotkey(
    (e) => e.key === " " && !(e.target instanceof Element && e.target.closest(SPACE_BELONGS_TO) !== null),
    () => togglePause(),
  );

  // ---- notices: upstream drops. A failed recovery is the inline marker plus the status-bar chip
  // (`MVP-M4-W10` D3, D-61), driven by the SDK's own result — there is no reconnect notice, and no
  // "recovered" one: the inferred 900 ms diff and its 4 s success toast were deleted with it.
  const droppedSeen = useRef(0);
  useEffect(() => {
    if (main.counters.dropped > droppedSeen.current) setNotice({ tone: "warn", text: `${formatCount(main.counters.dropped - droppedSeen.current)} lines were dropped upstream to keep the stream healthy.`, jumpToGap: true });
    droppedSeen.current = main.counters.dropped;
  }, [mainVersion, main]);

  const jumpToGap = (): void => {
    for (let i = visible.length - 1; i >= 0; i--) {
      const row = visible[i]!;
      if (row.kind === "marker" && (row.marker === "gap" || row.marker === "dropped")) {
        setFollowing(false);
        setUnfollowedAt(active.counters.received);
        virtualizer.scrollToIndex(i, { align: "center" });
        return;
      }
    }
  };

  // ---- actions. `L1-M9-W19` D18: Copy and Save act on the active window's loaded entries.
  const entryText = (row: EntryRow): string => `${new Date(row.ts).toISOString()} ${row.stream} ${combined ? `${sources[row.src]?.name} ` : ""}${row.message}`;
  const loadedText = (): string => visible.filter((r): r is EntryRow => r.kind === "entry").map(entryText).join("\n");

  const download = (): void => {
    const blob = new Blob([loadedText()], { type: "text/plain" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `${sources.map((s) => s.name).join("+") || "logs"}-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.log`;
    a.click();
    URL.revokeObjectURL(a.href);
    toast("Saved the loaded lines");
  };

  // Starting again opens a fresh stream, and every fresh stream fetches the container's most
  // recent lines (`MVP-M5-W13` D3, D12): the store appends only those newer than the last line
  // shown, behind a `gap` marker when the reply does not reach back to it. Two literals; the
  // control itself is Client-only and is not extended.
  const toggleIngest = (): void => {
    if (ingestPaused) main.marker(0, "ingest-resumed", "Receiving again · the most recent lines are loaded back in");
    else main.marker(0, "ingest-paused", "You stopped receiving this stream");
    setIngestPaused(!ingestPaused);
  };

  // `L1-M9-W18` D13: *Fill from archive* is offered only where both sides of a recovery gap hold a
  // timed line and the archive is not known to be off; it is disabled while paused (D7).
  const fillAction = (row: MarkerRow, fill: FillState): ReactNode => {
    const suffix = fillSuffix(fill);
    if (fill.state === "done" || fill.state === "off") return suffix;
    const busy = fill.state === "loading";
    if (!busy && (scrollSource === undefined || active.fillRequest(row.id) === null)) return suffix;
    return (
      <>
        {suffix}{" "}
        <button type="button" className="btn btn--link" disabled={busy || paused} onClick={() => scrollBack.fill(row.id, fill.state)}>
          {busy ? "Filling…" : fill.state === "partial" ? "Fill more" : "Fill from archive"}
        </button>
      </>
    );
  };

  // ---- derived status
  // D5: two producers — a routed `container_stopped`/`ended`, or not running at load.
  const stopped = !combined && (!live || main.isStopped(0));
  // The window on screen's own arrivals: matches in a filter window, none in a context window.
  const waiting = frozen ? active.counters.received - frozen.received : following ? 0 : active.counters.received - unfollowedAt;
  const lost = main.counters.missing + main.counters.dropped;
  const selected = selectedId === null ? undefined : visible.find((r): r is EntryRow => r.kind === "entry" && r.id === selectedId);
  const clock = { hour12: p.hour12, utc: p.utc, showDate: p.showDate };
  /** D-124: every history date through the one formatter, always dated (`L1-M9-W19` D21). */
  const when = (at: string): string => formatLogTime(Date.parse(at), { ...clock, showDate: true });

  // ---- `L1-M9-W19` readouts (D2, D6, D21, §6.8).
  const counts = history.counts;
  const partial = counts?.partialTo !== null && counts?.partialTo !== undefined;
  /** D2: a histogram count while one has landed for the active query, else the loaded buffer's. */
  const badge = (server: number | null | undefined, serverPartial: boolean, local: number): { count?: string; countTitle?: string } => {
    const n = server ?? local;
    if (n <= 0) return {};
    return server === null || server === undefined ? { count: formatCount(n), countTitle: "In the loaded lines" } : { count: `${formatCount(n)}${serverPartial ? "+" : ""}`, countTitle: "In all history" };
  };
  const M = counts?.m ?? null;
  const mText = M === null ? "" : `${formatCount(M)}${partial ? "+" : ""}`;
  const findText = ((): string => {
    const stop = history.findStatus;
    if (stop !== null) return stop.kind === "no-older" ? "No older match" : stop.kind === "no-newer" ? "No newer archived match" : `Searched back to ${stop.at === null ? "…" : when(stop.at)}`;
    // D6: with M unknown, k of n over the loaded matches, k from the top.
    if (M === null || M === 0) return matches.length === 0 ? "No matches" : `${formatCount(activePos + 1)} of ${formatCount(matches.length)}`;
    if (activePos < 0) return `0 of ${mText}`;
    // N counts from the oldest. Attached: M minus the loaded matches below; in a context window
    // N was counted for one row and moves by one per local step.
    const base = history.nBase;
    const basePos = base === null ? -1 : matches.findIndex((i) => visible[i]?.id === base.id);
    const n = !active.detached ? M - (matches.length - 1 - activePos) : base !== null && basePos >= 0 ? base.n + (activePos - basePos) : null;
    return n === null ? `… of ${mText}` : `${formatCount(Math.min(M, Math.max(1, n)))} of ${mText}`;
  })();
  const filterAdornment =
    mode === "filter" && query !== "" ? (
      history.tooLong ? (
        <span className="t-num">Loaded lines only · over 256 characters</span>
      ) : M !== null ? (
        <span className="t-num" title={partial && counts?.partialTo ? `Counted back to ${when(counts.partialTo)}` : undefined}>{`${mText} in all history`}</span>
      ) : undefined
    ) : undefined;
  const n = formatCount(entryCount);
  const statusText = active.kind === "context" ? `${n} lines loaded` : active.kind === "filter" && active.ownPages ? `${n} matching lines loaded` : filtering ? `${n} of ${formatCount(bufferCounts.entries)} lines` : `${n} lines`;
  const searchLine = active.kind === "filter" && active.ownPages ? (active.reachedStart ? "Searched all history" : active.scannedTo !== null ? `Searched back to ${when(active.scannedTo)} · scroll up to search further` : null) : null;
  // D17: the export is disabled once this view knows the archive cannot serve it (W17 H2).
  const downloadOff = archiveState === "off" ? "This container's lines are not archived" : archiveState === "unavailable" ? "The log archive is unavailable" : undefined;
  const filterSummary = [history.exportFilter.q !== undefined ? `"${history.exportFilter.q}"` : null, streamFilter !== "all" ? streamFilter : null, levelFilter === "warn" ? "warnings and errors" : levelFilter === "error" ? "errors" : null].filter((part) => part !== null).join(" · ");
  const closeSheet = (): void => setSheet(null);
  // A filter window's own prepends drop twins of the rows it shares with main.
  const duplicates = main.counters.duplicates + (active === main ? 0 : active.counters.duplicates);
  // Precedence (`MVP-M4-W10` D5): `ingestPaused` → `stopped` → the connection label → paused → Live;
  // archive mode reads "Archived" before all of them (`L1-M9-W20` D9).
  // `ingestPaused` outranks everything (`MVP-M4-W07` D4, W24 is the tripwire): Stop Receiving tears
  // the socket down itself, so a lower arm would report the user's own action as a fault. "Ended"
  // outranks every connection arm, so a stopped container that goes `degraded` on a reconnect —
  // its resubscribe is refused — still reads as ended rather than as a connection problem.
  const status: { cls: string; dot: string; label: string } = archiveMode
    ? { cls: "", dot: "dot--hollow", label: "Archived" }
    : ingestPaused
      ? { cls: "", dot: "dot--hollow", label: "Not receiving" }
      : stopped
        ? { cls: "", dot: "dot--hollow", label: "Ended" }
        : connectionState !== "connected"
          ? { ...CONNECTION_STATUS[connectionState], label: CONNECTION_TEXT[connectionState] }
          : paused
            ? { cls: "", dot: "dot--blue", label: "Paused" }
            : { cls: "", dot: "dot--green dot--pulse", label: "Live" };

  const banners: ReactNode[] = [];
  const connectionBanner = !ingestPaused && !stopped ? CONNECTION_BANNER[connectionState] : undefined;
  if (connectionBanner) banners.push(<Banner key="conn" tone={connectionBanner.tone} icon={RefreshCw}>{connectionBanner.text}</Banner>);
  if (ingestPaused) banners.push(<Banner key="ingest" tone="neutral" icon={CircleStop} action={{ label: "Start Receiving", onClick: toggleIngest }}>You stopped receiving this stream. Nothing is arriving; when you start again, its most recent lines are loaded back in.</Banner>);
  else if (paused) banners.push(<Banner key="paused" tone="info" icon={Pause} action={{ label: "Resume", onClick: togglePause }}>Paused. {waiting > 0 ? `${formatCount(waiting)} new lines are waiting.` : "New lines keep arriving in the background."}</Banner>);
  // `L1-M9-W18` §6.6: a failed history load is a notice with a way forward, never a marker — it is
  // not a data gap. Try Again re-arms and repeats; Start Again is D12's reattach.
  const noticeAction = notice?.jumpToGap
    ? { label: "Show Where", onClick: jumpToGap }
    : notice?.action === "retry"
      ? {
          label: "Try Again",
          onClick: () => {
            setNotice(null);
            scrollBack.retry();
          },
        }
      : notice?.action === "retry-step"
        ? {
            label: "Try Again",
            onClick: () => {
              setNotice(null);
              setFrozen(null);
              history.retryStep();
            },
          }
        : notice?.action === "restart"
          ? { label: "Start Again", onClick: () => setReattach((k) => k + 1) }
          : { label: "Dismiss", onClick: () => setNotice(null) };
  if (notice && banners.length < 2) banners.push(<Banner key="notice" tone={notice.tone} action={noticeAction}>{notice.text}</Banner>);

  return (
    <div className="logpane" tabIndex={-1}>
      <div className="logbar">
        <SearchField
          inputRef={searchRef}
          value={query}
          onChange={setQuery}
          placeholder={mode === "filter" ? "Filter lines" : "Find in lines"}
          style={{ flex: "1 1 220px", maxWidth: 380 }}
          onKeyDown={(e) => {
            if (e.key === "Enter" && mode === "find") stepMatch(e.shiftKey ? -1 : 1);
          }}
          adornment={
            mode === "find" && query ? (
              <>
                <span className="t-num">{findText}</span>
                <IconButton label="Previous match (Shift+Return)" onClick={() => stepMatch(-1)} style={{ width: 20, height: 20 }}>
                  <ChevronUp />
                </IconButton>
                <IconButton label="Next match (Return)" onClick={() => stepMatch(1)} style={{ width: 20, height: 20 }}>
                  <ChevronDown />
                </IconButton>
              </>
            ) : (
              filterAdornment
            )
          }
        />
        <Segmented
          label="Search mode"
          value={mode}
          onChange={setMode}
          options={[
            { value: "filter", label: "Filter", icon: <ListFilter /> },
            { value: "find", label: "Find", icon: <ScanSearch /> },
          ]}
        />
        <span className="toolbar__sep" />
        <Segmented
          label="Stream"
          value={streamFilter}
          onChange={setStreamFilter}
          options={[
            { value: "all", label: "All" },
            { value: "stdout", label: "stdout" },
            // Never the session total (D6), which would promise rows the toggle cannot show: with a
            // query active, the histogram's count over all history; otherwise the loaded buffer's
            // (`L1-M9-W19` D2). The title says which.
            { value: "stderr", label: "stderr", ...badge(counts?.stderr, partial, bufferCounts.stderr) },
          ]}
        />
        {/* Directly after Stream, with no separator, so the two read as one cluster (`L1-M5-W08` D9).
            Its badge is the warn + error entries, counted as the stderr badge is (D10; `L1-M9-W19` D2). */}
        <Segmented
          label="Level"
          value={levelFilter}
          onChange={setLevelFilter}
          options={[
            { value: "all", label: "All" },
            { value: "warn", label: "Warnings and errors", ...badge(counts?.warnOrError, counts?.warnPartial ?? false, bufferCounts.warnOrError) },
            { value: "error", label: "Errors" },
          ]}
        />
        <span className="spacer" />
        <IconButton label="Show timestamps" pressed={p.showTimestamps} onClick={() => prefs.set({ showTimestamps: !p.showTimestamps })}>
          <Clock />
        </IconButton>
        <IconButton label="Wrap long lines" pressed={p.wrapLines} onClick={() => prefs.set({ wrapLines: !p.wrapLines })}>
          <WrapText />
        </IconButton>
        <span className="toolbar__sep" />
        {!archiveMode && (
          <IconButton label={paused ? "Resume (Space)" : "Pause (Space)"} pressed={paused} onClick={togglePause}>
            {paused ? <Play /> : <Pause />}
          </IconButton>
        )}
        <IconButton label="Follow latest (End)" pressed={following && !paused} onClick={jumpToLatest}>
          <ArrowDownToLine />
        </IconButton>
        <Menu
          align="right"
          trigger={(props) => (
            <IconButton label="More" {...props}>
              <Ellipsis />
            </IconButton>
          )}
        >
          <MenuItem icon={Download} onSelect={download}>
            Save Loaded Lines…
          </MenuItem>
          <MenuItem icon={Copy} onSelect={() => void copyText(loadedText(), `Copied ${formatCount(entryCount)} lines`)}>
            Copy Loaded Lines
          </MenuItem>
          <MenuSeparator />
          {/* `L1-M9-W19` D15, D17: one container's history only (W18 D19). */}
          {scrollSource && (
            <>
              <MenuItem icon={CalendarClock} onSelect={() => setSheet("jump")}>
                Jump to Time…
              </MenuItem>
              <MenuItem icon={FileDown} disabled={downloadOff !== undefined} onSelect={() => setSheet("download")}>
                <span title={downloadOff}>Download Range…</span>
              </MenuItem>
            </>
          )}
          {/* Clearing the view clears the freeze (`MVP-M4-W07` D10a) — a frozen snapshot would keep
              the cleared rows on screen and alive in memory — and resumes follow-tail (`MVP-M6-W15`,
              the user's ruling (a), 2026-10-01): an emptied list is at the bottom, which is what
              `onScroll`'s position predicate (D-63) would compute. `unfollowedAt` is not reset:
              `waiting` reads 0 while following, and every un-follow path re-takes it. */}
          {/* `L1-M9-W20` D9: archive mode has no arrivals to clear or stop, so neither is rendered. */}
          {!archiveMode && (
            <>
              <MenuItem
                icon={Eraser}
                onSelect={() => {
                  // `L1-M9-W18` D20: the edge is derived again, detach ends, and scroll-back re-arms.
                  // `L1-M9-W19` D20: a context window goes, and the filter window is rebuilt unkicked.
                  main.clear();
                  scrollBack.reset();
                  history.clearView();
                  setFrozen(null);
                  setFollowing(true);
                }}
              >
                Clear View
              </MenuItem>
              <MenuSeparator />
              <MenuItem icon={ingestPaused ? Play : CircleStop} onSelect={toggleIngest}>
                {ingestPaused ? "Start Receiving" : "Stop Receiving…"}
              </MenuItem>
            </>
          )}
          <MenuSeparator />
          <MenuItem icon={Settings2} onSelect={() => router.push("/settings")}>
            Log Viewer Settings…
          </MenuItem>
        </Menu>
      </div>

      {banners}

      <div className="logpane__body">
        <div ref={scrollRef} className={`logscroll ${p.wrapLines ? "is-wrap" : ""}`} onScroll={onScroll} onWheel={(e) => scrollBack.onWheel(e.deltaY)} role="log" aria-label="Container log" aria-live="off">
          <div style={{ height: totalSize, position: "relative", minWidth: "100%" }}>
            {virtualizer.getVirtualItems().map((item) => {
              const row = visible[item.index];
              if (!row) return null;
              const style = { transform: `translateY(${item.start}px)`, minHeight: rowH };
              if (row.kind === "marker") {
                const Icon = MARKER_ICON[row.marker];
                return (
                  <div key={item.key} data-index={item.index} ref={p.wrapLines ? virtualizer.measureElement : undefined} className={`lmark lmark--${MARKER_TONE[row.marker]}`} style={style}>
                    <span className="lmark__pill">
                      <Icon />
                      {combined && sources[row.src] ? `${sources[row.src]!.name}: ` : ""}
                      {row.divider ? dividerText(row.divider.container, clock) : row.text}
                      {row.fill && fillAction(row, row.fill)}
                    </span>
                  </div>
                );
              }
              // The level was parsed once, when the row was admitted (`L1-M5-W08` D1): the cue, the
              // glyph and the tint all read the cached field, so nothing parses during render.
              const parsed = row.level;
              const glyph = parsed ? SEVERITY_GLYPH[parsed.level] : undefined;
              const stamp = p.showTimestamps ? logTimeParts(row.ts, clock) : null;
              return (
                <div
                  key={item.key}
                  data-index={item.index}
                  ref={p.wrapLines ? virtualizer.measureElement : undefined}
                  // The stripe is keyed on `row.id` (`L1-M5-W09` D2, 🔶16): the row's position in the
                  // buffered stream, consecutive within `rows` and carried by the row through eviction,
                  // pause and filters, so a shade never flips. Markers consume a position.
                  className={`lrow ${row.id % 2 === 0 ? "is-shaded" : ""} ${row.id === selectedId ? "is-selected" : ""}`}
                  // The parsed level alone drives the bar, wash and dimming (D6); no level, no attribute.
                  // Nothing on the row element is derived from the stream.
                  data-level={parsed?.level}
                  style={style}
                  onClick={() => setSelectedId(row.id === selectedId ? null : row.id)}
                >
                  {stamp && (
                    // The text is the viewer's wall clock; the `title` stays the unambiguous UTC
                    // ISO of the same instant (D4). `ts === 0` is "Docker reported no timestamp"
                    // (D5) — the element is still rendered, so the gutter stays aligned. The date is
                    // its own dimmer run, its trailing space inside it (`L1-M5-W09` D7, G3).
                    <time className="lrow__time" title={row.ts === 0 ? "Docker reported no timestamp for this line" : new Date(row.ts).toISOString()}>
                      {stamp.date !== null && <span className="lrow__date">{`${stamp.date} `}</span>}
                      {stamp.time}
                    </time>
                  )}
                  {combined && (
                    <span className="lrow__src" title={sources[row.src]?.hostName}>
                      <i className="dot" style={{ background: sources[row.src]?.color }} />
                      {sources[row.src]?.name}
                    </span>
                  )}
                  <span className="lrow__tag">{row.stream === "stderr" ? "stderr" : ""}</span>
                  {/* Severity's non-colour cue (`MVP-M6-W16`; from the parsed level since `L1-M5-W08`,
                      🔶16): a named glyph on error and warn rows, whatever the stream, the Colour log
                      levels setting or a search hit — only the tint is optional. The slot follows the
                      tag, so `.lrow__tag:first-child` still matches, and is on every row, so messages
                      stay aligned. */}
                  {glyph ? (
                    <span className={`lrow__sev lrow__sev--${glyph.tone}`} role="img" aria-label={glyph.label} title={glyph.label}>
                      <glyph.Icon />
                    </span>
                  ) : (
                    <span className="lrow__sev" />
                  )}
                  <span className="lrow__msg">
                    {renderMessage(row.message, needle, p.colorizeLevels && parsed && parsed.from >= 0 ? { from: parsed.from, to: parsed.to, cls: TINT[parsed.level] } : null, item.index === activeMatchIndex)}
                    {/* D14: the tail cut this line; the message itself is untouched, so Copy stays exact. */}
                    {row.cut && <span title="Cut to 16 KiB when recent lines were loaded">…</span>}
                    {/* `L1-M9-W18` D16: one stored piece of an archived line over 256 KiB. */}
                    {row.split && <span title="Part of a line longer than 256 KiB, archived in pieces">…</span>}
                  </span>
                </div>
              );
            })}
          </div>
        </div>

        {/* Scoped to the filtering branch on purpose (D9): a filter that matches zero **entries**
            must say so even when a marker survives it, while an unfiltered buffer keeps counting
            rows — so a markers-only pane (a `stopped` separator, say) is byte-identical to before. */}
        {(filtering ? entryCount === 0 : visible.length === 0) && (
          <div className="logpane__empty" data-testid="log-empty">
            {/* `MVP-M5-W13` §6.6: a successful backfill came back empty, so Docker itself holds no
                lines for this container yet — not an expired window, which no longer matters. */}
            {filtering ? "No lines match this filter." : backfillEmpty ? "No output from this container yet. New output appears here as it arrives." : (emptyHint ?? (connectionState === "degraded" ? "No lines received." : "Waiting for the first lines…"))}
          </div>
        )}

        {/* D12: a detached window keeps the pill whatever its position; its name stays constant (D-63). */}
        {!paused && (!following || active.detached) && (
          <button type="button" className="jump" aria-label="Jump to latest" onClick={jumpToLatest}>
            <ArrowDown />
            {waiting > 0 ? `${formatCount(waiting)} new line${waiting === 1 ? "" : "s"}` : "Jump to latest"}
          </button>
        )}
      </div>

      <div className="logstatus">
        <span className={`conn ${status.cls}`} role="status" data-testid="connection-status" data-state={rawState} data-connection={connectionState}>
          <i className={`dot ${status.dot}`} />
          {status.label}
        </span>
        {selected ? (
          <>
            <span className="t-num">
              {/* A backfill row has no sequence (D15), so it shows none. */}
              {selected.sequence !== null && `#${formatCount(selected.sequence)} · `}
              {selected.stream} · {new Date(selected.ts).toISOString()}
            </span>
            <button type="button" className="btn--link btn" onClick={() => void copyText(selected.message, "Line copied")}>
              Copy Line
            </button>
            <button type="button" className="btn--link btn" onClick={() => setSelectedId(null)}>
              Deselect
            </button>
          </>
        ) : (
          <span className="t-num">{statusText}</span>
        )}
        {/* `L1-M9-W19` D21: how far a filter window's search has reached. */}
        {searchLine !== null && (
          <span className="t-secondary" data-testid="history-search">
            {searchLine}
          </span>
        )}
        <span className="spacer" />
        {/* D3: a failed recovery shows the chip at once, before any jump can supply a count. */}
        {(lost > 0 || main.counters.unrecovered > 0) && (
          <span className="logstatus__warn" title={main.counters.unrecovered > 0 ? "Lines this view knows it never received. A reconnect could not recover everything sent while this view was away." : "Lines this view knows it never received"}>
            <TriangleAlert />
            {lost > 0 ? `${formatCount(lost)} missing` : "Lines may be missing"}
          </span>
        )}
        {duplicates > 0 && <span title="Redelivered lines recognised by generation and sequence, and not shown twice">{formatCount(duplicates)} duplicates ignored</span>}
        <span className="logstatus__buffer" title={archiveMode ? `Up to ${formatCount(resolvedMax)} lines are kept in this browser. The end farther from where you are reading is discarded.` : `The newest ${formatCount(resolvedMax)} lines are kept in this browser. Once older lines are loaded from the archive, the end farther from where you are reading is discarded instead.`}>
          Buffer
          <span className="meter" style={{ width: 48 }}>
            <span className="meter__fill" style={{ width: `${Math.min(100, (main.rows.length / resolvedMax) * 100)}%` }} />
          </span>
          <span className="t-num">{Math.round(Math.min(100, (main.rows.length / resolvedMax) * 100))}%</span>
        </span>
        {!combined && main.generation && (
          <span className="mono" title="Stream generation. It changes when the container restarts.">
            {main.generation.replace("gen_", "gen ")}
          </span>
        )}
        <span className="logstatus__keys">
          {!archiveMode && (
            <>
              <kbd>Space</kbd> pause ·{" "}
            </>
          )}
          <kbd>{modKey}</kbd>
          <kbd>F</kbd> find
        </span>
      </div>

      {scrollSource && (
        <>
          <JumpToTimeSheet
            open={sheet === "jump"}
            onClose={closeSheet}
            utc={p.utc}
            onJump={(at) => {
              // D20: a jump opens a context window, which ends a pause.
              setFrozen(null);
              history.jump(at);
            }}
          />
          <DownloadRangeSheet open={sheet === "download"} onClose={closeSheet} utc={p.utc} hostId={scrollSource.hostId} containerId={scrollSource.containerId} filter={history.exportFilter} filterSummary={filterSummary} />
        </>
      )}
    </div>
  );
});
