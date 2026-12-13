/**
 * The browser-side log buffer: everything §22–§23 and §40 ask of the client, independent of React.
 *
 *  - identity and order are `hostId + containerId + streamGeneration + sequence` (§40);
 *  - a sequence at or below the contiguous admitted prefix, or one already held, is a redelivery
 *    and is dropped silently (§6.10);
 *  - a sequence that jumps ahead is held in a bounded reorder window and admitted in order once
 *    the hole fills; only when that window closes is the hole a gap, and it leaves a marker row
 *    where the jump happened (§8, §12.2 — §22 surfaces gaps *when they cannot be recovered*);
 *  - a new generation restarts the sequence at 0 and leaves a "restarted" marker (§29.2);
 *  - the buffer is bounded (§23). It evicts oldest-first until archive rows are loaded; after that
 *    an overflow evicts the end farther from the row being read, and evicting the newest end
 *    detaches the view from live (`L1-M9-W18` D1, D12; scope §3.5.11);
 *  - scroll-back prepends history pages above the oldest loaded line (`L1-M9-W18`): rows grow at
 *    both ends, a page meets the tail at a nanosecond seam that drops twins (`TwinIndex`), and a
 *    recovery gap can be filled from the archive in the middle (D13);
 *  - every stream open backfills the container's last N Docker lines (`MVP-M5-W13`): they sit
 *    outside the sequence space, oldest first, and live entries are judged against their seam
 *    (`seam.ts`) after W04's reorder, so a dropped twin still advances `lastSequence`.
 *  - each entry's level is parsed from its message once, when the row is admitted, and again only
 *    when a cut twin replaces the message (`L1-M5-W08` D1). It is a field on the row, so it is
 *    bounded by the buffer and leaves with the row: no second structure, counter or map.
 *  - three kinds share one class (`L1-M9-W19` D10, D14): the `live` window (main), a `filter`
 *    window derived from it — the same row objects, fed by main's one tap and paging B26's filtered
 *    pages above them — and a `context` window built from one `around`/`at` page, which pages both
 *    ways. Each is bounded by the same `max`, so a view holds at most two stores' rows (R1). A live
 *    window may be seeded for archive mode (`L1-M9-W20`): no stream, its first page `before
 *    endCursor()`, and its markers worded for a removed container (`archiveOnly`, D5, D16).
 *
 * Rows are mutated in place and readers are notified at most once per animation frame, so a
 * burst of a thousand lines costs one render, not a thousand.
 */

import type { BackfillOutcome } from "@/lib/api/logTail";
import type { ArchivedContainer, HistoryStartReason, LogPage } from "@/lib/api/types";
import { parseLevel, type ParsedLevel } from "@/lib/logLevel";
import { parseTimestampNanos } from "@/lib/timestamp";
import type { Envelope, LogEntry, LogStream } from "@/types/envelopes";

import { endCursor, seamCursor } from "./historyCursor";
import { SEAM_CLOSE_MARGIN_NS, Seam, TwinIndex, type SeamEntry } from "./seam";

export type Source = { hostId: string; containerId: string; name: string; hostName: string; /** Combined view: the colour that identifies this container. */ color?: string };

export type MarkerKind = "gap" | "dropped" | "generation" | "stopped" | "from-here" | "ingest-paused" | "ingest-resumed" | "divider" | "history-start" | "archive-behind" | "history-off" | "history-end";

/**
 * `sequence` is `null` on a backfill or archive row: neither has a sequence or a generation
 * (`MVP-M5-W13` D15). `cut` marks a line the tail cut to 16 KiB until its live twin upgrades it.
 * `level` is `parseLevel(message)`, cached here and nowhere else (`L1-M5-W08` D1, `L1-M9-W18` D15).
 */
export type EntryRow = {
  kind: "entry";
  id: number;
  src: number;
  sequence: number | null;
  ts: number;
  /** The wire timestamp as received (RFC3339Nano, UTC): the row's nanoseconds for the history seam (`L1-M9-W18` D6). */
  at: string;
  stream: LogStream;
  message: string;
  level: ParsedLevel | null;
  cut?: true;
  /** Archive rows only: the page's opaque cursor (B26 §6.3), and a split piece of a > 256 KiB line (D16). */
  cursor?: string;
  split?: true;
};

/** `L1-M9-W18` D13: a recovery gap marker's *Fill from archive* state. */
export type FillState = { state: "idle" | "loading" | "partial" | "done" | "off"; filled: number; newer: string | null };

export type MarkerRow = {
  kind: "marker";
  id: number;
  src: number;
  ts: number;
  marker: MarkerKind;
  text: string;
  /** `divider`: the EARLIER container, and the cursors that resume above and below it (B26 §6.4, D3; `L1-M9-W19` D14). */
  divider?: { container: ArchivedContainer; olderCursor: string; newerCursor: string };
  /** `history-start`: why the chain stopped; candidates only for `ambiguous-predecessor` (D5). */
  start?: { reason: HistoryStartReason; candidates: ArchivedContainer[] };
  /** Only a `recoveryFailed` marker carries it (D13). */
  fill?: FillState;
};
export type Row = EntryRow | MarkerRow;

export type LogCounters = {
  received: number;
  duplicates: number;
  missing: number;
  dropped: number;
  /** Rows spliced from the **oldest** end; the viewer's head-eviction compensation reads it as a running total. */
  evicted: number;
  stderr: number;
  /** Reconnects whose recovery the SDK reported failed (`MVP-M4-W10` D3). Monotone, like the rest. */
  unrecovered: number;
  /** Backfills that failed, including the join buffer's overflow (`MVP-M5-W13` D6, D7). Monotone. */
  backfillFailed: number;
  /** `L1-M9-W18` D1, D12: rows spliced from the newest end, plus rows not appended while detached. Monotone. */
  evictedNewest: number;
};

/** `L1-M9-W18` §6.2: the next older page, derived from the window's top (D9). `seamNs` is set only on a seam request (G5: never on a row). */
export type OlderRequest = { epoch: number; cursor: string; seamNs: bigint | null };

/** `L1-M9-W18` D13: one *Fill from archive* request, bracketing the gap with the entries at A (above) and B (below). */
export type FillRequest = { markerId: number; cursor: string; fromNs: bigint; toNs: bigint };

/** `L1-M9-W19` D10, D14: main is `live`; a filter window is derived from it; a context window is built from one page. */
export type StoreKind = "live" | "filter" | "context";

/** `L1-M9-W19` D14: the next newer page of a context window, discarded if the bottom moved meanwhile. */
export type NewerRequest = { epoch: number; cursor: string };

export type DeriveOptions = {
  /** The browser predicate (D9, D10): `q` via `"iu"`, stream equality, the level minimum. Entries only. */
  match: (row: EntryRow) => boolean;
  /** D11: with no qualifying row, ask `before endCursor()`; false while a stream is open and no backfill has landed. */
  endWhenEmpty: boolean;
};

type Older = { kind: "derive" } | { kind: "cursor"; cursor: string } | { kind: "seed"; cursor: string; seamNs: bigint | null } | { kind: "start" } | { kind: "off" } | { kind: "stale" };
type Newer = { kind: "none" } | { kind: "derive" } | { kind: "cursor"; cursor: string } | { kind: "end" };

/** D6: one neutral marker kind for both outcomes; the text names no cause, because the wire folds them. */
const BACKFILL_FAILED_TEXT = "Earlier lines could not be loaded · new output appears as it arrives";
const BACKFILL_TRUNCATED_TEXT = "Showing from here · older lines did not fit in one load";
/** D3: a re-open whose reply does not reach back to the last line shown. */
const REOPEN_HOLE_TEXT = "Lines written while this view was not receiving may be missing";
const RECOVERY_GAP_TEXT = "Reconnected · lines sent while you were away may be missing";

// `L1-M9-W18` §6.7. Markers are the "say so" (scope §3.5.8, §3.5.11): a stop, a lag or an archive
// that is off is a row in the window, never a banner.
const HISTORY_OFF_TEXT = "Earlier lines are not archived for this container · showing what Docker still holds";
const BEHIND_UNKNOWN_TEXT = "This container's newest lines are not archived yet";
/** `L1-M9-W19` §6.8: a context window's bottom once `newer` is null. */
const HISTORY_END_TEXT = "Newest archived line · newer lines are in the live view";
/** `L1-M9-W20` §6.8, D16: the same two markers in a window over a removed container's archive. */
const HISTORY_END_REMOVED_TEXT = "Newest archived line · this container was removed";
const HISTORY_OFF_ARCHIVE_TEXT = "This container's history is not in the archive";
/** D5: W18 always chains, so `container-start` means "no earlier container links". */
const START_TEXT: Record<Exclude<HistoryStartReason, "ambiguous-predecessor">, string> = {
  "container-start": "Start of this service's history",
  retention: "Start of retained history · older lines have passed the archive's retention",
  "archive-start": "Start of the archive · older lines were never archived",
};
/** How many ambiguous candidates the stop marker names before "and N more". */
const CANDIDATES_SHOWN = 5;

/** `L1-M9-W18` §6.7: the stop marker's text for a page that reached the chain's start. */
export function historyStartText(reason: HistoryStartReason, candidates: readonly ArchivedContainer[]): string {
  if (reason !== "ambiguous-predecessor") return START_TEXT[reason];
  const named = candidates.slice(0, CANDIDATES_SHOWN).map((c) => `${c.name} (${c.id.slice(0, 12)})`);
  const more = candidates.length - named.length;
  return `History stops here · more than one earlier container could come before this one: ${named.join(", ")}${more > 0 ? ` and ${String(more)} more` : ""}`;
}

/** `Date.parse` of a nullable wire time, 0 when absent: a marker's `ts` is informational only. */
const msOf = (at: string | null): number => (at === null ? 0 : Date.parse(at) || 0);

/** The stop marker a page that reached the chain's start carries (W18 §6.7), id assigned by the caller. */
function startMarker(page: LogPage): MarkerRow {
  const reason = page.startReason ?? "container-start";
  return { kind: "marker", id: 0, src: 0, ts: 0, marker: "history-start", text: historyStartText(reason, page.candidates), start: { reason, candidates: page.candidates } };
}

const endMarker = (removed: boolean): MarkerRow => ({ kind: "marker", id: 0, src: 0, ts: 0, marker: "history-end", text: removed ? HISTORY_END_REMOVED_TEXT : HISTORY_END_TEXT });

/** Parity that treats `-0`, `-2` and `0` alike (spec §7 F8). */
const parity = (id: number): number => Math.abs(id % 2);

/**
 * The dedupe structure, one per source. The sequences this source has accounted for in the
 * current generation are exactly `[0 .. lastSequence] ∪ keys(pending)`, which is what makes
 * `sequence <= lastSequence` an exact "already admitted" test rather than an ambiguous one.
 */
type SourceState = {
  /** Bound from the first `log_batch` for this source; a later envelope carrying another pair is not ours. */
  hostId: string | null;
  containerId: string | null;
  generation: string | null;
  /** Top of the contiguous admitted prefix — not a high-water mark: it advances only across a run. */
  lastSequence: number;
  /** Entries held out of order while the hole below them may still fill. */
  pending: Map<number, LogEntry>;
  /** `log_batch` ingests survived while `pending` was non-empty. */
  holdBatches: number;
  expectedSkip: number;
  stopped: boolean;
  /** The last backfill's overlap index, until it closes (`MVP-M5-W13` D1). Survives `clear()` and `restart()`. */
  seam: Seam | null;
  /** The newest non-epoch instant this source has shown, as its wire string; a re-open appends only past it (D3). */
  lastAt: string | null;
  /**
   * One-shot, armed by `recoveryFailed` (`MVP-M4-W10` D3): the SDK already said the hole cannot
   * fill, so the next in-generation jump is counted and admitted at once, under the marker that
   * call already pushed, instead of being held for the reorder window.
   */
  unrecoveredHole: boolean;
};

/**
 * Invariant 5 (`MVP_DESIGN.md` §2). A compile-time constant, not an env key — no operator tunes
 * it (`client.ts:33-38`). The most entries one source may hold while it waits for a hole to fill,
 * chosen above `LOG_BATCH_MAX_ENTRIES = 100` (`MVP_SCOPE.md:434`) so a whole late batch can be
 * reordered. Reaching it closes the window: the hole is counted and marked, and every held entry
 * is admitted — the overflow policy is explicit, never silent.
 */
export const REORDER_WINDOW_ENTRIES = 256;

/**
 * Invariant 5. How many further `log_batch` ingests a hold survives before the gap is declared.
 * The window closes on counted events only — the store owns no timer.
 */
export const REORDER_WINDOW_BATCHES = 2;

/**
 * Invariant 5 (`MVP_DESIGN.md` §2) · arch §23 · `MVP_SCOPE.md` §3.5, §5 Q21 · `L1_SCOPE.md` §3.5.11.
 * The hard ceiling on rows retained in this browser, and the compiled default when nothing is
 * configured. The overflow policy is drop-oldest (`counters.evicted`) until archive rows are
 * loaded; after that it drops the end farther from the row being read (`L1-M9-W18` D1), and the
 * newest end's rows are counted in `counters.evictedNewest`. Never silent, never unbounded.
 */
export const BROWSER_LOG_BUFFER_MAX = 50_000;

/**
 * Invariant 5 (`L1-M9-W18` D21). The most lines one history page asks for: B26's own default, and
 * half its 1,000 ceiling. A compile-time constant, never an env key (D-61).
 */
export const HISTORY_PAGE_LINES = 500;

/**
 * Invariant 5 (`L1-M9-W18` D6, D13). The most window rows a `TwinIndex` is built from, scanned from
 * the seam row down, or from a fill marker each way. Built and dropped within one store call.
 */
export const HISTORY_SEAM_SCAN_ROWS = 1_000;

/**
 * Invariant 5 (`L1-M9-W18` D21). A page's `limit` for a window of `bound` rows: a quarter of it,
 * so a page plus `evict()`'s slack never reaches the row being read, and never above
 * `HISTORY_PAGE_LINES`.
 */
export function historyPageLimit(bound: number): number {
  return Math.max(1, Math.min(HISTORY_PAGE_LINES, Math.floor(bound / 4)));
}

/**
 * The one seam every bound passes through — env, preference, prop and `setMax` alike
 * (`MVP-M4-W05` D2). A ceiling with no floor: `LogStore(300)` is a legitimate small bound, while
 * `0`, a negative, `NaN`, `Infinity`, a non-number and anything above the ceiling all resolve to
 * `BROWSER_LOG_BUFFER_MAX`, because an ungoverned buffer is the one outcome invariant 5 forbids.
 */
export function clampBufferMax(value: unknown): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 1) return BROWSER_LOG_BUFFER_MAX;
  return Math.min(Math.floor(value), BROWSER_LOG_BUFFER_MAX);
}

/**
 * Invariant 5 · `L1-M9-W19` D10, R1. The bound of a filter window derived from `live`. The spec reads
 * the M9 DoD's "the window stays within `BROWSER_LOG_BUFFER_MAX`" **per window**, so a view holds at
 * most 2 × `bound` rows (most of them shared objects). The owner confirms or overrules that reading at
 * the M9 exit gate; if overruled, R1's fallback replaces this one line with
 * `Math.max(historyPageLimit(live.bound), live.bound - live.rows.length)`.
 */
export function filterWindowBound(live: { readonly bound: number; readonly rows: readonly Row[] }): number {
  return live.bound;
}

const plural = (n: number, word: string): string => `${n.toLocaleString("en-US")} ${word}${n === 1 ? "" : "s"}`;

export class LogStore {
  rows: Row[] = [];
  counters: LogCounters = { received: 0, duplicates: 0, missing: 0, dropped: 0, evicted: 0, stderr: 0, unrecovered: 0, backfillFailed: 0, evictedNewest: 0 };
  generation: string | null = null;

  private nextId = 1;
  /** `L1-M9-W18` D23: prepended blocks count down from here; ids are never reused within a store. */
  private lowId = 0;
  private version = 0;
  private frame: number | null = null;
  private readonly listeners = new Set<() => void>();
  private readonly sources = new Map<number, SourceState>();

  private max: number;

  // ---- `L1-M9-W18` scroll-back state (§6.2)
  /** The row the reader is centred on, `null` while following: it picks the end `evict()` drops (D1). */
  private focusId: number | null = null;
  /** Where the next older page starts (D9). */
  private older: Older = { kind: "derive" };
  /** Bumped whenever the window's top moves under an in-flight request, so its page is discarded (D21). */
  private topEpoch = 0;
  private loaded = false;
  private isDetached = false;

  // ---- `L1-M9-W19` filter and context windows (§6.2)
  private storeKind: StoreKind = "live";
  /** D14: where the next newer page starts; `none` for live and filter windows (W18 D11 holds there). */
  private newer: Newer = { kind: "none" };
  /** Bumped whenever the window's bottom moves under an in-flight `after` request. */
  private bottomEpoch = 0;
  /** D10: the one filter window this live store feeds, or `null`. */
  private tap: LogStore | null = null;
  private match: ((row: EntryRow) => boolean) | null = null;
  /** D22: a filtered window's seam page may lack the twin that proves the archive reached T. */
  private filteredWindow = false;
  private scanned: string | null = null;
  private applied = false;
  private backfillCalls = 0;
  /** `L1-M9-W20` D16: this window reads a removed container's archive only; it words two markers. */
  private removedOnly = false;

  constructor(max: number) {
    this.max = clampBufferMax(max);
  }

  /** D1: true once a page or a fill has been applied; false again after `clear()`. */
  get historyLoaded(): boolean {
    return this.loaded;
  }

  /** `L1-M9-W19` D10, D14. */
  get kind(): StoreKind {
    return this.storeKind;
  }

  /** `L1-M9-W19` D21: the last applied older page's `scannedTo` (or `fromPage`'s). */
  get scannedTo(): string | null {
    return this.scanned;
  }

  /** `L1-M9-W19` D21: an older page reached the chain's start. */
  get reachedStart(): boolean {
    return this.older.kind === "start";
  }

  /** `L1-M9-W19` D21: this store applied a page of its own (a seeded filter window has not, yet). */
  get ownPages(): boolean {
    return this.applied;
  }

  /** `L1-M9-W19` D10: monotone, one per `backfill()` call; a filter window is rebuilt when it moves. */
  get backfills(): number {
    return this.backfillCalls;
  }

  /** `L1-M9-W20` D16: this window reads a removed container's archive only. */
  get archiveOnly(): boolean {
    return this.removedOnly;
  }

  /**
   * `L1-M9-W18` H2, `L1-M9-W20` D5, D16: archive mode. On a fresh, empty, unloaded live store the
   * next older request becomes `{ cursor, seamNs: null }` (the `seed` arm: no seam, so no twin is
   * dropped and no behind marker placed), the store is `archiveOnly`, and one `history-end` marker
   * is the window's only row. A no-op otherwise. It does not notify: the viewer calls it inside
   * `main`'s `useMemo`, before anything subscribes.
   */
  seedOlder(cursor: string): void {
    if (this.storeKind !== "live" || this.rows.length > 0 || this.loaded || this.older.kind !== "derive") return;
    this.older = { kind: "seed", cursor, seamNs: null };
    this.removedOnly = true;
    this.rows.push({ ...endMarker(true), id: this.nextId++ });
  }

  /** D12: the newest end was evicted, so live arrivals are counted, not kept, until a new store. */
  get detached(): boolean {
    return this.isDetached;
  }

  /** The clamped ceiling on `rows.length`. */
  get bound(): number {
    return this.max;
  }

  /** The row the reader is centred on (`null` while following). A missing id counts as no focus. */
  setFocus(id: number | null): void {
    this.focusId = id;
  }

  /** D9: the next older page's cursor, or `null` when there is nothing to ask for. */
  olderRequest(): OlderRequest | null {
    const epoch = this.topEpoch;
    switch (this.older.kind) {
      case "cursor":
        return { epoch, cursor: this.older.cursor, seamNs: null };
      case "seed":
        return { epoch, cursor: this.older.cursor, seamNs: this.older.seamNs };
      case "derive":
        break;
      default:
        return null;
    }
    for (const row of this.rows) {
      if (row.kind === "marker") {
        if (row.marker === "divider" && row.divider) return { epoch, cursor: row.divider.olderCursor, seamNs: null };
        // `L1-M9-W19` D24: a copied `history-off` stops a filter window as `history-start` does.
        if (row.marker === "history-start" || row.marker === "history-off") return null;
        continue;
      }
      if (row.cursor !== undefined) return { epoch, cursor: row.cursor, seamNs: null };
      const ns = parseTimestampNanos(row.at);
      if (ns === null || ns <= 0n) continue;
      const cursor = seamCursor(ns);
      return cursor === null ? null : { epoch, cursor, seamNs: ns };
    }
    return null;
  }

  /**
   * `L1-M9-W19` D10, D11, D24: a filter window over this live store. Its rows are this store's
   * matching entries and every marker, as the **same objects** in the same order; it copies the id
   * counters, so its own prepends number below every seeded id and it never allocates above them.
   * Its first page asks `before` this store's own edge, or `before endCursor()` when there is no
   * row to ask from. It becomes this store's one tap, replacing any earlier one.
   */
  derive(opts: DeriveOptions): LogStore {
    const d = new LogStore(filterWindowBound(this));
    d.storeKind = "filter";
    d.filteredWindow = true;
    d.match = opts.match;
    d.rows = this.rows.filter((row) => row.kind === "marker" || opts.match(row));
    d.nextId = this.nextId;
    d.lowId = this.lowId;
    d.loaded = this.loaded;
    d.isDetached = this.isDetached;
    d.removedOnly = this.removedOnly;
    const edge = this.olderRequest();
    // A stop marker (copied into `d`) already says why there is nothing older; only a window with
    // no timed row at all asks from the end.
    const stopped = this.older.kind !== "derive" || this.rows.some((row) => row.kind === "marker" && (row.marker === "history-start" || row.marker === "history-off"));
    if (edge !== null) d.older = { kind: "seed", cursor: edge.cursor, seamNs: edge.seamNs };
    else if (!stopped && opts.endWhenEmpty) d.older = { kind: "seed", cursor: endCursor(), seamNs: null };
    this.tap = d;
    return d;
  }

  /** D10: `d` no longer listens; a later `derive` has already replaced it otherwise. */
  underive(d: LogStore): void {
    if (this.tap === d) this.tap = null;
  }

  /**
   * D10: one row this live store just appended (or suppressed while detached). Markers and matching
   * entries are kept — `received` counts matches only — and anything else is dropped uncounted
   * (D-65(c)): no accumulator of unmatched lines exists anywhere.
   */
  private offerLive(row: Row): void {
    if (row.kind === "entry") {
      if (this.match === null || !this.match(row)) return;
      this.counters.received++;
      if (row.stream === "stderr") this.counters.stderr++;
    }
    if (this.isDetached) this.counters.evictedNewest++;
    else this.rows.push(row);
    this.evict();
    this.changed();
  }

  /**
   * D14: a detached context window from one `around`/`at` page (or an `after`/`before` one), with
   * ids of its own: the stop marker on top when the start was reached, the page's rows in order,
   * and a `history-end` marker at the bottom when `newer` is null. It pages both ways.
   */
  static fromPage(max: number, page: LogPage, filtered: boolean): LogStore {
    const s = new LogStore(max);
    s.storeKind = "context";
    s.filteredWindow = filtered;
    // `L1-M9-W20` D16: the flag follows the data, so the bottom marker names a removal (R11).
    s.removedOnly = page.container.removedAt !== null;
    const reachedStart = page.reachedStart || page.older === null;
    if (reachedStart) s.rows.push({ ...startMarker(page), id: s.nextId++ });
    s.pushPage(page);
    s.older = reachedStart ? { kind: "start" } : { kind: "cursor", cursor: page.older as string };
    s.loaded = true;
    s.isDetached = true;
    s.applied = true;
    s.scanned = page.scannedTo;
    s.evict();
    return s;
  }

  /** D14: `fromPage` and `append`: the page's rows at the bottom, ids ascending from `nextId`. */
  private pushPage(page: LogPage): void {
    for (const item of page.entries) {
      if (item.kind === "divider") this.rows.push({ kind: "marker", id: this.nextId++, src: 0, ts: msOf(item.container.lastArchivedAt), marker: "divider", text: `Earlier container ${item.container.name}`, divider: { container: item.container, olderCursor: item.olderCursor, newerCursor: item.newerCursor } });
      else if (item.kind === "gap") this.rows.push({ kind: "marker", id: this.nextId++, src: 0, ts: msOf(item.timestamp), marker: "gap", text: item.message });
      else this.rows.push(this.archiveRow(item.timestamp, item.stream, item.message, item.cursor, item.dataTruncated, 0, this.nextId++));
    }
    if (page.newer === null) this.rows.push({ ...endMarker(this.removedOnly), id: this.nextId++ });
    this.newer = page.newer === null ? { kind: "end" } : { kind: "cursor", cursor: page.newer };
  }

  /** D14: the next newer page's cursor, or `null` at `history-end`, a cursorless row, or in a live or filter window. */
  newerRequest(): NewerRequest | null {
    const epoch = this.bottomEpoch;
    switch (this.newer.kind) {
      case "cursor":
        return { epoch, cursor: this.newer.cursor };
      case "derive":
        break;
      default:
        return null;
    }
    for (let i = this.rows.length - 1; i >= 0; i--) {
      const row = this.rows[i] as Row;
      if (row.kind === "marker") {
        if (row.marker === "history-end") return null;
        if (row.marker === "divider" && row.divider) return { epoch, cursor: row.divider.newerCursor };
        continue;
      }
      return row.cursor === undefined ? null : { epoch, cursor: row.cursor };
    }
    return null;
  }

  /** D14: put one `after` page below a context window; a page asked for under another `bottomEpoch` is discarded. */
  append(page: LogPage, req: NewerRequest): boolean {
    if (req.epoch !== this.bottomEpoch) return false;
    this.pushPage(page);
    this.evict();
    this.changed();
    return true;
  }

  /** D13: the row holding the archive line at `cursor`, or `null`. */
  idForCursor(cursor: string): number | null {
    return this.rows.find((row) => row.kind === "entry" && row.cursor === cursor)?.id ?? null;
  }

  /** D15: the first entry at or after `ns`, else the last entry, or `null` with no entry. */
  idAtOrAfter(ns: bigint): number | null {
    let last: number | null = null;
    for (const row of this.rows) {
      if (row.kind !== "entry") continue;
      const at = parseTimestampNanos(row.at);
      if (at !== null && at >= ns) return row.id;
      last = row.id;
    }
    return last;
  }

  /**
   * Put one older page above the window (§6.2). A page asked for under another `topEpoch` is
   * discarded. On a seam page the twins of the window's own tail rows are dropped one-for-one
   * (D6) and an `archive-behind` marker may close the block (D25). Nothing in `received`,
   * `stderr` or `lastAt` moves: history is not new lines.
   */
  prepend(page: LogPage, req: OlderRequest): boolean {
    if (req.epoch !== this.topEpoch) return false;
    const block: Row[] = [];
    const reachedStart = page.reachedStart || page.older === null;
    if (reachedStart) block.push(startMarker(page));
    const twins = req.seamNs === null ? null : this.seamTwins(req.seamNs);
    let twinDropped = false;
    for (const item of page.entries) {
      if (item.kind === "divider") {
        block.push({ kind: "marker", id: 0, src: 0, ts: msOf(item.container.lastArchivedAt), marker: "divider", text: `Earlier container ${item.container.name}`, divider: { container: item.container, olderCursor: item.olderCursor, newerCursor: item.newerCursor } });
        continue;
      }
      if (item.kind === "gap") {
        block.push({ kind: "marker", id: 0, src: 0, ts: msOf(item.timestamp), marker: "gap", text: item.message });
        continue;
      }
      if (twins !== null && twins.take(parseTimestampNanos(item.timestamp) ?? 0n, item.stream, item.message)) {
        this.counters.duplicates++;
        twinDropped = true;
        continue;
      }
      block.push(this.archiveRow(item.timestamp, item.stream, item.message, item.cursor, item.dataTruncated, 0));
    }
    // `L1-M9-W19` D22: in a filtered window the line at T may not match, so no twin proves anything.
    if (req.seamNs !== null && (this.filteredWindow || !twinDropped)) {
      const horizon = page.archiveHorizon === null ? null : parseTimestampNanos(page.archiveHorizon);
      if (horizon === null) block.push({ kind: "marker", id: 0, src: 0, ts: 0, marker: "archive-behind", text: BEHIND_UNKNOWN_TEXT });
      else if (horizon < req.seamNs) {
        const seconds = (req.seamNs - horizon + 999_999_999n) / 1_000_000_000n;
        block.push({ kind: "marker", id: 0, src: 0, ts: 0, marker: "archive-behind", text: `The archive is ${Number(seconds).toLocaleString("en-US")} s behind · lines from just before here are not archived yet` });
      }
    }
    this.placeAtTop(block);
    this.loaded = true;
    this.applied = true;
    this.scanned = page.scannedTo;
    this.older = reachedStart ? { kind: "start" } : { kind: "cursor", cursor: page.older as string };
    this.evict();
    this.changed();
    return true;
  }

  /** D14: the archive is off for this container. One marker at the top, and no further page. */
  historyOff(): void {
    this.placeAtTop([{ kind: "marker", id: 0, src: 0, ts: 0, marker: "history-off", text: this.removedOnly ? HISTORY_OFF_ARCHIVE_TEXT : HISTORY_OFF_TEXT }]);
    this.older = { kind: "off" };
    this.topEpoch++;
    this.evict(1);
    this.changed();
  }

  /** D14: `invalid_cursor` — the chain changed between pages; only a reattach starts again. */
  historyStale(): void {
    this.older = { kind: "stale" };
    this.topEpoch++;
  }

  /**
   * D13: the request that fills recovery gap marker `markerId`, or `null` when it cannot be filled
   * now — no fill state, already loading or finished, the archive off, or no timed entry within
   * `HISTORY_SEAM_SCAN_ROWS` rows above (A) and below (B) it.
   */
  fillRequest(markerId: number): FillRequest | null {
    // `L1-M9-W19` D24: only the live window fills; a filter window offers no *Fill*.
    if (this.storeKind !== "live" || this.older.kind === "off") return null;
    const at = this.rows.findIndex((row) => row.id === markerId);
    const marker = this.rows[at];
    if (marker === undefined || marker.kind !== "marker" || marker.fill === undefined) return null;
    const { fill } = marker;
    if (fill.state !== "idle" && fill.state !== "partial") return null;
    const fromNs = this.nearestNs(at, -1);
    const toNs = this.nearestNs(at, 1);
    if (fromNs === null || toNs === null) return null;
    const cursor = fill.state === "partial" && fill.newer !== null ? fill.newer : seamCursor(fromNs - 1n);
    return cursor === null ? null : { markerId, cursor, fromNs, toNs };
  }

  /**
   * D13: insert one `after` page's lines between A and B immediately before the marker, twins of
   * the window's own rows dropped. The marker's text and the loss counters never change.
   */
  fill(page: LogPage, req: FillRequest): boolean {
    const at = this.rows.findIndex((row) => row.id === req.markerId);
    const marker = this.rows[at];
    if (marker === undefined || marker.kind !== "marker" || marker.fill === undefined) return false;
    const near: EntryRow[] = [];
    for (let i = Math.max(0, at - HISTORY_SEAM_SCAN_ROWS); i < Math.min(this.rows.length, at + 1 + HISTORY_SEAM_SCAN_ROWS); i++) {
      const row = this.rows[i] as Row;
      if (row.kind !== "entry" || row.cursor !== undefined) continue;
      const ns = parseTimestampNanos(row.at);
      if (ns !== null && ns >= req.fromNs && ns <= req.toNs) near.push(row);
    }
    const twins = new TwinIndex(near);
    const kept: Row[] = [];
    let lines = 0;
    let lastNs: bigint | null = null;
    for (const item of page.entries) {
      if (item.kind === "divider") continue;
      const ns = parseTimestampNanos(item.timestamp) ?? 0n;
      if (item.kind === "line") lastNs = ns;
      if (ns < req.fromNs || ns > req.toNs) continue;
      if (item.kind === "gap") {
        kept.push({ kind: "marker", id: this.nextId++, src: marker.src, ts: msOf(item.timestamp), marker: "gap", text: item.message });
        continue;
      }
      if (twins.take(ns, item.stream, item.message)) {
        this.counters.duplicates++;
        continue;
      }
      kept.push(this.archiveRow(item.timestamp, item.stream, item.message, item.cursor, item.dataTruncated, marker.src, this.nextId++));
      lines++;
    }
    this.rows.splice(at, 0, ...kept);
    const done = page.newer === null || (lastNs !== null && lastNs >= req.toNs);
    marker.fill = { state: done ? "done" : "partial", filled: marker.fill.filled + lines, newer: done ? null : page.newer };
    this.loaded = true;
    this.evict();
    this.changed();
    return true;
  }

  /** D13: `loading` while a fill is in flight, the prior state after a failure, or `off` for an archive that is off. */
  setFill(markerId: number, state: FillState["state"]): void {
    const marker = this.rows.find((row) => row.id === markerId);
    if (marker === undefined || marker.kind !== "marker" || marker.fill === undefined) return;
    marker.fill = { ...marker.fill, state };
    this.changed();
  }

  private archiveRow(timestamp: string, stream: LogStream, message: string, cursor: string, split: boolean, src: number, id = 0): EntryRow {
    const row: EntryRow = { kind: "entry", id, src, sequence: null, ts: Date.parse(timestamp), at: timestamp, stream, message, level: parseLevel(message), cursor };
    if (split) row.split = true;
    return row;
  }

  /** D6: the cursorless rows a seam page may twin, scanned down from the top while `ns ≤ T + margin`. */
  private seamTwins(seamNs: bigint): TwinIndex {
    const near: EntryRow[] = [];
    const limit = seamNs + SEAM_CLOSE_MARGIN_NS;
    for (let i = 0; i < Math.min(this.rows.length, HISTORY_SEAM_SCAN_ROWS); i++) {
      const row = this.rows[i] as Row;
      if (row.kind !== "entry" || row.cursor !== undefined) continue;
      const ns = parseTimestampNanos(row.at);
      if (ns === null || ns <= 0n) continue;
      if (ns > limit) break;
      if (ns <= seamNs) near.push(row);
    }
    return new TwinIndex(near);
  }

  /** The nearest timed entry's ns from `at` in `direction`, within `HISTORY_SEAM_SCAN_ROWS` rows. */
  private nearestNs(at: number, direction: 1 | -1): bigint | null {
    for (let step = 1; step <= HISTORY_SEAM_SCAN_ROWS; step++) {
      const row = this.rows[at + direction * step];
      if (row === undefined) return null;
      if (row.kind !== "entry") continue;
      const ns = parseTimestampNanos(row.at);
      if (ns !== null && ns > 0n) return ns;
    }
    return null;
  }

  /**
   * D23: give `block` ids from `lowId`, ascending top to bottom, with its last id of the opposite
   * parity to the current top row's so stripes alternate across the junction; then put it at index 0.
   */
  private placeAtTop(block: Row[]): void {
    if (block.length === 0) return;
    const top = this.rows[0];
    let last = this.lowId;
    if (top !== undefined && parity(last) === parity(top.id)) last--;
    for (let i = 0; i < block.length; i++) (block[i] as Row).id = last - (block.length - 1 - i);
    this.lowId = last - block.length;
    this.rows = block.concat(this.rows);
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };
  getVersion = (): number => this.version;

  setMax(max: number): void {
    this.max = clampBufferMax(max);
    this.evict();
    this.changed();
    // `L1-M9-W19` R1: the filter window's bound follows from this one, through one predicate.
    this.tap?.setMax(filterWindowBound(this));
  }

  isStopped(src = 0): boolean {
    return this.sources.get(src)?.stopped ?? false;
  }

  /**
   * Invariant 5. The dedupe structure's live size: one state per source, plus the entries those
   * sources are holding out of order. Bounded by `sources × REORDER_WINDOW_ENTRIES` and by the
   * number of sources — never by session length or by how many entries have been ingested.
   */
  dedupeFootprint(): { sources: number; held: number } {
    let held = 0;
    for (const state of this.sources.values()) held += state.pending.size;
    return { sources: this.sources.size, held };
  }

  /** Invariant 5. Unconsumed seam candidates across sources: bounded by the reply, 0 once every seam closed. */
  seamFootprint(): number {
    let size = 0;
    for (const state of this.sources.values()) size += state.seam?.size ?? 0;
    return size;
  }

  /**
   * One stream open's backfill (`MVP-M5-W13` §6.5), delivered before any live item of that stream.
   *
   * A failure pushes the `from-here` marker and nothing else: live output continues below it. A
   * success appends the reply oldest first — on a re-open only the lines newer than the last one
   * shown, behind a `gap` marker when the reply does not reach back to it — and indexes the
   * **whole** reply as the new seam.
   */
  backfill(src: number, outcome: BackfillOutcome): void {
    const state = this.stateOf(src);
    this.backfillCalls++;
    if (!outcome.ok) {
      this.counters.backfillFailed++;
      state.seam = null;
      this.marker(src, "from-here", BACKFILL_FAILED_TEXT);
      return;
    }
    const horizon = state.lastAt === null ? null : parseTimestampNanos(state.lastAt);
    const parsed = outcome.entries.map((entry) => ({ entry, ns: parseTimestampNanos(entry.timestamp) ?? 0n }));
    const append = horizon === null ? parsed : parsed.filter(({ ns }) => ns > 0n && ns > horizon);
    if (horizon === null) {
      if (outcome.truncated) this.marker(src, "from-here", BACKFILL_TRUNCATED_TEXT);
    } else if (append.length > 0 && !parsed.some(({ ns }) => ns > 0n && ns <= horizon)) {
      this.marker(src, "gap", REOPEN_HOLE_TEXT);
    }
    const rows = new Map<(typeof parsed)[number], EntryRow>();
    for (const item of append) {
      const { entry } = item;
      this.counters.received++;
      if (entry.stream === "stderr") this.counters.stderr++;
      // `L1-M9-W19` D10: the row exists before the detached check, so the filter window has it either way.
      const row: EntryRow = { kind: "entry", id: this.nextId++, src, sequence: null, ts: Date.parse(entry.timestamp), at: entry.timestamp, stream: entry.stream, message: entry.message, level: parseLevel(entry.message) };
      if (entry.dataTruncated) row.cut = true;
      this.tap?.offerLive(row);
      // `L1-M9-W18` D12: detached, the reply still seeds the seam but nothing is appended.
      if (this.isDetached) {
        this.counters.evictedNewest++;
        continue;
      }
      this.rows.push(row);
      rows.set(item, row);
      if (row.ts > 0) this.advanceLastAt(state, entry.timestamp);
    }
    const seam: SeamEntry[] = parsed.map((item) => ({ ns: item.ns, stream: item.entry.stream, message: item.entry.message, row: rows.get(item) ?? null }));
    state.seam = seam.length > 0 ? new Seam(seam, parseTimestampNanos(outcome.until) ?? 0n) : null;
    this.evict();
    this.changed();
  }

  clear(): void {
    // Nothing may stay held against a view that is about to go away.
    for (const [src, state] of this.sources) this.flush(src, state);
    this.rows = [];
    // `counters.evicted` deliberately survives (D5). Every field of `LogCounters` is then monotone
    // for the life of the store, so `LogViewer`'s head-eviction compensation — which reads the
    // counter as a running total — can never see a negative delta and stop correcting silently.
    // `L1-M9-W18` D20: the edge is derived again from what is shown, detach and far-end eviction
    // end, and any page in flight is for a top that is gone.
    this.older = { kind: "derive" };
    this.isDetached = false;
    this.loaded = false;
    this.applied = false;
    this.scanned = null;
    this.focusId = null;
    this.topEpoch++;
    this.changed();
  }

  marker(src: number, marker: MarkerKind, text: string): void {
    this.pushMarker({ kind: "marker", id: 0, src, ts: Date.now(), marker, text });
  }

  /** The one append path for markers: suppressed and counted while detached (`L1-M9-W18` D12). */
  private pushMarker(row: MarkerRow): void {
    const placed: MarkerRow = { ...row, id: this.nextId++ };
    this.tap?.offerLive(placed);
    if (this.isDetached) this.counters.evictedNewest++;
    else this.rows.push(placed);
    this.changed();
  }

  /**
   * A reconnect whose recovery the SDK reported failed (`wasRecovering && !recovered`,
   * `MVP-M4-W10` D3). The indicator is the inline marker plus the status-bar chip — never a banner
   * (D-61). Anything already held is declared first, with its own W04 marker and count; the SDK
   * reports no count for the new hole, so the next in-generation jump supplies it.
   */
  recoveryFailed(src: number): void {
    const state = this.stateOf(src);
    this.flush(src, state);
    // `L1-M9-W18` D13: the one marker *Fill from archive* is offered on.
    this.pushMarker({ kind: "marker", id: 0, src, ts: Date.now(), marker: "gap", text: RECOVERY_GAP_TEXT, fill: { state: "idle", filled: 0, newer: null } });
    this.counters.unrecovered++;
    state.unrecoveredHole = true;
    this.changed();
  }

  private stateOf(src: number): SourceState {
    let state = this.sources.get(src);
    if (!state) this.sources.set(src, (state = { hostId: null, containerId: null, generation: null, lastSequence: -1, pending: new Map(), holdBatches: 0, expectedSkip: 0, stopped: false, seam: null, lastAt: null, unrecoveredHole: false }));
    return state;
  }

  /** Keep the newest instant, not the latest arrival: json-file interleaves stdout and stderr out of order (D9). */
  private advanceLastAt(state: SourceState, timestamp: string): void {
    const ns = parseTimestampNanos(timestamp);
    if (ns === null || ns <= 0n) return;
    const last = state.lastAt === null ? null : parseTimestampNanos(state.lastAt);
    if (last === null || ns > last) state.lastAt = timestamp;
  }

  ingest(src: number, envelope: Envelope): void {
    // A host's status is not a log-view envelope and carries no containerId; it changes nothing here (`L1-M2-B06` D12).
    if (envelope.type === "host_status") return;
    const state = this.stateOf(src);

    // Two of the four identity parts (§40): once a source has bound its host and container, an
    // envelope carrying a different pair belongs to someone else and is ignored entirely.
    if (state.hostId !== null && (envelope.hostId !== state.hostId || envelope.containerId !== state.containerId)) return;

    switch (envelope.type) {
      case "log_batch": {
        state.hostId ??= envelope.hostId;
        state.containerId ??= envelope.containerId;
        if (state.generation !== envelope.streamGeneration) {
          this.flush(src, state);
          if (state.generation !== null) this.marker(src, "generation", "Container restarted · new stream");
          state.generation = envelope.streamGeneration;
          this.restart(state);
        }
        // No `from-here` marker is judged from a live sequence any more (`MVP-M5-W13` D6): every
        // open backfills, so only `backfill()` knows whether earlier lines are missing.
        this.generation = envelope.streamGeneration;
        for (const entry of envelope.entries) this.offer(src, state, entry);
        // A hold that has outlived its window is a gap nothing can repair any more.
        if (state.pending.size > 0 && ++state.holdBatches > REORDER_WINDOW_BATCHES) this.flush(src, state);
        this.evict();
        break;
      }
      case "stream_warning":
        state.generation ??= envelope.streamGeneration;
        // Generations are independent sequence spaces (§6.4): a budget credited across a
        // boundary would silently absorb a real gap in the generation being watched.
        if (envelope.streamGeneration === state.generation) state.expectedSkip += envelope.count;
        this.counters.dropped += envelope.count;
        this.marker(src, "dropped", `${plural(envelope.count, "line")} dropped upstream to keep the stream healthy`);
        break;
      case "stream_status":
        if (envelope.status === "generation_changed") {
          this.flush(src, state);
          this.marker(src, "generation", "Container restarted · new stream");
          state.generation = envelope.streamGeneration;
          this.restart(state);
          this.generation = envelope.streamGeneration;
        } else if (envelope.status === "container_stopped" || envelope.status === "ended") {
          this.flush(src, state);
          state.stopped = true;
          this.marker(src, "stopped", envelope.status === "ended" ? "Stream ended" : "Container stopped · stream ended");
        } else {
          state.generation ??= envelope.streamGeneration;
          this.generation = envelope.streamGeneration;
        }
        break;
      default:
        return;
    }
    this.changed();
  }

  /** Decide one entry against the contiguous prefix and the reorder window. */
  private offer(src: number, state: SourceState, entry: LogEntry): void {
    for (;;) {
      // Everything at or below the prefix was admitted or declared lost, and everything held is
      // already accounted for — so either is exactly a redelivery, never a late arrival.
      if (entry.sequence <= state.lastSequence || state.pending.has(entry.sequence)) {
        this.counters.duplicates++;
        return;
      }
      // One-shot: the first entry past a failed recovery consumes it, contiguous or not.
      const afterLoss = state.unrecoveredHole;
      state.unrecoveredHole = false;
      // The first entry of a generation cannot be a gap, whatever its sequence.
      if (state.lastSequence < 0 || entry.sequence === state.lastSequence + 1) {
        this.admit(src, state, entry);
        this.drain(src, state);
        return;
      }
      const missing = entry.sequence - state.lastSequence - 1;
      // A gap the agent already announced (stream_warning) never arrives, so holding it is
      // pointless. The budget is spent all-or-nothing.
      if (state.expectedSkip >= missing) {
        state.expectedSkip -= missing;
        state.lastSequence = entry.sequence - 1;
        this.admit(src, state, entry);
        this.drain(src, state);
        return;
      }
      // The SDK said this hole cannot fill (D3): count it now, under `recoveryFailed`'s marker,
      // rather than hold the lines for a window that would only hide them on a quiet stream.
      if (afterLoss) {
        this.counters.missing += missing - state.expectedSkip;
        state.expectedSkip = 0;
        state.lastSequence = entry.sequence - 1;
        this.admit(src, state, entry);
        this.drain(src, state);
        return;
      }
      // A jump wider than the window can never be repaired by it, and a full window has no room.
      if (missing > REORDER_WINDOW_ENTRIES || state.pending.size >= REORDER_WINDOW_ENTRIES) {
        this.closeWindow(src, state, entry.sequence);
        continue;
      }
      state.pending.set(entry.sequence, entry);
      return;
    }
  }

  /**
   * Push one live entry into `rows` — the only place one becomes visible and `received` moves —
   * unless the open seam says the backfill already showed it (D1, D14). A drop still advances
   * `lastSequence`, so W04 declares no gap for it; a cut twin upgrades its backfill row in place.
   */
  private admit(src: number, state: SourceState, entry: LogEntry): void {
    state.lastSequence = entry.sequence;
    if (state.seam !== null) {
      const verdict = state.seam.judge(entry);
      if (state.seam.closed) state.seam = null;
      if (verdict !== "keep") {
        this.counters.duplicates++;
        if (verdict !== "drop") {
          verdict.message = entry.message;
          verdict.level = parseLevel(entry.message);
          delete verdict.cut;
        }
        return;
      }
    }
    this.counters.received++;
    if (entry.stream === "stderr") this.counters.stderr++;
    const ts = Date.parse(entry.timestamp);
    // `L1-M9-W19` D10: built before the detached check, so a suppressed arrival still reaches the filter window.
    const row: EntryRow = { kind: "entry", id: this.nextId++, src, sequence: entry.sequence, ts, at: entry.timestamp, stream: entry.stream, message: entry.message, level: parseLevel(entry.message) };
    this.tap?.offerLive(row);
    // `L1-M9-W18` D12: detached, a surviving arrival is counted (the pill's `waiting` reads
    // `received`) and not kept; dedupe above has already advanced `lastSequence`.
    if (this.isDetached) {
      this.counters.evictedNewest++;
      return;
    }
    this.rows.push(row);
    if (ts > 0) this.advanceLastAt(state, entry.timestamp);
  }

  /** Admit whatever the window now holds contiguously above the prefix, in sequence order. */
  private drain(src: number, state: SourceState): void {
    for (let next = state.pending.get(state.lastSequence + 1); next; next = state.pending.get(state.lastSequence + 1)) {
      state.pending.delete(next.sequence);
      this.admit(src, state, next);
    }
    if (state.pending.size === 0) state.holdBatches = 0;
  }

  /**
   * Declare the lowest hole unrecoverable, then admit everything above it that is contiguous.
   * The marker goes in **before** the drain, so it lands in `rows` where the jump happened.
   * `arriving` is the sequence that forced the close, so a jump wider than the window still
   * makes progress when nothing is held.
   */
  private closeWindow(src: number, state: SourceState, arriving?: number): void {
    let target = arriving ?? Number.POSITIVE_INFINITY;
    for (const sequence of state.pending.keys()) if (sequence < target) target = sequence;
    if (!Number.isFinite(target)) return;
    const missing = target - state.lastSequence - 1;
    if (missing > 0) {
      if (state.expectedSkip >= missing) state.expectedSkip -= missing;
      else {
        this.counters.missing += missing;
        this.marker(src, "gap", `${plural(missing, "line")} may be missing`);
      }
    }
    state.lastSequence = target - 1;
    this.drain(src, state);
  }

  /** Close until nothing is held: a terminal boundary leaves no entry waiting for a hole. */
  private flush(src: number, state: SourceState): void {
    while (state.pending.size > 0) this.closeWindow(src, state);
  }

  /** A new generation is an independent sequence space (§6.4): the window starts empty at 0. */
  private restart(state: SourceState): void {
    state.lastSequence = -1;
    state.pending.clear();
    state.holdBatches = 0;
    state.stopped = false;
    // A failed recovery's hole belongs to the generation it happened in.
    state.unrecoveredHole = false;
    // `seam` and `lastAt` are not per generation: a restart's replay is judged against the open
    // seam like any other live entry (`MVP-M5-W13` §6.5).
  }

  /**
   * Evict in chunks (§23). `max` is a true **ceiling**: the splice fires the moment
   * `rows.length` passes it and lands back on `max - slack`, so a reader never observes more
   * than `max` rows — this runs inside the `log_batch` arm before `changed()` notifies. The
   * chunk is what keeps a full buffer from splicing on every batch: one splice pays for the
   * next `slack` appends. `max / 2` keeps the target positive at small bounds.
   *
   * Which end (`L1-M9-W18` D1): oldest-first until archive rows are loaded, exactly as before.
   * After that, the end farther from the focus row: a focus in the upper half drops the newest
   * end and detaches (D12); otherwise, or with no focus (following), the oldest end goes and the
   * older-page edge is derived again from the new top. `keepTop` rows at index 0 are never spliced.
   */
  private evict(keepTop = 0): void {
    if (this.rows.length <= this.max) return;
    const slack = Math.min(Math.max(200, Math.floor(this.max * 0.02)), Math.floor(this.max / 2));
    const remove = this.rows.length - (this.max - slack);
    if (this.loaded && this.focusId !== null) {
      const focus = this.rows.findIndex((row) => row.id === this.focusId);
      if (focus >= 0 && focus < this.rows.length / 2) {
        this.rows.splice(this.rows.length - remove);
        this.counters.evictedNewest += remove;
        this.isDetached = true;
        // `L1-M9-W19` D14: the bottom moved, so an `after` in flight is stale and `newer` is derived again.
        this.bottomEpoch++;
        if (this.newer.kind === "cursor" || this.newer.kind === "end") this.newer = { kind: "derive" };
        return;
      }
    }
    this.rows.splice(keepTop, remove);
    this.counters.evicted += remove;
    this.topEpoch++;
    // The top moved past the edge's position, so it is derived again (D9); a `history-start`
    // marker still at the top derives to "nothing", one evicted re-derives from the new top.
    if (this.older.kind === "cursor" || this.older.kind === "start" || this.older.kind === "seed") this.older = { kind: "derive" };
  }

  private changed(): void {
    if (this.frame !== null) return;
    this.frame = requestAnimationFrame(() => {
      this.frame = null;
      this.version++;
      this.listeners.forEach((l) => l());
    });
  }
}
