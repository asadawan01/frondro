"use client";

/**
 * The viewer's windows over all history (`L1-M9-W19`, 🔶22 choice 6): which store the pane shows,
 * and the requests that fill it beyond what scroll-back asks for.
 *
 *  - **Filter window** (D10, D11): with a server filter active the pane shows `main.derive(...)` —
 *    main's own matching rows, at once — and `useScrollBack` pages B26's filtered history above
 *    them, first `before` main's edge. Main stays untouched behind it and feeds it live matches.
 *  - **Context window** (D13–D15): a find step or a jump opens one `around`/`at` page in a
 *    detached store that pages both ways; *Jump to latest* drops it.
 *  - **Counts** (D2, D6, D8): one histogram slot per view — A, then B, then N — whose totals
 *    replace the loaded-buffer counts only while a query is active and they have landed.
 *
 * Invariant 5: requests start `FILTER_DEBOUNCE_MS` after the last keystroke (at once for a
 * click), a newer change aborts the older request in its slot, a view holds one page slot (the
 * scroll-back flight) and one counts slot, and a find press reads at most `1 + FIND_SCAN_PAGES`
 * pages. Nothing is asked on open, on a live arrival, or on any other timer.
 */

import { useCallback, useEffect, useLayoutEffect, useRef, useState, type RefObject } from "react";

import type { HistoryFailure, HistoryFilter, HistoryOutcome, LogHistogramQuery, LogPageQuery } from "@/lib/api/logHistory";
import type { HistoryLine, LogHistogram, LogPage } from "@/lib/api/types";
import { parseTimestampNanos } from "@/lib/timestamp";
import type { LogStream } from "@/types/envelopes";

import { endCursor, floorCursor } from "./historyCursor";
import { LogStore, historyPageLimit, type EntryRow, type Source } from "./logStore";
import type { ArchiveState, HistoryNotice, ScrollBack } from "./useScrollBack";

/**
 * Invariant 5 (D12). How long after the last keystroke a text change asks the server, so a word
 * typed costs one page and one count, not one per letter. Compile-time, never an env key (D-61).
 */
export const FILTER_DEBOUNCE_MS = 300;

/**
 * Invariant 5 (D13). The most continuation pages one find press reads past an empty scan cut
 * before it stops and says how far it searched; the next press resumes from there.
 */
export const FIND_SCAN_PAGES = 4;

/** Invariant 5 (D8). One bucket per count: the totals are the whole answer, the series is never drawn (D16). */
export const COUNT_BUCKETS = 1;

/** B26's `q` bound in code points (`api/history.go:63`): longer is never sent, and never truncated (D9). */
const MAX_Q_CODE_POINTS = 256;

/** The histogram seam (D19): `fetchLogHistogram`, or a test's `fakeHistograms().fetchHistogram`. */
export type FetchHistogram = (hostId: string, containerId: string, query: LogHistogramQuery, signal: AbortSignal) => Promise<HistoryOutcome<LogHistogram>>;

export type StreamFilter = "all" | "stdout" | "stderr";
export type LevelFilter = "all" | "warn" | "error";

/** D9: every character the user typed matches itself; the output compiles under the `u` flag (§7 F11). */
export const escapeRegExp = (text: string): string => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** D2, D6: the histogram counts for one key. A `null` field shows the loaded buffer's count instead. */
export type Counts = {
  key: string;
  m: number | null;
  stderr: number | null;
  warnOrError: number | null;
  /** A's `scannedTo`: rows older than it were not counted, so M and the stderr badge read `+`. */
  partialTo: string | null;
  warnPartial: boolean;
  /** A's `to`: N's histogram ends here. */
  to: string | null;
};

/** D13, D15: where a context window opened, and what lands there. */
export type Landing = { store: LogStore; id: number | null; kind: "find" | "jump" };

/** D13, §6.8: how a server find step ended without a match; the viewer words it (dates through D-124). */
export type FindStatus = { kind: "no-older" } | { kind: "no-newer" } | { kind: "searched"; at: string | null };

type Context = Landing & { main: LogStore };
type Step = { kind: "step"; dir: 1 | -1 } | { kind: "jump"; at: string };

// §6.8, Notices F and J.
const NOTICE = {
  findUnavailable: "The log archive is unavailable, so Find covers only the loaded lines.",
  findOff: "This container's lines are not archived, so Find covers only the loaded lines.",
  findFailed: "The next match could not be loaded.",
  jumpUnavailable: "The log archive is unavailable, so you can't jump to a time right now.",
  jumpOff: "This container's lines are not archived, so there is no history to jump through.",
  jumpFailed: "Could not jump to that time.",
  stale: "This container's history changed while you were reading. Start again from the latest lines.",
} as const;

/** Drop `undefined` keys so a query carries only what is set (W17 D14). */
function compact<T extends object>(value: T): T {
  return Object.fromEntries(Object.entries(value).filter(([, v]) => v !== undefined)) as T;
}

const bucketSum = (histogram: LogHistogram, stream: LogStream): number => histogram.buckets.reduce((n, bucket) => n + bucket[stream], 0);

type Args = {
  main: LogStore;
  /** The one source history reads; `undefined` (combined or several sources) asks nothing (W18 D19). */
  source: Source | undefined;
  mode: "filter" | "find";
  query: string;
  streamFilter: StreamFilter;
  levelFilter: LevelFilter;
  /** A live stream is open: until its backfill lands, an empty main is not yet "nothing to ask from" (D11). */
  streamOpen: boolean;
  archive: ArchiveState | "unknown";
  fetchHistogram: FetchHistogram;
  /** Filled after `useScrollBack` returns; read only from effects and callbacks. */
  scrollBack: RefObject<ScrollBack | null>;
  onNotice: (notice: HistoryNotice) => void;
  onArchive: (state: ArchiveState) => void;
};

export type HistoryView = {
  /** `context ?? derived ?? main` (D20). */
  active: LogStore;
  context: Landing | null;
  /** §6.6's `F`: the page filter (`q` only in Filter mode, only 1–256 code points). */
  filter: HistoryFilter;
  /** The export's filter: as `F`, but an over-long `q` is kept so the sheet can say so (D9). */
  exportFilter: HistoryFilter;
  /** D9: the field holds more than 256 code points. */
  tooLong: boolean;
  /** Valid for the current key, else `null`. */
  counts: Counts | null;
  /** D6: N for the context window it was counted in. */
  nBase: { store: LogStore; id: number; n: number } | null;
  findStatus: FindStatus | null;
  /** A local step moves on from a stop's message. */
  clearFindStatus: () => void;
  stepFind: (dir: 1 | -1) => void;
  jump: (at: string) => void;
  retryStep: () => void;
  /** D14: drop the context window; the filter window is rebuilt and kicked. */
  leaveContext: () => void;
  /** D10: rebuild the filter window (Jump to latest from a detached one). */
  rebuild: () => void;
  /** D20: Clear View drops a context window and rebuilds the filter window without a kick. */
  clearView: () => void;
};

export function useHistoryView({ main, source, mode, query, streamFilter, levelFilter, streamOpen, archive, fetchHistogram, scrollBack, onNotice, onArchive }: Args): HistoryView {
  const tooLong = [...query].length > MAX_Q_CODE_POINTS;
  const serverQ = query !== "" && !tooLong ? query : undefined;
  const stream = streamFilter === "all" ? undefined : streamFilter;
  const level = levelFilter === "all" ? undefined : levelFilter;
  const filter: HistoryFilter = compact({ q: mode === "filter" ? serverQ : undefined, stream, level });
  const exportFilter: HistoryFilter = compact({ q: mode === "filter" && query !== "" ? query : undefined, stream, level });
  const filterActive = Object.keys(filter).length > 0 || (tooLong && mode === "filter");
  /** D9: an over-long Filter text narrows the loaded lines and asks nothing at all. */
  const canRequest = source !== undefined && !(tooLong && mode === "filter");
  const text = mode === "filter" ? query : "";
  const rest = `${mode}|${streamFilter}|${levelFilter}`;
  const localKey = `${text}\u0000${streamFilter}|${levelFilter}`;
  const countsKey = source !== undefined && !tooLong && (serverQ !== undefined || stream !== undefined || level !== undefined) ? JSON.stringify([serverQ ?? null, streamFilter, levelFilter]) : null;
  const findKey = JSON.stringify([query, streamFilter, levelFilter, mode]);
  const archiveOff = archive === "off";
  const backfills = main.backfills;

  const [derivedState, setDerived] = useState<{ store: LogStore; main: LogStore } | null>(null);
  const [contextState, setContext] = useState<Context | null>(null);
  const [rebuildSeq, setRebuildSeq] = useState(0);
  const [counts, setCounts] = useState<Counts | null>(null);
  const [nBase, setNBase] = useState<HistoryView["nBase"]>(null);
  const [findStatus, setFindStatus] = useState<{ store: LogStore; key: string; status: FindStatus } | null>(null);

  const context = contextState?.main === main ? contextState : null;
  const derived = context === null && filterActive && derivedState?.main === main ? derivedState.store : null;
  const active = context?.store ?? derived ?? main;
  const contextOpen = context !== null;

  // Refs: the request machinery's own state (W18 §6.5), never read during render.
  const kickTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const countsTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const countsCtl = useRef<AbortController | null>(null);
  const countsChain = useRef<Promise<void>>(Promise.resolve());
  const countsRef = useRef<Counts | null>(null);
  const forcedKick = useRef<"now" | "none" | null>(null);
  const lastWindow = useRef<{ text: string; rest: string; main: LogStore; backfills: number; seq: number } | null>(null);
  const lastCounts = useRef<{ q: string | undefined; rest: string; main: LogStore } | null>(null);
  const stepSeq = useRef(0);
  const lastStep = useRef<Step | null>(null);
  const resume = useRef<{ store: LogStore; key: string; dir: 1 | -1; cursor: string } | null>(null);

  // ---- D10, D11, D12: the filter window, derived in an effect (never in render, R8) and kicked.
  useLayoutEffect(() => {
    const forced = forcedKick.current;
    forcedKick.current = null;
    const prev = lastWindow.current;
    lastWindow.current = { text, rest, main, backfills, seq: rebuildSeq };
    if (kickTimer.current !== null) clearTimeout(kickTimer.current);
    kickTimer.current = null;
    if (contextOpen || !filterActive) {
      // eslint-disable-next-line react-hooks/set-state-in-effect -- D10: the window is dropped with its tap.
      setDerived(null);
      return;
    }
    const needle = text === "" ? null : new RegExp(escapeRegExp(text), "iu");
    const match = (row: EntryRow): boolean => {
      if (streamFilter !== "all" && row.stream !== streamFilter) return false;
      // The row's cached level (`L1-M5-W08` D1, D9): "warn" keeps error and warn, "error" only error.
      if (levelFilter !== "all") {
        const parsed = row.level?.level;
        if (parsed !== "error" && (levelFilter === "error" || parsed !== "warn")) return false;
      }
      return needle === null || needle.test(row.message);
    };
    const d = main.derive({ match, endWhenEmpty: !streamOpen || backfills > 0 });
    // The archive is known off: the window says so at once and asks nothing (W18 D14).
    if (archiveOff) d.historyOff();
    setDerived({ store: d, main });
    const textOnly = prev !== null && prev.text !== text && prev.rest === rest && prev.main === main && prev.backfills === backfills && prev.seq === rebuildSeq;
    const how = forced ?? (textOnly ? "debounce" : "now");
    if (canRequest && !archiveOff && how !== "none") {
      if (how === "now") scrollBack.current?.kick(d);
      else kickTimer.current = setTimeout(() => scrollBack.current?.kick(d), FILTER_DEBOUNCE_MS);
    }
    return () => main.underive(d);
    // The window is a function of these; the rest is read fresh when it is rebuilt.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [localKey, main, backfills, rebuildSeq, contextOpen]);

  // ---- D2, D6, D8: the counts slot. A (no stream) then B (warn and error), never two at once.
  const report = useCallback(
    (reason: HistoryFailure): void => {
      if (reason === "archive_disabled") onArchive("off");
      else if (reason === "archive_unavailable") onArchive("unavailable");
    },
    [onArchive],
  );

  const publish = (next: Counts): void => {
    countsRef.current = next;
    setCounts(next);
  };

  useEffect(() => {
    const prev = lastCounts.current;
    lastCounts.current = { q: serverQ, rest: `${streamFilter}|${levelFilter}`, main };
    if (countsTimer.current !== null) clearTimeout(countsTimer.current);
    countsTimer.current = null;
    countsCtl.current?.abort();
    countsCtl.current = null;
    if (countsKey === null || archiveOff || source === undefined) return;
    const key = countsKey;
    const src = source;
    const ctl = new AbortController();
    const go = (): void => {
      countsCtl.current = ctl;
      countsChain.current = (async () => {
        const a = await fetchHistogram(src.hostId, src.containerId, compact({ q: serverQ, level, buckets: COUNT_BUCKETS }), ctl.signal);
        if (countsCtl.current !== ctl) return;
        if (!a.ok) {
          report(a.reason);
          publish({ key, m: null, stderr: null, warnOrError: null, partialTo: null, warnPartial: false, to: null });
          return;
        }
        const m = stream === undefined ? a.value.total : bucketSum(a.value, stream);
        const first: Counts = { key, m, stderr: bucketSum(a.value, "stderr"), warnOrError: level === "warn" ? m : null, partialTo: a.value.scannedTo, warnPartial: level === "warn" && a.value.scannedTo !== null, to: a.value.to };
        onArchive("on");
        publish(first);
        if (level === "warn") return;
        const b = await fetchHistogram(src.hostId, src.containerId, compact({ q: serverQ, stream, level: "warn" as const, buckets: COUNT_BUCKETS }), ctl.signal);
        if (countsCtl.current !== ctl) return;
        if (!b.ok) {
          report(b.reason);
          return;
        }
        publish({ ...first, warnOrError: b.value.total, warnPartial: b.value.scannedTo !== null });
      })();
    };
    const textOnly = prev !== null && prev.q !== serverQ && prev.rest === `${streamFilter}|${levelFilter}` && prev.main === main;
    if (textOnly) {
      countsCtl.current = ctl;
      countsTimer.current = setTimeout(go, FILTER_DEBOUNCE_MS);
    } else {
      go();
    }
    // The key names everything the requests read; a new main refetches (D8).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [countsKey, main, archiveOff]);

  // A query or filter change ends any find chain in flight (its results would be for another needle).
  useEffect(() => {
    stepSeq.current++;
  }, [findKey]);

  // Nothing outlives the view: no timer fires into an unmounted pane, no count lands in one.
  useEffect(
    () => () => {
      if (kickTimer.current !== null) clearTimeout(kickTimer.current);
      if (countsTimer.current !== null) clearTimeout(countsTimer.current);
      countsCtl.current?.abort();
      stepSeq.current++;
    },
    [],
  );

  // ---- D6: N for a found line F, in the counts slot after A and B.
  const requestN = (store: LogStore, id: number, timestamp: string): void => {
    const c = countsRef.current;
    const ctl = countsCtl.current;
    if (c === null || c.key !== countsKey || c.m === null || c.to === null || ctl === null || source === undefined) return;
    const m = c.m;
    const fNs = parseTimestampNanos(timestamp);
    const toNs = parseTimestampNanos(c.to);
    if (fNs === null || toNs === null) return;
    if (fNs >= toNs) {
      setNBase({ store, id, n: m });
      return;
    }
    const src = source;
    const to = c.to;
    countsChain.current = countsChain.current.then(async () => {
      if (countsCtl.current !== ctl) return;
      const out = await fetchHistogram(src.hostId, src.containerId, compact({ q: serverQ, stream, level, from: timestamp, to, buckets: COUNT_BUCKETS }), ctl.signal);
      if (countsCtl.current !== ctl) return;
      if (!out.ok) {
        report(out.reason);
        return;
      }
      setNBase({ store, id, n: Math.min(m, Math.max(1, m - out.value.total + 1)) });
    });
  };

  /** §6.7: a find or jump failure is a notice; `aborted` is silent. */
  const stepFailed = (reason: HistoryFailure, kind: Step["kind"]): void => {
    report(reason);
    if (reason === "aborted") return;
    const find = kind === "step";
    if (reason === "archive_disabled") onNotice({ tone: "warn", text: find ? NOTICE.findOff : NOTICE.jumpOff });
    else if (reason === "archive_unavailable") onNotice({ tone: "warn", text: find ? NOTICE.findUnavailable : NOTICE.jumpUnavailable, action: "retry-step" });
    else if (reason === "invalid_cursor" && find) onNotice({ tone: "warn", text: NOTICE.stale, action: "restart" });
    else onNotice({ tone: "warn", text: find ? NOTICE.findFailed : NOTICE.jumpFailed, action: "retry-step" });
  };

  const run = (query: LogPageQuery): Promise<HistoryOutcome<LogPage>> => scrollBack.current?.run(query) ?? Promise.resolve({ ok: false, reason: "aborted", code: null });

  /** D13: the server's next or previous match, then its context `around` it with no `q`. */
  const stepFind = async (dir: 1 | -1): Promise<void> => {
    if (serverQ === undefined || source === undefined) return;
    lastStep.current = { kind: "step", dir };
    const seq = ++stepSeq.current;
    const win = active;
    const key = findKey;
    const say = (status: FindStatus): void => setFindStatus({ store: win, key, status });
    setFindStatus(null);
    let cursor: string | null = null;
    const saved = resume.current;
    if (saved !== null && saved.store === win && saved.key === key && saved.dir === dir) {
      cursor = saved.cursor;
    } else if (dir < 0) {
      const req = win.olderRequest();
      // A seam request asks strictly below T: the loaded tie group at T is never found again.
      if (req !== null) cursor = req.seamNs !== null ? floorCursor(req.seamNs) : req.cursor;
      else if (!win.rows.some((row) => row.kind === "entry" || row.marker === "history-start" || row.marker === "history-off") && (!streamOpen || main.backfills > 0)) cursor = endCursor();
      if (cursor === null) {
        say({ kind: "no-older" });
        return;
      }
    } else {
      const req = win.newerRequest();
      if (req === null) {
        if (win.kind === "context") say({ kind: "no-newer" });
        return;
      }
      cursor = req.cursor;
    }
    resume.current = null;
    let reached: string | null = null;
    for (let pages = 0; pages <= FIND_SCAN_PAGES; pages++) {
      const outcome = await run({ anchor: { mode: dir < 0 ? "before" : "after", cursor }, limit: 1, ...compact({ q: serverQ, stream, level }) });
      if (stepSeq.current !== seq) return;
      if (!outcome.ok) {
        stepFailed(outcome.reason, "step");
        return;
      }
      const page = outcome.value;
      const found = page.entries.find((entry): entry is HistoryLine => entry.kind === "line");
      if (found !== undefined) {
        await openFound(found, seq);
        return;
      }
      const last = page.entries.at(-1);
      reached = page.scannedTo ?? (last !== undefined && last.kind !== "divider" ? last.timestamp : reached);
      const next = dir < 0 ? page.older : page.newer;
      if (next === null || (dir < 0 && page.reachedStart)) {
        say({ kind: dir < 0 ? "no-older" : "no-newer" });
        return;
      }
      cursor = next;
    }
    resume.current = { store: win, key, dir, cursor };
    say({ kind: "searched", at: reached });
  };

  /** D13: F's context, `around` its cursor with Stream and Level and no `q`, centred and active. */
  const openFound = async (found: HistoryLine, seq: number): Promise<void> => {
    const outcome = await run({ anchor: { mode: "around", cursor: found.cursor }, limit: historyPageLimit(main.bound), ...compact({ stream, level }) });
    if (stepSeq.current !== seq) return;
    if (!outcome.ok) {
      stepFailed(outcome.reason, "step");
      return;
    }
    const store = LogStore.fromPage(main.bound, outcome.value, stream !== undefined || level !== undefined);
    const id = store.idForCursor(found.cursor);
    setContext({ store, main, id, kind: "find" });
    if (id !== null) requestN(store, id, found.timestamp);
  };

  /** D15: the first line at or after `at`, in a context window, selected. */
  const jump = async (at: string): Promise<void> => {
    lastStep.current = { kind: "jump", at };
    const seq = ++stepSeq.current;
    const outcome = await run({ anchor: { mode: "at", at }, limit: historyPageLimit(main.bound), ...filter });
    if (stepSeq.current !== seq) return;
    if (!outcome.ok) {
      stepFailed(outcome.reason, "jump");
      return;
    }
    const store = LogStore.fromPage(main.bound, outcome.value, Object.keys(filter).length > 0);
    const ns = parseTimestampNanos(at);
    setContext({ store, main, id: ns === null ? null : store.idAtOrAfter(ns), kind: "jump" });
  };

  const counted = counts !== null && counts.key === countsKey ? counts : null;
  const status = findStatus !== null && findStatus.store === active && findStatus.key === findKey ? findStatus.status : null;

  return {
    active,
    context,
    filter,
    exportFilter,
    tooLong,
    counts: counted,
    nBase: nBase !== null && nBase.store === active && counted !== null ? nBase : null,
    findStatus: status,
    clearFindStatus: () => setFindStatus(null),
    stepFind: (dir) => void stepFind(dir),
    jump: (at) => void jump(at),
    retryStep: () => {
      const step = lastStep.current;
      if (step?.kind === "step") void stepFind(step.dir);
      else if (step?.kind === "jump") void jump(step.at);
    },
    leaveContext: () => {
      forcedKick.current = "now";
      setContext(null);
    },
    rebuild: () => {
      forcedKick.current = "now";
      setRebuildSeq((n) => n + 1);
    },
    clearView: () => {
      forcedKick.current = "none";
      if (kickTimer.current !== null) clearTimeout(kickTimer.current);
      kickTimer.current = null;
      setContext(null);
      setRebuildSeq((n) => n + 1);
    },
  };
}
