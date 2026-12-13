"use client";

/**
 * Scroll-back's request lifecycle (`L1-M9-W18` D21, D24, §6.5–6.6): when the reader moves up
 * inside the top band, ask B26 for the page `before` the window's top, hand it to the store, and
 * keep going while the view is still in the band — a bounded number of times per user event.
 * *Fill from archive* shares the same single request slot.
 *
 * `L1-M9-W19` widens the slot (§6.3): every page carries the view's server filter; a context
 * window also pages `after` its bottom in the bottom band (D14); `kick` starts a filter window's
 * first page with a fresh allowance (D11); and `run` is the slot's entry for find steps and jumps.
 *
 * Invariant 5: one request per view, under W17's 40 s deadline; aborted on unmount, a store
 * change, pause and Clear View; at most `HISTORY_AUTO_PAGES` automatic pages per user event; a
 * failure disarms the trigger until the user asks again. Everything here lives in refs, never in
 * React state, and nothing loads on render or open (M9 DoD: the open path is unchanged), except
 * archive mode's kick (`L1-M9-W20` D6), which the viewer issues; archive mode also words its
 * notices without live (§6.6).
 */

import { useEffect, useLayoutEffect, useRef, type RefObject } from "react";

import type { HistoryFailure, HistoryFilter, HistoryOutcome, LogPageQuery } from "@/lib/api/logHistory";
import type { LogPage } from "@/lib/api/types";

import { historyPageLimit, type FillState, type LogStore, type Source } from "./logStore";

/** Invariant 5 (D24). The top band, in rows of the current pitch: an upward move inside it loads. */
export const HISTORY_TOP_BAND_ROWS = 20;

/** Invariant 5 (D24). The most pages loaded after one user event without another one. */
export const HISTORY_AUTO_PAGES = 4;

/** The page seam (D26): `fetchLogPage`, or a test's `fakePages().fetchPage`. */
export type FetchPage = (hostId: string, containerId: string, query: LogPageQuery, signal: AbortSignal) => Promise<HistoryOutcome<LogPage>>;

/** §6.6: the notice a failed load raises, and the action its Banner offers (none: Dismiss). */
export type HistoryNotice = { tone: "warn"; text: string; action?: "retry" | "restart" | "retry-step" };

/** `L1-M9-W19` D20: what this view has learned about the container's archive. */
export type ArchiveState = "on" | "off" | "unavailable";

// §6.7, Notices A–C, and `L1-M9-W19` §6.8's A′ for a filter window.
const NOTICE_UNAVAILABLE = "The log archive is unavailable, so older lines can't be loaded. Live lines are unaffected.";
const NOTICE_FILTER_UNAVAILABLE = "The log archive is unavailable, so the filter covers only the loaded lines. Live lines are unaffected.";
const NOTICE_FAILED = "Older lines could not be loaded.";
const NOTICE_STALE = "This container's history changed while you were reading. Start again from the latest lines.";
// `L1-M9-W20` §6.8: archive mode has no live lines to point to.
const NOTICE_ARCHIVE_UNAVAILABLE = "The log archive is unavailable, so this container's history can't be loaded.";
const NOTICE_ARCHIVE_FILTER_UNAVAILABLE = "The log archive is unavailable, so the filter covers only the loaded lines.";
const NOTICE_ARCHIVE_FAILED = "Archived lines could not be loaded.";

const ABORTED: HistoryOutcome<LogPage> = { ok: false, reason: "aborted", code: null };

type Direction = "older" | "newer";
type Flight = { kind: Direction | "run"; store: LogStore; controller: AbortController } | { kind: "fill"; store: LogStore; controller: AbortController; markerId: number; prior: FillState["state"] };
type Failed = { kind: Direction } | { kind: "fill"; markerId: number; prior: FillState["state"] };

/** Abort the one request in flight; an aborted fill goes back to the state it had (§6.6). */
function abortFlight(flight: RefObject<Flight | null>): void {
  const current = flight.current;
  if (current === null) return;
  flight.current = null;
  current.controller.abort();
  if (current.kind === "fill") current.store.setFill(current.markerId, current.prior);
}

type Args = {
  store: LogStore;
  /** The one source scroll-back reads; `undefined` turns it off (D19: combined or several sources). */
  source: Source | undefined;
  paused: boolean;
  version: number;
  fetchPage: FetchPage;
  scrollRef: RefObject<HTMLDivElement | null>;
  rowH: number;
  /** `L1-M9-W19` §6.6: spread into every page query (never `case`, never `chain`). */
  filter: HistoryFilter;
  /** `L1-M9-W19`: the window is a filter window, so an unavailable archive raises Notice A′. */
  filtered: boolean;
  onNotice: (notice: HistoryNotice) => void;
  /** `L1-M9-W19` D20: called on `ok`, `archive_disabled` and `archive_unavailable`. */
  onArchive: (state: ArchiveState) => void;
  /** `L1-M9-W20` D9: a removed container's archive-only view; picks the notice texts (§6.6). */
  archiveMode?: boolean;
};

export type ScrollBack = {
  /** `onScroll`'s report: a `scrollTop` that fell inside the top band, or rose inside the bottom band, is a user event. */
  onScroll: (scrollTop: number) => void;
  /** A wheel inside a band (`deltaY < 0` up, `> 0` down); it works when the content does not overflow. */
  onWheel: (deltaY: number) => void;
  /** Notice A/B's Try Again: re-arm and repeat what failed. */
  retry: () => void;
  /** One *Fill from archive* click on marker `markerId`, whose fill state is `prior`. */
  fill: (markerId: number, prior: FillState["state"]) => void;
  /** Clear View (D20): abort and re-arm. */
  reset: () => void;
  /** `L1-M9-W19` D11: `target`'s older page now, with a fresh allowance; held until `target` is this hook's store (§7 G7). */
  kick: (target: LogStore) => void;
  /** `L1-M9-W19` §6.3: one find or jump page in this slot, aborting what is in flight. Never rejects. */
  run: (query: LogPageQuery) => Promise<HistoryOutcome<LogPage>>;
};

export function useScrollBack({ store, source, paused, version, fetchPage, scrollRef, rowH, filter, filtered, onNotice, onArchive, archiveMode = false }: Args): ScrollBack {
  const flight = useRef<Flight | null>(null);
  const armed = useRef(true);
  const auto = useRef(0);
  const check = useRef<Direction | null>(null);
  const lastTop = useRef(0);
  const failed = useRef<Failed>({ kind: "older" });
  /** The store whose `[store]` effect has re-armed; a kick for any other store waits for it. */
  const armedFor = useRef<LogStore | null>(null);
  const heldKick = useRef<LogStore | null>(null);

  const band = HISTORY_TOP_BAND_ROWS * rowH;
  const inBand = (): boolean => (scrollRef.current?.scrollTop ?? Number.POSITIVE_INFINITY) < band;
  const inBottomBand = (): boolean => {
    const el = scrollRef.current;
    return el !== null && el.scrollHeight - el.scrollTop - el.clientHeight < band;
  };

  /** D14 and §6.6: every failure but `aborted` and `archive_disabled` disarms and says so. */
  const fail = (reason: HistoryFailure, what: Failed): void => {
    armed.current = false;
    failed.current = what;
    if (reason === "invalid_cursor") {
      store.historyStale();
      onNotice({ tone: "warn", text: NOTICE_STALE, action: "restart" });
    } else {
      const unavailable = archiveMode ? (filtered ? NOTICE_ARCHIVE_FILTER_UNAVAILABLE : NOTICE_ARCHIVE_UNAVAILABLE) : filtered ? NOTICE_FILTER_UNAVAILABLE : NOTICE_UNAVAILABLE;
      onNotice({ tone: "warn", text: reason === "archive_unavailable" ? unavailable : archiveMode ? NOTICE_ARCHIVE_FAILED : NOTICE_FAILED, action: "retry" });
    }
  };

  const settle = (outcome: HistoryOutcome<LogPage>, what: Failed, apply: (page: LogPage) => boolean): void => {
    if (outcome.ok) {
      onArchive("on");
      // A stale page (the edge moved meanwhile) is discarded; the next move asks again.
      if (apply(outcome.value) && what.kind !== "fill") check.current = what.kind;
    } else if (outcome.reason === "archive_disabled") {
      onArchive("off");
      if (what.kind === "fill") store.setFill(what.markerId, "off");
      else store.historyOff();
    } else {
      if (what.kind === "fill") store.setFill(what.markerId, what.prior);
      if (outcome.reason === "archive_unavailable") onArchive("unavailable");
      if (outcome.reason !== "aborted") fail(outcome.reason, what);
    }
  };

  /** One page in `dir`, or `false` when the slot is busy, disarmed, paused or has nothing to ask. */
  const start = (dir: Direction): boolean => {
    if (source === undefined || paused || flight.current !== null || !armed.current) return false;
    const older = dir === "older" ? store.olderRequest() : null;
    const newer = dir === "newer" ? store.newerRequest() : null;
    const cursor = older?.cursor ?? newer?.cursor;
    if (cursor === undefined) return false;
    const current: Flight = { kind: dir, store, controller: new AbortController() };
    flight.current = current;
    const query: LogPageQuery = { anchor: { mode: dir === "older" ? "before" : "after", cursor }, limit: historyPageLimit(store.bound), ...filter };
    void fetchPage(source.hostId, source.containerId, query, current.controller.signal).then((outcome) => {
      if (flight.current !== current) return;
      flight.current = null;
      settle(outcome, { kind: dir }, (page) => (older !== null ? store.prepend(page, older) : newer !== null && store.append(page, newer)));
    });
    return true;
  };

  const startFill = (markerId: number, prior: FillState["state"]): void => {
    if (source === undefined || paused || flight.current !== null) return;
    const req = store.fillRequest(markerId);
    if (req === null) return;
    const current: Flight = { kind: "fill", store, controller: new AbortController(), markerId, prior };
    flight.current = current;
    store.setFill(markerId, "loading");
    const query: LogPageQuery = { anchor: { mode: "after", cursor: req.cursor }, limit: historyPageLimit(store.bound) };
    void fetchPage(source.hostId, source.containerId, query, current.controller.signal).then((outcome) => {
      if (flight.current !== current) return;
      flight.current = null;
      settle(outcome, { kind: "fill", markerId, prior }, (page) => store.fill(page, req));
    });
  };

  /** D24: a user's move inside a band starts a load, and with it a fresh allowance shared by both directions. */
  const userMove = (dir: Direction): void => {
    if (start(dir)) auto.current = HISTORY_AUTO_PAGES;
  };

  const startKick = (): void => {
    armed.current = true;
    auto.current = HISTORY_AUTO_PAGES;
    start("older");
  };

  // A new store is a new window: nothing in flight survives it, and the trigger is armed again.
  // A kick held for this store runs now that it is armed (§7 G7: this effect runs after the caller's).
  useEffect(() => {
    armed.current = true;
    auto.current = 0;
    check.current = null;
    armedFor.current = store;
    if (heldKick.current === store && !paused) {
      heldKick.current = null;
      startKick();
    }
    return () => abortFlight(flight);
    // `paused` and `startKick` are read fresh from this render; only a new store re-arms.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [store]);

  // D7: pausing aborts the request in flight; `aborted` is silent. A kick held over a pause runs on resume.
  useEffect(() => {
    if (paused) {
      abortFlight(flight);
      check.current = null;
    } else if (heldKick.current === store && armedFor.current === store) {
      heldKick.current = null;
      startKick();
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [paused]);

  // D24: after an applied page has rendered — and the virtualizer has re-anchored — keep loading
  // while the view is still in the band it moved into, within the per-event allowance.
  useLayoutEffect(() => {
    const dir = check.current;
    if (dir === null) return;
    check.current = null;
    if (auto.current <= 0 || !(dir === "older" ? inBand() : inBottomBand())) return;
    auto.current--;
    start(dir);
    // `version` is the store's notification; the rest is read fresh from this render.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [version]);

  return {
    onScroll: (scrollTop) => {
      const fell = scrollTop < lastTop.current;
      const rose = scrollTop > lastTop.current;
      lastTop.current = scrollTop;
      if (fell && scrollTop < band) userMove("older");
      else if (rose && inBottomBand() && store.newerRequest() !== null) userMove("newer");
    },
    onWheel: (deltaY) => {
      if (deltaY < 0 && inBand()) userMove("older");
      else if (deltaY > 0 && inBottomBand() && store.newerRequest() !== null) userMove("newer");
    },
    retry: () => {
      armed.current = true;
      const what = failed.current;
      if (what.kind === "fill") startFill(what.markerId, what.prior);
      else userMove(what.kind);
    },
    fill: startFill,
    reset: () => {
      abortFlight(flight);
      armed.current = true;
      auto.current = 0;
      check.current = null;
      heldKick.current = null;
    },
    kick: (target) => {
      if (target === store && armedFor.current === store && !paused) startKick();
      else heldKick.current = target;
    },
    run: (query) => {
      // The caller ends a pause before a find step or a jump (D20); pausing later still aborts this.
      if (source === undefined) return Promise.resolve(ABORTED);
      abortFlight(flight);
      const current: Flight = { kind: "run", store, controller: new AbortController() };
      flight.current = current;
      return fetchPage(source.hostId, source.containerId, query, current.controller.signal).then((outcome) => {
        if (flight.current !== current) return ABORTED;
        flight.current = null;
        if (outcome.ok) onArchive("on");
        else if (outcome.reason === "archive_disabled") onArchive("off");
        else if (outcome.reason === "archive_unavailable") onArchive("unavailable");
        return outcome;
      });
    },
  };
}
