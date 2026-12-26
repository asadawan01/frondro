"use client";

/**
 * The one bounded read loop of the host sheets' waits (`L2-M5-W23` D10, `L2-M5-W24` D30, D-421),
 * without knowledge of what is read.
 *
 * Bounded (invariant 5): it reads only while `active`, at once and then `WAIT_INTERVAL_MS` after the
 * previous read **ended**, never two at a time, not while the page is hidden, and at most
 * `WAIT_MAX_READS` times a run. `onAnswer` ends it for good.
 */

import { useCallback, useEffect, useRef, useState } from "react";

/** The registry's own reload interval: a faster read would learn nothing. */
export const WAIT_INTERVAL_MS = 5_000;
/** One visible hour. A forgotten tab must not read for days. */
export const WAIT_MAX_READS = 720;

type Args<T> = {
  active: boolean;
  /** `null` = unreadable; the next read runs as usual. Must not reject. */
  read: () => Promise<T | null>;
  /** `true` ends the reading for good. */
  onAnswer: (answer: T) => boolean;
};

export type BoundedReads = {
  /** The last read failed; the next one runs as usual. */
  unreadable: boolean;
  /** `WAIT_MAX_READS` reached. */
  stopped: boolean;
  checkAgain: () => void;
};

export function useBoundedReads<T>({ active, read, onAnswer }: Args<T>): BoundedReads {
  const [unreadable, setUnreadable] = useState(false);
  const [stopped, setStopped] = useState(false);
  const [ended, setEnded] = useState(false);

  const latest = useRef({ read, onAnswer });
  useEffect(() => {
    latest.current = { read, onAnswer };
  });
  const reads = useRef(0);
  /** The read on its way, kept across `active`: a quick switch away and back must not open a second one. */
  const open = useRef<Promise<T | null> | null>(null);

  const running = active && !stopped && !ended;
  useEffect(() => {
    if (!running) return;
    let alive = true;
    let busy = false;
    let timer: number | undefined;

    const next = async (): Promise<void> => {
      window.clearTimeout(timer);
      if (busy) return;
      busy = true;
      while (open.current !== null) await open.current;
      if (!alive || document.hidden) {
        busy = false;
        return;
      }
      reads.current += 1;
      const pending = latest.current.read();
      open.current = pending;
      const answer = await pending;
      open.current = null;
      busy = false;
      if (!alive) return;

      setUnreadable(answer === null);
      if (answer !== null && latest.current.onAnswer(answer)) {
        setEnded(true);
        return;
      }
      if (reads.current >= WAIT_MAX_READS) {
        setStopped(true);
        return;
      }
      timer = window.setTimeout(() => void next(), WAIT_INTERVAL_MS);
    };

    const onVisibility = (): void => {
      if (!document.hidden) void next();
    };
    document.addEventListener("visibilitychange", onVisibility);
    void next();
    return () => {
      alive = false;
      window.clearTimeout(timer);
      document.removeEventListener("visibilitychange", onVisibility);
    };
  }, [running]);

  const checkAgain = useCallback(() => {
    reads.current = 0;
    setStopped(false);
  }, []);

  return { unreadable, stopped, checkAgain };
}
