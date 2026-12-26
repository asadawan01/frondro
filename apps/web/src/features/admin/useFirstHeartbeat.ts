"use client";

/**
 * The wait for a new host's first heartbeat (`L2-M5-W23` §6.5, D9–D13). It reads one source,
 * `GET /api/hosts`, which needs neither NATS nor the issuer: the host's entry there means
 * *enrolled*, and a status of `online` or `degraded` there means *heartbeat received*.
 *
 * Bounded (invariant 5): it reads only while `active`, at once and then `WAIT_INTERVAL_MS` after the
 * previous read **ended**, never two at a time, not while the page is hidden, and at most
 * `WAIT_MAX_READS` times a run. The fleet provider still polls nothing; this is the one timer, and
 * it exists only while the sheet's third step is on screen.
 */

import { useCallback, useEffect, useRef, useState } from "react";

import type { Host } from "@/lib/api/types";
import { fetchHosts } from "@/lib/fleet/rest";

/** The registry's own reload interval: a faster read would learn nothing. */
export const WAIT_INTERVAL_MS = 5_000;
/** One visible hour. A forgotten tab must not read for days. */
export const WAIT_MAX_READS = 720;

export type Wait = {
  /** Only ever moves forward. */
  phase: "waiting" | "enrolled" | "reporting";
  /** The last sight of the host. */
  host: Host | null;
  /** The last read failed; the next one runs as usual. */
  unreadable: boolean;
  /** `WAIT_MAX_READS` reached. */
  stopped: boolean;
  checkAgain: () => void;
};

type Args = {
  hostId: string;
  /** When the token was made. An older heartbeat is a removed host's, under the same id (D12). */
  sinceMs: number;
  active: boolean;
  /** Each runs once. A read that sees both moments runs both, in this order. */
  onEnrolled: () => void;
  onReporting: () => void;
};

function reports(host: Host, sinceMs: number): boolean {
  return (host.status === "online" || host.status === "degraded") && host.lastSeenAt !== null && Date.parse(host.lastSeenAt) >= sinceMs;
}

export function useFirstHeartbeat({ hostId, sinceMs, active, onEnrolled, onReporting }: Args): Wait {
  const [phase, setPhase] = useState<Wait["phase"]>("waiting");
  const [host, setHost] = useState<Host | null>(null);
  const [unreadable, setUnreadable] = useState(false);
  const [stopped, setStopped] = useState(false);

  const callbacks = useRef({ onEnrolled, onReporting });
  useEffect(() => {
    callbacks.current = { onEnrolled, onReporting };
  });
  const reads = useRef(0);
  const enrolled = useRef(false);
  /** The read on its way, kept across `active`: a quick switch away and back must not open a second one. */
  const open = useRef<Promise<Host[] | null> | null>(null);

  const running = active && !stopped && phase !== "reporting";
  useEffect(() => {
    if (!running) return;
    let alive = true;
    let busy = false;
    let timer: number | undefined;

    const read = async (): Promise<void> => {
      window.clearTimeout(timer);
      if (busy) return;
      busy = true;
      while (open.current !== null) await open.current;
      if (!alive || document.hidden) {
        busy = false;
        return;
      }
      reads.current += 1;
      const answer = fetchHosts().catch(() => null);
      open.current = answer;
      const hosts = await answer;
      open.current = null;
      busy = false;
      if (!alive) return;

      setUnreadable(hosts === null);
      const seen = hosts?.find((candidate) => candidate.hostId === hostId);
      if (seen !== undefined) {
        setHost(seen);
        const reporting = reports(seen, sinceMs);
        setPhase(reporting ? "reporting" : "enrolled");
        if (!enrolled.current) {
          enrolled.current = true;
          callbacks.current.onEnrolled();
        }
        if (reporting) {
          callbacks.current.onReporting();
          return;
        }
      }
      if (reads.current >= WAIT_MAX_READS) {
        setStopped(true);
        return;
      }
      timer = window.setTimeout(() => void read(), WAIT_INTERVAL_MS);
    };

    const onVisibility = (): void => {
      if (!document.hidden) void read();
    };
    document.addEventListener("visibilitychange", onVisibility);
    void read();
    return () => {
      alive = false;
      window.clearTimeout(timer);
      document.removeEventListener("visibilitychange", onVisibility);
    };
  }, [running, hostId, sinceMs]);

  const checkAgain = useCallback(() => {
    reads.current = 0;
    setStopped(false);
  }, []);

  return { phase, host, unreadable, stopped, checkAgain };
}
