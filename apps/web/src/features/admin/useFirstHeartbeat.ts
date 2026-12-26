"use client";

/**
 * The wait for a new host's first heartbeat (`L2-M5-W23` §6.5, D9–D13). It reads one source,
 * `GET /api/hosts`, which needs neither NATS nor the issuer: the host's entry there means
 * *enrolled*, and a status of `online` or `degraded` there means *heartbeat received*.
 *
 * `useBoundedReads` bounds it (invariant 5). The fleet provider still polls nothing, and this wait
 * exists only while the sheet's third step is on screen.
 */

import { useEffect, useRef, useState } from "react";

import type { Host } from "@/lib/api/types";
import { fetchHosts } from "@/lib/fleet/rest";

import { useBoundedReads, type BoundedReads } from "./useBoundedReads";

export { WAIT_INTERVAL_MS, WAIT_MAX_READS } from "./useBoundedReads";

export type Wait = {
  /** Only ever moves forward. */
  phase: "waiting" | "enrolled" | "reporting";
  /** The last sight of the host. */
  host: Host | null;
} & BoundedReads;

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

const readHosts = (): Promise<Host[] | null> => fetchHosts().catch(() => null);

export function useFirstHeartbeat({ hostId, sinceMs, active, onEnrolled, onReporting }: Args): Wait {
  const [phase, setPhase] = useState<Wait["phase"]>("waiting");
  const [host, setHost] = useState<Host | null>(null);

  const callbacks = useRef({ onEnrolled, onReporting });
  useEffect(() => {
    callbacks.current = { onEnrolled, onReporting };
  });
  const enrolled = useRef(false);

  const reads = useBoundedReads<Host[]>({
    active,
    read: readHosts,
    onAnswer: (hosts) => {
      const seen = hosts.find((candidate) => candidate.hostId === hostId);
      if (seen === undefined) return false;
      setHost(seen);
      const reporting = reports(seen, sinceMs);
      setPhase(reporting ? "reporting" : "enrolled");
      if (!enrolled.current) {
        enrolled.current = true;
        callbacks.current.onEnrolled();
      }
      if (reporting) callbacks.current.onReporting();
      return reporting;
    },
  });

  return { phase, host, ...reads };
}
