/**
 * One host's Docker engine facts for the Overview's card (`L1-M4-W03` D1, scope §3.5.3): the
 * `docker` object of `GET /api/v1/hosts/{hostId}`, which only the detail route carries — the list
 * makes no NATS request (scope §3.4.3).
 *
 * **Browser-only.** It never imports `./backend`: the browser reaches the backend only through the
 * same-origin `app/api/hosts/[hostId]` relay, so `BACKEND_ORIGIN` and the session cookie never
 * enter a client bundle (invariant 2). No `"use client"` directive — it is pure. The caller fetches
 * on mount and on a status change only; nothing here sets a timer (nothing polls).
 */

import type { HostDocker } from "./types";

/** Invariant 5: the browser's bound on one host-detail read, matching `RECONCILE_TIMEOUT_MS`. */
export const HOST_DETAIL_TIMEOUT_MS = 10_000;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

const isCount = (value: unknown): value is number => typeof value === "number" && Number.isInteger(value) && value >= 0;
const stringOr = (value: unknown): string => (typeof value === "string" ? value : "");

/**
 * Total narrowing of a 200 body to its `docker` object, or `null`. Never throws. `engineVersion`
 * must be a string and every count a finite integer ≥ 0; `os` and `architecture` default to "".
 */
export function hostDockerFromBody(body: unknown): HostDocker | null {
  if (!isRecord(body) || !isRecord(body.host) || !isRecord(body.host.docker)) return null;
  const { engineVersion, os, architecture, containersTotal, containersRunning, containersPaused, containersStopped } = body.host.docker;
  if (typeof engineVersion !== "string") return null;
  if (!isCount(containersTotal) || !isCount(containersRunning) || !isCount(containersPaused) || !isCount(containersStopped)) return null;
  return { engineVersion, os: stringOr(os), architecture: stringOr(architecture), containersTotal, containersRunning, containersPaused, containersStopped };
}

/**
 * `GET /api/hosts/{hostId}` through the same-origin relay. `null` for any non-200 (an offline
 * host's 503, a 404, a 401) or a body that does not narrow. A network failure or the timeout
 * rejects; the caller keeps its previous answer (D1).
 */
export async function fetchHostDocker(hostId: string): Promise<HostDocker | null> {
  const response = await fetch("/api/hosts/" + encodeURIComponent(hostId), {
    credentials: "same-origin",
    cache: "no-store",
    signal: AbortSignal.timeout(HOST_DETAIL_TIMEOUT_MS),
  });
  if (response.status !== 200) return null;
  let body: unknown;
  try {
    body = await response.json();
  } catch {
    return null;
  }
  return hostDockerFromBody(body);
}
