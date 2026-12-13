import { containerView, type ContainerView } from "@/features/containers/view";
import { hostsFromBody } from "@/lib/api/hosts";
import type { Host } from "@/lib/api/types";

/**
 * The fleet's two REST reads (`L1-M4-W01` D7), both through **same-origin** relays, never
 * `BACKEND_ORIGIN` (invariant 2, D-42). No `"use client"` directive. `fetchContainerView` moved
 * here from `features/hosts/LiveContainers.tsx` (D18): the provider needs it, and that module now
 * imports this one. Each runs only on a join or a server-ended subscription — nothing polls.
 */

/** Invariant 5: a reconcile fetch is bounded like the token fetch (`token.ts`). */
export const RECONCILE_TIMEOUT_MS = 10_000;

/**
 * One host's inventory snapshot. The status and body map through the same pure `containerView`
 * the server render uses. A rejection (network, timeout) propagates; the caller leaves the view
 * unchanged.
 */
export async function fetchContainerView(hostId: string): Promise<ContainerView> {
  const response = await fetch("/api/hosts/" + encodeURIComponent(hostId) + "/containers", {
    credentials: "same-origin",
    cache: "no-store",
    signal: AbortSignal.timeout(RECONCILE_TIMEOUT_MS),
  });
  let body: unknown = null;
  try {
    body = await response.json();
  } catch {
    body = null;
  }
  return containerView(response.status, body);
}

/**
 * The viewable host list with its six status fields, through the NATS-free `/api/hosts` relay.
 * `null` for any non-200, an unparsable body or no `hosts` array, so only a successful list ever
 * changes membership — a 401 or a 5xx never empties the fleet. A network failure or timeout
 * rejects; the caller treats it as `null`.
 */
export async function fetchHosts(): Promise<Host[] | null> {
  const response = await fetch("/api/hosts", {
    credentials: "same-origin",
    cache: "no-store",
    signal: AbortSignal.timeout(RECONCILE_TIMEOUT_MS),
  });
  if (response.status !== 200) return null;
  let body: unknown;
  try {
    body = await response.json();
  } catch {
    return null;
  }
  return hostsFromBody(body);
}
