import { asArchivedContainers } from "@/lib/api/logHistory";
import type { ApiError, ArchivedContainer, Container, ContainersResponse } from "@/lib/api/types";
import { ErrorCode, HOST_STATUS_DEGRADED, HOST_STATUS_OFFLINE } from "@/lib/api/types";

/**
 * The terminal states of the container view (D13), and the pure function that decides which
 * one an upstream response is.
 *
 * **This module deliberately carries no `"use client"` directive.** `containerView` is pure —
 * no hooks, no DOM, no React — and the server components at `app/(app)/hosts/[hostId]/layout.tsx`
 * and the container route *call* it to pick a state before handing plain props to the Client
 * Component. A function exported from a `"use client"` module cannot be invoked on the server:
 * React replaces it with a client reference and the call throws at request time
 * ("Attempted to call containerView() from the server"). Keeping the decision here and the
 * markup in `features/hosts/HostLayout.tsx` is what makes D1's "pages stay thin, components take
 * plain props" split actually work across the boundary.
 *
 * Found by the MVP-M2-W01 M1 drill, 2026-09-17: `pnpm build` leaves both `hosts` routes
 * dynamic, so the offending path never executed at build time, and the jsdom suite has no
 * server/client boundary to violate — only a real request surfaced it.
 */
export type ContainerView =
  | { kind: "list"; containers: Container[] }
  | { kind: "empty" }
  | { kind: "degraded"; hostId: string }
  /** The gate refused a derived-offline host unasked (`L1-M2-B07`); `L1-M4-W05` D13. */
  | { kind: "offline"; hostId: string }
  | { kind: "not_found" }
  | { kind: "error"; code: string };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/**
 * Map one upstream response onto a terminal state.
 *
 * The degraded and offline states are keyed off the **body**, not the status alone: `503` with
 * `error: "host_unavailable"` **and** `hostStatus` `"degraded"` or `"offline"` — the only body
 * that carries `hostId`/`hostStatus` (`api/errors.go:31-48`). Keying off 503 alone would also
 * swallow an unrelated future 503 and lose the `host_not_found` distinction. The `hostStatus`
 * is a per-request outcome: it picks the kind, and is never shown as the host's status (W05 D4).
 */
export function containerView(status: number, body: unknown): ContainerView {
  if (status === 200 && isRecord(body) && Array.isArray((body as ContainersResponse).containers)) {
    const containers = (body as ContainersResponse).containers;
    return containers.length === 0 ? { kind: "empty" } : { kind: "list", containers };
  }
  const error = isRecord(body) ? (body as ApiError) : undefined;
  if (status === 503 && error?.error === ErrorCode.HostUnavailable) {
    if (error.hostStatus === HOST_STATUS_DEGRADED) return { kind: "degraded", hostId: error.hostId ?? "" };
    if (error.hostStatus === HOST_STATUS_OFFLINE) return { kind: "offline", hostId: error.hostId ?? "" };
  }
  if (status === 404 && error?.error === ErrorCode.HostNotFound) {
    return { kind: "not_found" };
  }
  return { kind: "error", code: error?.error ?? ErrorCode.BadGateway };
}

/**
 * `L1-M9-W20` D2: the archived record for `containerId` in an `archived-containers` answer, when it
 * is marked removed (`removedAt != null`, B26 H4), else `null`. Pure and total: a non-200, a body
 * that does not narrow, no such id or a live record are all `null` — the route then behaves as
 * before 🔶22. `asArchivedContainers` is pure and server-safe (`logHistory.ts` imports no backend).
 */
export function removedRecord(status: number, body: unknown, containerId: string): ArchivedContainer | null {
  if (status !== 200) return null;
  const record = asArchivedContainers(body)?.find((candidate) => candidate.id === containerId);
  return record !== undefined && record.removedAt !== null ? record : null;
}
