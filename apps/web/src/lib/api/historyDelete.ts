/**
 * The browser's two calls to the admin history-delete relay (`L1-M9-B28` §6.6, D2; 🔶22 choice 9a),
 * for the archive-mode container page's admin action.
 *
 * **Browser-only.** It never imports `./backend` or `./relay`: the browser reaches the backend only
 * through the same-origin `app/api/admin/**` relays, so `BACKEND_ORIGIN` and the session cookie
 * never enter a client bundle (invariant 2). Each call is bounded by one deadline above the relay's
 * (D14, invariant 5) and **never throws**: each failure is an outcome. Nothing is logged.
 */

import { RESPONSE_VERSION } from "./types";

/** D14: above the relay's `REQUEST_TIMEOUT_MS` (10 s), which is above the backend's 8 s budget. Not an env key. */
export const HISTORY_DELETE_FETCH_DEADLINE_MS = 15_000;

/** `active`: a store delete task naming this container is queued or running; `none`: no such task (D2). */
export type DeletionState = "active" | "none";

/**
 * `code` is the body's `error` string, else `"timeout"`, `"unavailable"` (no response),
 * `"bad_body"` (a 2xx that does not narrow) or `"unknown"`. `status` is 0 when no response arrived.
 */
export type HistoryDeleteFailure = { ok: false; status: number; code: string };
export type HistoryDeleteOutcome = { ok: true; value: DeletionState } | HistoryDeleteFailure;

/** `/api/admin/hosts/{hostId}/containers/{containerId}/logs`, each id one encoded segment. */
export function historyDeleteRelayPath(hostId: string, containerId: string): string {
  return `/api/admin/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs`;
}

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);

/** A 2xx narrows only to `{version: 1, state: "active" | "none"}`. */
function asState(body: unknown): DeletionState | null {
  if (!isRecord(body) || body.version !== RESPONSE_VERSION) return null;
  return body.state === "active" || body.state === "none" ? body.state : null;
}

/** One relay call, `mcpTokens.ts`'s `call` shape. An abort's cause is read off the deadline's signal. */
async function call(method: "GET" | "DELETE", hostId: string, containerId: string, signal: AbortSignal | undefined): Promise<HistoryDeleteOutcome> {
  const deadline = AbortSignal.timeout(HISTORY_DELETE_FETCH_DEADLINE_MS);
  const init: RequestInit = { method, credentials: "same-origin", cache: "no-store", signal: AbortSignal.any(signal === undefined ? [deadline] : [signal, deadline]) };
  const lost = (): HistoryDeleteFailure => ({ ok: false, status: 0, code: deadline.aborted ? "timeout" : "unavailable" });

  let response: Response;
  try {
    response = await fetch(historyDeleteRelayPath(hostId, containerId), init);
  } catch {
    return lost();
  }

  let body: unknown;
  try {
    body = await response.json();
  } catch {
    if (deadline.aborted) return lost();
    return { ok: false, status: response.status, code: response.ok ? "bad_body" : "unknown" };
  }
  if (response.ok) {
    const value = asState(body);
    return value === null ? { ok: false, status: response.status, code: "bad_body" } : { ok: true, value };
  }
  const code = isRecord(body) && typeof body.error === "string" && body.error !== "" ? body.error : "unknown";
  return { ok: false, status: response.status, code };
}

/** `DELETE` → 202 `{version: 1, state: "active"}`: the store has queued the delete task. */
export function deleteContainerHistory(hostId: string, containerId: string, signal?: AbortSignal): Promise<HistoryDeleteOutcome> {
  return call("DELETE", hostId, containerId, signal);
}

/** `GET` → 200 `{version: 1, state}`: whether a delete task naming this container is still active. */
export function readHistoryDeletion(hostId: string, containerId: string, signal?: AbortSignal): Promise<HistoryDeleteOutcome> {
  return call("GET", hostId, containerId, signal);
}
