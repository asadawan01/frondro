/**
 * The browser's metrics-history client (`L2-M2-W01` §6.2, 🔶8): one container's CPU, memory and
 * network over a past range, read from `L2-M2-B05`'s `GET …/stats/history` through the same-origin
 * relay, and narrowed into the chart's epoch-ms model (D13). `L2-M2-W02` mounts it.
 *
 * **Browser-only.** It never imports `./backend`: the browser reaches the backend only through the
 * `app/api/**` relays, so `BACKEND_ORIGIN` and the session cookie never enter a client bundle
 * (invariant 2). The path is relative. Each call sends only what the caller gave (D24), never
 * pre-validates — the backend's 400 is `invalid_request` — and never rejects: every failure is a
 * typed outcome (D15). The `logHistory.ts` pattern (`L1-M9-W17`).
 */

import { parseTimestampNanos } from "@/lib/timestamp";

import { ErrorCode, type AvgMaxColumns, type MetricsColumn, type StatsHistory, type StatsHistorySegment } from "./types";

/** Invariant 5 (D5). One deadline over every attempt and the retry wait; above the relay's 35 s `HISTORY_TIMEOUT_MS`, so the relay answers first. Not an env key. */
export const STATS_HISTORY_FETCH_DEADLINE_MS = 40_000;

/** D7 — B05 H1: `503 busy` is retried once and nothing else is; jittered by [0.5, 1.5). */
export const STATS_HISTORY_BUSY_RETRY_DELAYS_MS: readonly number[] = [500];

export type StatsHistoryQuery = { from: string; to?: string; points?: number };

export type StatsHistoryFailure =
  | "metrics_disabled"
  | "metrics_unavailable"
  | "busy"
  | "invalid_request"
  | "host_not_found"
  | "denied"
  | "unavailable"
  | "timeout"
  | "aborted";

/** `code` is the body's `error`, or `null` when there was none to read. */
export type StatsHistoryOutcome = { ok: true; value: StatsHistory } | { ok: false; reason: StatsHistoryFailure; code: string | null };

/** Both ids encoded; the query is appended by `fetchStatsHistory`. */
export function statsHistoryRelayPath(hostId: string, containerId: string): string {
  return `/api/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/stats/history`;
}

// ---- the narrower: total, never throws (D14). A bad envelope is `null`; a bad element in an aligned column is a gap.

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/** A UTC RFC3339Nano instant as epoch ms, or `null`. Steps are whole seconds (B05 D21), so ms is lossless. */
function instantMs(value: unknown): number | null {
  if (typeof value !== "string") return null;
  const ns = parseTimestampNanos(value);
  return ns === null ? null : Number(ns / 1_000_000n);
}

const isStep = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value > 0;

/** An array of exactly `length` elements, each a finite number or `null` (a bad element reads as a gap); else `null`. */
function asColumn(value: unknown, length: number): MetricsColumn | null {
  if (!Array.isArray(value) || value.length !== length) return null;
  return value.map((v: unknown) => (typeof v === "number" && Number.isFinite(v) ? v : null));
}

function asAvgMax(value: unknown, length: number): AvgMaxColumns | null {
  if (!isRecord(value)) return null;
  const avg = asColumn(value.avg, length);
  const max = asColumn(value.max, length);
  return avg === null || max === null ? null : { avg, max };
}

/** A segment with a bad `from`/`to`/`stepSeconds` or an unknown tier is dropped; an unknown status reads `unavailable`. */
function asSegment(value: unknown): StatsHistorySegment | null {
  if (!isRecord(value)) return null;
  const from = instantMs(value.from);
  const to = instantMs(value.to);
  const { stepSeconds, tier, status } = value;
  if (from === null || to === null || !isStep(stepSeconds) || (tier !== "raw" && tier !== "rollup")) return null;
  return { from, to, stepSeconds, tier, status: status === "ok" ? "ok" : "unavailable" };
}

/** D13/D14: narrow a 200 body (`api/statshistory.go:174-200`) to the epoch-ms model, or `null`. Total, never throws. */
export function asStatsHistory(body: unknown): StatsHistory | null {
  if (!isRecord(body)) return null;
  const { version, stepSeconds, segments, times: wireTimes } = body;
  if (!isStep(stepSeconds) || !Array.isArray(wireTimes) || wireTimes.length === 0 || !Array.isArray(segments)) return null;
  const from = instantMs(body.from);
  const to = instantMs(body.to);
  if (from === null || to === null) return null;

  const times: number[] = [];
  for (const value of wireTimes as unknown[]) {
    const t = instantMs(value);
    const previous = times[times.length - 1];
    if (t === null || (previous !== undefined && t <= previous)) return null;
    times.push(t);
  }

  const n = times.length;
  const cpuPercent = asAvgMax(body.cpuPercent, n);
  const memoryBytes = asAvgMax(body.memoryBytes, n);
  const memoryLimitBytes = asColumn(body.memoryLimitBytes, n);
  const networkRxBytesPerSecond = asColumn(body.networkRxBytesPerSecond, n);
  const networkTxBytesPerSecond = asColumn(body.networkTxBytesPerSecond, n);
  const onlineCpus = asColumn(body.onlineCpus, n);
  if (cpuPercent === null || memoryBytes === null || memoryLimitBytes === null || networkRxBytesPerSecond === null || networkTxBytesPerSecond === null || onlineCpus === null) return null;

  const accepted: StatsHistorySegment[] = [];
  for (const value of segments) {
    const segment = asSegment(value);
    if (segment !== null) accepted.push(segment);
  }

  return {
    version: typeof version === "number" ? version : 0,
    from,
    to,
    stepSeconds,
    segments: accepted,
    times,
    cpuPercent,
    memoryBytes,
    memoryLimitBytes,
    networkRxBytesPerSecond,
    networkTxBytesPerSecond,
    onlineCpus,
  };
}

// ---- the fetch loop

/** Resolves `true` after `ms`, or `false` as soon as `signal` aborts. */
function wait(ms: number, signal: AbortSignal): Promise<boolean> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve(false);
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve(false);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve(true);
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/** D15: a non-200, non-busy (status, `error`) pair to its reason. A pair the table does not name is `unavailable`. */
function failureFor(status: number, code: string | null): StatsHistoryFailure {
  if (status === 400) return "invalid_request";
  if ((status === 401 && code === ErrorCode.Unauthenticated) || (status === 403 && code === ErrorCode.Forbidden)) return "denied";
  if (status === 404 && code === ErrorCode.MetricsDisabled) return "metrics_disabled";
  if (status === 404 && code === ErrorCode.HostNotFound) return "host_not_found";
  if (status === 503 && code === ErrorCode.MetricsUnavailable) return "metrics_unavailable";
  return "unavailable";
}

/**
 * One history read: `from`, then `to` and `points` only when given (D24). **Never rejects.** One
 * deadline covers every attempt and the busy wait (D5); only `503 busy` is retried (D7). The
 * caller's signal is checked before the deadline's: an abort is a `DOMException`, which is not an
 * `Error` in jsdom, so the cause is read off the signals.
 */
export async function fetchStatsHistory(
  hostId: string,
  containerId: string,
  query: StatsHistoryQuery,
  signal: AbortSignal,
  opts: { retryDelaysMs?: readonly number[]; deadlineMs?: number } = {},
): Promise<StatsHistoryOutcome> {
  const params = new URLSearchParams();
  params.append("from", query.from);
  if (query.to !== undefined) params.append("to", query.to);
  if (query.points !== undefined) params.append("points", String(query.points));
  const path = `${statsHistoryRelayPath(hostId, containerId)}?${params.toString()}`;

  const delays = opts.retryDelaysMs ?? STATS_HISTORY_BUSY_RETRY_DELAYS_MS;
  const bounded = AbortSignal.any([signal, AbortSignal.timeout(opts.deadlineMs ?? STATS_HISTORY_FETCH_DEADLINE_MS)]);
  const cut = (): StatsHistoryOutcome => ({ ok: false, reason: signal.aborted ? "aborted" : "timeout", code: null });

  for (let attempt = 0; ; attempt++) {
    if (bounded.aborted) return cut();
    let status: number;
    let text: string;
    try {
      const response = await fetch(path, { credentials: "same-origin", cache: "no-store", signal: bounded });
      status = response.status;
      text = await response.text();
    } catch {
      if (bounded.aborted) return cut();
      return { ok: false, reason: "unavailable", code: null };
    }
    let body: unknown = null;
    try {
      body = JSON.parse(text);
    } catch {
      // A body that is not JSON carries no code: a 200 then fails to narrow, anything else is `unavailable`.
    }
    if (status === 200) {
      const value = asStatsHistory(body);
      return value === null ? { ok: false, reason: "unavailable", code: null } : { ok: true, value };
    }
    const code = isRecord(body) && typeof body.error === "string" ? body.error : null;
    if (status !== 503 || code !== ErrorCode.Busy) return { ok: false, reason: failureFor(status, code), code };
    const delay = delays[attempt];
    if (delay === undefined) return { ok: false, reason: "busy", code };
    if (!(await wait(delay * (0.5 + Math.random()), bounded))) return cut();
  }
}
