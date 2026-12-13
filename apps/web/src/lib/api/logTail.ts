/**
 * The browser's one-shot log tail (`MVP-M5-W13`, 🔶9 option (a)): every log view open asks the
 * same-origin relay for the container's last N Docker lines, and the join merges them in front of
 * the live stream.
 *
 * **Browser-only.** It never imports `./backend`: the browser reaches the backend only through
 * `app/api/**` relays, so `BACKEND_ORIGIN` and the session cookie never enter a client bundle
 * (invariant 2). The path is relative. Its one query key is `lines`, the viewer's Settings →
 * Initial tail choice (🔶10, `MVP-M6-W14`); with no valid choice it sends none and the agent's
 * `DEFAULT_TAIL_LINES` applies. `until` is never sent: it would only shrink the reply
 * (`MVP-M5-B14` R3, `MVP-M5-W13` D17).
 */

import type { Prefs } from "@/lib/store";
import { parseTimestampNanos } from "@/lib/timestamp";

import { ErrorCode, type LogTailEntry, type LogTailResponse } from "./types";

/**
 * Invariant 5. One deadline over every attempt and every retry delay. A compile-time constant,
 * not an env key. It sits above the relay's own 10 s (`backend.ts:18`), so the relay answers
 * first and this is the backstop (D8).
 */
export const TAIL_FETCH_DEADLINE_MS = 15_000;

/**
 * Invariant 5. At most two retries, and only for `503 {"error":"busy"}` (D11): a busy agent tail
 * slot frees quickly (`MVP-M5-A14` D1). Each delay is jittered by [0.5, 1.5).
 */
export const TAIL_BUSY_RETRY_DELAYS_MS: readonly number[] = [250, 1_000];

export type BackfillFailure = "busy" | "unavailable" | "timeout" | "aborted" | "overflow";

export type BackfillOutcome = { ok: true; entries: LogTailEntry[]; truncated: boolean; until: string } | { ok: false; reason: BackfillFailure };

/** The four Initial tail sizes (arch §42); the only values that ever leave as `lines`. */
export const TAIL_LINE_CHOICES: readonly Prefs["tailLines"][] = [100, 500, 1000, 5000];

/**
 * The one seam that maps a stored `tailLines` to the query (`MVP-M6-W14` D3, the D-62 pattern):
 * one of the four choices sends `?lines=N`; anything else — a hand-edited or stale preference —
 * sends no query, so the agent's default applies. The stored value is never rewritten.
 */
export function tailRelayPath(hostId: string, containerId: string, lines?: number): string {
  const path = `/api/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs/tail`;
  return (TAIL_LINE_CHOICES as readonly unknown[]).includes(lines) ? `${path}?lines=${String(lines)}` : path;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function asTailEntry(value: unknown): LogTailEntry | null {
  if (!isRecord(value)) return null;
  const { timestamp, stream, message, dataTruncated } = value;
  if (typeof timestamp !== "string" || typeof message !== "string") return null;
  if (stream !== "stdout" && stream !== "stderr") return null;
  if (dataTruncated !== undefined && typeof dataTruncated !== "boolean") return null;
  return { timestamp, stream, message, dataTruncated: dataTruncated ?? false };
}

/**
 * Narrow a 200 body to a tail, or `null`. Total, never throws, like `asLogBatch`: a bad entry is
 * dropped, while a bad `entries`, `truncated` or `until` rejects the whole body.
 */
export function asLogTail(body: unknown): LogTailResponse | null {
  if (!isRecord(body)) return null;
  const { version, entries, truncated, until } = body;
  if (!Array.isArray(entries) || typeof truncated !== "boolean" || typeof until !== "string") return null;
  const untilNs = parseTimestampNanos(until);
  if (untilNs === null || untilNs <= 0n) return null;
  const accepted: LogTailEntry[] = [];
  for (const entry of entries) {
    const parsed = asTailEntry(entry);
    if (parsed !== null) accepted.push(parsed);
  }
  return { version: typeof version === "number" ? version : 0, entries: accepted, truncated, until };
}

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

/**
 * Fetch one tail for the join. **Never rejects**: every failure is an outcome, because a failed
 * backfill must never stall live output (the card).
 *
 * The caller's signal is checked before the deadline's: an abort surfaces as a `DOMException`,
 * which is not an `Error` in jsdom (`token.ts:52-58`), so the cause is read off the signals.
 */
export async function fetchLogTail(hostId: string, containerId: string, signal: AbortSignal, lines: number, opts: { retryDelaysMs?: readonly number[]; deadlineMs?: number } = {}): Promise<BackfillOutcome> {
  const delays = opts.retryDelaysMs ?? TAIL_BUSY_RETRY_DELAYS_MS;
  const deadline = AbortSignal.timeout(opts.deadlineMs ?? TAIL_FETCH_DEADLINE_MS);
  const bounded = AbortSignal.any([signal, deadline]);
  const cut = (): BackfillOutcome => ({ ok: false, reason: signal.aborted ? "aborted" : "timeout" });

  for (let attempt = 0; ; attempt++) {
    if (bounded.aborted) return cut();
    let status: number;
    let body: unknown = null;
    try {
      const response = await fetch(tailRelayPath(hostId, containerId, lines), { credentials: "same-origin", cache: "no-store", signal: bounded });
      status = response.status;
      if (status === 200 || status === 503) body = await response.json();
    } catch {
      if (bounded.aborted) return cut();
      return { ok: false, reason: "unavailable" };
    }
    if (status === 200) {
      const tail = asLogTail(body);
      return tail === null ? { ok: false, reason: "unavailable" } : { ok: true, entries: tail.entries, truncated: tail.truncated, until: tail.until };
    }
    if (status !== 503 || !isRecord(body) || body.error !== ErrorCode.Busy) return { ok: false, reason: "unavailable" };
    const delay = delays[attempt];
    if (delay === undefined) return { ok: false, reason: "busy" };
    if (!(await wait(delay * (0.5 + Math.random()), bounded))) return cut();
  }
}
