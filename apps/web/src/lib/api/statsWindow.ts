/**
 * The browser's one-shot stats window (`L1-M5-W13`, 🔶19): when a container's strip or Stats tab
 * comes on screen, the one stats owner asks the same-origin relay for the agent's 5-minute window
 * (`GET …/stats/window`, `L1-M5-B15`) and merges the samples older than the first live one
 * (`series.ts` `mergeWindow`). The window lives in the agent's memory: it survives a reload and a
 * new tab, and an agent restart empties it.
 *
 * **Browser-only.** It never imports `./backend`: the browser reaches the backend only through
 * `app/api/**` relays, so `BACKEND_ORIGIN` and the session cookie never enter a client bundle
 * (invariant 2). The path is relative and carries no query (B15 D10). Each sample is the live
 * `stats` envelope, so it is narrowed by the live path's own `asStats` (B15 H1).
 */

import { asStats } from "@/lib/centrifuge/statsStream";
import type { Stats } from "@/types/envelopes";

import { ErrorCode, type StatsWindowResponse } from "./types";

/** Invariant 5. One deadline over every attempt and the retry delay; above the relay's 10 s. Not an env key. */
export const STATS_WINDOW_FETCH_DEADLINE_MS = 15_000;

/** D10 — B15 H1: `503 busy` is transient and retried once; nothing else is retried. Jittered by [0.5, 1.5). */
export const STATS_WINDOW_BUSY_RETRY_DELAYS_MS: readonly number[] = [250];

export type StatsWindowFailure = "busy" | "unavailable" | "timeout" | "aborted";

export type StatsWindowOutcome = { ok: true; samples: Stats[]; truncated: boolean } | { ok: false; reason: StatsWindowFailure };

/** The owner's seam (D11); `fetchStatsWindow` is the default. */
export type FetchWindow = (hostId: string, containerId: string, signal: AbortSignal) => Promise<StatsWindowOutcome>;

/** The relay path, both ids encoded, no query (D22). */
export function statsWindowRelayPath(hostId: string, containerId: string): string {
  return `/api/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/stats/window`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/**
 * Narrow a 200 body to a window, or `null`. Total, never throws: a bad sample is dropped, while a
 * bad `samples` or `truncated` rejects the whole body. The agent's order is kept — never sorted.
 */
export function asStatsWindow(body: unknown): StatsWindowResponse | null {
  if (!isRecord(body)) return null;
  const { version, samples, truncated } = body;
  if (!Array.isArray(samples) || typeof truncated !== "boolean") return null;
  const accepted: Stats[] = [];
  for (const element of samples) {
    const parsed = asStats(element);
    if (parsed !== null) accepted.push(parsed);
  }
  return { version: typeof version === "number" ? version : 0, samples: accepted, truncated };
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
 * Fetch one window for the owner. **Never rejects**: every failure is an outcome, because a failed
 * window must never stop live stats (the card). The caller's signal is checked before the
 * deadline's: an abort surfaces as a `DOMException`, which is not an `Error` in jsdom, so the cause
 * is read off the signals (`logTail.ts` precedent).
 */
export async function fetchStatsWindow(hostId: string, containerId: string, signal: AbortSignal, opts: { retryDelaysMs?: readonly number[]; deadlineMs?: number } = {}): Promise<StatsWindowOutcome> {
  const delays = opts.retryDelaysMs ?? STATS_WINDOW_BUSY_RETRY_DELAYS_MS;
  const bounded = AbortSignal.any([signal, AbortSignal.timeout(opts.deadlineMs ?? STATS_WINDOW_FETCH_DEADLINE_MS)]);
  const cut = (): StatsWindowOutcome => ({ ok: false, reason: signal.aborted ? "aborted" : "timeout" });

  for (let attempt = 0; ; attempt++) {
    if (bounded.aborted) return cut();
    let status: number;
    let body: unknown = null;
    try {
      const response = await fetch(statsWindowRelayPath(hostId, containerId), { credentials: "same-origin", cache: "no-store", signal: bounded });
      status = response.status;
      if (status === 200 || status === 503) body = await response.json();
    } catch {
      if (bounded.aborted) return cut();
      return { ok: false, reason: "unavailable" };
    }
    if (status === 200) {
      const reply = asStatsWindow(body);
      return reply === null ? { ok: false, reason: "unavailable" } : { ok: true, samples: reply.samples, truncated: reply.truncated };
    }
    // `host_unavailable` (either `hostStatus`), 4xx, 502 — the invariant 8 refusal included — and 500.
    if (status !== 503 || !isRecord(body) || body.error !== ErrorCode.Busy) return { ok: false, reason: "unavailable" };
    const delay = delays[attempt];
    if (delay === undefined) return { ok: false, reason: "busy" };
    if (!(await wait(delay * (0.5 + Math.random()), bounded))) return cut();
  }
}
