/**
 * The browser's one call to the admin metrics status relay (`L2-M2-W03` D1, D16; 🔶8 choice 9a), for
 * the Settings Metrics status card.
 *
 * **Browser-only.** It never imports `./backend` or `./relay`: the browser reaches the backend only
 * through the same-origin `app/api/admin/**` relays, so `BACKEND_ORIGIN` and the session cookie
 * never enter a client bundle (invariant 2). The call is bounded by one deadline above the relay's
 * (D16, invariant 5) and **never throws**: each failure is an outcome. Nothing is logged.
 */

import { RESPONSE_VERSION, type ArchiveTransport, type MetricsBudget, type MetricsClient, type MetricsHostRow, type MetricsPublisher, type MetricsStatus, type MetricsTier, type MetricsWarning, type MetricsWriter } from "./types";

export const METRICS_STATUS_RELAY_PATH = "/api/admin/metrics/status";

/** D16: above the relay's `HISTORY_TIMEOUT_MS` (35 s), above the backend's 25 s budget. Not an env key. */
export const METRICS_STATUS_FETCH_DEADLINE_MS = 40_000;

/**
 * `code` is the body's `error` string, else `"timeout"`, `"unavailable"` (no response),
 * `"bad_body"` (a 2xx that does not narrow) or `"unknown"`. `status` is 0 when no response arrived.
 */
export type MetricsStatusFailure = { ok: false; status: number; code: string };
export type MetricsStatusOutcome = { ok: true; value: MetricsStatus } | MetricsStatusFailure;

const WARNINGS: readonly MetricsWarning[] = ["read_only", "near_floor", "over_budget", "budget_exceeded", "rollup_gaps"];

// D17: the archive client's narrow helpers, re-declared so the archive card's files stay untouched.
type Obj = Record<string, unknown>;
const isObj = (v: unknown): v is Obj => typeof v === "object" && v !== null && !Array.isArray(v);
const num = (v: unknown): number => (typeof v === "number" && Number.isFinite(v) ? v : 0);
const str = (v: unknown): string => (typeof v === "string" ? v : "");
const time = (v: unknown): string | null => (typeof v === "string" && Number.isFinite(Date.parse(v)) ? v : null);
const numOrNull = (v: unknown): number | null => (typeof v === "number" && Number.isFinite(v) ? v : null);
/** An unknown status narrows to the failed one: forward-compatible, never a crash. */
const pick = <T extends string>(v: unknown, known: readonly T[], fallback: T): T => (known.includes(v as T) ? (v as T) : fallback);

function asTier(v: Obj): MetricsTier {
  return {
    status: pick(v.status, ["ok", "unavailable"], "unavailable"),
    dataBytes: num(v.dataBytes),
    freeBytes: num(v.freeBytes),
    floorBytes: num(v.floorBytes),
    readOnly: v.readOnly === true,
    retention: typeof v.retention === "string" && v.retention !== "" ? v.retention : null,
    startedAt: time(v.startedAt),
  };
}

function asBudget(v: Obj): MetricsBudget {
  return { limitBytes: num(v.limitBytes), usedBytes: numOrNull(v.usedBytes), overBudget: typeof v.overBudget === "boolean" ? v.overBudget : null };
}

function asWriter(v: Obj): MetricsWriter {
  return { status: pick(v.status, ["ok", "unavailable"], "unavailable"), rollupBudgetExceeded: v.rollupBudgetExceeded === true };
}

function asTransport(v: Obj): ArchiveTransport {
  return { status: pick(v.status, ["ok", "unavailable"], "unavailable"), bytes: num(v.bytes), messages: num(v.messages), maxBytes: num(v.maxBytes), maxAgeSeconds: num(v.maxAgeSeconds) };
}

function asClient(v: Obj): MetricsClient {
  return { authRetries: num(v.authRetries), deleteAuthRetries: num(v.deleteAuthRetries) };
}

function asPublisher(v: unknown): MetricsPublisher {
  const p = isObj(v) ? v : {};
  return {
    status: pick(p.status, ["on", "off", "not_reported", "no_heartbeat"], "not_reported"),
    reportedAt: time(p.reportedAt),
    resolutionMs: num(p.resolutionMs),
    batchesPublished: num(p.batchesPublished),
    batchesDropped: num(p.batchesDropped),
    bufferedBytes: num(p.bufferedBytes),
  };
}

function asHostRow(v: unknown): MetricsHostRow | null {
  if (!isObj(v) || typeof v.hostId !== "string" || v.hostId === "") return null;
  return {
    hostId: v.hostId,
    name: str(v.name),
    state: pick(v.state, ["ok", "none", "unavailable"], "unavailable"),
    resolutionMs: numOrNull(v.resolutionMs),
    newestSampleAt: time(v.newestSampleAt),
    newestSampleAgeSeconds: numOrNull(v.newestSampleAgeSeconds),
    rollupWatermark: time(v.rollupWatermark),
    rollupLagSeconds: numOrNull(v.rollupLagSeconds),
    containers: num(v.containers),
    gapWindows: numOrNull(v.gapWindows),
    publisher: asPublisher(v.publisher),
  };
}

/** §6.2: a wrong version, a missing section or a non-array list rejects the body; an unknown warning is dropped, the order kept. */
export function asMetricsStatus(body: unknown): MetricsStatus | null {
  if (!isObj(body) || body.version !== RESPONSE_VERSION) return null;
  const { tiers, budget, writer, transport, client, hosts, warnings } = body;
  if (!isObj(tiers) || !isObj(tiers.raw) || !isObj(tiers.rollup) || !isObj(budget) || !isObj(writer) || !isObj(transport) || !isObj(client) || !Array.isArray(hosts) || !Array.isArray(warnings)) return null;
  return {
    version: RESPONSE_VERSION,
    generatedAt: str(body.generatedAt),
    tiers: { raw: asTier(tiers.raw), rollup: asTier(tiers.rollup) },
    budget: asBudget(budget),
    writer: asWriter(writer),
    transport: asTransport(transport),
    client: asClient(client),
    hosts: hosts.map(asHostRow).filter((row): row is MetricsHostRow => row !== null),
    warnings: warnings.filter((w): w is MetricsWarning => WARNINGS.includes(w as MetricsWarning)),
  };
}

/**
 * `GET /api/admin/metrics/status` → 200 `MetricsStatus`. One request, `same-origin`, `no-store`,
 * under the caller's signal and the deadline. An abort surfaces as a `DOMException`, which is not
 * an `Error` in jsdom, so the cause is read off the deadline's signal.
 */
export async function fetchMetricsStatus(signal?: AbortSignal, opts: { deadlineMs?: number } = {}): Promise<MetricsStatusOutcome> {
  const deadline = AbortSignal.timeout(opts.deadlineMs ?? METRICS_STATUS_FETCH_DEADLINE_MS);
  const lost = (): MetricsStatusFailure => ({ ok: false, status: 0, code: deadline.aborted ? "timeout" : "unavailable" });
  let response: Response;
  try {
    response = await fetch(METRICS_STATUS_RELAY_PATH, { method: "GET", credentials: "same-origin", cache: "no-store", signal: AbortSignal.any(signal === undefined ? [deadline] : [signal, deadline]) });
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
    const value = asMetricsStatus(body);
    return value === null ? { ok: false, status: response.status, code: "bad_body" } : { ok: true, value };
  }
  return { ok: false, status: response.status, code: isObj(body) && typeof body.error === "string" && body.error !== "" ? body.error : "unknown" };
}
