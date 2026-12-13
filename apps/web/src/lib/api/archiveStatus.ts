/**
 * The browser's one call to the admin archive status relay (`L1-M9-W21` §6.7, 🔶22 choice 3a), for
 * the Settings Archive status card.
 *
 * **Browser-only.** It never imports `./backend` or `./relay`: the browser reaches the backend only
 * through the same-origin `app/api/admin/**` relays, so `BACKEND_ORIGIN` and the session cookie
 * never enter a client bundle (invariant 2). The call is bounded by one deadline above the relay's
 * (D12, invariant 5) and **never throws**: each failure is an outcome. Nothing is logged.
 */

import { RESPONSE_VERSION, type ArchiveCollector, type ArchiveContents, type ArchiveHostRow, type ArchiveProjection, type ArchiveStatus, type ArchiveStore, type ArchiveTransport, type ArchiveWarning } from "./types";

export const ARCHIVE_STATUS_RELAY_PATH = "/api/admin/archive/status";

/** D12: above the relay's `HISTORY_TIMEOUT_MS` (35 s), which is above the backend's 25 s budget. Not an env key. */
export const ARCHIVE_STATUS_FETCH_DEADLINE_MS = 40_000;

/**
 * `code` is the body's `error` string, else `"timeout"`, `"unavailable"` (no response),
 * `"bad_body"` (a 2xx that does not narrow) or `"unknown"`. `status` is 0 when no response arrived.
 */
export type ArchiveStatusFailure = { ok: false; status: number; code: string };
export type ArchiveStatusOutcome = { ok: true; value: ArchiveStatus } | ArchiveStatusFailure;

const WARNINGS: readonly ArchiveWarning[] = ["filesystem_full", "filesystem_low", "near_limit", "below_two_days"];

type Obj = Record<string, unknown>;
const isObj = (v: unknown): v is Obj => typeof v === "object" && v !== null && !Array.isArray(v);
const num = (v: unknown): number => (typeof v === "number" && Number.isFinite(v) ? v : 0);
const str = (v: unknown): string => (typeof v === "string" ? v : "");
const time = (v: unknown): string | null => (typeof v === "string" && Number.isFinite(Date.parse(v)) ? v : null);
const numOrNull = (v: unknown): number | null => (typeof v === "number" && Number.isFinite(v) ? v : null);
/** An unknown status narrows to the failed one: forward-compatible, never a crash. */
const pick = <T extends string>(v: unknown, known: readonly T[], fallback: T): T => (known.includes(v as T) ? (v as T) : fallback);

function asStore(v: Obj): ArchiveStore {
  const limit = isObj(v.limit) ? v.limit : {};
  const fs = isObj(v.filesystem) ? v.filesystem : {};
  const settings = isObj(v.settings) ? v.settings : {};
  return {
    status: pick(v.status, ["ok", "unavailable"], "unavailable"),
    sizeBytes: num(v.sizeBytes),
    limit: { mode: pick(limit.mode, ["bytes", "percent", "none"], "none"), percent: num(limit.percent), bytes: num(limit.bytes) },
    filesystem: { totalBytes: num(fs.totalBytes), freeBytes: num(fs.freeBytes), readOnly: fs.readOnly === true },
    settings: { retention: str(settings.retention), memoryPercent: num(settings.memoryPercent), memoryAllowedBytes: num(settings.memoryAllowedBytes), memoryLimitBytes: num(settings.memoryLimitBytes) },
  };
}

function asContents(v: Obj): ArchiveContents {
  return { status: pick(v.status, ["ok", "unavailable", "busy"], "unavailable"), oldestLine: time(v.oldestLine), rows: num(v.rows), rowsLast24h: num(v.rowsLast24h) };
}

function asTransport(v: Obj): ArchiveTransport {
  return { status: pick(v.status, ["ok", "unavailable"], "unavailable"), bytes: num(v.bytes), messages: num(v.messages), maxBytes: num(v.maxBytes), maxAgeSeconds: num(v.maxAgeSeconds) };
}

function asProjection(v: unknown): ArchiveProjection | null {
  if (!isObj(v) || numOrNull(v.reachDays) === null || numOrNull(v.bytesPerDay) === null) return null;
  return {
    bytesPerDay: num(v.bytesPerDay),
    diskDays: numOrNull(v.diskDays),
    retentionDays: numOrNull(v.retentionDays),
    reachDays: num(v.reachDays),
    limitedBy: pick(v.limitedBy, ["disk", "retention"], "disk"),
    belowTwoDays: v.belowTwoDays === true,
  };
}

function asCollector(v: unknown): ArchiveCollector {
  const c = isObj(v) ? v : {};
  return {
    status: pick(c.status, ["reported", "not_reported", "no_heartbeat"], "not_reported"),
    reportedAt: time(c.reportedAt),
    maxContainers: num(c.maxContainers),
    following: num(c.following),
    backfilling: num(c.backfilling),
    drained: num(c.drained),
    overCap: num(c.overCap),
  };
}

function asHostRow(v: unknown): ArchiveHostRow | null {
  if (!isObj(v) || typeof v.hostId !== "string" || v.hostId === "") return null;
  return {
    hostId: v.hostId,
    name: str(v.name),
    registered: v.registered === true,
    stateStatus: pick(v.stateStatus, ["ok", "unavailable", "not_read"], "unavailable"),
    containers: num(v.containers),
    horizon: time(v.horizon),
    oldestLine: time(v.oldestLine),
    rowsLast24h: num(v.rowsLast24h),
    storedBytesPerDay: numOrNull(v.storedBytesPerDay),
    collector: asCollector(v.collector),
  };
}

/** §6.7: a wrong version, a missing section or a non-array list rejects the body; an unknown warning is dropped. */
export function asArchiveStatus(body: unknown): ArchiveStatus | null {
  if (!isObj(body) || body.version !== RESPONSE_VERSION) return null;
  const { store, contents, transport, hosts, warnings } = body;
  if (!isObj(store) || !isObj(contents) || !isObj(transport) || !Array.isArray(hosts) || !Array.isArray(warnings)) return null;
  return {
    version: RESPONSE_VERSION,
    generatedAt: str(body.generatedAt),
    store: asStore(store),
    contents: asContents(contents),
    transport: asTransport(transport),
    projection: asProjection(body.projection),
    hosts: hosts.map(asHostRow).filter((row): row is ArchiveHostRow => row !== null),
    warnings: warnings.filter((w): w is ArchiveWarning => WARNINGS.includes(w as ArchiveWarning)),
  };
}

/**
 * `GET /api/admin/archive/status` → 200 `ArchiveStatus`. One request, `same-origin`, `no-store`,
 * under the caller's signal and the deadline. An abort surfaces as a `DOMException`, which is not
 * an `Error` in jsdom, so the cause is read off the deadline's signal.
 */
export async function fetchArchiveStatus(signal?: AbortSignal, opts: { deadlineMs?: number } = {}): Promise<ArchiveStatusOutcome> {
  const deadline = AbortSignal.timeout(opts.deadlineMs ?? ARCHIVE_STATUS_FETCH_DEADLINE_MS);
  const lost = (): ArchiveStatusFailure => ({ ok: false, status: 0, code: deadline.aborted ? "timeout" : "unavailable" });
  let response: Response;
  try {
    response = await fetch(ARCHIVE_STATUS_RELAY_PATH, { method: "GET", credentials: "same-origin", cache: "no-store", signal: AbortSignal.any(signal === undefined ? [deadline] : [signal, deadline]) });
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
    const value = asArchiveStatus(body);
    return value === null ? { ok: false, status: response.status, code: "bad_body" } : { ok: true, value };
  }
  return { ok: false, status: response.status, code: isObj(body) && typeof body.error === "string" && body.error !== "" ? body.error : "unknown" };
}
