/**
 * The browser's history client (`L1-M9-W17`, 🔶22): a page, a histogram and the archived list over
 * `L1-M9-B26`'s history API, and the export's download URL. W18–W20 build on it; `L1-M9-W22` adds
 * the cross-container search and its histogram for `/history`.
 *
 * **Browser-only.** It never imports `./backend`: the browser reaches the backend only through the
 * same-origin `app/api/**` relays, so `BACKEND_ORIGIN` and the session cookie never enter a client
 * bundle (invariant 2). Paths are relative. Each call sends only what the caller gave (D14): `case`
 * only as `sensitive`, `chain` only as `false`, `format` only as `ndjson`, never an empty `q`. The
 * fetches never pre-validate — the backend's 400 is `invalid_request` — and never reject: every
 * failure is a typed outcome (D7). Cursors are opaque strings (D8).
 */

import type { LogLevel } from "@/lib/logLevel";
import { parseTimestampNanos } from "@/lib/timestamp";
import type { LogStream } from "@/types/envelopes";

import {
  ErrorCode,
  type ArchivedContainer,
  type HistogramBucket,
  type HistoryDivider,
  type HistoryEntry,
  type HistoryLine,
  type HistoryStartReason,
  type LogHistogram,
  type LogPage,
  type LogSearchHistogram,
  type LogSearchPage,
  type SearchContainer,
  type SearchLine,
  type UnsearchedHost,
} from "./types";

/**
 * Invariant 5 (D12). One deadline over every attempt and the retry delay. It sits above the
 * relays' 35 s `HISTORY_TIMEOUT_MS`, so the relay answers first and this is the backstop. The
 * export has none: it is a navigation, bounded by its relay (D3).
 */
export const HISTORY_FETCH_DEADLINE_MS = 40_000;

/**
 * D6. `503 busy` is retried once and nothing else is: the caller's share of the read pool is two
 * (`L1_SCOPE.md` §3.4.18), so one wait lets the user's other read finish. Jittered by [0.5, 1.5).
 */
export const HISTORY_BUSY_RETRY_DELAYS_MS: readonly number[] = [500];

/** The backend's `q` bound, in code points (`api/history.go:63` `maxQueryRunes`). */
const MAX_QUERY_CODE_POINTS = 256;
/** The largest instant the backend accepts: `time.Unix(0, MaxInt64)` (`api/history.go:86-92`). */
const MAX_INSTANT_NS = 9_223_372_036_854_775_807n;

export type HistoryFilter = { q?: string; caseSensitive?: boolean; stream?: LogStream; level?: LogLevel; chain?: boolean };

export type LogPageQuery = HistoryFilter & {
  limit?: number;
  anchor: { mode: "before" | "after" | "around"; cursor: string } | { mode: "at"; at: string };
};

export type LogHistogramQuery = HistoryFilter & { from?: string; to?: string; buckets?: number };

export type LogExportQuery = HistoryFilter & { from?: string; to?: string; format?: "text" | "ndjson" };

export type HistoryFailure =
  | "archive_disabled"
  | "archive_unavailable"
  | "busy"
  | "invalid_cursor"
  | "invalid_request"
  | "host_not_found"
  | "denied"
  | "unavailable"
  | "timeout"
  | "aborted";

/** `code` is the body's `error`, or `null` when there was none to read. */
export type HistoryOutcome<T> = { ok: true; value: T } | { ok: false; reason: HistoryFailure; code: string | null };

export type ExportUrlOutcome =
  | { ok: true; url: string }
  | { ok: false; reason: "invalid_request"; code: "invalid_from" | "invalid_to" | "invalid_range" | "invalid_q" };

/** A cross-container search's selection (`L1-M9-W22` D5): each list is sent as one comma-joined key, only when non-empty. */
export type LogSearchScope = { hosts?: readonly string[]; containers?: readonly string[]; names?: readonly string[]; services?: readonly string[] };

export type LogSearchQuery = LogSearchScope & Omit<HistoryFilter, "chain"> & { from?: string; to?: string; before?: string; limit?: number };

export type LogSearchHistogramQuery = LogSearchScope & Omit<HistoryFilter, "chain"> & { from?: string; to?: string; buckets?: number };

type FetchOpts = { retryDelaysMs?: readonly number[]; deadlineMs?: number };

/** The two search relays (`L1-M9-W22` §6.6). */
export const SEARCH_RELAY_PATH = "/api/logs/search";
export const SEARCH_HISTOGRAM_RELAY_PATH = "/api/logs/histogram";

/** The relay path for one container's history route, both ids encoded. */
export function historyRelayPath(hostId: string, containerId: string, route: "page" | "histogram" | "export"): string {
  const base = `/api/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs`;
  return route === "page" ? base : `${base}/${route}`;
}

/** The archived-list relay path; it takes no query (`L1-M9-B26` D19). */
export function archivedRelayPath(hostId: string): string {
  return `/api/hosts/${encodeURIComponent(hostId)}/archived-containers`;
}

// ---- narrowers: total, never throw (the `asLogTail` pattern). A bad item is dropped; a bad envelope is `null`.

const LEVELS: readonly string[] = ["error", "warn", "info", "debug", "trace"] satisfies readonly LogLevel[];
const START_REASONS: readonly string[] = ["container-start", "ambiguous-predecessor", "retention", "archive-start"] satisfies readonly HistoryStartReason[];

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

const isInstant = (value: unknown): value is string => typeof value === "string" && parseTimestampNanos(value) !== null;
const isNullableInstant = (value: unknown): value is string | null => value === null || isInstant(value);
const isNullableString = (value: unknown): value is string | null => value === null || typeof value === "string";
const isCount = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
const isCursor = (value: unknown): value is string => typeof value === "string" && value !== "";

function asRecord(value: unknown): ArchivedContainer | null {
  if (!isRecord(value)) return null;
  const { id, name, image, composeProject, composeService, composeNumber, composeOneoff, createdAt, startedAt, firstArchivedAt, lastArchivedAt, removedAt } = value;
  if (typeof id !== "string" || id === "" || typeof name !== "string" || typeof image !== "string") return null;
  if (typeof composeProject !== "string" || typeof composeService !== "string" || !isCount(composeNumber) || typeof composeOneoff !== "boolean") return null;
  if (!isNullableInstant(createdAt) || !isNullableInstant(startedAt) || !isNullableInstant(firstArchivedAt) || !isNullableInstant(lastArchivedAt) || !isNullableInstant(removedAt)) return null;
  return { id, name, image, composeProject, composeService, composeNumber, composeOneoff, createdAt, startedAt, firstArchivedAt, lastArchivedAt, removedAt };
}

/** Every valid record, in order; a bad one is dropped. Also narrows the stats chain's `candidates` (`L2-M4-W22` D3). */
export function asRecords(values: unknown[]): ArchivedContainer[] {
  const accepted: ArchivedContainer[] = [];
  for (const value of values) {
    const parsed = asRecord(value);
    if (parsed !== null) accepted.push(parsed);
  }
  return accepted;
}

function asEntry(value: unknown): HistoryEntry | null {
  if (!isRecord(value)) return null;
  if (value.kind === "divider") {
    const { olderCursor, newerCursor } = value;
    const container = asRecord(value.container);
    if (!isCursor(olderCursor) || !isCursor(newerCursor) || container === null) return null;
    const divider: HistoryDivider = { kind: "divider", olderCursor, newerCursor, container };
    return divider;
  }
  const { kind, timestamp, stream, message, dataTruncated, level, cursor, containerId } = value;
  if (kind !== "line" && kind !== "gap") return null;
  if (!isInstant(timestamp) || (stream !== "stdout" && stream !== "stderr") || typeof message !== "string") return null;
  if (typeof dataTruncated !== "boolean" || !isCursor(cursor) || typeof containerId !== "string") return null;
  // An unknown level keeps its line (§6.3): the wire's "" is "no level", and so is anything else.
  const line: HistoryLine = { kind, timestamp, stream, message, dataTruncated, level: typeof level === "string" && LEVELS.includes(level) ? (level as LogLevel) : null, cursor, containerId };
  return line;
}

/** Narrow a page's 200 body (`api/history.go:400-411`), or `null`. */
export function asLogPage(body: unknown): LogPage | null {
  if (!isRecord(body)) return null;
  const { version, entries, older, newer, reachedStart, startReason, candidates, scannedTo, archiveHorizon } = body;
  if (!Array.isArray(entries) || !Array.isArray(candidates)) return null;
  if (!isNullableString(older) || !isNullableString(newer) || typeof reachedStart !== "boolean") return null;
  if (startReason !== null && (typeof startReason !== "string" || !START_REASONS.includes(startReason))) return null;
  if (!isNullableInstant(scannedTo) || !isNullableInstant(archiveHorizon)) return null;
  const container = asRecord(body.container);
  if (container === null) return null;
  const accepted: HistoryEntry[] = [];
  for (const entry of entries) {
    const parsed = asEntry(entry);
    if (parsed !== null) accepted.push(parsed);
  }
  return {
    version: typeof version === "number" ? version : 0,
    entries: accepted,
    older,
    newer,
    reachedStart,
    startReason: startReason as HistoryStartReason | null,
    candidates: asRecords(candidates),
    scannedTo,
    archiveHorizon,
    container,
  };
}

/** Narrow a histogram's 200 body (`api/history.go:447-455`), or `null`. */
export function asLogHistogram(body: unknown): LogHistogram | null {
  if (!isRecord(body)) return null;
  const { version, from, to, stepSeconds, buckets, total, scannedTo } = body;
  if (!isInstant(from) || !isInstant(to) || !isCount(stepSeconds) || !Array.isArray(buckets) || !isCount(total) || !isNullableInstant(scannedTo)) return null;
  const accepted: HistogramBucket[] = [];
  for (const bucket of buckets) {
    if (isRecord(bucket) && isInstant(bucket.start) && isCount(bucket.stdout) && isCount(bucket.stderr)) {
      accepted.push({ start: bucket.start, stdout: bucket.stdout, stderr: bucket.stderr });
    }
  }
  return { version: typeof version === "number" ? version : 0, from, to, stepSeconds, buckets: accepted, total, scannedTo };
}

function asUnsearched(values: unknown[]): UnsearchedHost[] | null {
  const out: UnsearchedHost[] = [];
  for (const value of values) {
    if (!isRecord(value) || typeof value.hostId !== "string" || typeof value.error !== "string") return null;
    out.push({ hostId: value.hostId, error: value.error });
  }
  return out;
}

/** Narrow a search page's 200 body (`api/logsearch.go` `searchBody`, `L1-M9-W22` §6.7), or `null`. A divider or a line without a host is dropped. */
export function asLogSearchPage(body: unknown): LogSearchPage | null {
  if (!isRecord(body)) return null;
  const { version, entries, older, reachedStart, scannedTo, containers, searched, notSearched } = body;
  if (!Array.isArray(entries) || !Array.isArray(containers) || !Array.isArray(body.unsearched)) return null;
  if (!isNullableString(older) || typeof reachedStart !== "boolean" || !isNullableInstant(scannedTo) || !isCount(searched) || !isCount(notSearched)) return null;
  const unsearched = asUnsearched(body.unsearched);
  if (unsearched === null) return null;
  const lines: SearchLine[] = [];
  for (const entry of entries) {
    const parsed = asEntry(entry);
    if (parsed !== null && parsed.kind !== "divider" && isRecord(entry) && typeof entry.hostId === "string" && entry.hostId !== "") {
      lines.push({ ...parsed, hostId: entry.hostId });
    }
  }
  const records: SearchContainer[] = [];
  for (const value of containers) {
    const parsed = asRecord(value);
    if (parsed !== null && isRecord(value) && typeof value.hostId === "string" && value.hostId !== "") records.push({ ...parsed, hostId: value.hostId });
  }
  return { version: typeof version === "number" ? version : 0, entries: lines, older, reachedStart, scannedTo, containers: records, searched, notSearched, unsearched };
}

/** Narrow a search histogram's 200 body (`searchHistogramBody`), or `null`. */
export function asLogSearchHistogram(body: unknown): LogSearchHistogram | null {
  const histogram = asLogHistogram(body);
  if (histogram === null || !isRecord(body) || !isCount(body.searched) || !isCount(body.notSearched) || !Array.isArray(body.unsearched)) return null;
  const unsearched = asUnsearched(body.unsearched);
  return unsearched === null ? null : { ...histogram, searched: body.searched, notSearched: body.notSearched, unsearched };
}

/** Narrow the archived list's 200 body (`api/history.go:466-469`) to its records, or `null`. Never filtered (B26 H4). */
export function asArchivedContainers(body: unknown): ArchivedContainer[] | null {
  if (!isRecord(body) || !Array.isArray(body.containers)) return null;
  return asRecords(body.containers);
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

/** D7: a non-200, non-busy (status, `error`) pair to its reason. A pair the table does not name is `unavailable`. */
function failureFor(status: number, code: string | null): HistoryFailure {
  if (status === 400) return code === ErrorCode.InvalidCursor ? "invalid_cursor" : "invalid_request";
  if ((status === 401 && code === ErrorCode.Unauthenticated) || (status === 403 && code === ErrorCode.Forbidden)) return "denied";
  if (status === 404 && code === ErrorCode.ArchiveDisabled) return "archive_disabled";
  if (status === 404 && code === ErrorCode.HostNotFound) return "host_not_found";
  if (status === 503 && code === ErrorCode.ArchiveUnavailable) return "archive_unavailable";
  return "unavailable";
}

/**
 * One history call: `fetchLogTail`'s loop (`logTail.ts:99-133`) with every body parsed (D7). The
 * caller's signal is checked before the deadline's: an abort is a `DOMException`, which is not an
 * `Error` in jsdom, so the cause is read off the signals.
 */
async function fetchHistory<T>(path: string, narrow: (body: unknown) => T | null, signal: AbortSignal, opts: FetchOpts): Promise<HistoryOutcome<T>> {
  const delays = opts.retryDelaysMs ?? HISTORY_BUSY_RETRY_DELAYS_MS;
  const bounded = AbortSignal.any([signal, AbortSignal.timeout(opts.deadlineMs ?? HISTORY_FETCH_DEADLINE_MS)]);
  const cut = (): HistoryOutcome<T> => ({ ok: false, reason: signal.aborted ? "aborted" : "timeout", code: null });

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
      const value = narrow(body);
      return value === null ? { ok: false, reason: "unavailable", code: null } : { ok: true, value };
    }
    const code = isRecord(body) && typeof body.error === "string" ? body.error : null;
    if (status !== 503 || code !== ErrorCode.Busy) return { ok: false, reason: failureFor(status, code), code };
    const delay = delays[attempt];
    if (delay === undefined) return { ok: false, reason: "busy", code };
    if (!(await wait(delay * (0.5 + Math.random()), bounded))) return cut();
  }
}

/** The filter keys, in the relays' allow-list order (D14). */
function appendFilter(params: URLSearchParams, filter: HistoryFilter): void {
  if (filter.q !== undefined && filter.q !== "") params.append("q", filter.q);
  if (filter.caseSensitive === true) params.append("case", "sensitive");
  if (filter.stream !== undefined) params.append("stream", filter.stream);
  if (filter.level !== undefined) params.append("level", filter.level);
  if (filter.chain === false) params.append("chain", "false");
}

function appendRange(params: URLSearchParams, from: string | undefined, to: string | undefined): void {
  if (from !== undefined) params.append("from", from);
  if (to !== undefined) params.append("to", to);
}

function withQuery(path: string, params: URLSearchParams): string {
  const query = params.toString();
  return query === "" ? path : `${path}?${query}`;
}

/** One page: exactly one mode key, then `limit` and the filter as given. */
export function fetchLogPage(hostId: string, containerId: string, query: LogPageQuery, signal: AbortSignal, opts: FetchOpts = {}): Promise<HistoryOutcome<LogPage>> {
  const params = new URLSearchParams();
  const { anchor } = query;
  if (anchor.mode === "at") params.append("at", anchor.at);
  else params.append(anchor.mode, anchor.cursor);
  if (query.limit !== undefined) params.append("limit", String(query.limit));
  appendFilter(params, query);
  return fetchHistory(withQuery(historyRelayPath(hostId, containerId, "page"), params), asLogPage, signal, opts);
}

/** The histogram over `[from, to)`; the backend's defaults apply to what is omitted. */
export function fetchLogHistogram(hostId: string, containerId: string, query: LogHistogramQuery, signal: AbortSignal, opts: FetchOpts = {}): Promise<HistoryOutcome<LogHistogram>> {
  const params = new URLSearchParams();
  appendFilter(params, query);
  appendRange(params, query.from, query.to);
  if (query.buckets !== undefined) params.append("buckets", String(query.buckets));
  return fetchHistory(withQuery(historyRelayPath(hostId, containerId, "histogram"), params), asLogHistogram, signal, opts);
}

/** Every archived record on the host the user may view, live ones included (B26 H4). */
export function fetchArchivedContainers(hostId: string, signal: AbortSignal, opts: FetchOpts = {}): Promise<HistoryOutcome<ArchivedContainer[]>> {
  return fetchHistory(archivedRelayPath(hostId), asArchivedContainers, signal, opts);
}

/** The selection keys, in the search relays' allow-list order (`L1-M9-W22` D5). */
function appendScope(params: URLSearchParams, scope: LogSearchScope): void {
  for (const key of ["hosts", "containers", "names", "services"] as const) {
    const items = scope[key];
    if (items !== undefined && items.length > 0) params.append(key, items.join(","));
  }
}

/** One merged search page across containers (`L1-M9-W22` §6.7): the selection, `before` and `limit`, then the filter and range as given. */
export function fetchLogSearch(query: LogSearchQuery, signal: AbortSignal, opts: FetchOpts = {}): Promise<HistoryOutcome<LogSearchPage>> {
  const params = new URLSearchParams();
  appendScope(params, query);
  if (query.before !== undefined) params.append("before", query.before);
  if (query.limit !== undefined) params.append("limit", String(query.limit));
  appendFilter(params, query);
  appendRange(params, query.from, query.to);
  return fetchHistory(withQuery(SEARCH_RELAY_PATH, params), asLogSearchPage, signal, opts);
}

/** The search's histogram over the same selection; the backend's defaults (D11) apply to what is omitted. */
export function fetchLogSearchHistogram(query: LogSearchHistogramQuery, signal: AbortSignal, opts: FetchOpts = {}): Promise<HistoryOutcome<LogSearchHistogram>> {
  const params = new URLSearchParams();
  appendScope(params, query);
  appendFilter(params, query);
  appendRange(params, query.from, query.to);
  if (query.buckets !== undefined) params.append("buckets", String(query.buckets));
  return fetchHistory(withQuery(SEARCH_HISTOGRAM_RELAY_PATH, params), asLogSearchHistogram, signal, opts);
}

/** UTC RFC3339Nano within the backend's `[epoch, MaxInt64 ns]`, or `null`. */
function instantNanos(value: string): bigint | null {
  const ns = parseTimestampNanos(value);
  return ns === null || ns < 0n || ns > MAX_INSTANT_NS ? null : ns;
}

/**
 * The export's download URL (D5): synchronous, total, never throws. It checks only what a URL
 * builder can — the times (UTC only), their order and `q`'s length, in the backend's order and
 * with its codes. The download's own HTTP failure is not observable to script: it shows as an
 * incomplete transfer (D3) or the backend's pre-header JSON.
 */
export function exportUrl(hostId: string, containerId: string, query: LogExportQuery): ExportUrlOutcome {
  if (query.q !== undefined && [...query.q].length > MAX_QUERY_CODE_POINTS) return { ok: false, reason: "invalid_request", code: "invalid_q" };
  const from = query.from === undefined ? undefined : instantNanos(query.from);
  if (from === null) return { ok: false, reason: "invalid_request", code: "invalid_from" };
  const to = query.to === undefined ? undefined : instantNanos(query.to);
  if (to === null) return { ok: false, reason: "invalid_request", code: "invalid_to" };
  if (from !== undefined && to !== undefined && from >= to) return { ok: false, reason: "invalid_request", code: "invalid_range" };
  const params = new URLSearchParams();
  appendFilter(params, query);
  appendRange(params, query.from, query.to);
  if (query.format === "ndjson") params.append("format", "ndjson");
  return { ok: true, url: withQuery(historyRelayPath(hostId, containerId, "export"), params) };
}
