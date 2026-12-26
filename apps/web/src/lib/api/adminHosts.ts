/**
 * The browser's calls to the admin host relays (`L2-M5-W23` §6.3, `L2-M5-W24` §6.2) over `L2-M5-B12`'s API, for
 * `/admin/hosts`.
 *
 * **Browser-only**, like `mcpTokens.ts`: it never imports `./backend` or `./relay` (invariant 2),
 * every call is bounded by one deadline (invariant 5, D8), and it **never throws**: each failure is
 * an outcome. Nothing is logged, and no body goes into a message: the two 201s carry a token's text.
 *
 * Narrowing is strict and whole. One host that does not narrow makes the list `bad_body`, because a
 * silently missing host would be a false list. The values that go into a root shell are held to
 * closed patterns (D26).
 */

import {
  ErrorCode,
  type AdminHost,
  type AdminHostAction,
  type AdminHostList,
  type AdminHostProtection,
  type AdminHostRotation,
  type AdminHostState,
  type AdminHostToken,
  type EnrollmentProblem,
  type HostTokenKind,
  type IssuedToken,
} from "./types";

export const ADMIN_HOSTS_RELAY_PATH = "/api/admin/hosts";

/** D8: each lies above its relay's bound (`backend.ts`, 25 s and 65 s). No retry. Not env keys. */
export const HOST_LIST_DEADLINE_MS = 30_000;
export const HOST_CHANGE_DEADLINE_MS = 70_000;

/**
 * `code` is the body's `error`, else `"timeout"`, `"unavailable"` (no answer), `"bad_body"` (a 2xx
 * that does not narrow) or `"unknown"`. `status` is 0 when no answer arrived. `message` and
 * `changed` are `null` when the body has none: only the host handlers send them (D22).
 */
export type HostFailure = { ok: false; status: number; code: string; message: string | null; changed: boolean | null };
export type HostOutcome<T> = { ok: true; value: T } | HostFailure;

/** D23: whether a failed change may have been made all the same. A lost answer is as uncertain as `outcome_unknown`. */
export function mayHaveChanged(failure: HostFailure): boolean {
  return failure.changed === true || failure.status === 0 || failure.status === 502 || failure.code === "bad_body" || failure.code === ErrorCode.OutcomeUnknown;
}

// D26: no character outside these has a meaning in a shell.
const URL_PATTERN = /^https:\/\/[A-Za-z0-9.:[\]-]+$/;
const PIN_PATTERN = /^sha256\/\/[A-Za-z0-9+/]{43}=$/;
const SECRET_PATTERN = /^obs_enroll_[A-Za-z0-9_-]{43}$/;
/** Existing ids may hold upper case; a new one may not (`hostRows.ts` `NEW_HOST_ID`). */
const HOST_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;

const STATES: Readonly<Record<AdminHostState, true>> = { pending: true, active: true, rotation_waiting: true, rotation_interrupted: true, removal_interrupted: true, needs_cli: true };
const ACTIONS: Readonly<Record<AdminHostAction, true>> = { edit: true, new_token: true, restart_rotation: true, cancel_token: true, cancel: true, finish: true, remove: true };
const PROTECTIONS: Readonly<Record<AdminHostProtection, true>> = { "": true, central_agent: true, multihost_agent: true, last_host: true };
const PROBLEMS: Readonly<Record<EnrollmentProblem, true>> = { "": true, loopback: true, not_on_certificate: true };
const KINDS: Readonly<Record<HostTokenKind, true>> = { enroll: true, rotate: true };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/** `Object.hasOwn`, never `in`: `"toString" in {}` is true. */
const oneOf = <K extends string>(set: Readonly<Record<K, true>>, value: unknown): value is K => typeof value === "string" && Object.hasOwn(set, value);
/** JavaScript's `$` without the `m` flag matches only at the very end, so a trailing newline fails. */
const matches = (pattern: RegExp, value: unknown): value is string => typeof value === "string" && pattern.test(value);
const isTime = (value: unknown): value is string => typeof value === "string" && Number.isFinite(Date.parse(value));

function asToken(value: unknown): AdminHostToken | null {
  if (!isRecord(value)) return null;
  const { kind, issuedAt, expiresAt, expired } = value;
  if (!oneOf(KINDS, kind) || !isTime(issuedAt) || !isTime(expiresAt) || typeof expired !== "boolean") return null;
  return { kind, issuedAt, expiresAt, expired };
}

function asRotation(value: unknown): AdminHostRotation | null {
  if (!isRecord(value)) return null;
  const { restartedAt, previousRevoked } = value;
  if ((restartedAt !== null && !isTime(restartedAt)) || typeof previousRevoked !== "boolean") return null;
  return { restartedAt, previousRevoked };
}

/** One host, whole or `null`. An action this page does not know is left out: it could not offer it anyway. */
export function asAdminHost(value: unknown): AdminHost | null {
  if (!isRecord(value)) return null;
  const { hostId, name, description, state, holdsOwnKey, identityIssuedAt, actions, cliHint } = value;
  if (!matches(HOST_ID_PATTERN, hostId) || typeof name !== "string" || typeof description !== "string" || !oneOf(STATES, state)) return null;
  if (typeof holdsOwnKey !== "boolean" || !oneOf(PROTECTIONS, value.protected) || typeof cliHint !== "string" || !Array.isArray(actions)) return null;
  if (identityIssuedAt !== null && !isTime(identityIssuedAt)) return null;
  const token = value.token === null ? null : asToken(value.token);
  if (token === null && value.token !== null) return null;
  const rotation = value.rotation === null ? null : asRotation(value.rotation);
  if (rotation === null && value.rotation !== null) return null;
  return { hostId, name, description, state, holdsOwnKey, protected: value.protected, identityIssuedAt, token, actions: actions.filter((action) => oneOf(ACTIONS, action)), cliHint, rotation };
}

function asList(value: unknown): AdminHostList | null {
  if (!isRecord(value) || !Array.isArray(value.hosts) || !isRecord(value.enrollment)) return null;
  const { tokenTtlSeconds } = value;
  const { url, pin, problem } = value.enrollment;
  if (typeof tokenTtlSeconds !== "number" || !Number.isFinite(tokenTtlSeconds) || tokenTtlSeconds <= 0) return null;
  if (!matches(URL_PATTERN, url) || !matches(PIN_PATTERN, pin) || !oneOf(PROBLEMS, problem)) return null;
  const hosts: AdminHost[] = [];
  for (const element of value.hosts) {
    const host = asAdminHost(element);
    if (host === null) return null;
    hosts.push(host);
  }
  return { hosts, tokenTtlSeconds, enrollment: { url, pin, problem } };
}

/** The token of a 201, for the host that was asked for; another host's is never shown. */
function asIssued(value: Record<string, unknown>, answered: unknown, hostId: string): IssuedToken | null {
  const { kind, secret, expiresAt } = value;
  if (answered !== hostId || !oneOf(KINDS, kind) || !matches(SECRET_PATTERN, secret) || !isTime(expiresAt)) return null;
  return { hostId, kind, secret, expiresAt };
}

const pathOf = (hostId: string): string => `${ADMIN_HOSTS_RELAY_PATH}/${encodeURIComponent(hostId)}`;

/**
 * One relay call. `json` present means a JSON body with its `Content-Type`; absent means neither.
 * `narrow` is `null` for a 204, whose body is never read. An abort is a `DOMException`, which is not
 * an `Error` in jsdom, so the cause is read off the deadline's signal.
 */
async function call<T>(method: "GET" | "POST" | "PATCH" | "DELETE", path: string, json: object | undefined, narrow: ((body: unknown) => T | null) | null, signal?: AbortSignal): Promise<HostOutcome<T>> {
  const deadline = AbortSignal.timeout(method === "GET" ? HOST_LIST_DEADLINE_MS : HOST_CHANGE_DEADLINE_MS);
  const init: RequestInit = { method, credentials: "same-origin", cache: "no-store", signal: signal === undefined ? deadline : AbortSignal.any([signal, deadline]) };
  if (json !== undefined) {
    init.headers = { "Content-Type": "application/json" };
    init.body = JSON.stringify(json);
  }
  const failed = (status: number, code: string): HostFailure => ({ ok: false, status, code, message: null, changed: null });
  const lost = (): HostFailure => failed(0, deadline.aborted ? "timeout" : "unavailable");

  let response: Response;
  try {
    response = await fetch(path, init);
  } catch {
    return lost();
  }
  if (response.ok && narrow === null) return { ok: true, value: null as T };

  let body: unknown;
  try {
    body = await response.json();
  } catch {
    if (deadline.aborted) return lost();
    body = undefined; // the relay's 413 is empty; an unreadable 2xx falls through to `bad_body`
  }
  if (response.ok) {
    const value = narrow === null ? null : narrow(body);
    return value === null ? failed(response.status, "bad_body") : { ok: true, value };
  }
  const { error, message, changed } = isRecord(body) ? body : {};
  return {
    ok: false,
    status: response.status,
    code: typeof error === "string" && error !== "" ? error : "unknown",
    message: typeof message === "string" && message !== "" ? message : null,
    changed: typeof changed === "boolean" ? changed : null,
  };
}

/** `GET /api/admin/hosts` → every host, the token lifetime, and what a command is built from. */
export function listAdminHosts(signal?: AbortSignal): Promise<HostOutcome<AdminHostList>> {
  return call("GET", ADMIN_HOSTS_RELAY_PATH, undefined, asList, signal);
}

/** `POST /api/admin/hosts` → 201 with the pending host and its first token. */
export function createHost(input: { hostId: string; name: string; description: string }): Promise<HostOutcome<{ host: AdminHost; issued: IssuedToken }>> {
  const { hostId, name, description } = input;
  return call("POST", ADMIN_HOSTS_RELAY_PATH, { hostId, name, description }, (body) => {
    if (!isRecord(body)) return null;
    const host = asAdminHost(body.host);
    const issued = host === null ? null : asIssued(body, host.hostId, hostId);
    return host === null || issued === null || issued.kind !== "enroll" ? null : { host, issued };
  });
}

/** `PATCH /api/admin/hosts/{id}`: both fields, always. */
export function editHost(hostId: string, input: { name: string; description: string }): Promise<HostOutcome<AdminHost>> {
  const { name, description } = input;
  return call("PATCH", pathOf(hostId), { name, description }, (body) => {
    const host = isRecord(body) ? asAdminHost(body.host) : null;
    return host?.hostId === hostId ? host : null;
  });
}

/**
 * `POST …/token` → 201. The kind is the issuer's: `rotate` once the host has enrolled (D21).
 * `restartRotation` revokes the newer identity of a waiting rotation at once (`L2-M5-W24` D20).
 */
export function issueHostToken(hostId: string, restartRotation = false): Promise<HostOutcome<IssuedToken>> {
  return call("POST", `${pathOf(hostId)}/token`, { restartRotation }, (body) => (isRecord(body) ? asIssued(body, body.hostId, hostId) : null));
}

/** `POST …/cancel` without a body → 204. */
export function cancelHost(hostId: string): Promise<HostOutcome<null>> {
  return call<null>("POST", `${pathOf(hostId)}/cancel`, undefined, null);
}

/** `POST …/finish` without a body → the host, its old identity revoked. `retiredFile` is only ever compared with `""`. */
export function finishRotation(hostId: string): Promise<HostOutcome<{ host: AdminHost; retiredFile: string }>> {
  return call("POST", `${pathOf(hostId)}/finish`, undefined, (body) => {
    const host = isRecord(body) ? asAdminHost(body.host) : null;
    return !isRecord(body) || host?.hostId !== hostId || typeof body.retiredFile !== "string" ? null : { host, retiredFile: body.retiredFile };
  });
}

/** `DELETE /api/admin/hosts/{id}`. A 404 is also the answer to a repeat that had already succeeded (D-408). */
export function removeHost(hostId: string): Promise<HostOutcome<{ retiredFile: string }>> {
  return call("DELETE", pathOf(hostId), undefined, (body) => (isRecord(body) && typeof body.retiredFile === "string" ? { retiredFile: body.retiredFile } : null));
}
