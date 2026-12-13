/**
 * The browser's calls to the admin MCP-token relays (`L1-M7-W15`) over `L1-M7-B22`'s API, for the
 * Settings MCP access card (`L1-M7-W16`, 🔶21).
 *
 * **Browser-only.** It never imports `./backend` or `./relay`: the browser reaches the backend only
 * through the same-origin `app/api/admin/**` relays, so `BACKEND_ORIGIN` and the session cookie
 * never enter a client bundle (invariant 2). Every call is bounded by one deadline (invariant 5,
 * D22) and **never throws**: each failure is an outcome. Nothing is logged, and a body is never
 * stringified into a message — the 201 carries the one copy of a secret (design §6.6).
 */

import type { McpToken, McpTokenCreated, McpTokenList, McpTokenUpdated } from "./types";

export const MCP_TOKENS_RELAY_PATH = "/api/admin/mcp-tokens";

/** D22: one deadline per call, above the relay's 10 s upstream (`backend.ts:20`). No retry. Not an env key. */
export const MCP_TOKENS_FETCH_DEADLINE_MS = 15_000;

/** The prefix every secret carries (`auth/mcptokens.go:18`). */
const SECRET_PREFIX = "obs_mcp_";

export function mcpTokenRelayPath(id: string): string {
  return `${MCP_TOKENS_RELAY_PATH}/${encodeURIComponent(id)}`;
}

/**
 * `code` is the body's `error` string, else `"timeout"`, `"unavailable"` (no response),
 * `"bad_body"` (a 2xx that does not narrow) or `"unknown"`. `status` is 0 when no response arrived.
 */
export type McpFailure = { ok: false; status: number; code: string };
export type McpOutcome<T> = { ok: true; value: T } | McpFailure;

/** A test seam (`statsWindow.ts` precedent). */
type CallOptions = { deadlineMs?: number };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

const isText = (value: unknown): value is string => typeof value === "string" && value !== "";
const isTime = (value: unknown): value is string => isText(value) && Number.isFinite(Date.parse(value));

/** Five non-empty strings, both times parseable; anything else is `null`. */
export function asMcpToken(value: unknown): McpToken | null {
  if (!isRecord(value)) return null;
  const { id, label, owner, createdAt, expiresAt } = value;
  if (!isText(id) || !isText(label) || !isText(owner) || !isTime(createdAt) || !isTime(expiresAt)) return null;
  return { id, label, owner, createdAt, expiresAt };
}

/** A bad `mcpEnabled` or `tokens` rejects the body; a bad element is dropped; the order is kept. */
export function asMcpTokenList(value: unknown): McpTokenList | null {
  if (!isRecord(value)) return null;
  const { version, mcpEnabled, tokens } = value;
  if (typeof mcpEnabled !== "boolean" || !Array.isArray(tokens)) return null;
  const accepted: McpToken[] = [];
  for (const element of tokens) {
    const token = asMcpToken(element);
    if (token !== null) accepted.push(token);
  }
  return { version: typeof version === "number" ? version : 0, mcpEnabled, tokens: accepted };
}

function asCreated(value: unknown): McpTokenCreated | null {
  if (!isRecord(value)) return null;
  const token = asMcpToken(value.token);
  const { secret } = value;
  if (token === null || typeof secret !== "string" || !secret.startsWith(SECRET_PREFIX)) return null;
  return { version: typeof value.version === "number" ? value.version : 0, token, secret };
}

function asUpdated(value: unknown): McpTokenUpdated | null {
  if (!isRecord(value)) return null;
  const token = asMcpToken(value.token);
  return token === null ? null : { version: typeof value.version === "number" ? value.version : 0, token };
}

/**
 * One relay call. `json` present means a JSON body with its `Content-Type` (POST, PATCH); absent
 * means neither (GET, DELETE). `narrow` is `null` for the 204 DELETE, whose body is never read.
 * An abort surfaces as a `DOMException`, which is not an `Error` in jsdom, so the cause is read off
 * the deadline's signal.
 */
async function call<T>(path: string, method: string, json: object | undefined, narrow: ((body: unknown) => T | null) | null, signal: AbortSignal | undefined, opts: CallOptions): Promise<McpOutcome<T>> {
  const deadline = AbortSignal.timeout(opts.deadlineMs ?? MCP_TOKENS_FETCH_DEADLINE_MS);
  const init: RequestInit = { method, credentials: "same-origin", cache: "no-store", signal: AbortSignal.any(signal === undefined ? [deadline] : [signal, deadline]) };
  if (json !== undefined) {
    init.headers = { "Content-Type": "application/json" };
    init.body = JSON.stringify(json);
  }
  const lost = (): McpFailure => ({ ok: false, status: 0, code: deadline.aborted ? "timeout" : "unavailable" });

  let response: Response;
  try {
    response = await fetch(path, init);
  } catch {
    return lost();
  }

  if (response.ok) {
    if (narrow === null) return { ok: true, value: null as T };
    let body: unknown;
    try {
      body = await response.json();
    } catch {
      if (deadline.aborted) return lost();
      return { ok: false, status: response.status, code: "bad_body" };
    }
    const value = narrow(body);
    return value === null ? { ok: false, status: response.status, code: "bad_body" } : { ok: true, value };
  }

  // The relay's 413 has an empty body and a 502 is `bad_gateway`: take `error` when it is a string.
  let code = "unknown";
  try {
    const body: unknown = await response.json();
    if (isRecord(body) && typeof body.error === "string" && body.error !== "") code = body.error;
  } catch {
    if (deadline.aborted) return lost();
  }
  return { ok: false, status: response.status, code };
}

/** `GET /api/admin/mcp-tokens` → 200 `{version, mcpEnabled, tokens}`. */
export function listMcpTokens(signal?: AbortSignal, opts: CallOptions = {}): Promise<McpOutcome<McpTokenList>> {
  return call(MCP_TOKENS_RELAY_PATH, "GET", undefined, asMcpTokenList, signal, opts);
}

/** `POST` `{label, expiresAt}` → 201 `{version, token, secret}`; a `secret` without its prefix is `bad_body`. */
export function createMcpToken(input: { label: string; expiresAt: string }, signal?: AbortSignal, opts: CallOptions = {}): Promise<McpOutcome<McpTokenCreated>> {
  return call(MCP_TOKENS_RELAY_PATH, "POST", { label: input.label, expiresAt: input.expiresAt }, asCreated, signal, opts);
}

/** `PATCH /api/admin/mcp-tokens/{id}` `{expiresAt}` → 200 `{version, token}`. */
export function redateMcpToken(id: string, expiresAt: string, signal?: AbortSignal, opts: CallOptions = {}): Promise<McpOutcome<McpTokenUpdated>> {
  return call(mcpTokenRelayPath(id), "PATCH", { expiresAt }, asUpdated, signal, opts);
}

/** `DELETE /api/admin/mcp-tokens/{id}` → 204, no body: the body is never read. */
export function deleteMcpToken(id: string, signal?: AbortSignal, opts: CallOptions = {}): Promise<McpOutcome<null>> {
  return call<null>(mcpTokenRelayPath(id), "DELETE", undefined, null, signal, opts);
}
