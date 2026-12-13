/**
 * The SRE agent routes' server-side core (`L2-M3-W04` D1, D25): the switch, the shared secret, the
 * gRPC client, the prelude every handler runs, and the gRPC → HTTP mapping. It is never imported by a
 * Client Component, so `SRE_AGENT_ADDR` and the secret never enter a client bundle (invariant 2), and
 * it logs nothing (D27, D-141): the secret, the address and the agent's text stay out of every log.
 *
 * The routes are not relays (D19): they call the backend for `/me`, and for the people count of the plan
 * rule (`L2-M4-W17` D4), and the agent for the rest.
 */

import { Buffer } from "node:buffer";
import { closeSync, openSync, readSync } from "node:fs";

import { type DescMessage, type MessageShape, toJson } from "@bufbuild/protobuf";
import { type CallOptions, type Client, Code, ConnectError, createClient } from "@connectrpc/connect";

import { backendFetch } from "@/lib/api/backend";
import { crossOriginRefusal, readBounded } from "@/lib/api/relay";
import { ErrorCode, RESPONSE_VERSION } from "@/lib/api/types";
import { InvestigatorService, Provider } from "@/gen/observability/sre/v1/investigator_pb";

import { SreErrorCode } from "./types";
import { agentTransport } from "./transport";

// Invariant 5: every bound is a compile-time constant, not an env key (spec §6.6, `backend.ts:17-19`).

/** Every unary call, the SSE preflight included: the agent's unary work is local SQLite and memory. */
export const SRE_UNARY_TIMEOUT_MS = 10_000;
/** `SendMessage` up to its first message (D16): the agent appends `TurnStarted` before its first yield. */
export const SRE_SEND_TIMEOUT_MS = 10_000;
/** D13: the inbound body bound, the admin relays' 64 KiB; the agent stays the judge of text length. */
export const SRE_MAX_BODY_BYTES = 65_536;
/** `L2-M4-W17` D7: each of the plan check's two reads; 10 + 2 + 2 + 10 = 24 s stays under the browser's 25 s. */
export const SRE_PLAN_CHECK_TIMEOUT_MS = 2_000;
/** The SSE keepalive comment interval (card; WHATWG "every 15 seconds or so", spec §7 F12). */
export const SSE_HEARTBEAT_MS = 15_000;
/** The SSE `retry:` field: the browser's reconnect delay. */
export const SSE_RETRY_MS = 2_000;
/** D11: the SSE's lifetime cap, so the reconnect re-checks the session at least every 10 min. */
export const SSE_MAX_LIFETIME_MS = 600_000;

/** D18: the agent's own secret rule (`secret.py:15-50`): at most 4,096 bytes, stripped, then this shape. */
const SECRET_MAX_BYTES = 4_096;
const SECRET_SHAPE = /^[\x21-\x7e]{32,1024}$/;
const ASCII_WHITESPACE_EDGES = /^[\t\n\v\f\r ]+|[\t\n\v\f\r ]+$/g;

/** `L2-M4-W17` D4: the backend's people count, read only by the plan check. */
const PEOPLE_COUNT_PATH = "/api/v1/users/count";

/** `L2-M4-W17` D6: the refusal's sentence, shown verbatim by the composer (`present.ts` errorText). */
export const PLAN_SINGLE_USER_DETAIL =
  "The SRE agent is on a ChatGPT plan, which may serve only one person, and this frondro install has more than one user. Ask the operator to switch the agent to an OpenAI API key.";

const NO_STORE = { "cache-control": "no-store" } as const;
const JSON_HEADERS = { "content-type": "application/json", "cache-control": "no-store" } as const;

/** `SRE_AGENT_ADDR`, trimmed; unset or blank is `null`, which is "off" (D1, D20). */
export function sreAgentAddr(): string | null {
  const addr = process.env.SRE_AGENT_ADDR?.trim() ?? "";
  return addr === "" ? null : addr;
}

/** The server-side switch W05 reads to hide every entry point (D3). */
export function sreEnabled(): boolean {
  return sreAgentAddr() !== null;
}

let secretCache: { path: string; value: string } | null = null;

/**
 * The web ↔ sre-agent shared secret (D18), read lazily once per process and cached against the
 * `SRE_AGENT_SHARED_SECRET_FILE` path on success only. Unset, unreadable, over 4,096 bytes or
 * malformed is `null`, which the routes answer `503 sre_misconfigured`. Never thrown, never logged.
 */
export function sharedSecret(): string | null {
  const path = process.env.SRE_AGENT_SHARED_SECRET_FILE;
  if (path === undefined || path === "") {
    return null;
  }
  if (secretCache !== null && secretCache.path === path) {
    return secretCache.value;
  }

  // One byte past the bound, so an oversized file is told apart from one exactly at it.
  const buffer = Buffer.alloc(SECRET_MAX_BYTES + 1);
  let length = 0;
  try {
    const fd = openSync(path, "r");
    try {
      for (;;) {
        const read = readSync(fd, buffer, length, buffer.length - length, null);
        if (read === 0) break;
        length += read;
        if (length === buffer.length) break;
      }
    } finally {
      closeSync(fd);
    }
  } catch {
    return null;
  }
  if (length > SECRET_MAX_BYTES) {
    return null;
  }

  // latin1 maps each byte to one code unit, so any non-ASCII byte fails the shape below.
  const value = buffer.toString("latin1", 0, length).replace(ASCII_WHITESPACE_EDGES, "");
  if (!SECRET_SHAPE.test(value)) {
    return null;
  }
  secretCache = { path, value };
  return value;
}

/** The typed `InvestigatorService` client over the cached transport for `addr` (D24). */
export function agentClient(addr: string): Client<typeof InvestigatorService> {
  return createClient(InvestigatorService, agentTransport(addr));
}

/** The per-call options: exactly one `authorization: Bearer <secret>` (proto :13-14, D24) and the deadline (0 = none). */
export function callOptions(secret: string, timeoutMs: number): CallOptions {
  return { headers: { authorization: `Bearer ${secret}` }, timeoutMs };
}

/** Prelude step 5: the client and the secret, or `503 sre_misconfigured` when the secret is unusable. */
export function sreAgent(): { client: Client<typeof InvestigatorService>; secret: string } | Response {
  const addr = sreAgentAddr();
  if (addr === null) {
    return new Response(null, { status: 404, headers: NO_STORE });
  }
  const secret = sharedSecret();
  if (secret === null) {
    return sreError(503, SreErrorCode.Misconfigured);
  }
  return { client: agentClient(addr), secret };
}

/**
 * The prelude every handler runs first (spec §6.2 steps 1–3, D11): off → an empty 404 before the
 * cookie or the body is read; a mutation from another origin → 403 `forbidden` (D12); then the
 * session through the backend's `GET /api/v1/me` (invariant 11), whose non-200 answer is returned
 * as is. `null` means proceed: any signed-in role may (scope :346).
 */
export async function srePrelude(request: Request, mutation: boolean): Promise<Response | null> {
  if (sreAgentAddr() === null) {
    return new Response(null, { status: 404, headers: NO_STORE });
  }
  if (mutation) {
    const refusal = crossOriginRefusal(request);
    if (refusal !== null) {
      return refusal;
    }
  }
  const me = await backendFetch("/api/v1/me", {}, request.headers.get("cookie"));
  return me.status === 200 ? null : me;
}

/**
 * `L2-M4-W17` D3: the ChatGPT plan's single-user rule (scope §3.8, L2 🔶15). `null` means proceed.
 * 1. `GetProviderStatus` on the agent (in memory, never OpenAI), bounded by `SRE_PLAN_CHECK_TIMEOUT_MS`;
 *    a thrown call is its `sreFailure` (fail closed).
 * 2. Any provider but `PROVIDER_CHATGPT_PLAN`, or no status → `null`, and the count is never read. The
 *    provider's state is not consulted: the plan refuses in every state.
 * 3. The backend's people count, with the caller's cookie, bounded the same; its non-200 answer is
 *    returned as is (401 when the session lapsed, 502 from `backendFetch`'s own failures).
 * 4. A body that is not `{"version":1,"people":<safe integer ≥ 0>}` → 502 `bad_gateway`.
 * 5. More than one person → 409 `sre_plan_single_user` with `PLAN_SINGLE_USER_DETAIL`; else `null`.
 */
export async function planTurnRefusal(
  request: Request,
  agent: { client: Client<typeof InvestigatorService>; secret: string },
): Promise<Response | null> {
  let provider: Provider | undefined;
  try {
    const res = await agent.client.getProviderStatus({}, callOptions(agent.secret, SRE_PLAN_CHECK_TIMEOUT_MS));
    provider = res.status?.provider;
  } catch (err) {
    return sreFailure(err);
  }
  if (provider !== Provider.CHATGPT_PLAN) {
    return null;
  }

  const res = await backendFetch(PEOPLE_COUNT_PATH, {}, request.headers.get("cookie"), SRE_PLAN_CHECK_TIMEOUT_MS);
  if (res.status !== 200) {
    return res;
  }
  let body: unknown;
  try {
    body = await res.json();
  } catch {
    return sreError(502, ErrorCode.BadGateway);
  }
  if (typeof body !== "object" || body === null || Array.isArray(body)) {
    return sreError(502, ErrorCode.BadGateway);
  }
  const { version, people } = body as Record<string, unknown>;
  if (version !== RESPONSE_VERSION || typeof people !== "number" || !Number.isSafeInteger(people) || people < 0) {
    return sreError(502, ErrorCode.BadGateway);
  }
  return people > 1 ? sreError(409, SreErrorCode.PlanSingleUser, PLAN_SINGLE_USER_DETAIL) : null;
}

/**
 * The request body as JSON (spec §6.1): an empty 413 over `SRE_MAX_BODY_BYTES`, `400 bad_request`
 * when it is not UTF-8 JSON, and `{ body: undefined }` for a zero-length body. The content type is
 * not checked: the origin check is the CSRF guard, and the route is a pipe (D13).
 */
export async function readJsonBody(request: Request): Promise<{ body: unknown } | Response> {
  const bytes = await readBounded(request, SRE_MAX_BODY_BYTES);
  if (bytes === null) {
    return new Response(null, { status: 413, headers: NO_STORE });
  }
  if (bytes.byteLength === 0) {
    return { body: undefined };
  }
  try {
    return { body: JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)) as unknown };
  } catch {
    return sreError(400, ErrorCode.BadRequest);
  }
}

/** The string under `key` when `body` is a plain object with exactly that one key, else `null` (spec §6.1 step 3). */
export function soleString(body: unknown, key: string): string | null {
  if (typeof body !== "object" || body === null || Array.isArray(body)) {
    return null;
  }
  const keys = Object.keys(body);
  const value = (body as Record<string, unknown>)[key];
  return keys.length === 1 && keys[0] === key && typeof value === "string" ? value : null;
}

/** A success body: `{"version":1, …toJson(<Response>)}` with default JSON options (D9, spec §6.1). */
export function sreJson<Desc extends DescMessage>(status: number, schema: Desc, message: MessageShape<Desc>): Response {
  const json = toJson(schema, message) as Record<string, unknown>;
  return new Response(JSON.stringify({ version: RESPONSE_VERSION, ...json }), { status, headers: JSON_HEADERS });
}

/** An error body: `{"version":1,"error":<code>}`, plus `detail` when non-empty (D9). */
export function sreError(status: number, code: string, detail?: string): Response {
  return new Response(JSON.stringify(sreErrorBody(code, detail)), { status, headers: JSON_HEADERS });
}

function sreErrorBody(code: string, detail?: string): { version: number; error: string; detail?: string } {
  return detail === undefined || detail === "" ? { version: RESPONSE_VERSION, error: code } : { version: RESPONSE_VERSION, error: code, detail };
}

/**
 * Spec §6.3: a gRPC failure as an HTTP status, an error code and, for the five refusal codes the
 * agent itself sends, its `rawMessage` (proto :24, "for people"). Transport failures carry no
 * detail, because connect-node's messages can name the agent address (D9).
 */
export function sreFailureParts(err: unknown): { status: number; body: { version: number; error: string; detail?: string } } {
  const failure = ConnectError.from(err);
  const refusal = (status: number, code: string) => ({ status, body: sreErrorBody(code, failure.rawMessage) });
  const plain = (status: number, code: string) => ({ status, body: sreErrorBody(code) });
  switch (failure.code) {
    case Code.InvalidArgument:
      return refusal(400, SreErrorCode.InvalidArgument);
    case Code.NotFound:
      return refusal(404, SreErrorCode.NotFound);
    case Code.FailedPrecondition:
      return refusal(409, SreErrorCode.FailedPrecondition);
    case Code.ResourceExhausted:
      return refusal(429, SreErrorCode.ResourceExhausted);
    case Code.OutOfRange:
      return refusal(416, SreErrorCode.OutOfRange);
    case Code.Unauthenticated:
      // Gotcha 5: the web's secret is not the agent's; never the session code `unauthenticated`.
      return plain(502, SreErrorCode.Misconfigured);
    case Code.Unavailable:
    case Code.Aborted:
      return plain(503, SreErrorCode.Unavailable);
    case Code.DeadlineExceeded:
      return plain(504, SreErrorCode.Timeout);
    default:
      return plain(502, ErrorCode.BadGateway);
  }
}

/** A thrown agent call as its §6.3 response. */
export function sreFailure(err: unknown): Response {
  const { status, body } = sreFailureParts(err);
  return new Response(JSON.stringify(body), { status, headers: JSON_HEADERS });
}
