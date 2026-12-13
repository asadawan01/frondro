/**
 * The browser's SRE agent client (`L2-M3-W05` §6.2, D26; 🔶10): the conversation list, create,
 * read, delete, send, cancel and resume, `L2-M3-W07`'s graph read (D31) and `L2-M3-W06`'s provider
 * read (D8), over `L2-M3-W04`'s session-checked routes under `/api/sre/…`, plus the event stream's
 * URL and frame parsers.
 *
 * **Browser-only, and it never rejects.** Paths are relative, so the browser reaches the agent only
 * through the web's routes (arch §4.7); it imports nothing from `src/lib/sre/` but the constant
 * `types.ts`, so `SRE_AGENT_ADDR` and the shared secret never enter a client bundle (invariant 2).
 * Every call resolves to a typed `SreOutcome` and carries `SRE_FETCH_DEADLINE_MS` (invariant 5).
 * Success bodies are parsed with the generated schemas and `ignoreUnknownFields`, which skips the
 * envelope's `version` (W04 §6.1). The `statsHistory.ts` pattern.
 */

import { create, fromJson, fromJsonString, toJsonString, type DescMessage, type JsonValue, type MessageShape } from "@bufbuild/protobuf";

import type { DraftContext } from "@/features/sre/context";
import {
  CancelTurnResponseSchema,
  ConversationEventSchema,
  CreateConversationRequestSchema,
  CreateConversationResponseSchema,
  GetConversationResponseSchema,
  GetGraphResponseSchema,
  GetProviderStatusResponseSchema,
  ListConversationsResponseSchema,
  ResumeTurnResponseSchema,
  SendMessageResponseSchema,
  type Conversation,
  type ConversationEvent,
  type Graph,
  type ProviderStatus,
  type Turn,
} from "@/gen/observability/sre/v1/investigator_pb";
import { ErrorCode } from "@/lib/api/types";
import { SreErrorCode } from "@/lib/sre/types";

/**
 * Invariant 5. Above the route's worst case, so the route answers first: `/me` 10 s, the plan check's two reads
 * 2 s each (`L2-M4-W17` D7), then the agent call 10 s = 24 s. Not an env key.
 */
export const SRE_FETCH_DEADLINE_MS = 25_000;

/** `status` 0 is a network failure (`code` "network") or the deadline (`code` "timeout"). */
export type SreError = { status: number; code: string | null; detail: string | null };
export type SreOutcome<T> = { ok: true; value: T } | ({ ok: false } & SreError);

const BASE = "/api/sre/conversations";
const conversationPath = (id: string): string => `${BASE}/${encodeURIComponent(id)}`;
const PARSE = { ignoreUnknownFields: true } as const;

type Raw = { ok: true; status: number; text: string } | ({ ok: false } & SreError);

function failure(status: number, code: string | null, detail: string | null = null): { ok: false } & SreError {
  return { ok: false, status, code, detail };
}

const isTimeout = (err: unknown): boolean => typeof err === "object" && err !== null && (err as { name?: unknown }).name === "TimeoutError";

/** One request; any non-2xx is read leniently for `error` and `detail`. Never throws. */
async function request(method: string, url: string, body?: string): Promise<Raw> {
  const init: RequestInit = { method, signal: AbortSignal.timeout(SRE_FETCH_DEADLINE_MS), cache: "no-store" };
  if (body !== undefined) {
    init.headers = { "content-type": "application/json" };
    init.body = body;
  }
  let response: Response;
  let text: string;
  try {
    response = await fetch(url, init);
    text = await response.text();
  } catch (err) {
    return failure(0, isTimeout(err) ? "timeout" : "network");
  }
  if (response.status >= 200 && response.status < 300) return { ok: true, status: response.status, text };
  let parsed: unknown = null;
  try {
    parsed = JSON.parse(text);
  } catch {
    parsed = null;
  }
  const record = typeof parsed === "object" && parsed !== null ? (parsed as Record<string, unknown>) : {};
  return failure(response.status, typeof record.error === "string" ? record.error : null, typeof record.detail === "string" ? record.detail : null);
}

/** A 2xx body as `schema`, picked by `pick`; an unparseable body or a missing part is a `bad_gateway`. */
async function call<Desc extends DescMessage, T>(method: string, url: string, schema: Desc, pick: (message: MessageShape<Desc>) => T | undefined, body?: string): Promise<SreOutcome<T>> {
  const raw = await request(method, url, body);
  if (!raw.ok) return raw;
  try {
    const value = pick(fromJson(schema, JSON.parse(raw.text) as JsonValue, PARSE));
    if (value !== undefined) return { ok: true, value };
  } catch {
    /* falls through to the typed failure */
  }
  return failure(raw.status, ErrorCode.BadGateway);
}

/**
 * `GET /api/sre/conversations[?pageSize=…][&pageToken=…]`; no `pageSize` = the agent's default, which
 * the agent caps (proto :104-107). `L2-M3-W14` D18: the query is built by hand, page size first, so the
 * old URLs stay byte-for-byte (`URLSearchParams` would write a space as `+`).
 */
export function listConversations(pageToken?: string, pageSize?: number): Promise<SreOutcome<{ conversations: Conversation[]; nextPageToken: string }>> {
  const query = [pageSize === undefined ? "" : `pageSize=${String(pageSize)}`, pageToken === undefined || pageToken === "" ? "" : `pageToken=${encodeURIComponent(pageToken)}`].filter((part) => part !== "");
  const url = query.length === 0 ? BASE : `${BASE}?${query.join("&")}`;
  return call("GET", url, ListConversationsResponseSchema, (m) => ({ conversations: m.conversations, nextPageToken: m.nextPageToken }));
}

/** §6.7: the create body for a draft context; int64 ns as decimal strings, `BigInt` arithmetic (gotcha 8). */
export function contextRequestJson(ctx: DraftContext): string {
  const message = create(CreateConversationRequestSchema, {
    context: {
      container: { hostId: ctx.hostId, containerId: ctx.containerId },
      range: { startUnixNano: BigInt(ctx.fromMs) * 1_000_000n, endUnixNano: BigInt(ctx.toMs) * 1_000_000n },
    },
  });
  return toJsonString(CreateConversationRequestSchema, message);
}

/** `POST /api/sre/conversations`: no body for a free conversation (D5), else the context. */
export function createConversation(context: DraftContext | null): Promise<SreOutcome<Conversation>> {
  return call("POST", BASE, CreateConversationResponseSchema, (m) => m.conversation, context === null ? undefined : contextRequestJson(context));
}

export function getConversation(id: string): Promise<SreOutcome<{ conversation: Conversation; turns: Turn[] }>> {
  return call("GET", conversationPath(id), GetConversationResponseSchema, (m) => (m.conversation === undefined ? undefined : { conversation: m.conversation, turns: m.turns }));
}

export async function deleteConversation(id: string): Promise<SreOutcome<null>> {
  const raw = await request("DELETE", conversationPath(id));
  return raw.ok ? { ok: true, value: null } : raw;
}

/** `L2-M3-W07` D31: `GET /api/sre/graph` → `{"version":1,"graph":Graph}` (W04 H4); the work panel reads it once per chat page. */
export function getGraph(): Promise<SreOutcome<Graph>> {
  return call("GET", "/api/sre/graph", GetGraphResponseSchema, (m) => m.graph);
}

/** `L2-M3-W06` D8: `GET /api/sre/provider` → `{"version":1,"status":ProviderStatus}` (W04 H3); read once per SRE page mount. */
export function getProviderStatus(): Promise<SreOutcome<ProviderStatus>> {
  return call("GET", "/api/sre/provider", GetProviderStatusResponseSchema, (m) => m.status);
}

/** `POST …/messages` with exactly `{"text"}`; the 202 carries the turn's `TurnStarted` (never applied to the store, D27). */
export function sendMessage(id: string, text: string): Promise<SreOutcome<ConversationEvent>> {
  return call("POST", `${conversationPath(id)}/messages`, SendMessageResponseSchema, (m) => m.event, JSON.stringify({ text }));
}

export function cancelTurn(id: string, turnId: string): Promise<SreOutcome<Turn>> {
  return call("POST", `${conversationPath(id)}/cancel`, CancelTurnResponseSchema, (m) => m.turn, JSON.stringify({ turnId }));
}

export function resumeTurn(id: string, turnId: string): Promise<SreOutcome<Turn>> {
  return call("POST", `${conversationPath(id)}/resume`, ResumeTurnResponseSchema, (m) => m.turn, JSON.stringify({ turnId }));
}

/** D14: the first open replays from the start (no query); a Retry resumes after the last applied seq. */
export function eventsUrl(id: string, after?: bigint): string {
  return `${conversationPath(id)}/events${after !== undefined && after > 0n ? `?after=${after.toString()}` : ""}`;
}

/** One SSE `data:` line (proto JSON, no `version`); anything unparseable is `null`. */
export function parseEvent(data: string): ConversationEvent | null {
  try {
    return fromJsonString(ConversationEventSchema, data, PARSE);
  } catch {
    return null;
  }
}

/** The `end` frame `{"version":1,"error":…[,"detail":…]}`, leniently. */
export function parseEnd(data: string): { code: string | null; detail: string | null } {
  try {
    const parsed: unknown = JSON.parse(data);
    if (typeof parsed !== "object" || parsed === null) return { code: null, detail: null };
    const record = parsed as Record<string, unknown>;
    return { code: typeof record.error === "string" ? record.error : null, detail: typeof record.detail === "string" ? record.detail : null };
  } catch {
    return { code: null, detail: null };
  }
}

/** W04 H1: a 401 means the session ended, so the caller redirects to `/login`. */
export const isSignedOut = (e: SreError): boolean => e.status === 401;

/** The two codes the stream and the probe branch on (D14, D15). */
export const SRE_NOT_FOUND: string = SreErrorCode.NotFound;
export const SRE_UNAVAILABLE: string = SreErrorCode.Unavailable;
