import { mkdtempSync, rmSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { create, type DescMessage, fromJson, type MessageInitShape, toJson } from "@bufbuild/protobuf";
import { Code, ConnectError, createRouterTransport, type HandlerContext } from "@connectrpc/connect";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  type AttachResponse,
  AttachResponseSchema,
  CancelTurnResponseSchema,
  type ConversationEvent,
  ConversationEventSchema,
  CreateConversationResponseSchema,
  GetConversationResponseSchema,
  GetGraphResponseSchema,
  GetProviderStatusResponseSchema,
  InvestigatorService,
  ListConversationsResponseSchema,
  Provider,
  ProviderState,
  ResumeTurnResponseSchema,
  SendMessageResponseSchema,
  TurnState,
} from "@/gen/observability/sre/v1/investigator_pb";
import { SRE_FETCH_DEADLINE_MS } from "@/lib/api/sre";
import { SRE_PLAN_CHECK_TIMEOUT_MS, SSE_HEARTBEAT_MS, SSE_MAX_LIFETIME_MS, sreEnabled } from "@/lib/sre/agent";
import { type AttachFn, eventStream } from "@/lib/sre/sse";

import { POST as cancelTurn } from "./conversations/[id]/cancel/route";
import { GET as events } from "./conversations/[id]/events/route";
import { POST as sendMessage } from "./conversations/[id]/messages/route";
import { POST as resumeTurn } from "./conversations/[id]/resume/route";
import { DELETE as deleteConversation, GET as getConversation } from "./conversations/[id]/route";
import { POST as createConversation, GET as listConversations } from "./conversations/route";
import { GET as graph } from "./graph/route";
import { GET as provider } from "./provider/route";

// The fake agent behind the routes (spec L2-M3-W04 §10): an in-memory InvestigatorService through
// connect's router transport, so no test leaves the process. `transport.test.ts` covers the real one.
const fake = vi.hoisted(() => ({ transport: undefined as unknown }));
vi.mock("@/lib/sre/transport", () => ({ agentTransport: () => fake.transport, SRE_CONNECT_TIMEOUT_MS: 5_000 }));

const COOKIE = "obs_session=header.payload.sig";
const ME_OK = '{"version":1,"user":{"username":"u","role":"viewer"}}';
const SECRET = "w04-test-secret-".padEnd(40, "x");
const ADDR = "sre-agent:50051";

const RESPONSES = {
  create: { conversation: { conversationId: "c1", createdUnixNano: 1_700_000_000_000_000_000n } },
  list: { conversations: [{ conversationId: "c1", title: "why", lastSeq: 3n }], nextPageToken: "n2" },
  get: { conversation: { conversationId: "c1", title: "why" }, turns: [{ turnId: "t1", number: 1, state: TurnState.COMPLETED, firstSeq: 1n }] },
  turn: { turn: { turnId: "t1", number: 1, state: TurnState.CANCELLED } },
  graph: { graph: { configDigest: "d1", nodes: [{ nodeId: "router", label: "Router", x: 1.5 }], edges: [{ fromNodeId: "router", toNodeId: "answer" }] } },
  provider: { status: { provider: Provider.CHATGPT_PLAN, state: ProviderState.READY, signInExpiresUnixNano: 5n } },
};

type Call = { method: string; request: Record<string, unknown>; authorization: string | null; signal: AbortSignal; timeoutMs: number | undefined };

function event(seq: number, turnId = "t1"): ConversationEvent {
  return create(ConversationEventSchema, { seq: BigInt(seq), timeUnixNano: BigInt(seq) * 1_000n, turnId, kind: { case: "answerDelta", value: { text: `part ${seq}` } } });
}

/** The agent's state and what it saw; rebuilt per test. */
function fakeAgent() {
  const agent = {
    calls: [] as Call[],
    events: [] as ConversationEvent[],
    lastSeq: undefined as bigint | undefined,
    fail: new Map<string, ConnectError>(),
    provider: RESPONSES.provider as MessageInitShape<typeof GetProviderStatusResponseSchema>,
    wakers: [] as (() => void)[],
    append(e: ConversationEvent) {
      agent.events.push(e);
      for (const wake of agent.wakers.splice(0)) wake();
    },
    called: (method: string) => agent.calls.filter((c) => c.method === method),
  };
  const enter = (method: string, request: object, ctx: HandlerContext) => {
    agent.calls.push({ method, request: request as Record<string, unknown>, authorization: ctx.requestHeader.get("authorization"), signal: ctx.signal, timeoutMs: ctx.timeoutMs() });
    const failure = agent.fail.get(method);
    if (failure !== undefined) throw failure;
  };
  const idle = (ctx: HandlerContext) =>
    new Promise<void>((resolve) => {
      agent.wakers.push(resolve);
      ctx.signal.addEventListener("abort", () => resolve(), { once: true });
    });
  fake.transport = createRouterTransport(({ service }) => {
    service(InvestigatorService, {
      createConversation: (req, ctx) => (enter("createConversation", req, ctx), RESPONSES.create),
      listConversations: (req, ctx) => (enter("listConversations", req, ctx), RESPONSES.list),
      getConversation: (req, ctx) => {
        enter("getConversation", req, ctx);
        return { ...RESPONSES.get, conversation: { ...RESPONSES.get.conversation, lastSeq: agent.lastSeq ?? BigInt(agent.events.length) } };
      },
      deleteConversation: (req, ctx) => (enter("deleteConversation", req, ctx), {}),
      cancelTurn: (req, ctx) => (enter("cancelTurn", req, ctx), RESPONSES.turn),
      resumeTurn: (req, ctx) => (enter("resumeTurn", req, ctx), RESPONSES.turn),
      getGraph: (req, ctx) => (enter("getGraph", req, ctx), RESPONSES.graph),
      getProviderStatus: (req, ctx) => (enter("getProviderStatus", req, ctx), agent.provider),
      async *sendMessage(req, ctx) {
        enter("sendMessage", req, ctx);
        yield { event: { seq: 7n, turnId: "t4", kind: { case: "turnStarted", value: { number: 4, configDigest: "d1" } } } };
        await idle(ctx);
      },
      async *attach(req, ctx) {
        enter("attach", req, ctx);
        let next = req.fromSeq > 1n ? req.fromSeq : 1n;
        while (!ctx.signal.aborted) {
          for (; next <= BigInt(agent.events.length); next += 1n) yield { event: agent.events[Number(next) - 1] };
          await idle(ctx);
        }
      },
    });
  });
  return agent;
}

let agent: ReturnType<typeof fakeAgent>;
let dir: string;
let files = 0;

function secretFile(content: string): string {
  const path = join(dir, `secret-${++files}`);
  writeFileSync(path, content);
  return path;
}

const COUNT_URL = "http://127.0.0.1:8080/api/v1/users/count";
const people = (n: number) => ({ status: 200, body: `{"version":1,"people":${n}}` });

/** `/me` answers `status`/`body`; the people count (L2-M4-W17) answers `count`, or rejects with it. */
function stubMe(status = 200, body = ME_OK, count: { status: number; body: string } | Error = people(1)) {
  const fetchMock = vi.fn<(url: string, init: RequestInit) => Promise<Response>>(async (url) => {
    if (url !== COUNT_URL) return new Response(body, { status, headers: { "content-type": "application/json" } });
    if (count instanceof Error) throw count;
    return new Response(count.body, { status: count.status, headers: { "content-type": "application/json" } });
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

function request(path: string, init: { method?: string; body?: string; headers?: Record<string, string> } = {}): Request {
  return new Request(`http://localhost:3000${path}`, { method: init.method ?? "GET", body: init.body, headers: { cookie: COOKIE, ...init.headers } });
}

const params = (id = "c1") => ({ params: Promise.resolve({ id }) });
const success = <D extends DescMessage>(schema: D, init: MessageInitShape<D>) => ({ version: 1, ...(toJson(schema, create(schema, init)) as object) });

type Handler = { name: string; mutation: boolean; build: (headers?: Record<string, string>) => Request; call: (r: Request) => Promise<Response> };

/** The ten handlers of the eight route files, each with a body that would pass its own parsing. */
const HANDLERS: Handler[] = [
  { name: "list", mutation: false, build: (h) => request("/api/sre/conversations", { headers: h }), call: (r) => listConversations(r) },
  { name: "create", mutation: true, build: (h) => request("/api/sre/conversations", { method: "POST", body: "{}", headers: h }), call: (r) => createConversation(r) },
  { name: "get", mutation: false, build: (h) => request("/api/sre/conversations/c1", { headers: h }), call: (r) => getConversation(r, params()) },
  { name: "delete", mutation: true, build: (h) => request("/api/sre/conversations/c1", { method: "DELETE", headers: h }), call: (r) => deleteConversation(r, params()) },
  { name: "send", mutation: true, build: (h) => request("/api/sre/conversations/c1/messages", { method: "POST", body: '{"text":"hi"}', headers: h }), call: (r) => sendMessage(r, params()) },
  { name: "events", mutation: false, build: (h) => request("/api/sre/conversations/c1/events", { headers: h }), call: (r) => events(r, params()) },
  { name: "cancel", mutation: true, build: (h) => request("/api/sre/conversations/c1/cancel", { method: "POST", body: '{"turnId":"t1"}', headers: h }), call: (r) => cancelTurn(r, params()) },
  { name: "resume", mutation: true, build: (h) => request("/api/sre/conversations/c1/resume", { method: "POST", body: '{"turnId":"t1"}', headers: h }), call: (r) => resumeTurn(r, params()) },
  { name: "graph", mutation: false, build: (h) => request("/api/sre/graph", { headers: h }), call: (r) => graph(r) },
  { name: "provider", mutation: false, build: (h) => request("/api/sre/provider", { headers: h }), call: (r) => provider(r) },
];

/** An SSE body read frame by frame (a frame ends with a blank line); `null` once the stream ends. */
function frames(response: Response) {
  const reader = (response.body as ReadableStream<Uint8Array>).getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  return {
    async next(): Promise<string | null> {
      for (;;) {
        const end = buffer.indexOf("\n\n");
        if (end >= 0) {
          const frame = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          return frame;
        }
        const { done, value } = await reader.read();
        if (done) return null;
        buffer += decoder.decode(value, { stream: true });
      }
    },
    async rest(): Promise<string[]> {
      const out: string[] = [];
      for (let frame = await this.next(); frame !== null; frame = await this.next()) out.push(frame);
      return out;
    },
    cancel: () => reader.cancel(),
  };
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "w04-"));
  vi.stubEnv("SRE_AGENT_ADDR", ADDR);
  vi.stubEnv("SRE_AGENT_SHARED_SECRET_FILE", secretFile(`${SECRET}\n`)); // a fresh path per test: the cache is keyed by path
  agent = fakeAgent();
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  rmSync(dir, { recursive: true, force: true });
});

describe("SRE routes, off and session (L2-M3-W04)", () => {
  // T1 (AC1 leg 1, AC2) — off means off: an empty 404 before the cookie, the body, the backend or the agent.
  it("T1 — with SRE_AGENT_ADDR unset or blank every handler answers an empty 404 and touches nothing", async () => {
    for (const value of [undefined, "  "]) {
      vi.stubEnv("SRE_AGENT_ADDR", value);
      const fetchMock = stubMe();
      expect(sreEnabled(), String(value)).toBe(false);
      for (const handler of HANDLERS) {
        const req = handler.build();
        const res = await handler.call(req);
        expect(res.status, handler.name).toBe(404);
        expect(await res.text(), handler.name).toBe("");
        expect(res.headers.get("cache-control"), handler.name).toBe("no-store");
        expect(req.bodyUsed, handler.name).toBe(false);
      }
      expect(fetchMock).not.toHaveBeenCalled();
    }
    expect(agent.calls).toEqual([]);
    vi.stubEnv("SRE_AGENT_ADDR", ADDR);
    expect(sreEnabled()).toBe(true);
  });

  // T2 (AC1 leg 2, AC3) — the denial case (design §8): /me decides before any agent call, its answer as is.
  it("T2 — a signed-out request gets /me's 401 from every handler, and a down backend its 502", async () => {
    const unauthenticated = '{"version":1,"error":"unauthenticated"}';
    for (const handler of HANDLERS) {
      const fetchMock = stubMe(401, unauthenticated);
      const res = await handler.call(handler.build());
      expect(res.status, handler.name).toBe(401);
      expect(await res.text(), handler.name).toBe(unauthenticated);
      const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
      expect(url, handler.name).toBe("http://127.0.0.1:8080/api/v1/me");
      expect(new Headers(init.headers).get("cookie"), handler.name).toBe(COOKIE);
    }
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new TypeError("fetch failed")));
    const down = await provider(request("/api/sre/provider"));
    expect(down.status).toBe(502);
    expect(await down.json()).toEqual({ version: 1, error: "bad_gateway" });
    expect(agent.calls).toEqual([]);
  });

  // T3 (AC3) — D12: a cookie-authenticated mutation from another origin is refused before /me.
  it("T3 — every mutating handler refuses a cross-origin request with 403 forbidden; a GET is not refused", async () => {
    const crossOrigin: Record<string, string>[] = [
      { "sec-fetch-site": "cross-site" },
      { "sec-fetch-site": "same-site" },
      { origin: "http://evil.example", host: "dash.local:3000" },
    ];
    const fetchMock = stubMe();
    for (const handler of HANDLERS.filter((h) => h.mutation)) {
      for (const headers of crossOrigin) {
        const res = await handler.call(handler.build(headers));
        expect(res.status, `${handler.name} ${JSON.stringify(headers)}`).toBe(403);
        expect(await res.json()).toEqual({ version: 1, error: "forbidden" });
      }
    }
    expect(fetchMock).not.toHaveBeenCalled();
    expect(agent.calls).toEqual([]);

    const control = await provider(request("/api/sre/provider", { headers: { "sec-fetch-site": "cross-site" } }));
    expect(control.status).toBe(200);
  });
});

describe("SRE routes, the agent contract (L2-M3-W04)", () => {
  // T4 (AC4) — each handler's request, success body and the secret on every call.
  it("T4 — every unary handler sends its request with the secret and answers {version:1, …toJson}", async () => {
    stubMe();
    const json = async (res: Response, status: number) => {
      expect(res.status).toBe(status);
      expect(res.headers.get("cache-control")).toBe("no-store");
      return res.json();
    };

    expect(await json(await createConversation(request("/api/sre/conversations", { method: "POST" })), 201)).toEqual(success(CreateConversationResponseSchema, RESPONSES.create));
    expect(agent.called("createConversation")[0]?.request.context).toBeUndefined();
    const context = { container: { hostId: "host_01", containerId: "abc" }, range: { startUnixNano: "1700000000000000000", endUnixNano: "1700000060000000000" } };
    await createConversation(request("/api/sre/conversations", { method: "POST", body: JSON.stringify({ context }) }));
    expect(agent.called("createConversation")[1]?.request.context).toMatchObject({
      container: { hostId: "host_01", containerId: "abc" },
      range: { startUnixNano: 1_700_000_000_000_000_000n, endUnixNano: 1_700_000_060_000_000_000n },
    });

    expect(await json(await listConversations(request("/api/sre/conversations?pageSize=5&pageToken=p&x=1")), 200)).toEqual(success(ListConversationsResponseSchema, RESPONSES.list));
    expect(agent.called("listConversations")[0]?.request).toMatchObject({ pageSize: 5, pageToken: "p" });

    expect(await json(await getConversation(request("/api/sre/conversations/c9"), params("c9")), 200)).toEqual(
      success(GetConversationResponseSchema, RESPONSES.get),
    );
    const deleted = await deleteConversation(request("/api/sre/conversations/c9", { method: "DELETE" }), params("c9"));
    expect(deleted.status).toBe(204);
    expect(deleted.body).toBeNull();
    expect(agent.called("deleteConversation")[0]?.request).toMatchObject({ conversationId: "c9" });

    const turn = { method: "POST", body: '{"turnId":"t2"}' };
    expect(await json(await cancelTurn(request("/api/sre/conversations/c9/cancel", turn), params("c9")), 200)).toEqual(success(CancelTurnResponseSchema, RESPONSES.turn));
    expect(await json(await resumeTurn(request("/api/sre/conversations/c9/resume", turn), params("c9")), 200)).toEqual(success(ResumeTurnResponseSchema, RESPONSES.turn));
    for (const method of ["cancelTurn", "resumeTurn"]) {
      expect(agent.called(method)[0]?.request, method).toMatchObject({ conversationId: "c9", turnId: "t2" });
    }

    expect(await json(await graph(request("/api/sre/graph")), 200)).toEqual(success(GetGraphResponseSchema, RESPONSES.graph));
    expect(await json(await provider(request("/api/sre/provider")), 200)).toEqual(success(GetProviderStatusResponseSchema, RESPONSES.provider));

    expect(agent.calls.length).toBe(12); // L2-M4-W17 D3: one getProviderStatus per guarded call (two creates, one resume)
    for (const call of agent.calls) {
      expect(call.authorization, call.method).toBe(`Bearer ${SECRET}`);
    }
  });

  // T5 (AC4) — spec §6.3: the agent's refusals keep their text; transport failures never leak the address.
  it("T5 — gRPC failures map to HTTP per §6.3, and no body carries the secret or the agent address", async () => {
    stubMe();
    const rows: [Code, string, number, string, boolean][] = [
      [Code.InvalidArgument, "the page token is not this agent's", 400, "sre_invalid_argument", true],
      [Code.NotFound, "conversation c1 was not found", 404, "sre_not_found", true],
      [Code.FailedPrecondition, "turn t1 is running", 409, "sre_failed_precondition", true],
      [Code.ResourceExhausted, "the agent is running its maximum of 4 turns", 429, "sre_resource_exhausted", true],
      [Code.OutOfRange, "from_seq 9 is beyond 6", 416, "sre_out_of_range", true],
      [Code.Unauthenticated, `the shared secret is missing or wrong`, 502, "sre_misconfigured", false],
      [Code.Unavailable, `getaddrinfo ENOTFOUND ${ADDR}`, 503, "sre_unavailable", false],
      [Code.Aborted, `read ECONNRESET ${ADDR} Bearer ${SECRET}`, 503, "sre_unavailable", false],
      [Code.DeadlineExceeded, `the operation timed out on ${ADDR}`, 504, "sre_timeout", false],
      [Code.Internal, `http/2 stream closed with error code INTERNAL_ERROR ${ADDR}`, 502, "bad_gateway", false],
    ];
    for (const [code, message, status, error, detail] of rows) {
      agent.fail.set("getConversation", new ConnectError(message, code));
      const res = await getConversation(request("/api/sre/conversations/c1"), params());
      const text = await res.text();
      expect(res.status, error).toBe(status);
      expect(JSON.parse(text), error).toEqual(detail ? { version: 1, error, detail: message } : { version: 1, error });
      expect(text, error).not.toContain(SECRET);
      expect(text, error).not.toContain(ADDR);
      expect([...res.headers.values()].join(" "), error).not.toContain(ADDR);
    }
  });

  // T6 (AC1 leg 3, AC4) — D16: the refusal of a send during a running turn, and the 202 that detaches.
  it("T6 — a send while a turn runs gets the agent's 409; a started turn answers 202 and detaches without cancelling", async () => {
    stubMe();
    const refusal = "turn t3 is running; send after it finishes, or cancel or resume it";
    agent.fail.set("sendMessage", new ConnectError(refusal, Code.FailedPrecondition));
    const refused = await sendMessage(request("/api/sre/conversations/c1/messages", { method: "POST", body: '{"text":"and now?"}' }), params());
    expect(refused.status).toBe(409);
    expect(await refused.json()).toEqual({ version: 1, error: "sre_failed_precondition", detail: refusal });

    agent.fail.clear();
    const started = await sendMessage(request("/api/sre/conversations/c1/messages", { method: "POST", body: '{"text":"why did it restart?"}' }), params());
    expect(started.status).toBe(202);
    expect(await started.json()).toEqual(
      success(SendMessageResponseSchema, { event: { seq: 7n, turnId: "t4", kind: { case: "turnStarted", value: { number: 4, configDigest: "d1" } } } }),
    );
    const sent = agent.called("sendMessage")[1] as Call;
    expect(sent.request).toMatchObject({ conversationId: "c1", text: "why did it restart?" });
    await vi.waitFor(() => expect(sent.signal.aborted).toBe(true));
    expect(agent.called("cancelTurn")).toEqual([]);
  });

  // T7 (AC4) — D13 and §6.1: the web's own refusals come after /me and before any agent call.
  it("T7 — oversized, malformed and mistyped input is refused 413 / 400 without calling the agent", async () => {
    const fetchMock = stubMe();
    const tooLarge = await sendMessage(request("/api/sre/conversations/c1/messages", { method: "POST", body: "x".repeat(65_537) }), params());
    expect(tooLarge.status).toBe(413);
    expect(await tooLarge.text()).toBe("");

    const bad: [string, () => Promise<Response>][] = [
      ...["not json", '{"text":5}', '{"text":"x","extra":1}', "[]"].map(
        (body): [string, () => Promise<Response>] => [body, () => sendMessage(request("/api/sre/conversations/c1/messages", { method: "POST", body }), params())],
      ),
      ['{"context":{"bogus":1}}', () => createConversation(request("/api/sre/conversations", { method: "POST", body: '{"context":{"bogus":1}}' }))],
      ["pageSize=abc", () => listConversations(request("/api/sre/conversations?pageSize=abc"))],
    ];
    for (const [name, run] of bad) {
      const res = await run();
      expect(res.status, name).toBe(400);
      expect(await res.json(), name).toEqual({ version: 1, error: "bad_request" });
    }
    expect(fetchMock).toHaveBeenCalledTimes(bad.length + 1);
    expect(agent.calls).toEqual([]);
  });

  // T12 (AC4) — D18: the secret is read once, stripped, shape-checked and cached by path; unusable is 503.
  it("T12 — an unusable secret is 503 sre_misconfigured; a valid one is stripped and cached by path", async () => {
    stubMe();
    const misconfigured = async (name: string) => {
      const res = await provider(request("/api/sre/provider"));
      expect(res.status, name).toBe(503);
      expect(await res.json(), name).toEqual({ version: 1, error: "sre_misconfigured" });
    };
    vi.stubEnv("SRE_AGENT_SHARED_SECRET_FILE", undefined);
    await misconfigured("unset");
    for (const [name, path] of [
      ["missing", join(dir, "absent")],
      ["too short", secretFile("w04-test-secret-xxxx")],
      ["inner space", secretFile("w04-test-secret xxxxxxxxxxxxxxxxxxxxxxxxx")],
      ["4,097 bytes", secretFile(SECRET.padEnd(4_097, " "))], // valid once stripped: only the byte bound refuses it
    ] as const) {
      vi.stubEnv("SRE_AGENT_SHARED_SECRET_FILE", path);
      await misconfigured(name);
    }
    expect(agent.calls).toEqual([]);

    const valid = secretFile(`\t${SECRET}\r\n`);
    vi.stubEnv("SRE_AGENT_SHARED_SECRET_FILE", valid);
    expect((await provider(request("/api/sre/provider"))).status).toBe(200);
    unlinkSync(valid);
    expect((await provider(request("/api/sre/provider"))).status).toBe(200);
    expect(agent.calls.map((c) => c.authorization)).toEqual([`Bearer ${SECRET}`, `Bearer ${SECRET}`]);

    vi.stubEnv("SRE_AGENT_SHARED_SECRET_FILE", join(dir, "other"));
    await misconfigured("a different, missing path");
  });
});

describe("the ChatGPT plan's single-user rule (L2-M4-W17)", () => {
  const PLAN_REFUSAL =
    '{"version":1,"error":"sre_plan_single_user","detail":"The SRE agent is on a ChatGPT plan, which may serve only one person, and this frondro install has more than one user. Ask the operator to switch the agent to an OpenAI API key."}';
  const guarded = (name: string) => HANDLERS.find((h) => h.name === name) as Handler;
  const TURN: Record<string, [string, number]> = { send: ["sendMessage", 202], resume: ["resumeTurn", 200], create: ["createConversation", 201] };
  const plan = (state: ProviderState) => ({ status: { provider: Provider.CHATGPT_PLAN, state } });

  // W17-T1 (AC1, AC2) — D3, D6: plan + more than one person → 409 before any turn RPC; the state is not consulted.
  it("W17-T1 — with the plan and two or more people, send, resume and create are refused 409 after only getProviderStatus", async () => {
    const rows: [string, number, ProviderState][] = [];
    for (const name of ["send", "resume", "create"]) for (const n of [2, 5]) rows.push([name, n, ProviderState.READY]);
    rows.push(["send", 2, ProviderState.PAUSED]);
    for (const [name, n, state] of rows) {
      const why = `${name} people=${n} state=${state}`;
      agent.calls = [];
      agent.provider = plan(state);
      const fetchMock = stubMe(200, ME_OK, people(n));
      const res = await guarded(name).call(guarded(name).build());
      expect(res.status, why).toBe(409);
      expect(res.headers.get("cache-control"), why).toBe("no-store");
      expect(await res.text(), why).toBe(PLAN_REFUSAL);
      expect(agent.calls.map((c) => c.method), why).toEqual(["getProviderStatus"]);
      const [url, init] = fetchMock.mock.calls[1] as [string, RequestInit];
      expect(url, why).toBe(COUNT_URL);
      expect(new Headers(init.headers).get("cookie"), why).toBe(COOKIE);
    }
  });

  // W17-T2 (AC1, AC2) — one person, or not the plan, is unchanged; a non-plan provider never reads the count.
  it("W17-T2 — with one person, or the API key or no provider, send, resume and create proceed", async () => {
    const rows: [string, MessageInitShape<typeof GetProviderStatusResponseSchema>, number, boolean][] = [
      ["plan, 0 people", plan(ProviderState.READY), 0, true],
      ["plan, 1 person", plan(ProviderState.READY), 1, true],
      ["API key, 3 people", { status: { provider: Provider.OPENAI_API_KEY, state: ProviderState.READY } }, 3, false],
      ["unspecified, 3 people", { status: { provider: Provider.UNSPECIFIED } }, 3, false],
    ];
    for (const [why, status, n, counted] of rows) {
      agent.provider = status;
      for (const name of ["send", "resume", "create"]) {
        const [method, ok] = TURN[name] as [string, number];
        agent.calls = [];
        const fetchMock = stubMe(200, ME_OK, people(n));
        const res = await guarded(name).call(guarded(name).build());
        expect(res.status, `${why} ${name}`).toBe(ok);
        expect(agent.calls.map((c) => c.method), `${why} ${name}`).toEqual(["getProviderStatus", method]);
        const urls = fetchMock.mock.calls.map(([url]) => url);
        expect(urls, `${why} ${name}`).toEqual(counted ? ["http://127.0.0.1:8080/api/v1/me", COUNT_URL] : ["http://127.0.0.1:8080/api/v1/me"]);
      }
    }
  });

  // W17-T3 (AC2) — D3, D7: an unreadable provider or count fails closed, never with a turn, never leaking the agent.
  it("W17-T3 — a failed provider read or an unusable count refuses the send with no turn RPC", async () => {
    const badGateway = { status: 502, body: '{"version":1,"error":"bad_gateway"}' };
    const rows: [string, { status: number; body: string } | Error, ConnectError | null, number, string][] = [
      ["count 401", { status: 401, body: '{"version":1,"error":"unauthenticated"}' }, null, 401, '{"version":1,"error":"unauthenticated"}'],
      ["count fetch rejects", new TypeError("fetch failed"), null, 502, badGateway.body],
      ...['{"version":1}', '{"version":1,"people":-1}', '{"version":1,"people":1.5}', '{"version":1,"people":"1"}', '{"version":2,"people":1}', "[1]"].map(
        (body): [string, { status: number; body: string }, null, number, string] => [`count ${body}`, { status: 200, body }, null, 502, badGateway.body],
      ),
      ["provider Unavailable", people(5), new ConnectError(`connect ECONNREFUSED ${ADDR}`, Code.Unavailable), 503, '{"version":1,"error":"sre_unavailable"}'],
      ["provider DeadlineExceeded", people(5), new ConnectError(`timed out on ${ADDR}`, Code.DeadlineExceeded), 504, '{"version":1,"error":"sre_timeout"}'],
    ];
    for (const [why, count, failure, status, body] of rows) {
      agent.calls = [];
      agent.fail.clear();
      if (failure !== null) agent.fail.set("getProviderStatus", failure);
      const fetchMock = stubMe(200, ME_OK, count);
      const res = await sendMessage(request("/api/sre/conversations/c1/messages", { method: "POST", body: '{"text":"hi"}' }), params());
      const text = await res.text();
      expect(res.status, why).toBe(status);
      expect(text, why).toBe(body);
      expect(text, why).not.toContain(ADDR);
      expect(text, why).not.toContain(SECRET);
      expect(agent.called("sendMessage"), why).toEqual([]);
      if (failure !== null) expect(fetchMock.mock.calls.map(([url]) => url), why).not.toContain(COUNT_URL);
    }
    // Invariant 5: the guard's provider read is bounded by its own 2 s, and the route's worst case stays under the browser's.
    const timeout = agent.called("getProviderStatus")[0]?.timeoutMs ?? Infinity;
    expect(timeout).toBeGreaterThan(0);
    expect(timeout).toBeLessThanOrEqual(SRE_PLAN_CHECK_TIMEOUT_MS);
    expect(SRE_FETCH_DEADLINE_MS).toBeGreaterThan(10_000 + 2 * SRE_PLAN_CHECK_TIMEOUT_MS + 10_000);
  });

  // W17-T4 (AC2) — D11: reading, cancelling and deleting are unguarded, even with the plan and five people.
  it("W17-T4 — list, get, events, cancel, delete, graph and provider never run the plan check", async () => {
    const fetchMock = stubMe(200, ME_OK, people(5));
    const want: Record<string, number> = { list: 200, get: 200, events: 200, cancel: 200, delete: 204, graph: 200, provider: 200 };
    for (const handler of HANDLERS.filter((h) => h.name in want)) {
      const res = await handler.call(handler.build());
      expect(res.status, handler.name).toBe(want[handler.name]);
      if (handler.name === "events") {
        const stream = frames(res);
        expect(await stream.next()).toBe("retry: 2000");
        await stream.cancel();
      }
    }
    expect(fetchMock.mock.calls.map(([url]) => url)).not.toContain(COUNT_URL);
    expect(agent.called("getProviderStatus").length).toBe(1); // the provider handler's own read
  });
});

describe("SRE events stream (L2-M3-W04)", () => {
  // T8 (AC1 leg 4, AC5) — the Done-when's reconnect: Last-Event-ID n resumes at n + 1, no duplicate, no gap.
  it("T8 — an SSE client that reconnects with Last-Event-ID receives no duplicate and no gap", async () => {
    stubMe();
    for (let seq = 1; seq <= 5; seq++) agent.append(event(seq));
    const seen: { id: string; data: string }[] = [];
    const take = async (stream: ReturnType<typeof frames>) => {
      const [id, data] = ((await stream.next()) ?? "").split("\n");
      seen.push({ id: id?.replace("id: ", "") ?? "", data: data?.replace("data: ", "") ?? "" });
    };

    const first = await events(request("/api/sre/conversations/c1/events"), params());
    expect(first.status).toBe(200);
    expect(first.headers.get("content-type")).toBe("text/event-stream; charset=utf-8");
    expect(first.headers.get("cache-control")).toBe("no-store, no-transform");
    expect(first.headers.get("x-accel-buffering")).toBe("no");
    const one = frames(first);
    expect(await one.next()).toBe("retry: 2000");
    for (let i = 0; i < 3; i++) await take(one);
    await one.cancel(); // the browser drops the connection
    await vi.waitFor(() => expect(agent.called("attach")[0]?.signal.aborted).toBe(true));

    const second = await events(request("/api/sre/conversations/c1/events", { headers: { "last-event-id": "3" } }), params());
    const two = frames(second);
    expect(await two.next()).toBe("retry: 2000");
    await vi.waitFor(() => expect(agent.called("attach")[1]?.request.fromSeq).toBe(4n));
    await take(two);
    await take(two);
    agent.append(event(6)); // live, after the replay
    await take(two);
    await two.cancel();

    expect(seen.map((s) => s.id)).toEqual(["1", "2", "3", "4", "5", "6"]);
    expect(seen.map((s) => fromJson(ConversationEventSchema, JSON.parse(s.data)))).toEqual(agent.events);
  });

  // T9 (AC5) — D17: the from_seq sources, the grammar, and the preflight's statuses before any event.
  it("T9 — from_seq comes from Last-Event-ID, then ?after, then 0; bad values, 416 and a preflight 404 stop before Attach", async () => {
    stubMe();
    agent.lastSeq = 20n;
    for (const [name, path, headers, want] of [
      ["neither", "", {}, 0n],
      ["after", "?after=7", {}, 8n],
      ["header wins", "?after=7", { "last-event-id": "2" }, 3n],
    ] as const) {
      const res = await events(request(`/api/sre/conversations/c1/events${path}`, { headers }), params());
      expect(res.status, name).toBe(200);
      const stream = frames(res);
      expect(await stream.next(), name).toBe("retry: 2000"); // the read that starts Attach
      await vi.waitFor(() => expect(agent.called("attach").at(-1)?.request.fromSeq, name).toBe(want));
      await stream.cancel();
    }
    const attaches = agent.called("attach").length;

    for (const value of ["abc", "-1", "01", "18446744073709551615"]) {
      const res = await events(request("/api/sre/conversations/c1/events", { headers: { "last-event-id": value } }), params());
      expect(res.status, value).toBe(400);
      expect(await res.json(), value).toEqual({ version: 1, error: "bad_request" });
    }
    agent.lastSeq = 5n;
    const beyond = await events(request("/api/sre/conversations/c1/events", { headers: { "last-event-id": "9" } }), params());
    expect(beyond.status).toBe(416);
    expect(await beyond.json()).toEqual({ version: 1, error: "sre_out_of_range" });
    agent.fail.set("getConversation", new ConnectError("conversation c1 was not found", Code.NotFound));
    const gone = await events(request("/api/sre/conversations/c1/events"), params());
    expect(gone.status).toBe(404);
    expect(await gone.json()).toEqual({ version: 1, error: "sre_not_found", detail: "conversation c1 was not found" });
    expect(agent.called("attach").length).toBe(attaches);
  });

  // T10 (AC5) — invariant 5: a keepalive comment while idle, and a normal close at the lifetime cap.
  it("T10 — an idle stream sends : keepalive after 15 s and closes with no end frame at the lifetime cap", async () => {
    vi.useFakeTimers();
    let signal: AbortSignal | undefined;
    const attach: AttachFn = (_req, opts) => {
      signal = opts.signal;
      return (async function* (): AsyncGenerator<AttachResponse> {
        await new Promise<void>((resolve) => opts.signal?.addEventListener("abort", () => resolve(), { once: true }));
      })();
    };
    const stream = frames(eventStream(attach, "c1", 0n, SECRET));
    expect(await stream.next()).toBe("retry: 2000");

    const pending = stream.next();
    await vi.advanceTimersByTimeAsync(SSE_HEARTBEAT_MS);
    expect(await pending).toBe(": keepalive");

    const rest = stream.rest();
    await vi.advanceTimersByTimeAsync(SSE_MAX_LIFETIME_MS);
    const after = await rest;
    expect(after.every((frame) => frame === ": keepalive"), after.join("|")).toBe(true);
    expect(signal?.aborted).toBe(true);
  });

  // T11 (AC5) — D8, D17: lag closes normally for the browser to re-attach; deletion and failure send one `end`.
  it("T11 — mid-stream, lag closes with no end frame while deletion and agent failure send one end frame", async () => {
    const rows: [ConnectError, string | null][] = [
      [new ConnectError("fell behind its buffer of 1024 events; re-attach from seq 3", Code.ResourceExhausted), null],
      [new ConnectError("conversation c was deleted", Code.NotFound), '{"version":1,"error":"sre_not_found","detail":"conversation c was deleted"}'],
      [new ConnectError(`connect ECONNREFUSED ${ADDR}`, Code.Unavailable), '{"version":1,"error":"sre_unavailable"}'],
    ];
    for (const [failure, end] of rows) {
      const attach: AttachFn = () =>
        (async function* (): AsyncGenerator<AttachResponse> {
          yield create(AttachResponseSchema, { event: event(1) });
          yield create(AttachResponseSchema, { event: event(2) });
          throw failure;
        })();
      const stream = frames(eventStream(attach, "c1", 0n, SECRET));
      const all = await stream.rest();
      expect(all.slice(0, 3), failure.rawMessage).toEqual(["retry: 2000", expect.stringMatching(/^id: 1\n/), expect.stringMatching(/^id: 2\n/)]);
      expect(all.slice(3), failure.rawMessage).toEqual(end === null ? [] : [`event: end\ndata: ${end}`]);
    }
  });
});
