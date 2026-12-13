import { afterEach, describe, expect, it, vi } from "vitest";

import { cancelTurn, contextRequestJson, createConversation, deleteConversation, eventsUrl, getConversation, getGraph, listConversations, resumeTurn, sendMessage } from "./sre";
import { graphBody } from "./sreFake";

type Seen = { url: string; method: string; body: unknown; contentType: string | null; signal: unknown; cache: unknown };

/** `fetch` stubbed with one queued answer per call; every request is recorded. */
function stubFetch(answers: (() => Response | Promise<Response>)[]): Seen[] {
  const seen: Seen[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit = {}) => {
      seen.push({ url, method: init.method ?? "GET", body: init.body, contentType: new Headers(init.headers).get("content-type"), signal: init.signal, cache: init.cache });
      const next = answers.shift();
      if (next === undefined) throw new Error(`unexpected fetch of ${url}`);
      return next();
    }),
  );
  return seen;
}

const json = (status: number, body: unknown): (() => Response) => () => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const conversation = { conversationId: "c1", title: "t", lastSeq: "4" };
const turn = { turnId: "t2", number: 2, state: "TURN_STATE_CANCELLED" };

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("the browser SRE client", () => {
  // T7 (AC6, AC7, AC8; D26, invariant 5) — each call's method, path and exact body, with a deadline
  // signal on every request; success bodies parse past `version` and unknown fields; failures are
  // typed outcomes — the agent's code and detail, null for an empty or non-JSON body, status 0 for a
  // rejected fetch — and the client never rejects. W14-L1 (`L2-M3-W14` D18): an optional page size
  // goes first, and with none the old URLs are byte-for-byte.
  it("T7 — requests, deadlines, lenient parsing and typed failures", async () => {
    const seen = stubFetch([
      json(200, { version: 1, conversations: [conversation], nextPageToken: "p2", future: true }),
      json(200, { version: 1 }),
      json(200, { version: 1 }),
      json(200, { version: 1 }),
      json(201, { version: 1, conversation }),
      json(201, { version: 1, conversation }),
      json(200, { version: 1, conversation, turns: [turn] }),
      () => new Response(null, { status: 204 }),
      json(202, { version: 1, event: { seq: "9", turnId: "t4", turnStarted: { number: 4 } } }),
      json(200, { version: 1, turn }),
      json(200, { version: 1, turn }),
    ]);
    const listed = await listConversations();
    expect(listed.ok && [listed.value.conversations[0]?.lastSeq, listed.value.nextPageToken]).toEqual([4n, "p2"]);
    expect((await listConversations("p q")).ok).toBe(true);
    expect((await listConversations(undefined, 200)).ok).toBe(true);
    expect((await listConversations("p q", 200)).ok).toBe(true);
    expect((await createConversation(null)).ok).toBe(true);
    const ctx = { hostId: "host_01", containerId: "a".repeat(64), fromMs: 1_795_787_940_000, toMs: 1_795_788_000_000 };
    expect((await createConversation(ctx)).ok).toBe(true);
    const got = await getConversation("c 1");
    expect(got.ok && got.value.turns[0]?.turnId).toBe("t2");
    expect(await deleteConversation("c1")).toEqual({ ok: true, value: null });
    const sent = await sendMessage("c1", "hi");
    expect(sent.ok && sent.value.turnId).toBe("t4");
    expect((await cancelTurn("c1", "t2")).ok).toBe(true);
    expect((await resumeTurn("c1", "t2")).ok).toBe(true);

    expect(seen.map((s) => [s.method, s.url, s.body ?? null, s.contentType])).toEqual([
      ["GET", "/api/sre/conversations", null, null],
      ["GET", "/api/sre/conversations?pageToken=p%20q", null, null],
      ["GET", "/api/sre/conversations?pageSize=200", null, null],
      ["GET", "/api/sre/conversations?pageSize=200&pageToken=p%20q", null, null],
      ["POST", "/api/sre/conversations", null, null],
      ["POST", "/api/sre/conversations", contextRequestJson(ctx), "application/json"],
      ["GET", "/api/sre/conversations/c%201", null, null],
      ["DELETE", "/api/sre/conversations/c1", null, null],
      ["POST", "/api/sre/conversations/c1/messages", '{"text":"hi"}', "application/json"],
      ["POST", "/api/sre/conversations/c1/cancel", '{"turnId":"t2"}', "application/json"],
      ["POST", "/api/sre/conversations/c1/resume", '{"turnId":"t2"}', "application/json"],
    ]);
    for (const s of seen) expect([s.signal instanceof AbortSignal, s.cache], `${s.method} ${s.url}`).toEqual([true, "no-store"]);

    stubFetch([
      json(409, { version: 1, error: "sre_failed_precondition", detail: "turn t3 is running; cancel it or wait" }),
      () => new Response("", { status: 404 }),
      () => new Response("<html>bad gateway</html>", { status: 502 }),
      () => Promise.reject(new TypeError("fetch failed")),
    ]);
    expect(await sendMessage("c1", "again")).toEqual({ ok: false, status: 409, code: "sre_failed_precondition", detail: "turn t3 is running; cancel it or wait" });
    expect(await getConversation("c1")).toEqual({ ok: false, status: 404, code: null, detail: null });
    expect(await listConversations()).toEqual({ ok: false, status: 502, code: null, detail: null });
    expect(await deleteConversation("c1")).toEqual({ ok: false, status: 0, code: "network", detail: null });

    expect([eventsUrl("c1"), eventsUrl("c1", 0n), eventsUrl("c1", 7n)]).toEqual(["/api/sre/conversations/c1/events", "/api/sre/conversations/c1/events", "/api/sre/conversations/c1/events?after=7"]);
  });

  // W07-T8 (AC3; `L2-M3-W07` D31, W04 H4, invariant 5) — the graph read: one GET of the session-checked
  // route with a deadline signal, the envelope's `version` and unknown fields skipped, a missing graph
  // as `bad_gateway`, and every failure a typed outcome; it never rejects.
  it("W07-T8 — getGraph reads GET /api/sre/graph leniently and never rejects", async () => {
    const body = graphBody() as { version: number; graph: Record<string, unknown> };
    const seen = stubFetch([
      json(200, { ...body, graph: { ...body.graph, extra: 1 } }),
      json(200, { version: 1 }),
      () => new Response("", { status: 404 }),
      json(503, { error: "sre_unavailable" }),
      () => Promise.reject(new TypeError("fetch failed")),
    ]);
    const got = await getGraph();
    expect(got.ok && [got.value.nodes.length, got.value.edges.length, got.value.configDigest]).toEqual([22, 25, "sha256:fixture-config"]);
    expect([seen[0]?.method, seen[0]?.url, seen[0]?.signal instanceof AbortSignal]).toEqual(["GET", "/api/sre/graph", true]);
    expect(await getGraph()).toEqual({ ok: false, status: 200, code: "bad_gateway", detail: null });
    expect(await getGraph()).toEqual({ ok: false, status: 404, code: null, detail: null });
    expect(await getGraph()).toEqual({ ok: false, status: 503, code: "sre_unavailable", detail: null });
    expect(await getGraph()).toEqual({ ok: false, status: 0, code: "network", detail: null });
  });
});
