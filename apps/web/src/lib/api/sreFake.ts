import { create, toJson, toJsonString, type MessageInitShape } from "@bufbuild/protobuf";

import type { CreateEventSource, EventSourceLike } from "@/features/sre/useConversation";
import {
  ChallengeDisposition,
  ConversationEventSchema,
  ConversationSchema,
  GraphSchema,
  HypothesisStatus,
  PauseReason,
  ProviderStatusSchema,
  RejectionReason,
  Route,
  Stance,
  ToolOutcome,
  TurnState,
  type ConversationEvent,
  type Graph,
} from "@/gen/observability/sre/v1/investigator_pb";

/**
 * The SRE chat's test doubles (`L2-M3-W05` §6.9, D16). **Test-only** — no application module
 * imports this file; it sits beside the client it stands in for, on the `centrifuge/fake.ts`
 * precedent. jsdom has no `EventSource` (§7 G7), so `FakeEventSource` stands at `ChatPage`'s
 * `createEventSource` seam and dispatches real `MessageEvent`s whose `data` is the proto JSON the
 * W04 route writes, so the real parse path runs. The recorded stream is authored here with
 * `create(…)` against P02's ordering rules, which are the authority (no cross-language golden).
 * Hygiene: no quoted subject literal and nothing token-shaped (the standing gates read fixtures).
 */

type Listener = (event: Event) => void;

export class FakeEventSource implements EventSourceLike {
  readonly url: string;
  readyState = 0;
  /** `close()` was called. */
  closed = false;
  private readonly listeners = new Map<string, Listener[]>();

  constructor(url: string) {
    this.url = url;
  }

  addEventListener(type: string, listener: Listener): void {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }

  /** As the browser's: no event fires. */
  close(): void {
    this.readyState = 2;
    this.closed = true;
  }

  private dispatch(event: Event): void {
    if (this.closed) return;
    for (const listener of this.listeners.get(event.type) ?? []) listener(event);
  }

  open(): void {
    if (this.closed) return;
    this.readyState = 1;
    this.dispatch(new Event("open"));
  }

  emit(...events: ConversationEvent[]): void {
    for (const e of events) this.dispatch(new MessageEvent("message", { data: toJsonString(ConversationEventSchema, e), lastEventId: String(e.seq) }));
  }

  emitRaw(data: string): void {
    this.dispatch(new MessageEvent("message", { data }));
  }

  end(code: string, detail?: string): void {
    this.dispatch(new MessageEvent("end", { data: JSON.stringify({ version: 1, error: code, ...(detail === undefined ? {} : { detail }) }) }));
  }

  /** The browser is reconnecting. */
  drop(): void {
    if (this.closed) return;
    this.readyState = 0;
    this.dispatch(new Event("error"));
  }

  /** The browser failed the connection for good. */
  fail(): void {
    if (this.closed) return;
    this.readyState = 2;
    this.dispatch(new Event("error"));
  }
}

export function fakeEventSources(): { create: CreateEventSource; all: FakeEventSource[]; last: () => FakeEventSource } {
  const all: FakeEventSource[] = [];
  return {
    all,
    create: (url) => {
      const source = new FakeEventSource(url);
      all.push(source);
      return source;
    },
    last: () => {
      const source = all.at(-1);
      if (source === undefined) throw new Error("no EventSource was opened");
      return source;
    },
  };
}

/** 32 lower-case hex (S08 D23). */
export const FIXTURE_CONVERSATION_ID = "c0ffee00c0ffee00c0ffee00c0ffee00";
export const FIXTURE_HOST = "host_01";
export const FIXTURE_CONTAINER = "a".repeat(64);
/** 2026-11-27T14:00:00Z. */
export const FIXTURE_START_MS = 1_795_788_000_000;

type Kind = MessageInitShape<typeof ConversationEventSchema>["kind"];

/** One event; its time defaults to a second per seq after `FIXTURE_START_MS`. */
export function ev(seq: number, turnId: string, kind: Kind, timeMs?: number): ConversationEvent {
  const ms = timeMs ?? FIXTURE_START_MS + seq * 1000;
  return create(ConversationEventSchema, { seq: BigInt(seq), timeUnixNano: BigInt(ms) * 1_000_000n, turnId, kind });
}

const CONTAINER_PATH = `/hosts/${FIXTURE_HOST}/containers/${FIXTURE_CONTAINER}`;
export const FIXTURE_LINKS = {
  e1: `${CONTAINER_PATH}?logsAt=2026-11-27T14:02:11.123456789Z`,
  e2: `${CONTAINER_PATH}?tab=stats&statsRange=1795787700000_1795788300000`,
  e3: `${CONTAINER_PATH}?tab=stats&statsRange=1795784400000_1795788000000`,
} as const;

const container = { hostId: FIXTURE_HOST, containerId: FIXTURE_CONTAINER };

/** Three finished turns — a lookup, an investigation and a general answer — seq 1… contiguous (§6.9). */
export function recordedConversation(): ConversationEvent[] {
  const kinds: [string, Kind][] = [
    // t1, LOOKUP: a marker split across two deltas, a dropped claim, cited and general segments.
    ["t1", { case: "turnStarted", value: { number: 1, configDigest: "cfg-1" } }],
    ["t1", { case: "userMessage", value: { text: "Why did web restart at 14:02?" } }],
    ["t1", { case: "routeChosen", value: { route: Route.LOOKUP, reason: "A few reads answer this." } }],
    ["t1", { case: "toolCall", value: { callId: "k1", tool: "get_container_logs", argumentsJson: '{"host_id":"host_01"}', nodeId: "lookup" } }],
    ["t1", { case: "toolResult", value: { callId: "k1", evidenceIds: ["e1"] } }],
    ["t1", { case: "evidenceAdded", value: { evidence: { evidenceId: "e1", tool: "get_container_logs", container, excerpt: "Killed process 4121 (node) total-vm:1048576kB", link: FIXTURE_LINKS.e1 } } }],
    ["t1", { case: "evidenceAdded", value: { evidence: { evidenceId: "e2", tool: "get_container_stats_history", container, excerpt: "memory 512 MiB of 512 MiB", link: FIXTURE_LINKS.e2 } } }],
    ["t1", { case: "answerDelta", value: { text: "The container was OOM-killed at 14:02:11 [e" } }],
    ["t1", { case: "answerDelta", value: { text: "1]. Memory reached its 512 MiB limit [e2]. " } }],
    ["t1", { case: "answerDelta", value: { text: "Restarts after an OOM kill are expected [general]." } }],
    ["t1", { case: "claimRejected", value: { claim: "It restarted 5 times today", evidenceIds: ["e9"], reason: RejectionReason.UNKNOWN_EVIDENCE } }],
    [
      "t1",
      {
        case: "answerReady",
        value: {
          segments: [
            { text: "The container was OOM-killed at 14:02:11.", evidenceIds: ["e1"] },
            { text: "Memory reached its 512 MiB limit.", evidenceIds: ["e2"] },
            { text: "Restarts after an OOM kill are expected.", general: true },
          ],
        },
      },
    ],
    ["t1", { case: "turnFinished", value: { state: TurnState.COMPLETED } }],
    // t2, INVESTIGATE: the card's counts, then the case file, then the verified answer.
    ["t2", { case: "turnStarted", value: { number: 2, configDigest: "cfg-1" } }],
    ["t2", { case: "userMessage", value: { text: "Investigate the memory growth" } }],
    ["t2", { case: "routeChosen", value: { route: Route.INVESTIGATE, reason: "This needs the full investigation." } }],
    ["t2", { case: "nodeStarted", value: { nodeId: "recon", runId: "r1" } }],
    ["t2", { case: "evidenceAdded", value: { evidence: { evidenceId: "e3", tool: "get_container_stats_history", container, excerpt: "memory climbed 120 MiB per hour", link: FIXTURE_LINKS.e3 } } }],
    ["t2", { case: "gapFound", value: { gap: { gapId: "g1", kind: "not_archived", tool: "get_container_logs", container, detail: "logs before 13:00 are not archived" } } }],
    ["t2", { case: "hypothesisChanged", value: { hypothesisId: "h_leak", title: "Memory leak", status: HypothesisStatus.LIVE, confidence: 0.82 } }],
    ["t2", { case: "hypothesisChanged", value: { hypothesisId: "h_spike", title: "Traffic spike", status: HypothesisStatus.LIVE, confidence: 0.3 } }],
    ["t2", { case: "hypothesisChanged", value: { hypothesisId: "h_spike", title: "Traffic spike", status: HypothesisStatus.REFUTED, confidence: 0.05 } }],
    ["t2", { case: "claimRejected", value: { claim: "Heap doubled every hour", evidenceIds: ["e3"], reason: RejectionReason.MISMATCH } }],
    [
      "t2",
      {
        case: "caseFileReady",
        value: {
          caseFile: {
            inconclusive: false,
            verdict: "A memory leak in web exhausted its limit.",
            hypothesisId: "h_leak",
            confidence: 0.82,
            timeline: [{ timeUnixNano: BigInt(FIXTURE_START_MS + 60_000) * 1_000_000n, text: "Memory climbed steadily", evidenceIds: ["e3"] }],
            rejected: [{ hypothesisId: "h_spike", reason: "Request rate stayed flat", evidenceIds: ["e2"] }],
            blindSpotGapIds: ["g1"],
            nextSteps: ["Compare heap snapshots across a restart"],
          },
        },
      },
    ],
    ["t2", { case: "finished", value: { inconclusive: false, loops: 1 } }],
    ["t2", { case: "answerDelta", value: { text: "A memory leak in web exhausted its limit [e3]." } }],
    ["t2", { case: "answerReady", value: { segments: [{ text: "A memory leak in web exhausted its limit.", evidenceIds: ["e3"] }] } }],
    ["t2", { case: "turnFinished", value: { state: TurnState.COMPLETED } }],
    // t3, ANSWER: a general question.
    ["t3", { case: "turnStarted", value: { number: 3, configDigest: "cfg-1" } }],
    ["t3", { case: "userMessage", value: { text: "What is an OOM kill?" } }],
    ["t3", { case: "routeChosen", value: { route: Route.ANSWER, reason: "This is a general question, so it needs no reads." } }],
    ["t3", { case: "answerDelta", value: { text: "The kernel stops a process that exceeds its memory limit [general]." } }],
    ["t3", { case: "answerReady", value: { segments: [{ text: "The kernel stops a process that exceeds its memory limit.", general: true }] } }],
    ["t3", { case: "turnFinished", value: { state: TurnState.COMPLETED } }],
  ];
  return kinds.map(([turnId, kind], i) => ev(i + 1, turnId, kind));
}

/** `GET /api/sre/conversations/<id>` as W04 answers it: `{"version":1,"conversation":{…},"turns":[]}`. */
export function conversationBody(overrides: Omit<MessageInitShape<typeof ConversationSchema>, "$typeName"> = {}): unknown {
  const conversation = create(ConversationSchema, {
    conversationId: FIXTURE_CONVERSATION_ID,
    title: "Why did web restart at 14:02?",
    createdUnixNano: BigInt(FIXTURE_START_MS) * 1_000_000n,
    updatedUnixNano: BigInt(FIXTURE_START_MS + 60_000) * 1_000_000n,
    lastSeq: BigInt(recordedConversation().length),
    ...overrides,
  });
  return { version: 1, conversation: toJson(ConversationSchema, conversation), turns: [] };
}

// ---------------------------------------------------------------- L2-M3-W07 (§6.9, D20)
// A second fixture for the work panel. Everything above stays byte-unchanged, so W05's cases see
// exactly what they saw. The ordering is P02's rules 1–6 and the call bracket ToolCall → BudgetTick →
// EvidenceAdded* → GapFound* → ToolResult (D-253); a cache hit has no tick; one tick per model request.

/** 32 lower-case hex: the recorded investigation's conversation. */
export const FIXTURE_INVESTIGATION_ID = "facade00facade00facade00facade00";
/** The subject's neighbour, charted second. */
export const FIXTURE_NEIGHBOUR = "b".repeat(64);
const FIXTURE_CONFIG_DIGEST = "sha256:fixture-config";

const graphNode = (nodeId: string, subgraph: string, x: number, y: number, label: string): { nodeId: string; subgraph: string; x: number; y: number; label: string } => ({ nodeId, subgraph, x, y, label });
const graphEdge = (fromNodeId: string, toNodeId: string, outcome = ""): { fromNodeId: string; toNodeId: string; outcome: string } => ({ fromNodeId, toNodeId, outcome });

/** The committed `GetGraph` layout (spec §7 K13), in the order the agent returns it. */
export const FIXTURE_GRAPH: Graph = create(GraphSchema, {
  configDigest: FIXTURE_CONFIG_DIGEST,
  nodes: [
    graphNode("__start__", "", 0, 0, "Start"),
    graphNode("route", "", 1, 0, "Choose a route"),
    graphNode("answer", "", 2, 0, "Answer from the thread"),
    graphNode("lookup", "", 2, 1, "Look it up"),
    graphNode("investigate", "", 2, 2, "Investigate"),
    graphNode("brief", "", 2, 3, "Brief the case file"),
    graphNode("check_answer", "", 3, 0, "Verify the answer"),
    graphNode("__end__", "", 4, 0, "End"),
    graphNode("investigate:__start__", "investigate", 0, 5, "Start"),
    graphNode("frame", "investigate", 1, 5, "Frame the question"),
    graphNode("gather", "investigate", 2, 5, "Plan the evidence"),
    graphNode("fetch", "investigate", 2, 6, "Fetch evidence"),
    graphNode("signals", "investigate", 2, 7, "Detect signals"),
    graphNode("differential", "investigate", 3, 5, "Rank hypotheses"),
    graphNode("plan_tests", "investigate", 3, 6, "Plan tests"),
    graphNode("beliefs", "investigate", 3, 7, "Update beliefs"),
    graphNode("analysts", "investigate", 4, 5, "Dispatch analysts"),
    graphNode("analyst", "investigate", 4, 6, "Run a test"),
    graphNode("skeptic", "investigate", 5, 5, "Challenge the leader"),
    graphNode("verify", "investigate", 5, 6, "Check the standing"),
    graphNode("case_file", "investigate", 6, 5, "Write the case file"),
    graphNode("investigate:__end__", "investigate", 7, 5, "End"),
  ],
  edges: [
    graphEdge("__start__", "route"),
    graphEdge("analyst", "beliefs"),
    graphEdge("analysts", "analyst"),
    graphEdge("answer", "check_answer"),
    graphEdge("beliefs", "skeptic"),
    graphEdge("brief", "check_answer"),
    graphEdge("case_file", "investigate:__end__"),
    graphEdge("check_answer", "__end__"),
    graphEdge("differential", "plan_tests"),
    graphEdge("fetch", "signals"),
    graphEdge("frame", "gather"),
    graphEdge("gather", "fetch"),
    graphEdge("investigate", "brief"),
    graphEdge("investigate:__start__", "frame"),
    graphEdge("lookup", "check_answer"),
    graphEdge("plan_tests", "analysts", "run"),
    graphEdge("plan_tests", "beliefs", "skip"),
    graphEdge("route", "answer", "answer"),
    graphEdge("route", "investigate", "investigate"),
    graphEdge("route", "lookup", "lookup"),
    graphEdge("signals", "differential"),
    graphEdge("skeptic", "verify"),
    graphEdge("verify", "case_file", "conclude"),
    graphEdge("verify", "case_file", "inconclusive"),
    graphEdge("verify", "plan_tests", "test_more"),
  ],
});

/** `GET /api/sre/graph` as W04 answers it (W04 H4): `{"version":1,"graph":{…}}`. */
export function graphBody(): unknown {
  return { version: 1, graph: toJson(GraphSchema, FIXTURE_GRAPH) };
}

type Use = readonly [toolCalls: number, modelCalls: number, tokens: number, wallTimeMs: number];
const TURN_LIMITS: Use = [40, 20, 200_000, 300_000];
const CONVERSATION_LIMITS: Use = [400, 200, 2_000_000, 3_600_000];
const usage = (used: Use, limit: Use): Record<"toolCalls" | "modelCalls" | "tokens" | "wallTimeMs", { used: bigint; limit: bigint }> => ({
  toolCalls: { used: BigInt(used[0]), limit: BigInt(limit[0]) },
  modelCalls: { used: BigInt(used[1]), limit: BigInt(limit[1]) },
  tokens: { used: BigInt(used[2]), limit: BigInt(limit[2]) },
  wallTimeMs: { used: BigInt(used[3]), limit: BigInt(limit[3]) },
});

/** Three turns — a lookup, an investigation and a lookup stopped at a budget — seq 1… contiguous (§6.9). */
export function recordedInvestigation(): ConversationEvent[] {
  const A = FIXTURE_CONTAINER;
  const B = FIXTURE_NEIGHBOUR;
  const onA = { hostId: FIXTURE_HOST, containerId: A };
  const onB = { hostId: FIXTURE_HOST, containerId: B };
  const path = (c: string): string => `/hosts/${FIXTURE_HOST}/containers/${c}`;
  const utc = (h: number, m: number, s = 0, ms = 0): number => Date.UTC(2026, 10, 27, h, m, s, ms);
  const ns = (ms: number): bigint => BigInt(ms) * 1_000_000n;
  const range = (fromMs: number, toMs: number): { startUnixNano: bigint; endUnixNano: bigint } => ({ startUnixNano: ns(fromMs), endUnixNano: ns(toMs) });
  const stats = (c: string, fromMs: number, toMs: number): string => `${path(c)}?tab=stats&statsRange=${String(fromMs)}_${String(toMs)}`;
  const DAY = 86_400_000;
  const KILL = ns(utc(14, 2, 11, 123)) + 456_789n;
  const LOGS_AT_KILL = `${path(A)}?logsAt=2026-11-27T14:02:11.123456789Z`;
  const args = (c: string): string => JSON.stringify({ host_id: FIXTURE_HOST, container_id: c });

  const start = (number: number): Kind => ({ case: "turnStarted", value: { number, configDigest: FIXTURE_CONFIG_DIGEST } });
  const run = (nodeId: string, runId: string, loop = 0): Kind => ({ case: "nodeStarted", value: { nodeId, runId, loop } });
  const done = (nodeId: string, runId: string, o: { durationMs?: bigint; tokens?: bigint; modelId?: string; promptHash?: string } = {}): Kind => ({ case: "nodeFinished", value: { nodeId, runId, durationMs: 5n, ...o } });
  const model = (tokens: bigint, promptHash: string, durationMs = 1200n): { durationMs: bigint; tokens: bigint; modelId: string; promptHash: string } => ({ durationMs, tokens, modelId: "fixture-model", promptHash });
  const call = (callId: string, tool: string, nodeId: string, argumentsJson = args(A)): Kind => ({ case: "toolCall", value: { callId, tool, nodeId, argumentsJson } });
  const result = (callId: string, evidenceIds: string[], o: { durationMs?: bigint; busyRetries?: number; cached?: boolean; outcome?: ToolOutcome; error?: string } = {}): Kind => ({ case: "toolResult", value: { callId, outcome: ToolOutcome.OK, durationMs: 100n, evidenceIds, ...o } });
  const tick = (turn: Use, conversation: Use): Kind => ({ case: "budgetTick", value: { turn: usage(turn, TURN_LIMITS), conversation: usage(conversation, CONVERSATION_LIMITS) } });
  const hypothesis = (hypothesisId: string, status: HypothesisStatus, logOdds: number, confidence: number): Kind => {
    const titles: Record<string, string> = { "oom-kill": "OOM kill at the memory limit", "memory-leak": "Memory leak", "noisy-neighbour": "Noisy neighbour" };
    return { case: "hypothesisChanged", value: { hypothesisId, title: titles[hypothesisId] ?? hypothesisId, status, logOdds, confidence } };
  };
  const belief = (hypothesisId: string, evidenceId: string, weight: number, stance: Stance): Kind => ({ case: "beliefContribution", value: { hypothesisId, evidenceId, weight, stance } });

  const kinds: [string, Kind][] = [
    // w1, LOOKUP: two calls on the subject, a null-points gap, a cited answer.
    ["w1", start(1)],
    ["w1", { case: "userMessage", value: { text: "Why did web restart at 14:02?" } }],
    ["w1", run("route", "r1")],
    ["w1", tick([0, 1, 812, 3000], [0, 1, 812, 3000])],
    ["w1", done("route", "r1", model(812n, "sha256:0a1b"))],
    ["w1", { case: "routeChosen", value: { route: Route.LOOKUP, reason: "A few reads answer this." } }],
    ["w1", run("lookup", "r2")],
    ["w1", call("c1", "get_container_stats_history", "lookup")],
    ["w1", tick([1, 1, 812, 5000], [1, 1, 812, 5000])],
    ["w1", { case: "evidenceAdded", value: { evidence: { evidenceId: "e1", tool: "get_container_stats_history", container: onA, range: range(utc(13, 50), utc(14, 10)), link: stats(A, 1795787400000, 1795788600000), excerpt: "memory 500 MiB of 512 MiB" } } }],
    ["w1", result("c1", ["e1"], { durationMs: 140n })],
    ["w1", call("c2", "get_container_logs", "lookup")],
    ["w1", tick([2, 1, 812, 7000], [2, 1, 812, 7000])],
    ["w1", { case: "evidenceAdded", value: { evidence: { evidenceId: "e2", tool: "get_container_logs", container: onA, range: { startUnixNano: KILL, endUnixNano: KILL }, link: LOGS_AT_KILL, excerpt: "Killed process 4121 (node)" } } }],
    ["w1", { case: "gapFound", value: { gap: { gapId: "g1", kind: "null_points", tool: "get_container_stats_history", container: onA, range: range(utc(14, 5), utc(14, 6)), detail: "no samples from 14:05 to 14:06" } } }],
    ["w1", result("c2", ["e2"], { durationMs: 85n, busyRetries: 0 })],
    ["w1", { case: "answerDelta", value: { text: "web was OOM-killed at 14:02:11 with memory at 500 MiB of its 512 MiB limit [e1, e2]." } }],
    ["w1", tick([2, 2, 2400, 13000], [2, 2, 2400, 13000])],
    ["w1", done("lookup", "r2", model(1588n, "sha256:2c3d", 4200n))],
    ["w1", run("check_answer", "r3")],
    ["w1", done("check_answer", "r3")],
    ["w1", { case: "answerReady", value: { segments: [{ text: "web was OOM-killed at 14:02:11 with memory at 500 MiB of its 512 MiB limit.", evidenceIds: ["e1", "e2"] }] } }],
    ["w1", { case: "turnFinished", value: { state: TurnState.COMPLETED } }],

    // w2, INVESTIGATE: parallel fetches, signals, the differential, two passes, the skeptic, the case file.
    ["w2", start(2)],
    ["w2", { case: "userMessage", value: { text: "Investigate the memory growth" } }],
    ["w2", run("route", "r10")],
    ["w2", tick([0, 1, 790, 2000], [2, 3, 3190, 15000])],
    ["w2", done("route", "r10", model(790n, "sha256:0a1b"))],
    ["w2", { case: "routeChosen", value: { route: Route.INVESTIGATE, reason: "This needs the full investigation." } }],
    ["w2", run("investigate", "i1")],
    ["w2", run("frame", "fr1")],
    ["w2", done("frame", "fr1")],
    ["w2", run("gather", "ga1")],
    ["w2", done("gather", "ga1")],
    ["w2", run("fetch", "f1")],
    ["w2", run("fetch", "f2")],
    ["w2", run("fetch", "f3")],
    ["w2", call("c3", "get_container_stats_history", "fetch")],
    ["w2", tick([1, 1, 790, 4000], [3, 3, 3190, 17000])],
    ["w2", { case: "evidenceAdded", value: { evidence: { evidenceId: "e3", tool: "get_container_stats_history", container: onA, range: range(utc(13, 40), utc(14, 20)), link: stats(A, 1795786800000, 1795789200000), excerpt: "memory rose from 310 MiB to 500 MiB" } } }],
    ["w2", result("c3", ["e3"], { durationMs: 140n })],
    ["w2", call("c4", "get_container_stats_history", "fetch")],
    ["w2", tick([2, 1, 790, 5000], [4, 3, 3190, 18000])],
    ["w2", { case: "evidenceAdded", value: { evidence: { evidenceId: "e4", tool: "get_container_stats_history", container: onA, range: range(utc(13, 40) - DAY, utc(14, 20) - DAY), link: stats(A, 1795786800000 - DAY, 1795789200000 - DAY), excerpt: "memory held near 300 MiB" } } }],
    ["w2", result("c4", ["e4"], { durationMs: 150n })],
    ["w2", call("c5", "get_container_stats_history", "fetch", args(B))],
    ["w2", tick([3, 1, 790, 7000], [5, 3, 3190, 20000])],
    ["w2", { case: "evidenceAdded", value: { evidence: { evidenceId: "e5", tool: "get_container_stats_history", container: onB, range: range(utc(13, 40), utc(14, 20)), link: stats(B, 1795786800000, 1795789200000), excerpt: "memory held near 200 MiB" } } }],
    ["w2", result("c5", ["e5"], { durationMs: 900n, busyRetries: 1 })],
    ["w2", done("fetch", "f1")],
    ["w2", done("fetch", "f2")],
    ["w2", done("fetch", "f3")],
    ["w2", run("signals", "s1")],
    ["w2", { case: "evidenceAdded", value: { evidence: { evidenceId: "e6", signal: "memory.near_limit", container: onA, range: range(utc(14, 1, 30), utc(14, 1, 30)), derivedFrom: ["e3"], link: stats(A, 1795788060000, 1795788120000), excerpt: "memory peaked at 500 MiB of 512 MiB" } } }],
    ["w2", { case: "evidenceAdded", value: { evidence: { evidenceId: "e7", signal: "lifecycle.killed", container: onA, range: { startUnixNano: KILL, endUnixNano: KILL }, derivedFrom: ["e2"], link: LOGS_AT_KILL, excerpt: "the kernel killed process 4121" } } }],
    ["w2", done("signals", "s1")],
    ["w2", run("differential", "d1")],
    ["w2", tick([3, 2, 4910, 12000], [5, 4, 7310, 25000])],
    ["w2", hypothesis("oom-kill", HypothesisStatus.LIVE, 0, 0.5)],
    ["w2", hypothesis("memory-leak", HypothesisStatus.LIVE, 0, 0.5)],
    ["w2", hypothesis("noisy-neighbour", HypothesisStatus.LIVE, 0, 0.5)],
    ["w2", done("differential", "d1", model(4120n, "sha256:5e1f", 2300n))],
    ["w2", run("plan_tests", "pt1", 0)],
    ["w2", done("plan_tests", "pt1")],
    ["w2", run("analysts", "an1")],
    ["w2", done("analysts", "an1")],
    ["w2", run("analyst", "a1")],
    ["w2", run("analyst", "a2")],
    ["w2", call("c6", "get_container_logs", "analyst")],
    ["w2", result("c6", ["e2"], { durationMs: 0n, cached: true })],
    ["w2", call("c7", "get_host", "analyst", JSON.stringify({ host_id: FIXTURE_HOST }))],
    ["w2", tick([4, 2, 4910, 14000], [6, 4, 7310, 27000])],
    ["w2", { case: "evidenceAdded", value: { evidence: { evidenceId: "e8", tool: "get_host", link: `/hosts/${FIXTURE_HOST}`, excerpt: "host memory 7.6 GiB of 8 GiB in use" } } }],
    ["w2", result("c7", ["e8"], { durationMs: 60n })],
    ["w2", call("c8", "get_log_histogram", "analyst")],
    ["w2", tick([5, 2, 4910, 16000], [7, 4, 7310, 29000])],
    ["w2", result("c8", [], { outcome: ToolOutcome.ERROR, durationMs: 30n, error: "the tool failed" })],
    ["w2", done("analyst", "a1")],
    ["w2", done("analyst", "a2")],
    ["w2", run("beliefs", "b1")],
    ["w2", belief("oom-kill", "e6", 1.2, Stance.SUPPORTS)],
    ["w2", belief("oom-kill", "e7", 0.4, Stance.SUPPORTS)],
    ["w2", belief("memory-leak", "e3", -2.5, Stance.REFUTES)],
    ["w2", hypothesis("oom-kill", HypothesisStatus.LIVE, 1.6, 0.8320183851339245)],
    ["w2", hypothesis("memory-leak", HypothesisStatus.REFUTED, -2.5, 0.07585818002124355)],
    ["w2", hypothesis("noisy-neighbour", HypothesisStatus.UNTESTABLE, 0, 0.5)],
    ["w2", done("beliefs", "b1")],
    ["w2", run("skeptic", "sk1")],
    ["w2", tick([5, 3, 7860, 24000], [7, 5, 10260, 37000])],
    ["w2", { case: "skepticChallenge", value: { hypothesisId: "oom-kill", text: "A host-level memory squeeze would also kill the process; check the host's memory.", disposition: ChallengeDisposition.FLAG } }],
    ["w2", done("skeptic", "sk1", model(2950n, "sha256:7a9b"))],
    ["w2", run("verify", "v1", 0)],
    ["w2", done("verify", "v1")],
    ["w2", run("plan_tests", "pt2", 1)],
    ["w2", done("plan_tests", "pt2")],
    ["w2", run("beliefs", "b2", 1)],
    ["w2", done("beliefs", "b2")],
    ["w2", run("skeptic", "sk2", 1)],
    ["w2", tick([5, 4, 10740, 33000], [7, 6, 13140, 46000])],
    ["w2", done("skeptic", "sk2", model(2880n, "sha256:7a9b"))],
    ["w2", run("verify", "v2", 1)],
    ["w2", done("verify", "v2")],
    ["w2", run("case_file", "cf1")],
    ["w2", tick([5, 5, 15320, 48000], [7, 7, 17720, 61000])],
    ["w2", { case: "claimRejected", value: { claim: "Heap doubled every hour", evidenceIds: ["e3"], reason: RejectionReason.MISMATCH } }],
    [
      "w2",
      {
        case: "caseFileReady",
        value: {
          caseFile: {
            inconclusive: false,
            verdict: "web was OOM-killed at its 512 MiB memory limit.",
            hypothesisId: "oom-kill",
            confidence: 0.8320183851339245,
            timeline: [
              { timeUnixNano: ns(utc(14, 1, 30)), text: "Memory reached 97% of its limit", evidenceIds: ["e6"] },
              { timeUnixNano: KILL, text: "The kernel killed the process (OOM)", evidenceIds: ["e7", "e2"] },
            ],
            rejected: [{ hypothesisId: "memory-leak", reason: "Memory fell back to its baseline after the restart", evidenceIds: ["e3"] }],
            blindSpotGapIds: ["g1"],
            nextSteps: ["Check host memory outside the agent: it cannot read it through MCP.", "Compare heap snapshots across a restart"],
          },
        },
      },
    ],
    ["w2", { case: "finished", value: { inconclusive: false, loops: 1 } }],
    ["w2", done("case_file", "cf1", model(4580n, "sha256:9c0d"))],
    ["w2", done("investigate", "i1")],
    ["w2", run("brief", "br1")],
    ["w2", done("brief", "br1")],
    ["w2", run("check_answer", "ca2")],
    ["w2", done("check_answer", "ca2")],
    ["w2", { case: "answerReady", value: { segments: [{ text: "web was OOM-killed at its 512 MiB memory limit.", evidenceIds: ["e7", "e6"] }] } }],
    ["w2", { case: "turnFinished", value: { state: TurnState.COMPLETED } }],

    // w3, LOOKUP stopped at a budget: an open run and a call with no result.
    ["w3", start(3)],
    ["w3", { case: "userMessage", value: { text: "Show me web's logs since the restart" } }],
    ["w3", run("route", "r20")],
    ["w3", tick([0, 1, 800, 2000], [7, 8, 18520, 63000])],
    ["w3", done("route", "r20", model(800n, "sha256:0a1b"))],
    ["w3", { case: "routeChosen", value: { route: Route.LOOKUP, reason: "A few reads answer this." } }],
    ["w3", run("lookup", "r30")],
    ["w3", call("c9", "get_container_logs", "lookup")],
    ["w3", tick([1, 2, 1900, 300000], [8, 9, 19620, 361000])],
    ["w3", { case: "turnFinished", value: { state: TurnState.OVER_BUDGET } }],
  ];
  return kinds.map(([turnId, kind], i) => ev(i + 1, turnId, kind));
}

// ---------------------------------------------------------------- L2-M3-W06 (§6.9)
// Everything above stays byte-unchanged. `toJson` throws on an enum number with no name (§7 F8), so a
// case that needs an unknown number writes that body as raw JSON.

/** `GET /api/sre/provider` as W04 answers it: `{"version":1,"status":{…}}` (enums by name, defaults omitted). */
export function providerBody(status: Omit<MessageInitShape<typeof ProviderStatusSchema>, "$typeName">): unknown {
  return { version: 1, status: toJson(ProviderStatusSchema, create(ProviderStatusSchema, status)) };
}

// ---------------------------------------------------------------- L2-M3-W09 (§6.12, D13)
// Everything above stays byte-unchanged. w4 continues `recordedInvestigation()`: a second investigation that
// gathers, opens a differential and is interrupted (P02 rule 6: nothing follows the pause, so it stays open).

/** w4, seq `from`…: a second investigation, interrupted; `from` defaults to `recordedInvestigation().length + 1`. */
export function secondInvestigation(from = recordedInvestigation().length + 1): ConversationEvent[] {
  const B = FIXTURE_NEIGHBOUR;
  const onB = { hostId: FIXTURE_HOST, containerId: B };
  const utc = (h: number, m: number, s = 0, ms = 0): number => Date.UTC(2026, 10, 27, h, m, s, ms);
  const ns = (ms: number): bigint => BigInt(ms) * 1_000_000n;
  const range = (fromMs: number, toMs: number): { startUnixNano: bigint; endUnixNano: bigint } => ({ startUnixNano: ns(fromMs), endUnixNano: ns(toMs) });
  const stats = (c: string, fromMs: number, toMs: number): string => `/hosts/${FIXTURE_HOST}/containers/${c}?tab=stats&statsRange=${String(fromMs)}_${String(toMs)}`;
  const tick = (turn: Use, conversation: Use): Kind => ({ case: "budgetTick", value: { turn: usage(turn, TURN_LIMITS), conversation: usage(conversation, CONVERSATION_LIMITS) } });

  const kinds: Kind[] = [
    { case: "turnStarted", value: { number: 4, configDigest: FIXTURE_CONFIG_DIGEST } },
    { case: "userMessage", value: { text: "Did the neighbour's memory play a part?" } },
    { case: "nodeStarted", value: { nodeId: "route", runId: "r40", loop: 0 } },
    tick([0, 1, 800, 2000], [8, 10, 20420, 363000]),
    { case: "nodeFinished", value: { nodeId: "route", runId: "r40", durationMs: 1200n, tokens: 800n, modelId: "fixture-model", promptHash: "sha256:0a1b" } },
    { case: "routeChosen", value: { route: Route.INVESTIGATE, reason: "This needs the full investigation." } },
    { case: "nodeStarted", value: { nodeId: "investigate", runId: "i2" } },
    { case: "nodeStarted", value: { nodeId: "fetch", runId: "f10" } },
    { case: "toolCall", value: { callId: "c10", tool: "get_container_stats_history", nodeId: "fetch", argumentsJson: JSON.stringify({ host_id: FIXTURE_HOST, container_id: B }) } },
    tick([1, 1, 800, 4000], [9, 10, 20420, 365000]),
    { case: "evidenceAdded", value: { evidence: { evidenceId: "e9", tool: "get_container_stats_history", container: onB, range: range(utc(13, 40), utc(14, 20)), link: stats(B, 1795786800000, 1795789200000), excerpt: "memory held near 200 MiB throughout" } } },
    { case: "toolResult", value: { callId: "c10", outcome: ToolOutcome.OK, durationMs: 120n, evidenceIds: ["e9"] } },
    { case: "nodeFinished", value: { nodeId: "fetch", runId: "f10", durationMs: 5n } },
    { case: "nodeStarted", value: { nodeId: "differential", runId: "d10" } },
    tick([1, 2, 3900, 9000], [9, 11, 23520, 370000]),
    { case: "hypothesisChanged", value: { hypothesisId: "neighbour-pressure", title: "Neighbour memory pressure", status: HypothesisStatus.LIVE, logOdds: 0.4, confidence: 0.598687660112452 } },
    { case: "hypothesisChanged", value: { hypothesisId: "host-pressure", title: "Host memory pressure", status: HypothesisStatus.LIVE, logOdds: 0, confidence: 0.5 } },
    { case: "nodeFinished", value: { nodeId: "differential", runId: "d10", durationMs: 2100n, tokens: 3100n, modelId: "fixture-model", promptHash: "sha256:5e1f" } },
    { case: "nodeStarted", value: { nodeId: "analysts", runId: "an10" } },
    { case: "paused", value: { reason: PauseReason.INTERRUPTED, detail: "", resumeAfterUnixNano: 0n } },
  ];
  return kinds.map((kind, i) => ev(from + i, "w4", kind));
}
