import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { act, fireEvent, render, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The chat navigates with the App Router, which has no provider in jsdom; the spies are the claims.
const nav = vi.hoisted(() => ({ search: new URLSearchParams(), push: vi.fn(), replace: vi.fn(), refresh: vi.fn() }));
vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: nav.push, replace: nav.replace, refresh: nav.refresh }),
  useSearchParams: () => nav.search,
  usePathname: () => "/sre",
}));

import { HypothesisStatus, ToolOutcome, TurnState, type ConversationEvent } from "@/gen/observability/sre/v1/investigator_pb";
import type { StatsHistoryFailure, StatsHistoryOutcome } from "@/lib/api/statsHistory";
import { conversationBody, ev, fakeEventSources, FIXTURE_CONTAINER, FIXTURE_HOST, FIXTURE_INVESTIGATION_ID, FIXTURE_NEIGHBOUR, graphBody, recordedInvestigation, secondInvestigation } from "@/lib/api/sreFake";
import { fakeStatsHistory, statsHistoryFixture, type StatsHistoryCall } from "@/lib/centrifuge/fake";
import { makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";
import type { Me } from "@/types/api";
import { Toasts } from "@/ui/feedback";

import { ChatPage } from "./ChatPage";
import { budgetText, MAP_OLDER_CONFIG, NO_CASE_FILE, NO_TURNS_BODY, NO_TURNS_TITLE, RESUME_HINT, UNTESTABLE_LINE, UNTESTABLE_SEE_CASE } from "./present";

const CONV = `/api/sre/conversations/${FIXTURE_INVESTIGATION_ID}`;
const GRAPH = "/api/sre/graph";
const REC = recordedInvestigation();
const LAST = REC.length;
const of = (turnId: string): ConversationEvent[] => REC.filter((e) => e.turnId === turnId);
/** The events of `turnId` up to and including the first one `test` matches. */
const through = (turnId: string, test: (e: ConversationEvent) => boolean): ConversationEvent[] => {
  const events = of(turnId);
  return events.slice(0, events.findIndex(test) + 1);
};
const A = FIXTURE_CONTAINER;
const B = FIXTURE_NEIGHBOUR;
const P = `/hosts/${FIXTURE_HOST}/containers/${A}`;
const utc = (h: number, m: number, s = 0): number => Date.UTC(2026, 10, 27, h, m, s);
const ns = (ms: number): bigint => BigInt(ms) * 1_000_000n;
const VIEWER: Me = { username: "viewer", displayName: "viewer", email: "", role: "viewer" };
const BODY = conversationBody({ conversationId: FIXTURE_INVESTIGATION_ID, lastSeq: BigInt(LAST), context: { container: { hostId: FIXTURE_HOST, containerId: A }, range: { startUnixNano: ns(utc(13, 50)), endUnixNano: ns(utc(14, 10)) } } });
const webRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..");

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const ok = (value: ReturnType<typeof statsHistoryFixture>): StatsHistoryOutcome => ({ ok: true, value });
const fail = (reason: StatsHistoryFailure): StatsHistoryOutcome => ({ ok: false, reason, code: null });
const fixtureFor = (c: StatsHistoryCall): StatsHistoryOutcome => ok(statsHistoryFixture({ end: Date.parse(c.query.to ?? ""), stepMs: 20_000, n: 120 }));

type Call = { method: string; url: string; body: string | null; resolve: (r: Response) => void; settled: boolean };

/** `fetch` with one deferred per call; `answer` settles the oldest pending `method url`. */
function stubFetch(): { calls: Call[]; answer: (method: string, url: string, response: Response) => Promise<void> } {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string, init: RequestInit = {}) => new Promise<Response>((resolve) => calls.push({ method: init.method ?? "GET", url, body: typeof init.body === "string" ? init.body : null, resolve, settled: false }))),
  );
  return {
    calls,
    async answer(method, url, response) {
      const call = calls.find((c) => c.method === method && c.url === url && !c.settled);
      if (call === undefined) throw new Error(`no pending ${method} ${url}`);
      call.settled = true;
      await act(async () => {
        call.resolve(response);
        await tick();
      });
    },
  };
}

type Mounted = ReturnType<typeof render> & {
  fetches: ReturnType<typeof stubFetch>;
  es: ReturnType<typeof fakeEventSources>;
  h: ReturnType<typeof fakeStatsHistory>;
  /** History calls already settled by the test. */
  done: Set<number>;
  emit: (...events: ConversationEvent[]) => void;
};

/** The chat for the investigation fixture, its GET answered (`body`) and its source open; the viewer role. */
async function mount(body: unknown = BODY): Promise<Mounted> {
  const fetches = stubFetch();
  const es = fakeEventSources();
  const h = fakeStatsHistory();
  const view = render(
    <SessionProvider initialMe={VIEWER}>
      <FleetProvider hosts={[makeHost(FIXTURE_HOST, { name: "Local Docker host" })]}>
        <ChatPage conversationId={FIXTURE_INVESTIGATION_ID} createEventSource={es.create} fetchHistory={h.fetchStatsHistory} />
        <Toasts />
      </FleetProvider>
    </SessionProvider>,
  );
  await fetches.answer("GET", CONV, json(200, body));
  act(() => es.last().open());
  return { ...view, fetches, es, h, done: new Set(), emit: (...events) => act(() => es.last().emit(...events)) };
}

/** Emit `events` one by one (live) or in one burst (re-opened), then answer the graph read. */
async function replay(m: Mounted, events: ConversationEvent[], live = false, graph: Response = json(200, graphBody())): Promise<void> {
  if (live) for (const event of events) m.emit(event);
  else m.emit(...events);
  await m.fetches.answer("GET", GRAPH, graph);
}

/** Settle every pending, live history read — and the reads the queue issues after them (gotcha 10). */
async function settle(m: Mounted, outcomeFor: (c: StatsHistoryCall) => StatsHistoryOutcome = fixtureFor): Promise<void> {
  for (let round = 0; round < 8; round += 1) {
    const pending = m.h.calls.flatMap((c, i) => (m.done.has(i) || c.signal.aborted ? [] : [i]));
    if (pending.length === 0) return;
    await act(async () => {
      for (const i of pending) {
        m.done.add(i);
        m.h.resolve(outcomeFor(m.h.calls[i] as StatsHistoryCall), i);
      }
      await tick();
    });
  }
}

async function resolve(m: Mounted, index: number, outcome: StatsHistoryOutcome): Promise<void> {
  m.done.add(index);
  await act(async () => {
    m.h.resolve(outcome, index);
    await tick();
  });
}

const panel = (m: Mounted): HTMLElement => m.getByTestId("sre-panel");
const section = (m: Mounted, id: string): HTMLElement => within(panel(m)).getByTestId(id);
const article = (m: Mounted, turnId: string): HTMLElement => {
  const found = m.container.querySelector<HTMLElement>(`article.sre-turn[data-turn-id="${turnId}"]`);
  if (found === null) throw new Error(`no turn ${turnId}`);
  return found;
};
const select = (m: Mounted, turnId: string): void => {
  fireEvent.click(within(article(m, turnId)).getByRole("button", { name: "Show the work" }));
};
const node = (m: Mounted, id: string): Element | null => section(m, "sre-map").querySelector(`g[data-node-id="${id}"]`);
const openNode = (m: Mounted, id: string): HTMLElement => {
  const g = node(m, id);
  if (g === null) throw new Error(`no node ${id}`);
  fireEvent.click(g);
  return m.getByRole("dialog");
};
const closeSheet = (): void => {
  fireEvent.keyDown(window, { key: "Escape" });
};
const callRow = (m: Mounted, callId: string): HTMLElement | null => section(m, "sre-ledger").querySelector(`tr[data-call-id="${callId}"]`);
const chartOf = (m: Mounted, containerId: string): HTMLElement => {
  const found = section(m, "sre-timeline").querySelector<HTMLElement>(`div[data-container-id="${containerId}"]`);
  if (found === null) throw new Error(`no chart for ${containerId}`);
  return found;
};
/** `L2-M3-W09` D26(b): open a case tab as a user would; role queries do not reach a `hidden` panel (spec §7 F2). */
const openTab = (m: Mounted, name: string): void => {
  fireEvent.click(m.getByRole("tab", { name: new RegExp(`^${name}`) }));
};
const activeEdges = (m: Mounted): string[] => [...section(m, "sre-map").querySelectorAll('path[data-active="true"]')].map((p) => p.getAttribute("data-edge") ?? "").sort();
const graphGets = (m: Mounted): number => m.fetches.calls.filter((c) => c.method === "GET" && c.url === GRAPH).length;
const LOOKUP_PATH = ["__start__>route", "check_answer>__end__", "lookup>check_answer", "route>lookup"];

beforeEach(() => {
  nav.search = new URLSearchParams();
  for (const spy of [nav.push, nav.replace, nav.refresh]) spy.mockClear();
  vi.stubGlobal("ResizeObserver", class { observe(): void {} unobserve(): void {} disconnect(): void {} });
  // jsdom has no layout (§7 K11): a width makes `HistoryChart` draw.
  Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 470 });
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
});

// The live cases emit ~120 events, one act() each (~1 s alone); a loaded full-suite run once took T11
// past vitest's 5 s default (`make gates`, 2026-11-27), so this block allows 20 s.
describe("the work panel, live and re-opened", { timeout: 20_000 }, () => {
  // W07-T11 (AC1 live, AC2–AC6; D11(a), D15, D21) — the panel follows the running turn and fills in
  // as its events arrive: a newer turn takes it over and aborts the old turn's read, running nodes
  // pulse, the subject's chart reads before the neighbour's, and the finished turn ends every run.
  it("W07-T11 — live: the panel follows the running turn and updates as events arrive", async () => {
    const m = await mount();
    await replay(m, of("w1"), true);
    expect(panel(m).getAttribute("data-turn-id")).toBe("w1");
    expect(m.h.calls[0]).toMatchObject({ hostId: FIXTURE_HOST, containerId: A, query: { from: "2026-11-27T13:50:00.000Z", to: "2026-11-27T14:10:00.000Z", points: 120 } });

    for (const e of through("w2", (e) => e.kind.case === "toolCall")) m.emit(e);
    expect([panel(m).getAttribute("data-turn-id"), m.h.calls[0]?.signal.aborted]).toEqual(["w2", true]);
    for (const id of ["investigate", "fetch"]) {
      expect([node(m, id)?.getAttribute("data-state"), node(m, id)?.classList.contains("diagram__node--running")], id).toEqual(["running", true]);
    }
    expect([node(m, "frame")?.getAttribute("data-state"), node(m, "fetch")?.querySelectorAll("text")[1]?.textContent]).toEqual(["done", "Running · ×3"]);
    expect(callRow(m, "c3")?.textContent).toContain("Running");

    const w2 = of("w2");
    const at = (test: (e: ConversationEvent) => boolean): number => w2.findIndex(test) + 1;
    const c3Result = at((e) => e.kind.case === "toolResult" && e.kind.value.callId === "c3");
    for (const e of w2.slice(at((e) => e.kind.case === "toolCall"), c3Result)) m.emit(e);
    expect(m.h.calls.map((c) => [c.containerId, c.query.from, c.query.to])).toEqual([
      [A, "2026-11-27T13:50:00.000Z", "2026-11-27T14:10:00.000Z"],
      [A, "2026-11-27T13:40:00.000Z", "2026-11-27T14:20:00.000Z"],
    ]);
    await settle(m);
    expect(chartOf(m, A).querySelectorAll("svg[role=img]")).toHaveLength(2);
    expect(chartOf(m, A).querySelector("rect[data-band=looked]")).not.toBeNull();

    const beliefs = at((e) => e.kind.case === "hypothesisChanged" && e.kind.value.status === HypothesisStatus.UNTESTABLE);
    for (const e of w2.slice(c3Result, beliefs)) m.emit(e);
    expect(section(m, "sre-board").querySelectorAll("li[data-hypothesis-id]")).toHaveLength(3);
    const lastTick = w2.length - 1 - [...w2].reverse().findIndex((e) => e.kind.case === "budgetTick");
    for (const e of w2.slice(beliefs, lastTick + 1)) m.emit(e);
    openTab(m, "Run");
    expect(m.getByRole("meter", { name: "This turn tool calls" }).getAttribute("aria-valuenow")).toBe("13");
    expect(m.h.calls[2]?.containerId, "the neighbour reads after the subject settled").toBe(B);

    for (const e of w2.slice(lastTick + 1)) m.emit(e);
    expect(section(m, "sre-map").querySelectorAll('g[data-node-id="fetch"][data-state="done"]')).toHaveLength(1);
    expect(within(panel(m)).getByTestId("sre-panel-casefile")).toBeTruthy();
  });

  // W07-T12 (AC1 re-opened, AC2; D11(f), D13, D-313) — a re-opened conversation's panel is the live
  // one, turn by turn, given the same history answers: one source, one graph read, one read per window.
  it("W07-T12 — re-opened equals live, for each selected turn", async () => {
    const capture = async (m: Mounted): Promise<string[]> => {
      const out: string[] = [];
      for (const turnId of ["w1", "w2", "w3"]) {
        select(m, turnId);
        await settle(m);
        out.push(panel(m).innerHTML.replace(/_r_[0-9a-z]+_/g, "_r_ID_"));
      }
      return out;
    };
    const a = await mount();
    await replay(a, REC, true);
    const live = await capture(a);
    const liveCounts = [a.es.all.length, graphGets(a)];
    a.unmount();
    const b = await mount();
    await replay(b, REC);
    expect(await capture(b)).toEqual(live);
    expect([...liveCounts, b.es.all.length, graphGets(b)]).toEqual([1, 1, 1, 1]);
    expect(b.h.calls.map((c) => [c.containerId, c.query.from])).toEqual([
      [A, "2026-11-27T13:50:00.000Z"],
      [A, "2026-11-27T13:40:00.000Z"],
      [B, "2026-11-27T13:40:00.000Z"],
    ]);
  });

  // W07-T13 (AC1 selection, AC7; D11, D29) — the panel follows the latest turn; "Show the work"
  // switches every section to that turn and marks it; "Show the latest turn" and a successful Send
  // follow again; the thread is otherwise W05's.
  it("W07-T13 — selecting another turn switches the panels to it", async () => {
    const m = await mount();
    await replay(m, REC);
    expect(panel(m).getAttribute("data-turn-id")).toBe("w3");
    expect([...m.container.querySelectorAll("article[data-selected]")].map((a) => a.getAttribute("data-turn-id"))).toEqual(["w3"]);
    expect(within(article(m, "w3")).getByRole("button", { name: "Show the work" }).getAttribute("aria-pressed")).toBe("true");

    select(m, "w1");
    expect(panel(m).getAttribute("data-turn-id")).toBe("w1");
    expect([node(m, "frame"), activeEdges(m)]).toEqual([null, LOOKUP_PATH]);
    expect(section(m, "sre-board").textContent).toContain("This turn weighed no hypotheses.");
    expect([...section(m, "sre-ledger").querySelectorAll("tr[data-call-id]")].map((r) => r.getAttribute("data-call-id"))).toEqual(["c1", "c2"]);
    expect([article(m, "w1").getAttribute("data-selected"), article(m, "w3").getAttribute("data-selected")]).toEqual(["true", null]);

    fireEvent.click(within(panel(m)).getByRole("button", { name: "Show the latest turn" }));
    expect(panel(m).getAttribute("data-turn-id")).toBe("w3");
    select(m, "w2");
    expect([node(m, "frame") !== null, section(m, "sre-board").querySelectorAll("li[data-hypothesis-id]").length]).toEqual([true, 3]);

    select(m, "w1");
    const composer = m.getByTestId("sre-composer");
    fireEvent.change(within(composer).getByRole("textbox"), { target: { value: "Next?" } });
    fireEvent.click(within(composer).getByRole("button", { name: "Send" }));
    await m.fetches.answer("POST", `${CONV}/messages`, json(202, { version: 1, event: { seq: String(LAST + 1), turnId: "w4", turnStarted: { number: 4 } } }));
    m.emit(ev(LAST + 1, "w4", { case: "turnStarted", value: { number: 4 } }));
    expect(panel(m).getAttribute("data-turn-id")).toBe("w4");

    const w1 = article(m, "w1");
    for (const text of ["Why did web restart at 14:02?", "Lookup", "A few reads answer this.", "web was OOM-killed at 14:02:11 with memory at 500 MiB of its 512 MiB limit."]) expect(w1.textContent, text).toContain(text);
  });

  // W07-T14 (AC3; D5, D6, D12, D13, D31) — a node's sheet holds the wire's facts and no inputs or
  // outputs; runs off today's map are listed and an older configuration is noted; the map is read
  // once per page, a failed read offers a reload, and a 401 signs out.
  it("W07-T14 — the node sheet, strays, the digest note and graph failures", async () => {
    const m = await mount();
    await replay(m, REC);
    select(m, "w2");
    const sheet = openNode(m, "fetch");
    expect(sheet.getAttribute("aria-label")).toBe("Fetch evidence");
    expect([...sheet.querySelectorAll("li[data-run-id]")].map((li) => li.getAttribute("data-run-id"))).toEqual(["f1", "f2", "f3"]);
    expect([...sheet.querySelectorAll("li[data-call-id]")].map((li) => [li.getAttribute("data-call-id"), li.textContent?.includes("Done"), li.querySelector("a.sre-cite")?.getAttribute("data-evidence-id")])).toEqual([
      ["c3", true, "e3"],
      ["c4", true, "e4"],
      ["c5", true, "e5"],
    ]);
    expect([sheet.textContent?.includes("Inputs"), sheet.textContent?.includes("Outputs")]).toEqual([false, false]);
    closeSheet();
    expect(m.queryByRole("dialog")).toBeNull();
    const differential = openNode(m, "differential").textContent ?? "";
    for (const text of ["Tokens 4,120", "Model fixture-model", "Prompt hash sha256:5e1f", "Took 2s", "Pass 1"]) expect(differential, text).toContain(text);
    closeSheet();

    m.emit(
      ev(LAST + 1, "w5", { case: "turnStarted", value: { number: 4, configDigest: "sha256:older" } }),
      ev(LAST + 2, "w5", { case: "userMessage", value: { text: "And now?" } }),
      ev(LAST + 3, "w5", { case: "nodeStarted", value: { nodeId: "recon", runId: "x1" } }),
    );
    select(m, "w5");
    const map = section(m, "sre-map");
    expect(map.textContent).toContain(MAP_OLDER_CONFIG);
    const strays = map.querySelector(".sre-map__strays");
    expect([strays?.textContent?.includes("Not in the current map"), strays?.querySelector('li[data-node-id="recon"]')?.textContent]).toEqual([true, "recon Running"]);
    select(m, "w1");
    select(m, "w2");
    expect(graphGets(m)).toBe(1);
    m.unmount();

    const down = await mount();
    await replay(down, REC, false, json(503, { version: 1, error: "sre_unavailable" }));
    expect(section(down, "sre-map").textContent).toContain("The map is unavailable.");
    openTab(down, "Run");
    fireEvent.click(within(panel(down)).getByRole("button", { name: "Reload the map" }));
    expect(graphGets(down)).toBe(2);
    await down.fetches.answer("GET", GRAPH, json(200, graphBody()));
    expect(section(down, "sre-map").querySelector('svg[aria-label="Reasoning map"]')).not.toBeNull();
    down.unmount();

    const out = await mount();
    await replay(out, REC, false, json(401, { version: 1, error: "unauthenticated" }));
    expect([nav.replace.mock.calls, nav.refresh.mock.calls.length]).toEqual([[["/login"]], 1]);
  });

  // W07-T15 (AC4; D4, D33, D34; S06 H4, S07 H4) — the board's order, words, half-even percents and
  // leader; an untestable row says why; the click-through lists each contribution with its stance,
  // signed weight and evidence, summing to the log-odds; the skeptic's challenge sits under its row.
  it("W07-T15 — the hypothesis board", async () => {
    const m = await mount();
    await replay(m, REC);
    select(m, "w2");
    const rows = [...section(m, "sre-board").querySelectorAll<HTMLElement>("li[data-hypothesis-id]")];
    expect(rows.map((r) => r.getAttribute("data-hypothesis-id"))).toEqual(["oom-kill", "noisy-neighbour", "memory-leak"]);
    const [oom, noisy, leak] = rows as [HTMLElement, HTMLElement, HTMLElement];
    for (const text of ["Live", "83%", "Leading", "Log-odds +1.60"]) expect(oom.textContent, text).toContain(text);
    expect([oom.getAttribute("data-leader"), noisy.getAttribute("data-leader")]).toEqual(["true", null]);
    expect([noisy.getAttribute("data-status"), noisy.textContent?.includes(UNTESTABLE_LINE), noisy.textContent?.includes(UNTESTABLE_SEE_CASE)]).toEqual(["untestable", true, true]);
    expect([leak.textContent?.includes("Refuted"), leak.querySelector(".sre-board__title--refuted")?.textContent, leak.textContent?.includes("8%")]).toEqual([true, "Memory leak", true]);

    const toggle = within(oom).getByRole("button", { name: "Contributions (2)" });
    fireEvent.click(toggle);
    expect(toggle.getAttribute("aria-expanded")).toBe("true");
    const contributions = [...within(oom).getByTestId("sre-contributions").querySelectorAll("li")];
    expect(contributions.map((li) => [li.textContent?.slice(0, 14), li.querySelector("a.sre-cite")?.getAttribute("data-evidence-id")])).toEqual([
      ["Supports +1.20", "e6"],
      ["Supports +0.40", "e7"],
    ]);
    expect(oom.querySelectorAll("rect[data-segment]")).toHaveLength(2);
    const challenge = oom.querySelector(".sre-board__challenge")?.textContent ?? "";
    for (const text of ["Skeptic", "Flagged", "A host-level memory squeeze would also kill the process; check the host's memory."]) expect(challenge, text).toContain(text);
  });

  // W07-T16 (AC5; D3, D14, D15, D18, D-225) — the timeline reads one window at a time through the
  // seam, subject first; draws memory and CPU with the looked band, the hatching and markers; lists
  // markers with chips and their sources; shows read failures in words with "Read again" where a
  // retry may help; caches per window; and aborts superseded and unmounted reads.
  it("W07-T16 — the evidence timeline and its reads", async () => {
    const m = await mount();
    await replay(m, REC);
    expect(m.h.calls).toHaveLength(0);
    select(m, "w2");
    expect(m.h.calls.map((c) => [c.containerId, c.query])).toEqual([[A, { from: "2026-11-27T13:40:00.000Z", to: "2026-11-27T14:20:00.000Z", points: 120, chain: false }]]);
    await resolve(m, 0, ok(statsHistoryFixture({ end: 1795789200000, stepMs: 20_000, n: 120, seamIndex: 30, rollup: "unavailable" })));
    const a = chartOf(m, A);
    expect([...a.querySelectorAll("svg[role=img]")].map((s) => s.getAttribute("aria-label"))).toEqual(["Memory used · aaaaaaaaaaaa", "CPU percent · aaaaaaaaaaaa"]);
    expect(a.textContent).toContain("Limit 512 MB");
    for (const svg of a.querySelectorAll("svg[role=img]")) {
      expect([svg.querySelectorAll("rect[data-band=looked]").length, svg.querySelectorAll("rect[data-band=missing]").length, svg.querySelectorAll("g[data-marker]").length]).toEqual([1, 2, 3]);
    }
    const markers = [...a.querySelectorAll("li[data-marker-id]")];
    expect(markers.map((li) => [li.getAttribute("data-marker-id"), li.querySelector(".sre-timeline__kind")?.textContent, li.querySelector("a.sre-cite")?.getAttribute("href")])).toEqual([
      ["e6", "Memory", `${P}?tab=stats&statsRange=1795788060000_1795788120000`],
      ["e2", "Logs", `${P}?logsAt=2026-11-27T14:02:11.123456789Z`],
      ["e7", "Lifecycle", `${P}?logsAt=2026-11-27T14:02:11.123456789Z`],
    ]);
    expect([markers[2]?.textContent?.includes("From"), [...(markers[2]?.querySelectorAll("a.sre-cite") ?? [])].map((c) => c.getAttribute("data-evidence-id"))]).toEqual([true, ["e7", "e2"]]);

    expect(m.h.calls[1]?.containerId).toBe(B);
    await resolve(m, 1, fail("busy"));
    expect(chartOf(m, B).textContent).toContain("The metrics history is busy.");
    fireEvent.click(within(chartOf(m, B)).getByRole("button", { name: "Read again" }));
    expect(m.h.calls[2]?.containerId).toBe(B);
    await resolve(m, 2, fail("metrics_disabled"));
    expect([chartOf(m, B).textContent?.includes("No metrics history is stored for this container."), chartOf(m, B).querySelector("[data-state=not_recorded]") !== null]).toEqual([true, true]);
    const off = section(m, "sre-timeline").querySelector(".sre-timeline__off");
    expect([...(off?.querySelectorAll("[data-evidence-id]") ?? [])].map((c) => c.getAttribute("data-evidence-id"))).toEqual(expect.arrayContaining(["e4", "e8"]));

    select(m, "w1");
    await settle(m);
    const read = m.h.calls.length;
    select(m, "w2");
    expect(m.h.calls, "switching back reads nothing again").toHaveLength(read);
    m.unmount();

    const n = await mount();
    await replay(n, REC);
    select(n, "w2");
    await resolve(n, 0, fixtureFor(n.h.calls[0] as StatsHistoryCall));
    expect(n.h.calls[1]?.containerId).toBe(B);
    select(n, "w1");
    expect(n.h.calls[1]?.signal.aborted, "a superseded read is aborted").toBe(true);
    await resolve(n, 2, fail("denied"));
    expect([chartOf(n, A).textContent?.includes("You can't view this container's metrics history."), within(chartOf(n, A)).queryByRole("button", { name: "Read again" })]).toEqual([true, null]);
    select(n, "w2");
    expect(n.h.calls.map((c) => c.containerId)).toEqual([A, B, A, B]);
    n.unmount();
    expect(n.h.calls[3]?.signal.aborted, "unmount aborts the read in flight").toBe(true);
  });

  // W07-T17 (AC6; D7, D35, D36) — the ledger's rows, words and counts; the gauges from the turn's last
  // tick; an open call reads "Running" while its turn runs and "No result" after; a stopped turn's
  // node says why, a failed one names its failure; a turn with no tick says so.
  it("W07-T17 — the ledger and gauges", async () => {
    const m = await mount();
    await replay(m, REC.slice(0, -1));
    expect(callRow(m, "c9")?.textContent).toContain("Running");
    m.emit(...REC.slice(-1));
    expect(callRow(m, "c9")?.textContent).toContain("No result");
    expect(node(m, "lookup")?.getAttribute("data-state")).toBe("stopped");
    expect(openNode(m, "lookup").textContent).toContain("Stopped at a budget");
    closeSheet();
    openTab(m, "Run");
    const wall = m.getByRole("meter", { name: "This turn wall time" });
    expect([wall.getAttribute("aria-valuenow"), wall.classList.contains("meter--crit")]).toEqual(["100", true]);

    select(m, "w2");
    const ledger = section(m, "sre-ledger");
    expect(ledger.querySelector(".sre-ledger__counts")?.textContent).toBe("This turn: 6 calls · Conversation so far: 8 calls");
    expect([...ledger.querySelectorAll("tr[data-call-id]")].map((r) => [r.getAttribute("data-call-id"), r.getAttribute("data-status")])).toEqual([
      ["c3", "ok"],
      ["c4", "ok"],
      ["c5", "ok"],
      ["c6", "ok"],
      ["c7", "ok"],
      ["c8", "error"],
    ]);
    const texts: [string, string[]][] = [
      ["c3", ["140 ms", "1 record"]],
      ["c5", ["1 busy retry"]],
      ["c6", ["Cached"]],
      ["c8", ["Failed: the tool failed"]],
    ];
    for (const [id, want] of texts) for (const text of want) expect(callRow(m, id)?.textContent, `${id} ${text}`).toContain(text);
    expect(m.getByRole("meter", { name: "This turn tool calls" }).getAttribute("aria-valuenow")).toBe("13");
    const gauge = (scope: string, key: string): string => ledger.querySelector(`[data-scope="${scope}"] [data-budget="${key}"]`)?.textContent ?? "";
    expect([gauge("turn", "tokens"), gauge("turn", "wallTimeMs"), gauge("conversation", "modelCalls")]).toEqual(["Tokens15,320 of 200,000", "Wall time48s of 5m 0s", "Model calls7 of 200"]);

    m.emit(
      ev(LAST + 1, "w4", { case: "turnStarted", value: { number: 4 } }),
      ev(LAST + 2, "w4", { case: "nodeStarted", value: { nodeId: "lookup", runId: "r40" } }),
      ev(LAST + 3, "w4", { case: "failed", value: { nodeId: "lookup", message: "MCP is not ready: gateway down" } }),
      ev(LAST + 4, "w4", { case: "turnFinished", value: { state: TurnState.FAILED } }),
    );
    select(m, "w4");
    expect(node(m, "lookup")?.getAttribute("data-state")).toBe("failed");
    expect(openNode(m, "lookup").textContent).toContain("Failed: MCP is not ready: gateway down");
    closeSheet();
    expect(section(m, "sre-ledger").textContent).toContain("No budget use was reported in this turn.");
  });

  // W07-T18 (AC1 export, AC8; D8, D9, D10, D33) — the panel's case file section and its Markdown
  // export: the agent's own `case_markdown` output for the fixture (§7 K5), downloaded through a
  // detached anchor and a revoked object URL; the thread's card has no export.
  it("W07-T18 — the case file section and the Markdown export", async () => {
    const m = await mount();
    await replay(m, REC);
    select(m, "w2");
    const file = section(m, "sre-panel-casefile");
    for (const text of ["Concluded", "Leading hypothesis: OOM kill at the memory limit · confidence 83%"]) expect(file.textContent, text).toContain(text);

    // vitest 5.0.1's createObjectURL shim cannot read a jsdom 30.1.0 Blob (its impl-symbol lookup
    // fails), so the URL is stubbed; the Blob the page built is what the case asserts.
    const created = vi.spyOn(URL, "createObjectURL").mockImplementation(() => "blob:test/case-file");
    const revoked = vi.spyOn(URL, "revokeObjectURL").mockImplementation(() => undefined);
    const clicked: { href: string; download: string; connected: boolean }[] = [];
    vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (this: HTMLAnchorElement) {
      clicked.push({ href: this.href, download: this.download, connected: this.isConnected });
    });
    fireEvent.click(within(file).getByRole("button", { name: "Export Markdown" }));
    const blob = created.mock.calls[0]?.[0] as Blob;
    const url = created.mock.results[0]?.value as string;
    expect(blob.type).toBe("text/markdown;charset=utf-8");
    expect(await blob.text()).toBe(K5);
    expect(clicked).toEqual([{ href: url, download: `case-file-${FIXTURE_INVESTIGATION_ID}-turn-2.md`, connected: false }]);
    expect(revoked).toHaveBeenCalledWith(url);
    expect(document.querySelectorAll('a[download], a[href^="blob:"]')).toHaveLength(0);
    expect(document.body.textContent).toContain("Case file exported as Markdown");

    expect(within(within(article(m, "w2")).getByTestId("sre-card")).queryByRole("button", { name: "Export Markdown" })).toBeNull();
    select(m, "w1");
    expect(within(panel(m)).queryByTestId("sre-panel-casefile")).toBeNull();
  });

  // W07-T19 (AC1 links, AC9; D9, D18, D-312) — with hostile links and URL text in a turn and a node
  // sheet open, every anchor in the document is a single-slash same-origin path, hostile evidence is
  // a dead chip wherever it shows, URL text stays text, nothing has a `src`, and SVG paint references
  // are same-document fragments.
  it("W07-T19 — no rendered link leaves the app", async () => {
    const m = await mount();
    const w4 = (seq: number, kind: Parameters<typeof ev>[2]): ConversationEvent => ev(LAST + seq, "w4", kind);
    const onA = { hostId: FIXTURE_HOST, containerId: A };
    const challengeText = "See https://evil.example and [x](https://evil.example)";
    await replay(m, [
      ...REC,
      w4(1, { case: "turnStarted", value: { number: 4 } }),
      w4(2, { case: "userMessage", value: { text: "Anything odd?" } }),
      w4(3, { case: "toolCall", value: { callId: "c20", tool: "get_container_logs", nodeId: "lookup", argumentsJson: '{"url":"https://evil.example/a"}' } }),
      w4(4, { case: "evidenceAdded", value: { evidence: { evidenceId: "e20", tool: "get_container_logs", container: onA, range: { startUnixNano: ns(utc(13, 45)), endUnixNano: ns(utc(13, 50)) }, link: "//evil.example/x" } } }),
      w4(5, { case: "toolResult", value: { callId: "c20", outcome: ToolOutcome.OK, evidenceIds: ["e20"] } }),
      w4(6, { case: "evidenceAdded", value: { evidence: { evidenceId: "e21", signal: "logs.error_burst", container: onA, range: { startUnixNano: ns(utc(13, 46)), endUnixNano: ns(utc(13, 46)) }, derivedFrom: ["e20"], link: "https://evil.example/" } } }),
      w4(7, { case: "hypothesisChanged", value: { hypothesisId: "h9", title: "Evil", status: HypothesisStatus.LIVE, confidence: 0.5 } }),
      w4(8, { case: "skepticChallenge", value: { hypothesisId: "h9", text: challengeText } }),
      w4(9, { case: "turnFinished", value: { state: TurnState.COMPLETED } }),
    ]);
    select(m, "w4");
    await settle(m, (c) => ok(statsHistoryFixture({ end: Date.parse(c.query.to ?? ""), stepMs: 20_000, n: 120, seamIndex: 30, rollup: "unavailable" })));
    expect(chartOf(m, A).querySelector("rect[data-band=missing]")?.getAttribute("fill")).toMatch(/^url\(#/);
    const sheet = openNode(m, "lookup");

    const anchors = [...document.querySelectorAll("a")];
    expect(anchors.length).toBeGreaterThan(3);
    for (const a of anchors) {
      const href = a.getAttribute("href") ?? "";
      expect(href.startsWith("/") && !href.startsWith("//"), href).toBe(true);
      expect(new URL(href, location.href).origin, href).toBe(location.origin);
    }
    const dead = (root: Element | null | undefined): (string | null)[] => [...(root?.querySelectorAll("span.sre-cite--dead") ?? [])].map((s) => s.getAttribute("data-evidence-id"));
    const marker = chartOf(m, A).querySelector('li[data-marker-id="e21"]');
    expect([dead(marker), dead(sheet)]).toEqual([["e21", "e20"], ["e20"]]);
    const challenge = [...section(m, "sre-board").querySelectorAll(".sre-board__challenge span")].find((s) => s.textContent === challengeText);
    expect([challenge !== undefined, challenge?.closest("a") ?? null]).toEqual([true, null]);
    expect(document.querySelectorAll("[src]")).toHaveLength(0);
    for (const el of document.querySelectorAll("[fill], [stroke]")) {
      for (const value of [el.getAttribute("fill"), el.getAttribute("stroke")]) if (value?.includes("url(")) expect(value.startsWith("url(#"), value).toBe(true);
    }
    const dir = join(webRoot, "src/features/sre");
    expect(readdirSync(dir).filter((f) => !f.includes(".test.") && readFileSync(join(dir, f), "utf8").includes("dangerouslySetInnerHTML"))).toEqual([]);
  });
});

const SECOND = secondInvestigation();
const verdict = (m: Mounted): HTMLElement => m.getByTestId("sre-verdict");
const h1 = (m: Mounted): string | null => within(verdict(m)).getByRole("heading", { level: 1 }).textContent;
const step = (m: Mounted, name: "Previous turn" | "Next turn"): HTMLButtonElement => within(verdict(m)).getByRole("button", { name }) as HTMLButtonElement;
const tab = (m: Mounted, name: string): HTMLElement => m.getByRole("tab", { name: new RegExp(`^${name}`) });
const follows = (a: Node, b: Node): boolean => (a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING) !== 0;
const CAUGHT_UP = conversationBody({ conversationId: FIXTURE_INVESTIGATION_ID, lastSeq: 0n });

describe("the case-first conversation (L2-M3-W09)", { timeout: 20_000 }, () => {
  // W09-T1 (AC1 completed, AC2, AC3, AC7; D4, D8, D11, D21) — the case column, then the Thread aside
  // with the thread before the composer; the concluded verdict with its ring and notes; the canvas
  // with the looked band, the hatching and v0's memory role; Findings open with the export; the
  // thread's card ends in the summary; the context chip sits in the kicker and cannot be removed.
  it("W09-T1 — completed, case-first", async () => {
    const m = await mount();
    await replay(m, REC);
    select(m, "w2");
    await settle(m);
    const aside = m.getByRole("complementary", { name: "Thread" });
    const [thread, composer] = [within(aside).getByTestId("sre-thread"), within(aside).getByTestId("sre-composer")];
    expect([follows(m.getByTestId("sre-case-column"), aside), follows(thread, composer), aside.textContent?.includes("3 turns")]).toEqual([true, true, true]);
    expect([verdict(m).getAttribute("data-verdict"), h1(m)]).toEqual(["concluded", "web was OOM-killed at its 512 MiB memory limit."]);
    for (const text of ["Concluded", "Confidence", "83%", "Memory leak ruled out", "1 claim dropped by the verifier"]) expect(verdict(m).textContent, text).toContain(text);
    const canvas = section(m, "sre-timeline");
    expect([canvas.querySelector("rect[data-band=looked]") !== null, canvas.querySelector("rect[data-band=missing]") !== null]).toEqual([true, true]);
    expect([canvas.querySelector('path[data-line="avg"][data-series="Used"]')?.getAttribute("stroke"), canvas.querySelector('path[data-line="avg"][data-series="CPU"]')?.getAttribute("stroke")]).toEqual(["var(--series-memory)", "var(--series-cpu)"]);
    expect(tab(m, "Findings").getAttribute("aria-selected")).toBe("true");
    expect(within(section(m, "sre-panel-casefile")).getByRole("button", { name: "Export Markdown" })).toBeTruthy();
    const card = within(article(m, "w2")).getByTestId("sre-card");
    for (const text of ["web was OOM-killed at its 512 MiB memory limit.", "Concluded · 83%"]) expect(card.textContent, text).toContain(text);
    expect(article(m, "w2").querySelector('[data-testid="sre-casefile"]')).toBeNull();
    const chip = m.getByTestId("sre-context");
    expect([chip.closest(".sre-case__kicker") !== null, within(chip).queryByRole("button")]).toEqual([true, null]);
  });

  // W09-T2 (AC1 running, AC3; D15, D-313) — live, the header shows the route's progress and the
  // board's leader as provisional, Run says Live and Delete is hidden; when the turn ends the same
  // case view element shows the verdict: one renderer, never remounted.
  it("W09-T2 — running, live, then finished, with one renderer", async () => {
    const m = await mount(CAUGHT_UP);
    await replay(m, [...of("w1"), ...through("w2", (e) => e.kind.case === "toolCall")], true);
    expect([verdict(m).getAttribute("data-verdict"), h1(m), verdict(m).querySelector("figure")]).toEqual(["running", "Investigating", null]);
    expect(tab(m, "Run").textContent).toContain("Live");
    expect(within(m.container.querySelector<HTMLElement>("header.toolbar") as HTMLElement).queryByRole("button", { name: "Delete" })).toBeNull();

    const w2 = of("w2");
    const [called, weighed] = [w2.findIndex((e) => e.kind.case === "toolCall") + 1, w2.findIndex((e) => e.kind.case === "hypothesisChanged") + 1];
    for (const e of w2.slice(called, weighed)) m.emit(e);
    expect(verdict(m).textContent).toContain("Leading so far: OOM kill at the memory limit · 50%");
    const ring = verdict(m).querySelector("figure");
    expect([ring?.getAttribute("data-tone"), ring?.textContent?.includes("Provisional, still testing")]).toEqual(["muted", true]);

    const before = panel(m);
    for (const e of w2.slice(weighed)) m.emit(e);
    expect([verdict(m).getAttribute("data-verdict"), panel(m) === before, tab(m, "Run").textContent?.includes("Live")]).toEqual(["concluded", true, false]);
  });

  // W09-T3 (AC1 over budget, AC3; D5) — the stopped lookup names the one budget it exhausted, has no
  // confidence to show, and says it has no case file.
  it("W09-T3 — over budget names the exhausted budget", async () => {
    const m = await mount();
    await replay(m, REC);
    expect([verdict(m).getAttribute("data-verdict"), h1(m), verdict(m).querySelector("figure")]).toEqual(["over_budget", "Stopped at a budget", null]);
    const lines = [...verdict(m).querySelectorAll(".sre-verdict__line")].map((p) => p.textContent);
    expect(lines).toEqual([`This turn · Wall time: ${budgetText({ key: "wallTimeMs", used: 300_000, limit: 300_000 })}`, NO_CASE_FILE]);
    expect(tab(m, "Run").textContent).not.toContain("Live");
  });

  // W09-T4 (AC1 interrupted, AC3; D14, invariant 11) — the interrupted second investigation: the pause
  // in words, the provisional leader and the hint, while Resume exists once, in the composer, with
  // Cancel beside it and Send blocked — for the viewer this suite mounts.
  it("W09-T4 — interrupted: the words, the leader, and one Resume path", async () => {
    const m = await mount();
    await replay(m, [...REC, ...SECOND]);
    expect([panel(m).getAttribute("data-turn-id"), verdict(m).getAttribute("data-verdict"), h1(m)]).toEqual(["w4", "paused", "No verdict yet"]);
    for (const text of ["Interrupted: the agent restarted while this turn ran", "Leading so far: Neighbour memory pressure · 60%", RESUME_HINT]) expect(verdict(m).textContent, text).toContain(text);
    const composer = m.getByTestId("sre-composer");
    const resumes = m.getAllByRole("button", { name: "Resume" });
    expect([resumes.length, composer.contains(resumes[0] ?? null), within(composer).queryByRole("button", { name: "Cancel" }) !== null]).toEqual([1, true, true]);
    fireEvent.change(within(composer).getByRole("textbox"), { target: { value: "more" } });
    expect((within(composer).getByRole("button", { name: "Send" }) as HTMLButtonElement).disabled).toBe(true);
    const card = within(article(m, "w4")).getByTestId("sre-card").textContent;
    for (const text of ["Interrupted: the agent restarted while this turn ran", "Gathered 1 record · 0 gaps · 2 of 2 hypotheses live"]) expect(card, text).toContain(text);
  });

  // W09-T5 (AC1 switching, AC4; D19, D27) — the stepper, Show the work and Show the latest turn each
  // switch the whole case: a lookup with no case, the first investigation and a second one show their
  // own header, board and case file (or none); the chosen tab survives; one source, one graph read.
  it("W09-T5 — moving between turns, a second investigation and a lookup with no case", async () => {
    const m = await mount();
    await replay(m, [...REC, ...SECOND]);
    expect([verdict(m).textContent?.includes("Turn 4 of 4 · Investigate"), step(m, "Next turn").disabled]).toEqual([true, true]);
    fireEvent.click(step(m, "Previous turn"));
    expect([panel(m).getAttribute("data-turn-id"), within(verdict(m)).queryByRole("button", { name: "Show the latest turn" }) !== null]).toEqual(["w3", true]);
    fireEvent.click(step(m, "Previous turn"));
    expect([panel(m).getAttribute("data-turn-id"), within(panel(m)).queryByTestId("sre-panel-casefile") !== null, section(m, "sre-board").querySelectorAll("li[data-hypothesis-id]").length]).toEqual(["w2", true, 3]);

    openTab(m, "Evidence");
    fireEvent.click(step(m, "Previous turn"));
    expect([panel(m).getAttribute("data-turn-id"), tab(m, "Evidence").getAttribute("aria-selected"), verdict(m).textContent?.includes(NO_CASE_FILE), within(panel(m)).queryByTestId("sre-panel-casefile")]).toEqual(["w1", "true", true, null]);
    expect([section(m, "sre-board").textContent?.includes("This turn weighed no hypotheses."), step(m, "Previous turn").disabled, verdict(m).textContent?.includes("Turn 1 of 4")]).toEqual([true, true, true]);

    select(m, "w4");
    expect([panel(m).getAttribute("data-turn-id"), within(panel(m)).queryByTestId("sre-panel-casefile"), [...section(m, "sre-board").querySelectorAll("li[data-hypothesis-id]")].map((li) => li.getAttribute("data-hypothesis-id"))]).toEqual(["w4", null, ["neighbour-pressure", "host-pressure"]]);
    select(m, "w1");
    fireEvent.click(within(verdict(m)).getByRole("button", { name: "Show the latest turn" }));
    expect([panel(m).getAttribute("data-turn-id"), m.es.all.length, graphGets(m)]).toEqual(["w4", 1, 1]);
  });

  // W09-T6 (AC5; D9, D10, invariant 5) — the APG tabs: names, ids and roving tabIndex; automatic
  // activation on the arrows with wrap, Home and End, and nothing on other keys; inactive panels are
  // hidden yet mounted, so neither a tab change nor a revisited turn reads the graph or a window again.
  it("W09-T6 — the tabs pattern, and panels mounted but hidden", async () => {
    const m = await mount();
    await replay(m, REC);
    for (const turnId of ["w1", "w2", "w3"]) {
      select(m, turnId);
      await settle(m);
    }
    const reads = m.h.calls.length;
    const tabs = within(m.getByRole("tablist", { name: "Case sections" })).getAllByRole("tab");
    const panels = tabs.map((t) => document.getElementById(t.getAttribute("aria-controls") ?? "") as HTMLElement);
    expect(panels.map((p, i) => [p.getAttribute("role"), p.getAttribute("aria-labelledby") === tabs[i]?.id])).toEqual([
      ["tabpanel", true],
      ["tabpanel", true],
      ["tabpanel", true],
    ]);
    const state = (): [string | null, number, boolean][] => tabs.map((t, i) => [t.getAttribute("aria-selected"), t.tabIndex, panels[i]?.hidden ?? false]);
    expect(state()).toEqual([
      ["true", 0, false],
      ["false", -1, true],
      ["false", -1, true],
    ]);
    expect([section(m, "sre-map").isConnected, section(m, "sre-ledger").isConnected]).toEqual([true, true]);

    const [findings, evidence, run] = tabs as [HTMLElement, HTMLElement, HTMLElement];
    const keys: [HTMLElement, string, HTMLElement][] = [
      [findings, "ArrowRight", evidence],
      [evidence, "ArrowLeft", findings],
      [findings, "ArrowLeft", run],
      [run, "ArrowRight", findings],
      [findings, "End", run],
      [run, "Home", findings],
      [findings, "x", findings],
    ];
    for (const [from, key, to] of keys) {
      fireEvent.keyDown(from, { key });
      expect([document.activeElement === to || key === "x", to.getAttribute("aria-selected"), to.tabIndex], `${from.id} ${key}`).toEqual([true, "true", 0]);
    }
    expect(state()[0]).toEqual(["true", 0, false]);
    for (const t of [evidence, run, findings]) fireEvent.click(t);
    for (const turnId of ["w1", "w2", "w3"]) select(m, turnId);
    await settle(m);
    expect([graphGets(m), m.h.calls.length]).toEqual([1, reads]);
  });

  // W09-T7 (AC6; D2, D5, D-312) — the Evidence tab lists the turn's records in turnSets order from wire
  // data only, marks Cited from the answer and case file, shows sources as chips; hostile links are
  // dead chips, URL text stays text, and every link in the panel stays in the app.
  it("W09-T7 — the Evidence tab is wire data only, and safe", async () => {
    const m = await mount();
    const S = REC.length + SECOND.length;
    const w5 = (n: number, kind: Parameters<typeof ev>[2]): ConversationEvent => ev(S + n, "w5", kind);
    const onA = { hostId: FIXTURE_HOST, containerId: A };
    await replay(m, [
      ...REC,
      ...SECOND,
      w5(1, { case: "turnStarted", value: { number: 5 } }),
      w5(2, { case: "evidenceAdded", value: { evidence: { evidenceId: "e30", tool: "get_container_logs", container: onA, link: "//evil.example/x", excerpt: "see https://evil.example/a" } } }),
      w5(3, { case: "evidenceAdded", value: { evidence: { evidenceId: "e31", signal: "logs.error_burst", container: onA, derivedFrom: ["e30"], link: "https://evil.example/" } } }),
      w5(4, { case: "turnFinished", value: { state: TurnState.COMPLETED } }),
    ]);
    select(m, "w2");
    openTab(m, "Evidence");
    const list = section(m, "sre-evidence");
    const rows = (): HTMLElement[] => [...list.querySelectorAll<HTMLElement>("li[data-evidence-id]")];
    const id = (el: Element): string | null => el.getAttribute("data-evidence-id");
    expect([rows().map(id), rows().filter((r) => r.getAttribute("data-cited") === "true").map(id), tab(m, "Evidence").textContent]).toEqual([["e3", "e4", "e5", "e6", "e7", "e2", "e8"], ["e3", "e6", "e7", "e2"], "Evidence 7"]);
    const [e6, e8] = [rows()[3], rows()[6]] as [HTMLElement, HTMLElement];
    expect([e6.textContent?.includes("memory.near_limit"), e6.querySelector(".sre-evidence__from")?.textContent?.startsWith("From"), e6.querySelector(".sre-evidence__from a.sre-cite")?.getAttribute("data-evidence-id")]).toEqual([true, true, "e3"]);
    expect([e8.querySelector(".sre-evidence__where"), e8.querySelector(".sre-evidence__when")]).toEqual([null, null]);
    const anchors = [...list.querySelectorAll("a")];
    expect(anchors.length).toBeGreaterThanOrEqual(7);
    for (const a of anchors) {
      const href = a.getAttribute("href") ?? "";
      expect(href.startsWith("/") && !href.startsWith("//") && new URL(href, location.href).origin === location.origin, href).toBe(true);
    }

    select(m, "w5");
    expect([rows().map(id), [...list.querySelectorAll("span.sre-cite--dead")].map(id), list.querySelectorAll("a").length]).toEqual([["e30", "e31"], ["e30", "e31", "e30"], 0]);
    const excerpt = [...list.querySelectorAll(".sre-evidence__excerpt")].find((p) => p.textContent === "see https://evil.example/a");
    expect([excerpt !== undefined, excerpt?.closest("a") ?? null]).toEqual([true, null]);
  });

  // W09-T9 (AC2; D19) — before the first turn the case column shows a skeleton while the replay
  // catches up, then "No turns yet"; the Thread aside and its composer are there either way, and a
  // stream notice sits above both columns, never inside them (D-322).
  it("W09-T9 — no turn yet: loading, then empty", async () => {
    const loading = await mount();
    const column = loading.getByTestId("sre-case-column");
    expect([column.querySelector('[aria-busy="true"]') !== null, loading.queryByTestId("sre-panel"), within(loading.getByRole("complementary", { name: "Thread" })).queryByTestId("sre-composer") !== null]).toEqual([true, null, true]);
    loading.unmount();

    const empty = await mount(CAUGHT_UP);
    const text = empty.getByTestId("sre-case-column").textContent;
    expect([text?.includes(NO_TURNS_TITLE), text?.includes(NO_TURNS_BODY), empty.queryByTestId("sre-panel"), empty.getByTestId("sre-case-column").querySelector('[aria-busy="true"]')]).toEqual([true, true, null, null]);
    act(() => empty.es.last().drop());
    const notice = empty.container.querySelector(".sre-reconnecting[role=status]");
    expect([notice !== null, notice?.closest(".sre-chat"), notice !== null && follows(notice, empty.getByTestId("sre-case-column"))]).toEqual([true, null, true]);
  });
});

/** §7 K5: `case_markdown` on the fixture's w2 case file with the conversation's titles, `{P}` expanded. */
const K5 = `${[
  "# Case file",
  "",
  String.raw`**Verdict:** web was OOM\-killed at its 512 MiB memory limit\.`,
  "**Confidence:** 83%",
  "",
  "## Timeline",
  String.raw`- 2026-11-27T14:01:30Z — Memory reached 97\% of its limit ([e6](${P}?tab=stats&statsRange=1795788060000_1795788120000))`,
  String.raw`- 2026-11-27T14:02:11.123456789Z — The kernel killed the process \(OOM\) ([e7](${P}?logsAt=2026-11-27T14:02:11.123456789Z), [e2](${P}?logsAt=2026-11-27T14:02:11.123456789Z))`,
  "## Evidence",
  String.raw`- [e2](${P}?logsAt=2026-11-27T14:02:11.123456789Z): get\_container\_logs, 2026-11-27T14:02:11.123456789Z`,
  String.raw`- [e3](${P}?tab=stats&statsRange=1795786800000_1795789200000): get\_container\_stats\_history, 2026-11-27T13:40:00Z to 2026-11-27T14:20:00Z`,
  String.raw`- [e6](${P}?tab=stats&statsRange=1795788060000_1795788120000): memory\.near\_limit, 2026-11-27T14:01:30Z`,
  String.raw`- [e7](${P}?logsAt=2026-11-27T14:02:11.123456789Z): lifecycle\.killed, 2026-11-27T14:02:11.123456789Z`,
  "## Rejected hypotheses",
  String.raw`- Memory leak: Memory fell back to its baseline after the restart ([e3](${P}?tab=stats&statsRange=1795786800000_1795789200000))`,
  "## Blind spots",
  String.raw`- g1 (null\_points, get\_container\_stats\_history): no samples from 14\:05 to 14\:06`,
  "## Next steps",
  String.raw`- Check host memory outside the agent\: it cannot read it through MCP\.`,
  "- Compare heap snapshots across a restart",
].join("\n")}\n`;
