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

import { PauseReason, Provider, ProviderState, Route, TurnState, type ConversationEvent } from "@/gen/observability/sre/v1/investigator_pb";
import { conversationBody, ev, fakeEventSources, FIXTURE_CONTAINER, FIXTURE_CONVERSATION_ID, FIXTURE_HOST, FIXTURE_LINKS, FIXTURE_START_MS, providerBody, recordedConversation, type FakeEventSource } from "@/lib/api/sreFake";
import { makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";
import type { Me } from "@/types/api";

import { ChatPage } from "./ChatPage";

const CONV = `/api/sre/conversations/${FIXTURE_CONVERSATION_ID}`;
const REC = recordedConversation();
const LAST = REC.length;
const of = (turnId: string): ConversationEvent[] => REC.filter((e) => e.turnId === turnId);
const T1_LAST = Number(of("t1").at(-1)?.seq);
const VIEWER: Me = { username: "viewer", displayName: "viewer", email: "", role: "viewer" };
const webRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..");

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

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

type Mounted = ReturnType<typeof render> & { fetches: ReturnType<typeof stubFetch>; es: ReturnType<typeof fakeEventSources>; source: () => FakeEventSource; emit: (...events: ConversationEvent[]) => void };

/** The chat for the fixture id, its GET answered (`get`), its source open; the viewer role throughout (D-309). */
async function mount(get: Response = json(200, conversationBody())): Promise<Mounted> {
  const fetches = stubFetch();
  const es = fakeEventSources();
  const view = render(
    <SessionProvider initialMe={VIEWER}>
      <FleetProvider hosts={[makeHost(FIXTURE_HOST, { name: "Local Docker host" })]}>
        <ChatPage conversationId={FIXTURE_CONVERSATION_ID} createEventSource={es.create} />
      </FleetProvider>
    </SessionProvider>,
  );
  await fetches.answer("GET", CONV, get);
  act(() => es.last().open());
  return { ...view, fetches, es, source: () => es.last(), emit: (...events) => act(() => es.last().emit(...events)) };
}

const article = (m: Mounted, turnId: string): HTMLElement => {
  const found = m.container.querySelector<HTMLElement>(`article.sre-turn[data-turn-id="${turnId}"]`);
  if (found === null) throw new Error(`no turn ${turnId}`);
  return found;
};
const composer = (m: Mounted): HTMLElement => m.getByTestId("sre-composer");
const textarea = (m: Mounted): HTMLTextAreaElement => within(composer(m)).getByRole("textbox") as HTMLTextAreaElement;
const sendButton = (m: Mounted): HTMLButtonElement => within(composer(m)).getByRole("button", { name: "Send" }) as HTMLButtonElement;
const type = (m: Mounted, text: string): void => {
  fireEvent.change(textarea(m), { target: { value: text } });
};
const t4 = (seq: number, kind: Parameters<typeof ev>[2]): ConversationEvent => ev(seq, "t4", kind);

beforeEach(() => {
  nav.search = new URLSearchParams();
  for (const spy of [nav.push, nav.replace, nav.refresh]) spy.mockClear();
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe("the chat renders a recorded stream", () => {
  // T8 (AC1 leg 1, AC3) — the answer streams in as an unverified draft with its markers removed;
  // AnswerReady's verified segments replace it, each cited one followed by chips that open the
  // evidence, general ones tagged; a claim the verifier dropped shows with its reason in words.
  it("T8 — streamed draft, verified segments, citation chips and dropped claims", async () => {
    const m = await mount();
    expect(m.source().url).toBe(`${CONV}/events`);
    const t1 = of("t1");
    m.emit(...t1.slice(0, 9));
    const turn = article(m, "t1");
    expect(turn.textContent).toContain("Why did web restart at 14:02?");
    expect(within(turn).getByText("Lookup")).toBeTruthy();
    expect(within(turn).getByText("A few reads answer this.")).toBeTruthy();
    expect(within(turn).getByTestId("sre-draft").textContent?.trim()).toBe("The container was OOM-killed at 14:02:11. Memory reached its 512 MiB limit.");
    expect(turn.textContent).toContain("Unverified draft");
    expect(turn.textContent).not.toContain("[e");
    expect(turn.querySelector(".sre-cite")).toBeNull();

    m.emit(...t1.slice(9));
    expect(within(turn).queryByTestId("sre-draft")).toBeNull();
    for (const text of ["The container was OOM-killed at 14:02:11.", "Memory reached its 512 MiB limit.", "Restarts after an OOM kill are expected."]) expect(turn.querySelector(".sre-answer")?.textContent).toContain(text);
    const e1 = turn.querySelector<HTMLAnchorElement>('.sre-answer a.sre-cite[data-evidence-id="e1"]');
    expect([e1?.getAttribute("href"), e1?.textContent]).toEqual([FIXTURE_LINKS.e1, "e1Logs"]);
    const e2 = turn.querySelector<HTMLAnchorElement>('.sre-answer a.sre-cite[data-evidence-id="e2"]');
    expect([e2?.getAttribute("href"), e2?.textContent]).toEqual([FIXTURE_LINKS.e2, "e2Metrics"]);
    // Owner change 2026-11-29: the answer is Markdown blocks, not a span per segment; the General tag follows its claim, uncited.
    const generals = [...turn.querySelectorAll(".sre-answer .sre-general")];
    expect([generals.map((g) => g.textContent), generals[0]?.closest("p")?.textContent?.trimEnd().endsWith("Restarts after an OOM kill are expected. General")]).toEqual([["General"], true]);
    const dropped = within(turn).getByTestId("sre-dropped");
    expect(dropped.textContent).toContain("It restarted 5 times today");
    expect(dropped.textContent).toContain("cites evidence this conversation does not hold");
    expect(dropped.querySelector('span.sre-cite.sre-cite--dead[data-evidence-id="e9"]')).not.toBeNull();

    m.emit(...of("t3"));
    const t3 = article(m, "t3");
    expect([within(t3).getByText("Answer").textContent, t3.querySelector(".sre-general")?.textContent]).toEqual(["Answer", "General"]);
    expect(t3.textContent).toContain("The kernel stops a process that exceeds its memory limit.");
  });

  // T9 (AC1 leg 1, AC4) — an investigation's card counts its own records, gaps and live hypotheses
  // as they arrive, then ends in the case file; `settle_with` only when inconclusive.
  it("T9 — the investigation card counts live, then ends in the case file", async () => {
    const m = await mount();
    const t2 = of("t2");
    m.emit(...of("t1"), ...t2.slice(0, 3));
    const card = (): HTMLElement => within(article(m, "t2")).getByTestId("sre-card");
    expect(card().textContent).toContain("Investigating");
    expect(card().textContent).toContain("Gathered 0 records · 0 gaps · 0 of 0 hypotheses live");
    m.emit(...t2.slice(3, 9));
    expect(card().textContent).toContain("Gathered 1 record · 1 gap · 1 of 2 hypotheses live");

    m.emit(...t2.slice(9, 11));
    // `L2-M3-W09` D26(a): the case file moved from the card to the case view's Findings tab; the card ends in its summary (D11).
    for (const text of ["A memory leak in web exhausted its limit.", "Concluded · 82%"]) expect(card().textContent, text).toContain(text);
    const file = within(m.getByTestId("sre-panel")).getByTestId("sre-casefile");
    for (const text of ["Concluded", "A memory leak in web exhausted its limit.", "Leading hypothesis: Memory leak · confidence 82%", "Memory climbed steadily", "Traffic spike", "Request rate stayed flat", "not archived: logs before 13:00 are not archived", "Compare heap snapshots across a restart"]) {
      expect(file.textContent, text).toContain(text);
    }
    expect(file.textContent).not.toContain("What would settle it");
    expect(file.querySelector("ol a.sre-cite")?.getAttribute("data-evidence-id")).toBe("e3");
    expect([...file.querySelectorAll("ul a.sre-cite")].map((a) => a.getAttribute("data-evidence-id"))).toContain("e2");
    m.emit(...t2.slice(11));
    expect(article(m, "t2").querySelector('.sre-answer a.sre-cite[data-evidence-id="e3"]')).not.toBeNull();
    m.unmount();

    // Row: an inconclusive case file.
    const n = await mount();
    n.emit(...t2.slice(0, 3), ev(17, "t2", { case: "caseFileReady", value: { caseFile: { inconclusive: true, verdict: "Not enough to decide.", settleWith: "A heap profile during growth", confidence: 0.4 } } }));
    expect(within(article(n, "t2")).getByTestId("sre-card").textContent).toContain("Inconclusive");
    const inconclusive = within(n.getByTestId("sre-panel")).getByTestId("sre-casefile");
    expect(inconclusive.textContent).toContain("Inconclusive");
    expect(inconclusive.textContent).toContain("What would settle itA heap profile during growth");
    expect(inconclusive.textContent).not.toContain("Leading hypothesis");
  });

  // T10 (AC1 leg 2, AC6; D14, D28) — a finished conversation re-opened replays from the start on one
  // source and renders exactly as the live stream did: the same DOM whether the events arrive one by
  // one or as a burst. Unmount closes the source.
  it("T10 — a re-opened conversation renders as it ended, one by one or in a burst", async () => {
    const snapshot = (m: Mounted): [string, string | null, boolean, string] => [m.getByTestId("sre-thread").innerHTML, composer(m).textContent, sendButton(m).disabled, textarea(m).placeholder];
    const a = await mount();
    for (const event of REC) a.emit(event);
    const live = snapshot(a);
    a.unmount();
    expect(a.es.all[0]?.closed).toBe(true);

    const b = await mount();
    expect(b.source().url).toBe(`${CONV}/events`);
    b.emit(...REC);
    expect(snapshot(b)).toEqual(live);
    expect(live[3]).toBe("Ask about your containers…");
  });

  // T11 (AC1 leg 3, AC5; D13, invariant 2) — no rendered link leaves the app: evidence whose link
  // points off-origin renders unlinked, a URL or Markdown link in model text stays text, nothing has
  // a `src`, the stylesheet loads nothing remote, and no chat module injects HTML.
  // Amended by `L2-M3-W06` (D-320, D16): the whole-document scan admits exactly one off-origin href,
  // the provider chip's Manage usage, written here as a literal; every near miss still leaves.
  it("T11 — every rendered link stays in the app, and nothing remote loads", async () => {
    const m = await mount(
      json(200, conversationBody({ context: { container: { hostId: FIXTURE_HOST, containerId: FIXTURE_CONTAINER }, range: { startUnixNano: BigInt(FIXTURE_START_MS - 60_000) * 1_000_000n, endUnixNano: BigInt(FIXTURE_START_MS) * 1_000_000n } } })),
    );
    await m.fetches.answer("GET", "/api/sre/provider", json(200, providerBody({ provider: Provider.CHATGPT_PLAN, state: ProviderState.READY })));
    m.emit(
      ...REC,
      t4(LAST + 1, { case: "turnStarted", value: { number: 4 } }),
      t4(LAST + 2, { case: "userMessage", value: { text: "Anything else?" } }),
      t4(LAST + 3, { case: "routeChosen", value: { route: Route.LOOKUP, reason: "A few reads answer this." } }),
      t4(LAST + 4, { case: "evidenceAdded", value: { evidence: { evidenceId: "e8", link: "//evil.example/x" } } }),
      t4(LAST + 5, { case: "evidenceAdded", value: { evidence: { evidenceId: "e9", link: "https://evil.example/" } } }),
      t4(LAST + 6, { case: "claimRejected", value: { claim: "Off-site", evidenceIds: ["e9"], reason: 3 } }),
      t4(LAST + 7, { case: "answerReady", value: { segments: [{ text: "See https://evil.example/a and [click](https://evil.example)", evidenceIds: ["e8", "e9"] }] } }),
      t4(LAST + 8, { case: "turnFinished", value: { state: TurnState.COMPLETED } }),
    );
    expect(m.getByTestId("sre-context").querySelector("a")?.getAttribute("href")).toBe(`/hosts/${FIXTURE_HOST}/containers/${FIXTURE_CONTAINER}?tab=stats&statsRange=1795787940000_1795788000000`);
    const USAGE = "https://chatgpt.com/settings/usage";
    const leaves = (href: string): boolean => href !== USAGE && !(href.startsWith("/") && !href.startsWith("//") && new URL(href, location.href).origin === location.origin);
    const anchors = [...document.querySelectorAll("a")];
    expect(anchors.length).toBeGreaterThan(5);
    for (const a of anchors) expect(leaves(a.getAttribute("href") ?? ""), a.getAttribute("href") ?? "").toBe(false);
    const usage = anchors.filter((a) => a.getAttribute("href") === USAGE);
    expect(usage.map((a) => [a.textContent, a.getAttribute("target"), a.getAttribute("rel"), a.closest("header.toolbar") !== null])).toEqual([["Manage usage", "_blank", "noopener noreferrer", true]]);
    expect(m.getByTestId("sre-provider").closest('[data-testid="sre-panel"]')).toBeNull();
    for (const near of [`${USAGE}/`, `${USAGE}?x=1`, "http://chatgpt.com/settings/usage", `${USAGE}#a`, "https://evil.example/"]) expect(leaves(near), near).toBe(true);
    const t4Turn = article(m, "t4");
    expect([...t4Turn.querySelectorAll("span.sre-cite--dead")].map((s) => s.getAttribute("data-evidence-id"))).toEqual(["e8", "e9", "e9"]);
    // Owner change 2026-11-29: the verified answer is one `.sre-answer` of Markdown blocks; its model text still links nothing.
    const text = within(t4Turn).getByText((_, el) => el?.classList.contains("sre-answer") === true && (el.textContent ?? "").includes("https://evil.example/a") && (el.textContent ?? "").includes("[click](https://evil.example)"));
    expect(text.closest("a")).toBeNull();
    expect(m.container.querySelectorAll("[src]")).toHaveLength(0);

    const css = readFileSync(join(webRoot, "src/styles/sre.css"), "utf8");
    expect([css.includes("url("), css.includes("@import")]).toEqual([false, false]);
    const dir = join(webRoot, "src/features/sre");
    const injecting = readdirSync(dir).filter((f) => !f.includes(".test.") && readFileSync(join(dir, f), "utf8").includes("dangerouslySetInnerHTML"));
    expect(injecting).toEqual([]);
  });
});

describe("the chat's event stream", () => {
  // T12 (AC6; D14) — an `end` frame closes the source and names the outcome; Retry after an
  // unavailable or stopped stream opens a new source after the last applied seq.
  it("T12 — end frames: deleted, unavailable with Retry after the last seq, stopped", async () => {
    const gone = await mount();
    gone.emit(...of("t1"));
    act(() => gone.source().end("sre_not_found", "conversation c was deleted"));
    expect(gone.source().closed).toBe(true);
    expect(gone.getByText("This conversation doesn’t exist")).toBeTruthy();
    expect(gone.getByRole("link", { name: "Back to SRE agent" }).getAttribute("href")).toBe("/sre");
    expect(gone.queryByTestId("sre-composer")).toBeNull();
    gone.unmount();

    const down = await mount();
    down.emit(...of("t1"));
    act(() => down.source().end("sre_unavailable"));
    expect(down.source().closed).toBe(true);
    expect(down.getByText("Investigator unavailable")).toBeTruthy();
    fireEvent.click(down.getByRole("button", { name: "Retry" }));
    expect(down.es.all).toHaveLength(2);
    expect(down.source().url).toBe(`${CONV}/events?after=${String(T1_LAST)}`);
    down.unmount();

    const other = await mount();
    other.emit(...of("t1"));
    act(() => other.source().end("bad_gateway"));
    expect(other.getByText("The live view stopped.")).toBeTruthy();
    expect(other.getByRole("button", { name: "Retry" })).toBeTruthy();
  });

  // T13 (AC6; D15) — a reconnect only says so; a failed open is diagnosed by one GET (the error event
  // carries no status, §7 G1): 401 → /login, 503 → unavailable; a deleted conversation on the first
  // read closes the source; unmount closes it.
  it("T13 — reconnecting, the one-GET probe, a deleted read and unmount", async () => {
    const m = await mount();
    const fetched = m.fetches.calls.length;
    act(() => m.source().drop());
    expect(m.container.querySelector(".sre-reconnecting[role=status]")?.textContent).toBe("Reconnecting…");
    expect([m.fetches.calls.length, m.es.all.length]).toEqual([fetched, 1]);
    act(() => m.source().open());
    expect(m.container.textContent).not.toContain("Reconnecting…");

    act(() => m.source().fail());
    expect(m.source().closed).toBe(true);
    expect(m.fetches.calls.filter((c) => c.method === "GET" && c.url === CONV)).toHaveLength(2);
    await m.fetches.answer("GET", CONV, json(401, { version: 1, error: "unauthenticated" }));
    expect([nav.replace.mock.calls, nav.refresh.mock.calls.length]).toEqual([[["/login"]], 1]);
    m.unmount();

    const n = await mount();
    act(() => n.source().fail());
    await n.fetches.answer("GET", CONV, json(503, { version: 1, error: "sre_unavailable" }));
    expect(n.getByText("Investigator unavailable")).toBeTruthy();
    n.unmount();

    const gone = await mount(json(404, { version: 1, error: "sre_not_found", detail: "no such conversation" }));
    expect(gone.getByText("This conversation doesn’t exist")).toBeTruthy();
    expect(gone.source().closed).toBe(true);
    gone.unmount();

    const last = await mount();
    last.unmount();
    expect(last.source().closed).toBe(true);
  });
});

describe("the composer and Delete", () => {
  // T14 (AC7; D18, D27) — Send posts exactly {"text"}; its 202 shows the turn running with Cancel
  // before the stream delivers it, and the stream's TurnFinished returns to idle. Send waits for the
  // replay to catch up; the agent's refusals show verbatim and keep the text; a 401 signs out.
  it("T14 — send, the pending running state, catch-up, Enter, and refusals", async () => {
    const m = await mount();
    m.emit(...REC);
    for (const blank of ["", "   "]) {
      type(m, blank);
      expect(sendButton(m).disabled, JSON.stringify(blank)).toBe(true);
    }
    type(m, "Why?");
    fireEvent.click(sendButton(m));
    const post = m.fetches.calls.find((c) => c.method === "POST" && c.url === `${CONV}/messages`);
    expect(post?.body).toBe('{"text":"Why?"}');
    await m.fetches.answer("POST", `${CONV}/messages`, json(202, { version: 1, event: { seq: String(LAST + 1), turnId: "t4", turnStarted: { number: 4 } } }));
    expect(composer(m).textContent).toContain("Turn 4 is running");
    expect(within(composer(m)).getByRole("button", { name: "Cancel" })).toBeTruthy();
    expect([textarea(m).value, sendButton(m).disabled]).toEqual(["", true]);
    m.emit(t4(LAST + 1, { case: "turnStarted", value: { number: 4 } }), t4(LAST + 2, { case: "userMessage", value: { text: "Why?" } }));
    expect(composer(m).textContent).toContain("Turn 4 is running");
    m.emit(t4(LAST + 3, { case: "turnFinished", value: { state: TurnState.COMPLETED } }));
    expect(composer(m).textContent).not.toContain("is running");

    type(m, "line");
    fireEvent.keyDown(textarea(m), { key: "Enter", shiftKey: true });
    expect(m.fetches.calls.filter((c) => c.method === "POST")).toHaveLength(1);
    fireEvent.keyDown(textarea(m), { key: "Enter" });
    expect(m.fetches.calls.filter((c) => c.method === "POST")).toHaveLength(2);
    m.unmount();

    const behind = await mount(json(200, conversationBody({ lastSeq: 30n })));
    behind.emit(...REC.slice(0, 5));
    expect([textarea(behind).placeholder, textarea(behind).disabled, sendButton(behind).disabled]).toEqual(["Loading the conversation…", true, true]);
    behind.unmount();

    const rows: [Response, string | null][] = [
      [json(409, { version: 1, error: "sre_failed_precondition", detail: "turn t3 is running; cancel it or wait for it to finish" }), "turn t3 is running; cancel it or wait for it to finish"],
      [json(429, { version: 1, error: "sre_resource_exhausted", detail: "the agent is running its maximum of 4 turns" }), "the agent is running its maximum of 4 turns"],
      [json(400, { version: 1, error: "sre_invalid_argument", detail: "the message is longer than 4000 characters" }), "the message is longer than 4000 characters"],
      [json(503, { version: 1, error: "sre_unavailable" }), "Investigator unavailable"],
      [json(401, { version: 1, error: "unauthenticated" }), null],
    ];
    const r = await mount();
    r.emit(...REC);
    for (const [response, shown] of rows) {
      type(r, "Hello");
      fireEvent.click(sendButton(r));
      await r.fetches.answer("POST", `${CONV}/messages`, response);
      expect(textarea(r).value, String(response.status)).toBe("Hello");
      if (shown === null) expect(nav.replace).toHaveBeenCalledWith("/login");
      else expect(within(composer(r)).getByRole("alert").textContent, String(response.status)).toBe(shown);
    }
  });

  // HOTFIX: sre-thread-scroll-on-send (D-340) — a successful Send scrolls the thread (its own scroller
  // from 1024 px) and the page (the scroller below it) to their ends once its turn renders, whether the
  // stream delivers the turn after the 202 or before it. Opening a conversation, selecting a turn
  // (W09 D32) and a streamed event scroll nothing. jsdom lays nothing out, so the heights are set.
  it("HOTFIX-scroll — Send scrolls to the thread's end once its turn renders, and nothing else does", async () => {
    const m = await mount();
    const thread = m.getByTestId("sre-thread");
    const page = m.container.querySelector<HTMLElement>(".sre-page--chat");
    if (page === null) throw new Error("no chat page");
    Object.defineProperty(thread, "scrollHeight", { configurable: true, get: () => 900 });
    Object.defineProperty(page, "scrollHeight", { configurable: true, get: () => 1400 });
    const scrolled = (): number[] => [thread.scrollTop, page.scrollTop];
    m.emit(...REC);
    fireEvent.click(within(article(m, "t1")).getByRole("button", { name: "Show the work" }));
    expect(scrolled()).toEqual([0, 0]);

    type(m, "Why?");
    fireEvent.click(sendButton(m));
    await m.fetches.answer("POST", `${CONV}/messages`, json(202, { version: 1, event: { seq: String(LAST + 1), turnId: "t4", turnStarted: { number: 4 } } }));
    expect(scrolled(), "before the turn renders").toEqual([0, 0]);
    m.emit(t4(LAST + 1, { case: "turnStarted", value: { number: 4 } }), t4(LAST + 2, { case: "userMessage", value: { text: "Why?" } }));
    expect(scrolled()).toEqual([900, 1400]);

    thread.scrollTop = 100;
    page.scrollTop = 100;
    m.emit(t4(LAST + 3, { case: "turnFinished", value: { state: TurnState.COMPLETED } }));
    expect(scrolled(), "a streamed event").toEqual([100, 100]);

    type(m, "And now?");
    fireEvent.click(sendButton(m));
    m.emit(ev(LAST + 4, "t5", { case: "turnStarted", value: { number: 5 } }), ev(LAST + 5, "t5", { case: "userMessage", value: { text: "And now?" } }));
    expect(scrolled(), "the stream ahead of the 202").toEqual([100, 100]);
    await m.fetches.answer("POST", `${CONV}/messages`, json(202, { version: 1, event: { seq: String(LAST + 4), turnId: "t5", turnStarted: { number: 5 } } }));
    expect(scrolled()).toEqual([900, 1400]);
  });

  // T15 (AC7; D-309, D27) — as a viewer: Cancel and Resume post exactly {"turnId"}; a paused turn
  // shows its reason with Resume and Cancel and blocks Send; Resume shows the turn running before its
  // next event; a refused Resume shows the agent's detail and stays paused.
  it("T15 — Cancel, Resume and the paused words, for a viewer", async () => {
    const m = await mount();
    m.emit(...REC, t4(LAST + 1, { case: "turnStarted", value: { number: 4 } }), t4(LAST + 2, { case: "userMessage", value: { text: "Why?" } }));
    fireEvent.click(within(composer(m)).getByRole("button", { name: "Cancel" }));
    expect(m.fetches.calls.find((c) => c.url === `${CONV}/cancel`)?.body).toBe('{"turnId":"t4"}');
    await m.fetches.answer("POST", `${CONV}/cancel`, json(200, { version: 1, turn: { turnId: "t4", number: 4, state: "TURN_STATE_RUNNING" } }));

    const resumeAfter = BigInt(Date.parse("2026-11-27T14:30:00Z")) * 1_000_000n;
    m.emit(t4(LAST + 3, { case: "paused", value: { reason: PauseReason.PLAN, detail: "usage limit reached", resumeAfterUnixNano: resumeAfter } }));
    const box = composer(m);
    for (const text of ["Turn 4 is paused.", "Paused by the ChatGPT plan: usage limit reached", "Try again after"]) expect(box.textContent, text).toContain(text);
    expect(within(box).getByRole("button", { name: "Cancel" })).toBeTruthy();
    type(m, "more");
    expect(sendButton(m).disabled).toBe(true);
    fireEvent.click(within(box).getByRole("button", { name: "Resume" }));
    expect(m.fetches.calls.find((c) => c.url === `${CONV}/resume`)?.body).toBe('{"turnId":"t4"}');
    await m.fetches.answer("POST", `${CONV}/resume`, json(200, { version: 1, turn: { turnId: "t4", number: 4, state: "TURN_STATE_RUNNING" } }));
    expect(composer(m).textContent).toContain("Turn 4 is running");

    m.emit(t4(LAST + 4, { case: "nodeStarted", value: { nodeId: "answer" } }), t4(LAST + 5, { case: "paused", value: { reason: PauseReason.INTERRUPTED } }));
    expect(composer(m).textContent).toContain("Interrupted: the agent restarted while this turn ran");
    m.emit(t4(LAST + 6, { case: "nodeStarted", value: { nodeId: "answer" } }), t4(LAST + 7, { case: "paused", value: { reason: 7 as PauseReason } }));
    expect(within(composer(m)).getByText("Paused")).toBeTruthy();

    fireEvent.click(within(composer(m)).getByRole("button", { name: "Resume" }));
    await m.fetches.answer("POST", `${CONV}/resume`, json(409, { version: 1, error: "sre_failed_precondition", detail: "turn t4 is not paused" }));
    expect(within(composer(m)).getByRole("alert").textContent).toBe("turn t4 is not paused");
    expect(composer(m).textContent).toContain("Turn 4 is paused.");
  });

  // T16 (AC7; D4) — Delete confirms, deletes and returns to /sre; it is hidden while a turn runs; a
  // refusal shows the agent's detail and stays.
  it("T16 — Delete confirms and returns to /sre, is hidden while running, and shows a refusal", async () => {
    const m = await mount();
    m.emit(...REC);
    fireEvent.click(m.getByRole("button", { name: "Delete" }));
    fireEvent.click(within(document.body).getByRole("button", { name: "Delete conversation" }));
    expect(m.fetches.calls.find((c) => c.method === "DELETE")?.url).toBe(CONV);
    await m.fetches.answer("DELETE", CONV, new Response(null, { status: 204 }));
    expect(nav.push).toHaveBeenCalledWith("/sre");

    m.emit(t4(LAST + 1, { case: "turnStarted", value: { number: 4 } }));
    expect(m.queryByRole("button", { name: "Delete" })).toBeNull();
    m.emit(t4(LAST + 2, { case: "turnFinished", value: { state: TurnState.CANCELLED } }));

    nav.push.mockClear();
    fireEvent.click(m.getByRole("button", { name: "Delete" }));
    fireEvent.click(within(document.body).getByRole("button", { name: "Delete conversation" }));
    await m.fetches.answer("DELETE", CONV, json(409, { version: 1, error: "sre_failed_precondition", detail: "turn t5 is running" }));
    expect(m.getByText("turn t5 is running")).toBeTruthy();
    expect(nav.push).not.toHaveBeenCalled();
  });
});
