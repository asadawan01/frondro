import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { act, fireEvent, render, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The panel never navigates; the router spies are the claims (no push, no replace).
const nav = vi.hoisted(() => ({ push: vi.fn(), replace: vi.fn(), refresh: vi.fn() }));
vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: nav.push, replace: nav.replace, refresh: nav.refresh }),
  useSearchParams: () => new URLSearchParams(),
  usePathname: () => "/hosts/host_01/containers/x",
}));

import { Provider, ProviderState } from "@/gen/observability/sre/v1/investigator_pb";
import { contextRequestJson } from "@/lib/api/sre";
import { conversationBody, fakeEventSources, providerBody } from "@/lib/api/sreFake";
import { makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";
import { SIDEBAR_WIDTH } from "@/lib/sidebarWidth";
import type { Me } from "@/types/api";
import { SidePanel } from "@/ui/overlay";

import type { DraftContext, PanelView } from "./context";
import { SrePanel } from "./SrePanel";

const LIST = "/api/sre/conversations";
const A = "a".repeat(64);
const B = "b".repeat(64);
const NOW = 1_795_788_000_000;
const DRAFT: DraftContext = { hostId: "host_01", containerId: A, fromMs: NOW - 60_000, toMs: NOW };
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

type Mounted = ReturnType<typeof render> & { fetches: ReturnType<typeof stubFetch>; es: ReturnType<typeof fakeEventSources>; remember: ReturnType<typeof vi.fn>; onClose: ReturnType<typeof vi.fn>; dialog: () => HTMLElement };

/** The panel inside its `SidePanel`, as Investigate mounts it, with `fetch` and `EventSource` stubbed (F12). */
function mount(memory: PanelView | null = null, draft: DraftContext = DRAFT): Mounted {
  const fetches = stubFetch();
  const es = fakeEventSources();
  vi.stubGlobal(
    "EventSource",
    vi.fn(function (url: string) {
      return es.create(url);
    }),
  );
  const remember = vi.fn();
  const onClose = vi.fn();
  const view = render(
    <SessionProvider initialMe={VIEWER}>
      <FleetProvider hosts={[makeHost("host_01", { name: "Local Docker host" }), makeHost("host_02")]}>
        <SidePanel open onClose={onClose} label="Investigate web">
          <SrePanel hostId="host_01" containerId={A} containerName="web" draft={draft} memory={memory} remember={remember} onClose={onClose} />
        </SidePanel>
      </FleetProvider>
    </SessionProvider>,
  );
  return { ...view, fetches, es, remember, onClose, dialog: () => view.getByRole("dialog", { name: "Investigate web" }) };
}

const textarea = (m: Mounted): HTMLTextAreaElement => within(m.getByTestId("sre-composer")).getByRole("textbox") as HTMLTextAreaElement;
const send = (m: Mounted, text: string): void => {
  fireEvent.change(textarea(m), { target: { value: text } });
  fireEvent.click(within(m.getByTestId("sre-composer")).getByRole("button", { name: "Send" }));
};
const posts = (m: Mounted): string[] => m.fetches.calls.filter((c) => c.method === "POST").map((c) => c.url);
const reads = (m: Mounted): number => m.fetches.calls.filter((c) => c.method === "GET" && c.url === `${LIST}?pageSize=200`).length;
const head = (m: Mounted): HTMLElement => {
  const found = m.dialog().querySelector<HTMLElement>("header.sre-sidepanel__head");
  if (found === null) throw new Error("no panel header");
  return found;
};
const chipHref = (m: Mounted): string | null | undefined => m.queryByTestId("sre-context")?.querySelector("a")?.getAttribute("href");
const statsRange = (d: DraftContext): string => `/hosts/host_01/containers/${A}?tab=stats&statsRange=${String(d.fromMs)}_${String(d.toMs)}`;
const row = (id: string, hostId: string | null, containerId = A): object => ({ conversationId: id, title: `T ${id}`, ...(hostId === null ? {} : { context: { container: { hostId, containerId } } }) });
const lastRemembered = (m: Mounted): unknown => m.remember.mock.calls.at(-1)?.[0];
const noNavigation = (): void => {
  expect([nav.push.mock.calls.length, nav.replace.mock.calls.length]).toEqual([0, 0]);
};

beforeEach(() => {
  for (const spy of [nav.push, nav.replace, nav.refresh]) spy.mockClear();
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("Investigate's side panel (L2-M3-W14)", () => {
  // W14-P1 (AC4; D1, D6) — the draft: the container in the header, the click's chip, focus in the
  // composer, one provider read whose chip sits in the panel header, and one 200-row read of which at
  // most five rows matching host and container show, in order, as buttons; none → no section; a
  // failure → Banner and Retry.
  it("W14-P1 — the draft, the provider chip in the header and the recent list", async () => {
    const m = mount();
    expect([head(m).querySelector("h2.sre-sidepanel__title")?.textContent, m.queryByRole("link", { name: "Open full page" })]).toEqual(["web", null]);
    expect(chipHref(m)).toBe(statsRange(DRAFT));
    expect(within(m.getByTestId("sre-context")).getByRole("button", { name: "Remove the container context" })).toBeTruthy();
    expect(document.activeElement).toBe(textarea(m));
    expect(m.fetches.calls.map((c) => `${c.method} ${c.url}`).sort()).toEqual([`GET ${LIST}?pageSize=200`, "GET /api/sre/provider"]);

    await m.fetches.answer("GET", "/api/sre/provider", json(200, providerBody({ provider: Provider.CHATGPT_PLAN, state: ProviderState.PAUSED, detail: "plan_limit" })));
    const chip = m.dialog().querySelector<HTMLElement>('[data-testid="sre-provider"]');
    expect([chip?.closest("header.sre-sidepanel__head") === head(m), document.querySelector("header.toolbar"), chip?.closest('[data-testid="sre-panel"]')]).toEqual([true, null, null]);

    const nine = [row("m1", "host_01"), row("o1", "host_01", B), row("m2", "host_01"), row("h2", "host_02"), row("m3", "host_01"), row("f1", null), row("m4", "host_01"), row("m5", "host_01"), row("m6", "host_01")];
    await m.fetches.answer("GET", `${LIST}?pageSize=200`, json(200, { version: 1, conversations: nine, nextPageToken: "p2" }));
    const recent = m.getByRole("list", { name: "Recent conversations" });
    expect([...recent.querySelectorAll("button.sre-row .sre-row__title")].map((t) => t.textContent)).toEqual(["T m1", "T m2", "T m3", "T m4", "T m5"]);
    expect([m.getByRole("heading", { name: "Recent conversations" }).tagName, m.queryByRole("button", { name: "Load more" })]).toEqual(["H3", null]);
    m.unmount();

    const none = mount();
    await none.fetches.answer("GET", `${LIST}?pageSize=200`, json(200, { version: 1, conversations: [row("o1", "host_01", B), row("h2", "host_02"), row("f1", null)] }));
    expect([none.queryByRole("heading", { name: "Recent conversations" }), none.queryByText("No conversations yet")]).toEqual([null, null]);
    none.unmount();

    const down = mount();
    await down.fetches.answer("GET", `${LIST}?pageSize=200`, json(503, { version: 1, error: "sre_unavailable" }));
    expect(down.getByText("Investigator unavailable")).toBeTruthy();
    fireEvent.click(down.getByRole("button", { name: "Retry" }));
    expect([reads(down), down.queryByRole("button", { name: "Load more" })]).toEqual([2, null]);
    noNavigation();
  });

  // W14-P2 (AC4, AC6; D5, D6, G6, G7) — the first send creates with the chip's context and shows the
  // chat in place on exactly one source; the memory's last word is the chat, not the composer's clear;
  // Open full page links to the chat and clears the memory; nothing navigates.
  it("W14-P2 — the first send opens the chat in place on one source", async () => {
    const m = mount();
    send(m, "Why did web restart?");
    expect(m.fetches.calls.find((c) => c.method === "POST")?.body).toBe(contextRequestJson(DRAFT));
    await m.fetches.answer("POST", LIST, json(201, { version: 1, conversation: { conversationId: "x1" } }));
    await m.fetches.answer("POST", `${LIST}/x1/messages`, json(202, { version: 1, event: { seq: "1", turnId: "t1", turnStarted: { number: 1 } } }));
    expect(posts(m)).toEqual([LIST, `${LIST}/x1/messages`]);
    expect([within(m.dialog()).queryByTestId("sre-case-column") !== null, within(m.dialog()).queryByTestId("sre-thread") !== null, within(m.dialog()).queryByRole("button", { name: "Remove the container context" })]).toEqual([true, true, null]);
    expect(m.es.all.map((s) => s.url)).toEqual([`${LIST}/x1/events`]);
    const full = within(head(m)).getByRole("link", { name: "Open full page" });
    expect(full.getAttribute("href")).toBe("/sre/x1");
    expect(lastRemembered(m)).toEqual({ kind: "chat", conversationId: "x1" });
    noNavigation();

    full.addEventListener("click", (e) => e.preventDefault());
    fireEvent.click(full);
    expect(lastRemembered(m)).toBeNull();
  });

  // W14-P3 (AC4; D3, D6) — a row opens its chat in place without creating; New chat closes that
  // source and gives a fresh draft (the click's chip, an empty composer, a new list read).
  it("W14-P3 — a recent row opens the chat; New chat gives a fresh draft", async () => {
    const m = mount();
    await m.fetches.answer("GET", `${LIST}?pageSize=200`, json(200, { version: 1, conversations: [row("c1", "host_01")] }));
    fireEvent.click(within(m.getByRole("list", { name: "Recent conversations" })).getByRole("button"));
    expect([posts(m), m.es.all.map((s) => s.url), lastRemembered(m)]).toEqual([[], [`${LIST}/c1/events`], { kind: "chat", conversationId: "c1" }]);

    fireEvent.click(within(head(m)).getByRole("button", { name: "New chat" }));
    expect([m.es.all[0]?.closed, textarea(m).value, chipHref(m), reads(m), lastRemembered(m)]).toEqual([true, "", statsRange(DRAFT), 2, null]);
    noNavigation();
  });

  // W14-P4 (AC2, AC4; D7, D8) — a Confirm over the panel takes the first Escape; a confirmed Delete
  // gives a fresh draft with no navigation; a remembered conversation that is gone offers New chat.
  it("W14-P4 — Delete over the panel, and a conversation that is gone", async () => {
    const m = mount({ kind: "chat", conversationId: "c1" });
    await m.fetches.answer("GET", `${LIST}/c1`, json(200, conversationBody({ conversationId: "c1" })));
    act(() => m.es.last().open());
    fireEvent.click(within(head(m)).getByRole("button", { name: "Delete" }));
    expect(m.getByRole("dialog", { name: "Delete this conversation?" })).toBeTruthy();
    act(() => {
      fireEvent.keyDown(window, { key: "Escape" });
    });
    expect([m.queryByRole("dialog", { name: "Delete this conversation?" }), m.dialog() !== null, m.onClose.mock.calls.length]).toEqual([null, true, 0]);

    fireEvent.click(within(head(m)).getByRole("button", { name: "Delete" }));
    fireEvent.click(m.getByRole("button", { name: "Delete conversation" }));
    await m.fetches.answer("DELETE", `${LIST}/c1`, new Response(null, { status: 204 }));
    expect([chipHref(m), lastRemembered(m), m.es.all[0]?.closed]).toEqual([statsRange(DRAFT), null, true]);
    noNavigation();
    m.unmount();

    const gone = mount({ kind: "chat", conversationId: "gone" });
    await gone.fetches.answer("GET", `${LIST}/gone`, json(404, { version: 1, error: "sre_not_found", detail: "no such conversation" }));
    expect(gone.getByText("This conversation doesn’t exist")).toBeTruthy();
    expect([gone.queryByRole("link", { name: "Open full page" }), gone.dialog().querySelector('a[href="/sre"]'), gone.queryByRole("button", { name: "Delete" })]).toEqual([null, null, null]);
    const newChats = within(gone.dialog()).getAllByRole("button", { name: "New chat" });
    expect(newChats).toHaveLength(2);
    fireEvent.click(newChats[1] as HTMLElement);
    expect([chipHref(gone), lastRemembered(gone)]).toEqual([statsRange(DRAFT), null]);
    noNavigation();
  });

  // W14-P5 (AC5; W05 D5, W14 D5) — a send that fails after the create is remembered with its text and
  // created id; reopened at a later click, the chip is the created conversation's fixed context and a
  // retry sends to that id, never creating twice.
  it("W14-P5 — a created draft survives close and reopen, and a retry sends to it", async () => {
    const m = mount();
    send(m, "Hello");
    await m.fetches.answer("POST", LIST, json(201, { version: 1, conversation: { conversationId: "x2" } }));
    await m.fetches.answer("POST", `${LIST}/x2/messages`, json(409, { version: 1, error: "sre_failed_precondition", detail: "turn t1 is running" }));
    const remembered = lastRemembered(m);
    expect([textarea(m).value, remembered]).toEqual(["Hello", { kind: "draft", text: "Hello", created: { conversationId: "x2", context: DRAFT } }]);
    m.unmount();

    const later: DraftContext = { ...DRAFT, fromMs: NOW, toMs: NOW + 60_000 };
    const r = mount(remembered as PanelView, later);
    expect([textarea(r).value, chipHref(r), within(r.getByTestId("sre-context")).queryByRole("button", { name: "Remove the container context" })]).toEqual(["Hello", statsRange(DRAFT), null]);
    fireEvent.click(within(r.getByTestId("sre-composer")).getByRole("button", { name: "Send" }));
    expect(posts(r)).toEqual([`${LIST}/x2/messages`]);
  });

  // W17-T9 (L2-M4-W17 AC4; D9) — OpenAI's notice in both bodies the frames use: the panel's draft and
  // chat each show it once beside the header chip for the plan, and never for the API key.
  it("W17-T9 — the not-affiliated notice shows in the panel's draft and chat bodies for the plan only", async () => {
    const plan = providerBody({ provider: Provider.CHATGPT_PLAN, state: ProviderState.READY });
    const key = providerBody({ provider: Provider.OPENAI_API_KEY, state: ProviderState.READY });
    for (const [why, memory, status, count] of [
      ["draft, plan", null, plan, 1],
      ["chat, plan", { kind: "chat", conversationId: "c1" }, plan, 1],
      ["draft, API key", null, key, 0],
      ["chat, API key", { kind: "chat", conversationId: "c1" }, key, 0],
    ] as const) {
      const m = mount(memory);
      if (memory !== null) await m.fetches.answer("GET", `${LIST}/c1`, json(200, conversationBody({ conversationId: "c1" })));
      await m.fetches.answer("GET", "/api/sre/provider", json(200, status));
      const notices = m.dialog().querySelectorAll('[data-testid="sre-plan-notice"]');
      expect([notices.length, m.dialog().querySelectorAll('[data-testid="sre-provider"]').length], why).toEqual([count, 1]);
      m.unmount();
    }
  });

  // W14-C1 (AC7; D13) — the chat's breakpoints are the frame's: no window query is left, and each
  // `sre-frame` threshold is today's window width minus the default sidebar, so the full page changes
  // layout where it did. A move of `SIDEBAR_WIDTH.default` moves them with it.
  it("W14-C1 — sre.css's breakpoints are sre-frame container queries at window − sidebar", () => {
    const css = readFileSync(join(webRoot, "src", "styles", "sre.css"), "utf8").replace(/\/\*[\s\S]*?\*\//g, "");
    const d = SIDEBAR_WIDTH.default;
    expect(css.includes("@media")).toBe(false);
    const frame = [...css.matchAll(/@container\s+sre-frame\s*\(([^)]*)\)/g)].map((match) => (match[1] ?? "").replace(/\s+/g, " ").trim()).sort();
    expect(frame).toEqual([`max-width: ${String(900 - d)}px`, `min-width: ${String(1024 - d)}px`, `min-width: ${String(1280 - d)}px`, `min-width: ${String(768 - d)}px`, `min-width: ${String(768 - d)}px`].sort());
    const declared = [...css.matchAll(/([^{}]+)\{[^{}]*container:\s*sre-frame\s*\/\s*inline-size/g)].map((match) => (match[1] ?? "").trim().split("\n").at(-1)?.trim());
    expect(declared).toEqual([".sre-frame"]);
    expect([...css.matchAll(/@container\s+sre-case\b/g)]).toHaveLength(3);
  });
});
