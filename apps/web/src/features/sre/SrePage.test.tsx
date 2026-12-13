import { act, fireEvent, render, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// `/sre` reads its draft context from the URL and navigates with the App Router; both are mocked.
const nav = vi.hoisted(() => ({ search: new URLSearchParams(), push: vi.fn(), replace: vi.fn(), refresh: vi.fn() }));
vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: nav.push, replace: nav.replace, refresh: nav.refresh }),
  useSearchParams: () => nav.search,
  usePathname: () => "/sre",
}));

import { DEFAULT_LIVE_RANGE } from "@/features/stats/statsRange";
import { Provider, ProviderState } from "@/gen/observability/sre/v1/investigator_pb";
import { contextRequestJson } from "@/lib/api/sre";
import { providerBody } from "@/lib/api/sreFake";
import { makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";
import type { Me } from "@/types/api";

import { draftContext, investigateHref } from "./context";
import { SrePage } from "./SrePage";

const LIST = "/api/sre/conversations";
const CONTAINER = "a".repeat(64);
const NOW = 1_795_788_000_000;
const VIEWER: Me = { username: "viewer", displayName: "viewer", email: "", role: "viewer" };
const INVESTIGATE = investigateHref({ hostId: "host_01", containerId: CONTAINER, range: DEFAULT_LIVE_RANGE, now: NOW });

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

type Call = { method: string; url: string; body: string | null; resolve: (r: Response) => void; settled: boolean };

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

type Mounted = ReturnType<typeof render> & { fetches: ReturnType<typeof stubFetch>; rerenderPage: () => void };

function mount(): Mounted {
  const fetches = stubFetch();
  const tree = (): React.JSX.Element => (
    <SessionProvider initialMe={VIEWER}>
      <FleetProvider hosts={[makeHost("host_01", { name: "Local Docker host" })]}>
        <SrePage />
      </FleetProvider>
    </SessionProvider>
  );
  const view = render(tree());
  return { ...view, fetches, rerenderPage: () => view.rerender(tree()) };
}

const send = (m: Mounted, text: string): void => {
  fireEvent.change(within(m.getByTestId("sre-composer")).getByRole("textbox"), { target: { value: text } });
  fireEvent.click(within(m.getByTestId("sre-composer")).getByRole("button", { name: "Send" }));
};
const posts = (m: Mounted): [string, string | null][] => m.fetches.calls.filter((c) => c.method === "POST").map((c) => [c.url, c.body]);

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

describe("/sre", () => {
  // T17 (AC8; D36) — the shared list: title (or "New conversation"), the context by host name (or
  // "No container"), an open turn's badge, and Load more on demand; an empty list, an unavailable
  // agent with Retry, and a 401.
  it("T17 — the conversation list, its fallbacks, its paging and its failures", async () => {
    const m = mount();
    await m.fetches.answer(
      "GET",
      LIST,
      json(200, {
        version: 1,
        conversations: [
          { conversationId: "c1", title: "Why did web restart?", context: { container: { hostId: "host_01", containerId: CONTAINER } }, updatedUnixNano: "1795788000000000000" },
          { conversationId: "c2", openTurnState: "TURN_STATE_PAUSED" },
        ],
        nextPageToken: "p2",
      }),
    );
    const rows = (): HTMLAnchorElement[] => [...m.container.querySelectorAll<HTMLAnchorElement>("a.sre-row")];
    expect(rows().map((a) => a.getAttribute("href"))).toEqual(["/sre/c1", "/sre/c2"]);
    expect(rows()[0]?.textContent).toContain("Why did web restart?");
    expect(rows()[0]?.textContent).toContain("Local Docker host · aaaaaaaaaaaa");
    expect(["New conversation", "No container", "Paused"].every((text) => rows()[1]?.textContent?.includes(text))).toBe(true);

    fireEvent.click(m.getByRole("button", { name: "Load more" }));
    await m.fetches.answer("GET", `${LIST}?pageToken=p2`, json(200, { version: 1, conversations: [{ conversationId: "c3", title: "Older" }] }));
    expect(rows().map((a) => a.getAttribute("href"))).toEqual(["/sre/c1", "/sre/c2", "/sre/c3"]);
    expect(m.queryByRole("button", { name: "Load more" })).toBeNull();
    m.unmount();

    const empty = mount();
    await empty.fetches.answer("GET", LIST, json(200, { version: 1 }));
    expect(empty.getByText("No conversations yet")).toBeTruthy();
    empty.unmount();

    const down = mount();
    await down.fetches.answer("GET", LIST, json(503, { version: 1, error: "sre_unavailable" }));
    expect(down.getByText("Investigator unavailable")).toBeTruthy();
    fireEvent.click(down.getByRole("button", { name: "Retry" }));
    expect(down.fetches.calls.filter((c) => c.url === LIST)).toHaveLength(2);
    down.unmount();

    const out = mount();
    await out.fetches.answer("GET", LIST, json(401, { version: 1, error: "unauthenticated" }));
    expect(nav.replace).toHaveBeenCalledWith("/login");
  });

  // T18 (AC8; D5) — the global composer creates a free conversation (no body) at send, sends to it
  // and opens it; a send that fails after the create keeps the text and retries into the same id.
  it("T18 — the global composer creates at send, and a failed send retries into the same conversation", async () => {
    const m = mount();
    expect(m.queryByTestId("sre-context")).toBeNull();
    send(m, "Is anything restarting?");
    await m.fetches.answer("POST", LIST, json(201, { version: 1, conversation: { conversationId: "x1" } }));
    await m.fetches.answer("POST", `${LIST}/x1/messages`, json(202, { version: 1, event: { seq: "1", turnId: "t1", turnStarted: { number: 1 } } }));
    expect(posts(m)).toEqual([
      [LIST, null],
      [`${LIST}/x1/messages`, '{"text":"Is anything restarting?"}'],
    ]);
    expect(nav.push).toHaveBeenCalledWith("/sre/x1");
    m.unmount();

    nav.push.mockClear();
    const f = mount();
    send(f, "Hello");
    await f.fetches.answer("POST", LIST, json(201, { version: 1, conversation: { conversationId: "x2" } }));
    await f.fetches.answer("POST", `${LIST}/x2/messages`, json(409, { version: 1, error: "sre_failed_precondition", detail: "turn t1 is running" }));
    expect(within(f.getByTestId("sre-composer")).getByRole("alert").textContent).toBe("turn t1 is running");
    expect((within(f.getByTestId("sre-composer")).getByRole("textbox") as HTMLTextAreaElement).value).toBe("Hello");
    expect(nav.push).not.toHaveBeenCalled();
    fireEvent.click(within(f.getByTestId("sre-composer")).getByRole("button", { name: "Send" }));
    expect(posts(f).map(([url]) => url)).toEqual([LIST, `${LIST}/x2/messages`, `${LIST}/x2/messages`]);
    fireEvent.click(f.getByRole("button", { name: "New chat" }));
    expect(nav.replace).toHaveBeenCalledWith("/sre");
  });

  // T19 (AC1 leg 4, AC8; D5, D6) — Investigate's URL becomes a removable chip carrying the container
  // and range; sending creates the conversation with that context as decimal-string nanoseconds;
  // removing the chip makes the conversation free. A range that is not a Custom pair is no chip.
  it("T19 — the draft chip carries the container and range, and removing it makes the chat free", async () => {
    nav.search = new URLSearchParams(INVESTIGATE.slice("/sre?".length));
    const m = mount();
    const chip = m.getByTestId("sre-context");
    expect(chip.textContent?.startsWith("Local Docker host · aaaaaaaaaaaa · ")).toBe(true);
    expect(chip.querySelector("a")?.getAttribute("href")).toBe(`/hosts/host_01/containers/${CONTAINER}?tab=stats&statsRange=1795787940000_1795788000000`);
    expect(within(chip).getByRole("button", { name: "Remove the container context" })).toBeTruthy();
    send(m, "What happened here?");
    const draft = draftContext(nav.search);
    expect(draft).not.toBeNull();
    expect(posts(m)).toEqual([[LIST, contextRequestJson(draft ?? { hostId: "", containerId: "", fromMs: 0, toMs: 0 })]]);
    m.unmount();

    const r = mount();
    fireEvent.click(within(r.getByTestId("sre-context")).getByRole("button", { name: "Remove the container context" }));
    expect(nav.replace).toHaveBeenCalledWith("/sre");
    nav.search = new URLSearchParams();
    r.rerenderPage();
    expect(r.queryByTestId("sre-context")).toBeNull();
    send(r, "What happened here?");
    expect(posts(r)).toEqual([[LIST, null]]);
    r.unmount();

    nav.search = new URLSearchParams(`hostId=host_01&containerId=${CONTAINER}&range=1h`);
    const h = mount();
    expect(h.queryByTestId("sre-context")).toBeNull();
  });

  // W06-T6 (L2-M3-W06 AC3; D7, D8, invariant 5) — `/sre` reads the provider once and shows the chip
  // in its toolbar before New chat; the read is independent of the list, which stays pending.
  it("W06-T6 — /sre reads the provider once and shows the paused plan in its toolbar", async () => {
    const m = mount();
    expect(m.fetches.calls.filter((c) => c.url === "/api/sre/provider").map((c) => c.method)).toEqual(["GET"]);
    await m.fetches.answer("GET", "/api/sre/provider", json(200, providerBody({ provider: Provider.CHATGPT_PLAN, state: ProviderState.PAUSED, detail: "plan_limit" })));
    const chip = m.container.querySelector<HTMLElement>('header.toolbar [data-testid="sre-provider"]');
    const usage = chip?.querySelector("a");
    expect([chip?.querySelector(".sre-provider__label")?.textContent, chip?.querySelector(".sre-provider__state")?.textContent, usage?.className, usage?.getAttribute("href"), chip?.nextElementSibling?.textContent]).toEqual(["ChatGPT plan", "Usage limit reached", "btn btn--primary", "https://chatgpt.com/settings/usage", "New chat"]);
    expect(m.fetches.calls.filter((c) => c.url === LIST).map((c) => c.settled), "the list is still pending").toEqual([false]);
  });

  // W17-T10 (L2-M4-W17 AC2; D6, D10) — the draft's first send refused by the plan rule at create: the
  // composer shows the route's sentence verbatim, nothing is sent, nothing navigates, the text stays.
  it("W17-T10 — a create refused by the plan's single-user rule shows its sentence and sends nothing", async () => {
    const detail =
      "The SRE agent is on a ChatGPT plan, which may serve only one person, and this frondro install has more than one user. Ask the operator to switch the agent to an OpenAI API key.";
    const m = mount();
    send(m, "Why did web restart?");
    await m.fetches.answer("POST", LIST, json(409, { version: 1, error: "sre_plan_single_user", detail }));
    const composer = within(m.getByTestId("sre-composer"));
    expect([composer.getByRole("alert").textContent, (composer.getByRole("textbox") as HTMLTextAreaElement).value]).toEqual([detail, "Why did web restart?"]);
    expect(posts(m).map(([url]) => url)).toEqual([LIST]);
    expect([nav.push.mock.calls.length, nav.replace.mock.calls.length]).toEqual([0, 0]);
  });
});
