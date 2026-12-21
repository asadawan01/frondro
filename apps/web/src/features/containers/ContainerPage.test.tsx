import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The page reads `?tab=` and navigates with the App Router, which has no provider in jsdom (§7 G2).
// `replace` is a spy: a case that follows a navigation sets `nav.search` from it and re-renders (`L2-M2-W02` D21).
// `push` is a spy for Investigate, which since `L2-M3-W14` never calls it (`L2-M3-W05` T20, gotcha 12).
const nav = vi.hoisted(() => ({ search: new URLSearchParams(), replace: vi.fn(), push: vi.fn(), refresh: vi.fn() }));
vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: nav.push, replace: nav.replace, refresh: nav.refresh }),
  useSearchParams: () => nav.search,
  usePathname: () => "/hosts/host_01",
  notFound: () => {
    throw new Error("notFound");
  },
}));
// `L2-M3-W14` (D14, F7): counts the panel module's loads. The factory runs once per file, at the first
// `import("./SrePanel")`, so it sees only that first load (G9).
const panelLoads = vi.hoisted(() => ({ count: 0 }));
vi.mock("../sre/SrePanel", async (importOriginal) => {
  panelLoads.count += 1;
  return importOriginal();
});

import { conversationBody, fakeEventSources } from "@/lib/api/sreFake";
import type { StatsWindowOutcome } from "@/lib/api/statsWindow";
import type { Container, ContainerState } from "@/lib/api/types";
import { eventsChannel, logsChannel, statsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, fakeHistograms, fakePages, fakeStatsHistory, fakeTail, fakeWindow, only, statsHistoryFixture, type FakeCentrifuge } from "@/lib/centrifuge/fake";
import { connection } from "@/lib/connection";
import { makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { shortId } from "@/lib/format";
import { prefs } from "@/lib/store";
import type { DockerAction, Stats } from "@/types/envelopes";
import { timeTicks } from "@/ui/charts";

import { HostLayout } from "../hosts/HostLayout";
import { SreSwitch } from "../sre/switch";
import { StatsProvider } from "../stats/StatsProvider";
import { ContainerPage, ContainerUnavailable } from "./ContainerPage";
import type { ContainerView } from "./view";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);
const URL = "ws://127.0.0.1:8000/connection/websocket";

/** A stats sample for `CONTAINER`, stamped 2026-10-18T00:00:00Z plus `second`. */
const stat = (second: number, fields: Partial<Stats> = {}): Stats => ({ version: 1, type: "stats", hostId: HOST, containerId: CONTAINER, timestamp: new Date(Date.parse("2026-10-18T00:00:00Z") + second * 1000).toISOString(), cpuPercent: 10 + second, memoryUsedBytes: 100 * 1024 ** 2, memoryLimitBytes: 0, networkRxBytesPerSecond: 1, networkTxBytesPerSecond: 1, ...fields });
const ok = (samples: Stats[]): StatsWindowOutcome => ({ ok: true, samples, truncated: false });
const tileValues = (host: HTMLElement): (string | undefined)[] => [...host.querySelectorAll(".stats .stat__value")].map((v) => v.textContent?.trim());

type Mounted = {
  host: HTMLElement;
  statsClients: number;
  logsClients: number;
  w: ReturnType<typeof fakeWindow>;
  h: ReturnType<typeof fakeStatsHistory>;
  pages: ReturnType<typeof fakePages>;
  /** `stats:` clients built so far. */
  stats: () => number;
  /** `logs:` clients built so far (`L2-M3-W14`). */
  logs: () => FakeCentrifuge[];
  /** Re-render after a case has set `nav.search` from a spied navigation; another `container` keeps the same tree (`L2-M3-W14`). */
  rerender: (container?: Container) => void;
  unmount: () => void;
};

function mount(options: { tab?: string; statsRange?: string; state?: ContainerState; logsAt?: string; sre?: boolean } = {}): Mounted {
  nav.search = new URLSearchParams({ ...(options.tab === undefined ? {} : { tab: options.tab }), ...(options.statsRange === undefined ? {} : { statsRange: options.statsRange }), ...(options.logsAt === undefined ? {} : { logsAt: options.logsAt }) });
  const container: Container = { containerId: CONTAINER, name: "web", image: "nginx:1.27", state: options.state ?? "running", status: "", createdAt: null };
  const factory = fakeClientFactory();
  // Never-settling until a case settles them: no tail backfill (`MVP-M5-W13`), no stats window
  // (`L1-M5-W13` D11), no history page or histogram and no stats history (`L2-M2-W02` D16) may
  // reach a global `fetch` stub.
  // The stats owner is `AppShell`'s in the app (`L1-M5-W11` D2); the page alone opens no stats client.
  const w = fakeWindow();
  const h = fakeStatsHistory();
  const pages = fakePages();
  const [fetchTail, fetchHistogram] = [fakeTail().fetchTail, fakeHistograms().fetchHistogram];
  const page = (c: Container = container): React.JSX.Element => {
    const tree = (
      <StatsProvider centrifugoUrl={URL} createClient={factory.createClient} fetchWindow={w.fetchWindow}>
        <ContainerPage hostId={HOST} hostName="local" container={c} centrifugoUrl={URL} bufferMax={1000} createClient={factory.createClient} fetchTail={fetchTail} fetchPage={pages.fetchPage} fetchHistogram={fetchHistogram} fetchStatsHistory={h.fetchStatsHistory} />
      </StatsProvider>
    );
    return options.sre === undefined ? tree : <SreSwitch value={options.sre}>{tree}</SreSwitch>;
  };
  const { container: host, unmount, rerender } = render(page());
  // The Logs tab also opens a `logs:` client through the same factory (§7 G5); count each channel apart.
  const on = (channel: string): FakeCentrifuge[] => factory.clients.filter((c) => c.subscriptions[0]?.channel === channel);
  return { host, statsClients: on(statsChannel(HOST, CONTAINER)).length, logsClients: on(logsChannel(HOST, CONTAINER)).length, w, h, pages, stats: () => on(statsChannel(HOST, CONTAINER)).length, logs: () => on(logsChannel(HOST, CONTAINER)), rerender: (c) => rerender(page(c)), unmount };
}

/** Follow the last spied navigation, as the App Router would. */
function follow(m: Mounted): void {
  const href: unknown = nav.replace.mock.lastCall?.[0];
  if (typeof href !== "string") throw new Error("no navigation to follow");
  nav.search = new URLSearchParams(href.slice(1));
  m.rerender();
}

const viewRadio = (host: HTMLElement, label: string): HTMLElement => {
  const radio = [...host.querySelectorAll<HTMLElement>('[role="radiogroup"][aria-label="View"] [role="radio"]')].find((r) => r.textContent === label);
  if (radio === undefined) throw new Error(`no ${label} view`);
  return radio;
};

// ---------------------------------------------------------------- Investigate's panel (`L2-M3-W14`)
const SRE = "/api/sre/conversations";
const NOW = 1_795_788_000_000;
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
type SreCall = { method: string; url: string; resolve: (r: Response) => void; settled: boolean };
type Sre = { calls: SreCall[]; es: ReturnType<typeof fakeEventSources>; answer: (method: string, url: string, response: Response) => Promise<void> };

/** The panel's `fetch` (one deferred per call; `answer` settles the newest pending one, the mounted body's) and `EventSource` (F12). */
function stubSre(): Sre {
  const calls: SreCall[] = [];
  const es = fakeEventSources();
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string, init: RequestInit = {}) => new Promise<Response>((resolve) => calls.push({ method: init.method ?? "GET", url, resolve, settled: false }))),
  );
  vi.stubGlobal(
    "EventSource",
    vi.fn(function (url: string) {
      return es.create(url);
    }),
  );
  return {
    calls,
    es,
    async answer(method, url, response) {
      const call = [...calls].reverse().find((c) => c.method === method && c.url === url && !c.settled);
      if (call === undefined) throw new Error(`no pending ${method} ${url}`);
      call.settled = true;
      await act(async () => {
        call.resolve(response);
        await new Promise((resolve) => setTimeout(resolve, 0));
      });
    },
  };
}

/** Investigate, then the panel's body once its module has loaded (G8). */
async function openPanel(name = "web"): Promise<HTMLElement> {
  fireEvent.click(screen.getByRole("button", { name: "Investigate" }));
  await act(async () => {
    await vi.dynamicImportSettled();
  });
  const dialog = await screen.findByRole("dialog", { name: `Investigate ${name}` });
  await within(dialog).findByTestId("sre-composer", undefined, { timeout: 5000 });
  return dialog;
}

const escape = (): void =>
  act(() => {
    fireEvent.keyDown(window, { key: "Escape" });
  });
const chipHref = (dialog: HTMLElement): string | null | undefined => within(dialog).queryByTestId("sre-context")?.querySelector("a")?.getAttribute("href");
const listReads = (sre: Sre): number => sre.calls.filter((c) => c.url === `${SRE}?pageSize=200`).length;
const panelHead = (): HTMLElement => {
  const head = document.querySelector<HTMLElement>(".side-panel header.sre-sidepanel__head");
  if (head === null) throw new Error("no panel header");
  return head;
};

/** Answer the open draft's list read with `c1` for this container, pick it, and answer its GET. */
async function pickRecent(sre: Sre): Promise<void> {
  await sre.answer("GET", `${SRE}?pageSize=200`, json(200, { version: 1, conversations: [{ conversationId: "c1", title: "Why?", context: { container: { hostId: HOST, containerId: CONTAINER } } }] }));
  fireEvent.click(within(screen.getByRole("list", { name: "Recent conversations" })).getByRole("button"));
  await sre.answer("GET", `${SRE}/c1`, json(200, conversationBody({ conversationId: "c1" })));
}

beforeEach(() => {
  vi.stubGlobal("ResizeObserver", class { observe(): void {} unobserve(): void {} disconnect(): void {} });
  vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "");
  prefs.set({ showStatsStrip: true });
  connection.reset();
  nav.replace.mockClear();
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
});

describe("ContainerPage stats", () => {
  // S11 (MVP-M4-W09 T11; rewritten by `L1-M5-W11`; rewritten by `L1-M5-W13`, AC4, AC5) — with the
  // switch off, under the stats owner: a `stats:` subscribe acquires backend demand and an agent
  // source slot, so a page opens one only while the strip or the Stats tab is on screen for a
  // running container (it would 503-retry otherwise). Every container on screen fetches its window
  // once — a paused or stopped one with no subscription (D8). Off screen, neither happens.
  // `L2-M2-W02` D4 (invariants 6, 14): only the live ranges put the tab on screen; a history range
  // holds no subscription and no window and makes one history read, and the Logs tab's strip
  // ignores `statsRange`. A live range never reads history, so a store that is down cannot reach it.
  it("S11 — a stats subscription only while stats are on screen for a running container, and one window fetch whenever they are", () => {
    const rows: { why: string; tab?: string; statsRange?: string; strip: boolean; state: ContainerState; clients: number; fetches: number; history: number; stripShown: boolean }[] = [
      { why: "logs with the strip", strip: true, state: "running", clients: 1, fetches: 1, history: 0, stripShown: true },
      { why: "logs with the strip hidden", strip: false, state: "running", clients: 0, fetches: 0, history: 0, stripShown: false },
      { why: "the Stats tab, strip preference off", tab: "stats", strip: false, state: "running", clients: 1, fetches: 1, history: 0, stripShown: false },
      { why: "a container stopped at load", strip: true, state: "exited", clients: 0, fetches: 1, history: 0, stripShown: true },
      { why: "a paused container", strip: true, state: "paused", clients: 0, fetches: 1, history: 0, stripShown: true },
      { why: "the Details tab", tab: "details", strip: true, state: "running", clients: 0, fetches: 0, history: 0, stripShown: false },
      { why: "the Stats tab on 5 min", tab: "stats", statsRange: "5m", strip: false, state: "running", clients: 1, fetches: 1, history: 0, stripShown: false },
      { why: "the Stats tab on 7 d", tab: "stats", statsRange: "7d", strip: true, state: "running", clients: 0, fetches: 0, history: 1, stripShown: false },
      { why: "logs with the strip on 7 d", statsRange: "7d", strip: true, state: "running", clients: 1, fetches: 1, history: 0, stripShown: true },
    ];
    for (const row of rows) {
      prefs.set({ showStatsStrip: row.strip });
      const { host, statsClients, w, h, unmount } = mount({ tab: row.tab, statsRange: row.statsRange, state: row.state });
      expect([statsClients, w.calls.length, h.calls.length], row.why).toEqual([row.clients, row.fetches, row.history]);
      const strip = host.querySelector('.stats[aria-label="Live resource usage"]');
      expect(strip !== null, row.why).toBe(row.stripShown);
      if (strip !== null && row.state !== "running") expect([tileValues(host), host.querySelector('[data-testid="stats-window"]')?.getAttribute("data-state")], `${row.why}: idle while loading`).toEqual([["—", "—", "—", "—"], "loading"]);
      unmount();
    }
  });

  // W13-P1 (AC1, AC5; 🔶19 4(a), D7, D8) — a stopped container shows its window with no live
  // subscription, in the strip and in the Stats tab, and reads stale over it — never fresh, never zero.
  it("W13-P1 — an exited container fetches its window with no subscription and draws it, stale, in the strip and the tab", async () => {
    Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 200 });
    for (const tab of [undefined, "stats"]) {
      const why = tab ?? "logs";
      const { host, statsClients, w, unmount } = mount({ tab, state: "exited" });
      expect([statsClients, w.calls.length], why).toEqual([0, 1]);
      await act(async () => {
        w.resolve(ok([1, 2, 3].map((t) => stat(t))));
      });
      if (tab === undefined) {
        expect(host.querySelector('.stats .stat svg path[fill="none"]')?.getAttribute("d"), `${why}: the CPU sparkline draws`).toMatch(/^M/);
        expect(tileValues(host), why).toEqual(["— stale", "— stale", "— stale", "— stale"]);
      } else {
        expect(host.querySelector('.chartcard svg path[fill="none"]')?.getAttribute("d"), `${why}: the CPU chart draws`).toMatch(/^M/);
        expect(host.querySelector(".chartcard__value")?.textContent?.trim(), why).toBe("— stale");
      }
      unmount();
    }
  });
  // S12 (MVP-M4-W09 T12, AC1, AC5) — the default build (D14): Stats is offered and resolves with
  // the switch off, while everything MVP_SCOPE.md §4 cut stays out of it — the block I/O and
  // process cards, the CPU-limit foot, and the Events and Terminal tabs.
  it("S12 — with the switch off, ?tab=stats renders the tab and no cut figure or tab", () => {
    const { host } = mount({ tab: "stats" });
    const view = host.querySelector('[role="radiogroup"][aria-label="View"]');
    expect([...(view?.querySelectorAll('[role="radio"]') ?? [])].map((b) => b.textContent)).toEqual(["Logs", "Stats", "Details"]);
    expect(view?.querySelector('[aria-checked="true"]')?.textContent).toBe("Stats");
    expect(host.querySelector("h2")?.textContent).toBe("Resource usage");
    const text = host.textContent ?? "";
    for (const cut of ["Block I/O", "Processes", "CPU limit", "Events", "Terminal"]) expect(text, cut).not.toContain(cut);
  });

  // W02-P1 (AC1, AC2; `L2-M2-W02` D3, D4, D12, D19) — `1 min` and `5 min` behave as before: the
  // default needs no URL key, each draws its own live axis, and switching between them neither
  // re-subscribes nor re-fetches nor reads history. The menu writes a history range into the URL,
  // and a tab switch keeps it.
  it("W02-P1 — 1 min and 5 min stay live with their own axis and no re-subscribe; the menu and the view switch keep statsRange", async () => {
    Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 470 });
    const m = mount({ tab: "stats" });
    await act(async () => {
      m.w.resolve(ok([1, 2, 3].map((t) => stat(t))));
    });
    const trigger = (): string | null | undefined => m.host.querySelector('[data-testid="stats-range"]')?.textContent;
    const axis = (): string[] => [...m.host.querySelectorAll('svg[aria-label="CPU percent"] text')].map((t) => t.textContent ?? "");
    const ranges: [string | undefined, number, string][] = [
      [undefined, 60_000, "1 min"],
      ["5m", 300_000, "5 min"],
    ];
    for (const [range, windowMs, label] of ranges) {
      if (range !== undefined) {
        nav.search = new URLSearchParams({ tab: "stats", statsRange: range });
        m.rerender();
      }
      expect(trigger(), label).toBe(label);
      expect(axis(), label).toEqual(expect.arrayContaining(timeTicks(windowMs).map((t) => t.text)));
      expect([m.stats(), m.w.calls.length, m.h.calls.length], `${label}: one live open, no history`).toEqual([1, 1, 0]);
    }

    await act(async () => {
      fireEvent.click(m.host.querySelector('[data-testid="stats-range"]') as HTMLElement);
    });
    fireEvent.click([...document.querySelectorAll<HTMLElement>('[role="menu"] .menu__item')].find((i) => i.textContent === "7 d") ?? document.body);
    expect(nav.replace).toHaveBeenLastCalledWith("?tab=stats&statsRange=7d", { scroll: false });
    fireEvent.click(viewRadio(m.host, "Logs"));
    expect(nav.replace).toHaveBeenLastCalledWith("?statsRange=5m", { scroll: false });
  });

  // W02-P2 (AC5; `L2-M2-W02` D2, D19) — a click on a history chart opens the Logs tab, keeping the
  // range, and the viewer jumps through its existing *Jump to Time* path to the clicked point's
  // window start; leaving Logs and coming back does not jump again.
  it("W02-P2 — a history chart click opens Logs at the point's window start, once", async () => {
    Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 470 });
    const m = mount({ tab: "stats", statsRange: "1h" });
    const f = statsHistoryFixture({ end: Date.parse("2026-10-18T00:00:00Z"), stepMs: 15_000, n: 240 });
    await act(async () => {
      m.h.resolve({ ok: true, value: f });
    });
    const svg = m.host.querySelector('svg[aria-label="CPU percent"]') as Element;
    fireEvent.mouseDown(svg, { clientX: 58 + 400 });
    fireEvent.mouseUp(svg, { clientX: 58 + 400 });
    expect(nav.replace).toHaveBeenLastCalledWith("?statsRange=1h", { scroll: false });
    follow(m);
    const jumps = (): unknown[] => m.pages.calls.map((c) => c.query.anchor).filter((a) => a.mode === "at");
    expect(m.pages.calls.at(-1)?.query.anchor).toEqual({ mode: "at", at: new Date((f.times[239] ?? 0) - 15_000).toISOString() });

    fireEvent.click(viewRadio(m.host, "Stats"));
    follow(m);
    fireEvent.click(viewRadio(m.host, "Logs"));
    follow(m);
    expect([nav.search.toString(), jumps().length], "back on Logs, no second jump").toEqual(["statsRange=1h", 1]);
  });

  // W22-P1 (AC1; `L2-M4-W22` D5, card Do 3–4) — on a chained `24 h` chart, a click on a point
  // before the redeploy divider opens Logs at that point's window start through the existing jump,
  // and the header still names the current container.
  it("W22-P1 — a click before the divider opens Logs at that point's window start", async () => {
    Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 470 });
    const m = mount({ tab: "stats", statsRange: "24h" });
    const stepMs = 300_000;
    const f = statsHistoryFixture({ end: Date.parse("2026-10-18T00:00:00Z"), stepMs, n: 288 });
    const t = (i: number): number => f.times[i] ?? Number.NaN;
    const created = t(150) + 60_000;
    const chain = { members: [{ containerId: CONTAINER, name: "web", from: created, to: null }, { containerId: "894dcb33909f".padEnd(64, "0"), name: "web", from: null, to: created }], startReason: null, candidates: [] };
    await act(async () => {
      m.h.resolve({ ok: true, value: { ...f, chain } });
    });
    const svg = m.host.querySelector('svg[aria-label="CPU percent"]') as Element;
    expect(svg.querySelector("g[data-boundary] text")?.textContent).toBe("Earlier container web (894dcb33909f)");
    const x = 58 + (400 * (t(40) - (t(0) - stepMs))) / (t(287) - (t(0) - stepMs));
    fireEvent.mouseMove(svg, { clientX: x });
    fireEvent.mouseDown(svg, { clientX: x, button: 0 });
    fireEvent.mouseUp(svg, { clientX: x });
    follow(m);
    expect(m.pages.calls.at(-1)?.query.anchor).toEqual({ mode: "at", at: new Date(t(40) - stepMs).toISOString() });
    expect(m.host.querySelector("h1")?.textContent).toContain("web");
  });
});

describe("ContainerPage logs", () => {
  // P1 (MVP-M4-W10 AC1, AC3, D5, D7) — "a stopped container shows a stream-ended state rather than
  // an idle spinner". Not running at load opens no `logs:` subscription (it would only 503-retry
  // against a stream that cannot start, a notice per attempt), reads "Ended", and leaves the
  // shell's pill with nothing to show.
  it("P1 — a running container opens one logs subscription; one stopped at load opens none and reads Ended", () => {
    const running = mount({ state: "running" });
    expect(running.logsClients).toBe(1);
    expect(connection.get()).toBe("connecting");
    running.unmount();

    const exited = mount({ state: "exited" });
    expect(exited.logsClients).toBe(0);
    expect(exited.host.querySelector('[data-testid="connection-status"]')?.textContent).toBe("Ended");
    expect(exited.host.querySelector('[data-testid="log-empty"]')?.textContent).toBe("This container isn’t running, so there is no live log stream.");
    expect(connection.get(), "nothing is connecting, so the pill has nothing to say").toBe("idle");
    expect(exited.host.querySelector(".toolbar .spin"), "no idle spinner anywhere on the page").toBeNull();
  });

  // W06-T2 (L2-M3-W06 AC1 legs 1–2, AC2; D1–D4) — a valid `?logsAt=` opens Logs over `?tab=` and
  // jumps once to its UTC spelling; a tab switch drops the key and a return does not jump again;
  // an invalid value is an absent key (the tab from `?tab=`, no jump, no navigation).
  it("W06-T2 — ?logsAt= lands Logs at that instant once; an invalid value is ignored", () => {
    const checked = (host: HTMLElement): string | null | undefined => host.querySelector('[role="radiogroup"][aria-label="View"] [aria-checked="true"]')?.textContent;
    const jumps = (m: Mounted): unknown[] => m.pages.calls.map((c) => c.query.anchor).filter((a) => a.mode === "at");

    const m = mount({ logsAt: "2026-11-27T14:02:11.123456789Z" });
    expect([checked(m.host), jumps(m)]).toEqual(["Logs", [{ mode: "at", at: "2026-11-27T14:02:11.123456789Z" }]]);
    fireEvent.click(viewRadio(m.host, "Stats"));
    expect(nav.replace).toHaveBeenLastCalledWith("?tab=stats", { scroll: false });
    follow(m);
    fireEvent.click(viewRadio(m.host, "Logs"));
    follow(m);
    expect([nav.search.toString(), jumps(m).length], "the key is gone and Logs does not jump again").toEqual(["", 1]);
    m.unmount();

    const offset = mount({ tab: "stats", logsAt: "2026-11-27T15:02:11.5+01:00" });
    expect([checked(offset.host), jumps(offset)], "logsAt wins over ?tab=, in UTC").toEqual(["Logs", [{ mode: "at", at: "2026-11-27T14:02:11.5Z" }]]);
    offset.unmount();

    nav.replace.mockClear();
    const invalid = mount({ tab: "stats", logsAt: "2026-02-30T00:00:00Z" });
    expect([checked(invalid.host), jumps(invalid), nav.replace.mock.calls.length], "an absent key").toEqual(["Stats", [], 0]);
  });

  // W11-P1 (AC5) — W09 H3 / W10 H2 / D-66: under the host layout the page follows the container's
  // live state, not its page-load snapshot. A `die` closes both per-container subscriptions and
  // reads "Ended" (a stopped container's `logs:`/`stats:` would only 503-retry), a `start` reopens
  // them, another container's event leaves them alone, and a removed container reads Unknown.
  it("W11-P1 — die closes logs and stats and reads Ended; start reopens; another container is inert; destroy reads Unknown", async () => {
    nav.search = new URLSearchParams("");
    const a: Container = { containerId: CONTAINER, name: "web", image: "nginx:1.27", state: "running", status: "Up 3 hours", createdAt: null };
    const b: Container = { ...a, containerId: "b".repeat(64), name: "db" };
    vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ version: 1, containers: [a, b] }), { status: 200 })));
    const factory = fakeClientFactory();
    // Never settles: the containers `fetch` stub above is the host layout's alone (`MVP-M5-W13`).
    const tail = fakeTail();
    // The events client is the fleet provider's (`L1-M4-W01`), following a second host as well.
    const { container: host } = render(
      <FleetProvider hosts={[makeHost(HOST), makeHost("host_02")]} centrifugoUrl={URL} createClient={factory.createClient}>
        <StatsProvider centrifugoUrl={URL} createClient={factory.createClient} fetchWindow={fakeWindow().fetchWindow}>
          <HostLayout hostId={HOST} hostName="local" view={{ kind: "list", containers: [a, b] }}>
            <ContainerPage hostId={HOST} hostName="local" container={a} centrifugoUrl={URL} bufferMax={1000} createClient={factory.createClient} fetchTail={tail.fetchTail} />
          </HostLayout>
        </StatsProvider>
      </FleetProvider>,
    );
    // One factory builds all three clients (G5); re-select by channel after every step.
    const on = (channel: string) => factory.clients.filter((c) => c.subscriptions[0]?.channel === channel);
    const logs = () => on(logsChannel(HOST, CONTAINER));
    const stats = () => on(statsChannel(HOST, CONTAINER));
    const events = only(on(eventsChannel(HOST)));
    const badge = (): string | null | undefined => host.querySelector(".chead .badge")?.textContent;
    let seq = 0;
    const publish = (action: DockerAction, containerId: string): void =>
      act(() => events.sub.emit("publication", { data: { version: 1, type: "docker_event", eventId: `p-${String((seq += 1))}`, hostId: HOST, containerId, containerName: "x", image: "nginx:1.27", action, timestamp: "2026-09-24T10:00:00Z" } }));

    await act(async () => {
      events.sub.emit("subscribed", { channel: eventsChannel(HOST), wasRecovering: false, recovered: false });
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect([logs().length, stats().length], "one logs and one stats client, and the join's reconcile bounced neither").toEqual([1, 1]);
    expect(factory.clients.every((c) => c.disconnectCalls === 0)).toBe(true);

    publish("die", CONTAINER);
    expect(logs()[0]?.disconnectCalls, "logs closed").toBe(1);
    expect(stats()[0]?.disconnectCalls, "stats closed").toBe(1);
    expect(host.querySelector('[data-testid="connection-status"]')?.textContent).toBe("Ended");
    expect(badge()).toBe("Exited");
    expect(factory.clients, "nothing new opens for a stopped container").toHaveLength(3);

    publish("start", CONTAINER);
    expect([logs().length, stats().length]).toEqual([2, 2]);
    expect(badge()).toBe("Running");

    publish("stop", b.containerId);
    expect(factory.clients, "another container's event opens nothing").toHaveLength(5);
    expect([logs()[1]?.disconnectCalls, stats()[1]?.disconnectCalls], "…and closes nothing").toEqual([0, 0]);

    publish("destroy", CONTAINER);
    expect(badge()).toBe("Unknown");
    expect(logs().every((c) => c.disconnectCalls === 1), "no logs: client is left open").toBe(true);
  });

  // W11-S4 (rewritten by `L1-M5-W13`, AC1, AC4, AC5) — the page-level rule under `AppShell`'s
  // nesting, 🔶19 5(a): the Details tab closes A's client and aborts its fetch at once; a return to A
  // is a fresh open that fetches and shows its window; and a `die` for the on-screen A closes its
  // client and re-reads its window with no subscription (D21), which then reads stale.
  it("W11-S4 — Details closes A at once; a return re-opens and re-fetches A and shows its window; a die re-reads it with no subscription, stale", async () => {
    const a: Container = { containerId: CONTAINER, name: "web", image: "nginx:1.27", state: "running", status: "Up 3 hours", createdAt: null };
    const b: Container = { ...a, containerId: "b".repeat(64), name: "db" };
    vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ version: 1, containers: [a, b] }), { status: 200 })));
    const factory = fakeClientFactory();
    const tail = fakeTail();
    const w = fakeWindow();
    const page = (c: Container): React.JSX.Element => (
      <FleetProvider hosts={[makeHost(HOST)]} centrifugoUrl={URL} createClient={factory.createClient}>
        <StatsProvider centrifugoUrl={URL} createClient={factory.createClient} fetchWindow={w.fetchWindow}>
          <HostLayout hostId={HOST} hostName="local" view={{ kind: "list", containers: [a, b] }}>
            <ContainerPage key={c.containerId} hostId={HOST} hostName="local" container={c} centrifugoUrl={URL} bufferMax={1000} createClient={factory.createClient} fetchTail={tail.fetchTail} />
          </HostLayout>
        </StatsProvider>
      </FleetProvider>
    );
    const stats = (c: Container) => factory.clients.filter((client) => client.subscriptions[0]?.channel === statsChannel(HOST, c.containerId));
    const fetches = (c: Container) => w.calls.filter((call) => call.containerId === c.containerId);

    nav.search = new URLSearchParams("");
    const { container: host, rerender } = render(page(a));
    const events = only(factory.clients.filter((c) => c.subscriptions[0]?.channel === eventsChannel(HOST)));
    await act(async () => {
      events.sub.emit("subscribed", { channel: eventsChannel(HOST), wasRecovering: false, recovered: false });
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    const statsA = only(stats(a));
    expect(fetches(a)).toHaveLength(1);

    nav.search = new URLSearchParams("tab=details");
    rerender(page(a));
    expect([statsA.disconnectCalls, fetches(a)[0]?.signal.aborted], "the Details tab closes A at once").toEqual([1, true]);

    nav.search = new URLSearchParams("");
    rerender(page(b));
    expect([stats(b).length, fetches(b).length]).toEqual([1, 1]);
    rerender(page(a));
    expect([stats(a).length, fetches(a).length], "a return is a fresh open").toEqual([2, 2]);
    await act(async () => {
      w.resolve(ok([stat(4), stat(5, { cpuPercent: 42 })]));
    });
    expect(tileValues(host)[0], "A's window, newest value").toBe("42.0%");

    act(() => events.sub.emit("publication", { data: { version: 1, type: "docker_event", eventId: "s4-die", hostId: HOST, containerId: CONTAINER, containerName: "web", image: "nginx:1.27", action: "die", timestamp: "2026-10-18T00:00:06Z" } }));
    expect([stats(a)[1]?.disconnectCalls, stats(a).length, fetches(a).length], "die: closed, no new client, one more fetch").toEqual([1, 2, 3]);
    await act(async () => {
      w.resolve(ok([stat(4), stat(5)]));
    });
    expect(tileValues(host)).toEqual(["— stale", "— stale", "— stale", "— stale"]);
  });
});

describe("ContainerPage host state", () => {
  // W05-S2 (AC1, AC3, AC4; D4, D6, D7) — a container whose host cannot list its containers gets
  // `ContainerUnavailable`: the host's own state (none for `online`), the view's kind, and "Try
  // Again" to the same address — and no Logs control, no log viewer, no stream, so nothing is
  // subscribed. The page itself still shows its host's state above its tabs.
  it("W05-S2 — ContainerUnavailable shows the host state and Try Again and mounts no stream; ContainerPage shows the notice", () => {
    const rows: { view: Extract<ContainerView, { kind: "offline" | "degraded" | "error" }>; host: Parameters<typeof makeHost>[1]; notice: string | null }[] = [
      { view: { kind: "offline", hostId: HOST }, host: { status: "offline" }, notice: "offline" },
      { view: { kind: "degraded", hostId: HOST }, host: { status: "unknown" }, notice: "unknown" },
      { view: { kind: "degraded", hostId: HOST }, host: { status: "degraded", reasons: ["docker_unreachable"] }, notice: "degraded" },
      { view: { kind: "error", code: "bad_gateway" }, host: { status: "online" }, notice: null },
    ];
    for (const row of rows) {
      const why = `${row.view.kind} view, ${String(row.host?.status)} host`;
      const { container: page, unmount } = render(<ContainerUnavailable hostId={HOST} hostName="local" containerId={CONTAINER} view={row.view} host={makeHost(HOST, row.host)} />);
      expect(page.querySelector('[data-testid="host-state"]')?.getAttribute("data-status") ?? null, why).toBe(row.notice);
      if (row.notice === "degraded") expect(page.textContent, why).toContain("Docker unreachable");
      expect(page.querySelector('[data-testid="container-unavailable"]')?.getAttribute("data-state"), why).toBe(row.view.kind);
      expect(within(page).getByRole("link", { name: "Try Again" }).getAttribute("href"), why).toBe(`/hosts/${HOST}/containers/${CONTAINER}`);
      expect(within(page).queryByRole("radio", { name: /logs/i }), why).toBeNull();
      expect([page.querySelector('[data-testid="connection-status"]'), connection.get()], `${why}: no log stream mounted`).toEqual([null, "idle"]);
      unmount();
    }

    nav.search = new URLSearchParams("");
    const factory = fakeClientFactory();
    const { container: host } = render(
      <ContainerPage hostId={HOST} hostName="local" container={{ containerId: CONTAINER, name: "web", image: "nginx:1.27", state: "running", status: "", createdAt: null }} host={makeHost(HOST, { status: "offline" })} centrifugoUrl={URL} bufferMax={1000} createClient={factory.createClient} fetchTail={fakeTail().fetchTail} />,
    );
    expect(host.querySelector('[data-testid="host-state"]')?.getAttribute("data-status")).toBe("offline");
    expect([...host.querySelectorAll('[role="radiogroup"][aria-label="View"] [role="radio"]')].map((b) => b.textContent)).toEqual(["Logs", "Stats", "Details"]);
  });
});

describe("ContainerPage Investigate", () => {
  // T20 (`L2-M3-W05` AC1 leg 4, AC2; D6, D35), amended by `L2-M3-W14` (🔶13 amends W05 D19's
  // "byte-unchanged" for this case only; W14 D16): Investigate opens the side panel carrying this
  // container and the page's range resolved at the click — live and preset against now, Custom as is —
  // and never navigates. It is on the Logs and Stats tabs only, and absent while the SRE switch is off
  // (no provider, or false), when the panel module is never loaded. G9: the off rows run first, before
  // any case in this file opens the panel, since the module counter sees only the file's first load.
  it("W05-I1 — Investigate opens the panel with the container and the resolved range, on Logs and Stats, only while the switch is on", { timeout: 20_000 }, async () => {
    vi.useFakeTimers({ now: NOW, toFake: ["Date"] });
    const running: Container = { containerId: CONTAINER, name: "web", image: "nginx:1.27", state: "running", status: "", createdAt: null };
    const show = (search: string, sre: boolean | undefined): ReturnType<typeof render> => {
      nav.search = new URLSearchParams(search);
      const page = <ContainerPage hostId={HOST} hostName="local" container={running} centrifugoUrl={URL} bufferMax={1000} createClient={fakeClientFactory().createClient} fetchTail={fakeTail().fetchTail} fetchPage={fakePages().fetchPage} fetchHistogram={fakeHistograms().fetchHistogram} fetchStatsHistory={fakeStatsHistory().fetchStatsHistory} />;
      return render(sre === undefined ? page : <SreSwitch value={sre}>{page}</SreSwitch>);
    };
    try {
      for (const [search, sre] of [["", undefined], ["tab=stats", undefined], ["", false], ["tab=stats&statsRange=1h", false]] as [string, boolean | undefined][]) {
        const off = show(search, sre);
        expect([off.queryByRole("button", { name: "Investigate" }), screen.queryByRole("dialog"), panelLoads.count], `${search} with ${String(sre)}`).toEqual([null, null, 0]);
        off.unmount();
      }
      stubSre();
      const rows: [string, string][] = [
        ["", "1795787940000_1795788000000"],
        ["tab=stats&statsRange=1h", "1795784400000_1795788000000"],
        ["tab=stats&statsRange=1795787400000_1795788000000", "1795787400000_1795788000000"],
      ];
      for (const [search, range] of rows) {
        nav.push.mockClear();
        const view = show(search, true);
        const dialog = await openPanel();
        expect([chipHref(dialog), nav.push.mock.calls], search).toEqual([`/hosts/${HOST}/containers/${CONTAINER}?tab=stats&statsRange=${range}`, []]);
        view.unmount();
      }
      expect(panelLoads.count, "loaded once, on the first open").toBe(1);
      const details = show("tab=details", true);
      expect(details.queryByRole("button", { name: "Investigate" })).toBeNull();
      details.unmount();
    } finally {
      vi.useRealTimers();
    }
  });

  // W14-I2 (AC3; 🔶13 ruling 1) — the container page is not remounted under the panel: its header node
  // stays, and its one `logs:` subscription is neither unsubscribed nor disconnected while the panel
  // opens and closes.
  it("W14-I2 — the page stays mounted and its log stream subscribed under the panel", async () => {
    stubSre();
    const m = mount({ sre: true });
    const chead = m.host.querySelector(".chead");
    const logs = only(m.logs());
    const still = (): unknown[] => [m.host.querySelector(".chead") === chead, m.logs().length, logs.subscriptions[0]?.unsubscribeCalls, logs.disconnectCalls];
    await openPanel();
    expect(still()).toEqual([true, 1, 0, 0]);
    escape();
    expect([screen.queryByRole("dialog"), ...still()]).toEqual([null, true, 1, 0, 0]);
  });

  // W14-I3 (AC2, AC5; D4, D9; *Expected behaviour* 3 rows 1–2) — closing returns focus to Investigate
  // and stops watching; reopening on the same container shows the conversation it last showed (a row
  // pick) on a new source replayed from 0, with no new list read; so does a tab or range change.
  it("W14-I3 — the same container reopens its last conversation, across Logs ↔ Stats and a range change", async () => {
    const sre = stubSre();
    const m = mount({ sre: true });
    await openPanel();
    await pickRecent(sre);
    escape();
    expect([document.activeElement, sre.es.all.map((s) => [s.url, s.closed])]).toEqual([screen.getByRole("button", { name: "Investigate" }), [[`${SRE}/c1/events`, true]]]);

    const reopened = await openPanel();
    expect([within(reopened).queryByTestId("sre-case-column") !== null, listReads(sre), sre.es.all.map((s) => s.url)]).toEqual([true, 1, [`${SRE}/c1/events`, `${SRE}/c1/events`]]);
    escape();

    fireEvent.click(viewRadio(m.host, "Stats"));
    follow(m);
    await act(async () => {
      fireEvent.click(m.host.querySelector('[data-testid="stats-range"]') as HTMLElement);
    });
    fireEvent.click([...document.querySelectorAll<HTMLElement>('[role="menu"] .menu__item')].find((i) => i.textContent === "1 h") ?? document.body);
    follow(m);
    expect(nav.search.toString()).toBe("tab=stats&statsRange=1h");
    const again = await openPanel();
    expect([within(again).queryByTestId("sre-case-column") !== null, sre.es.all.at(-1)?.url, listReads(sre)]).toEqual([true, `${SRE}/c1/events`, 1]);
  });

  // W14-I4 (AC5; D5; *Expected behaviour* 3 row 4) — closed before the first send, the draft keeps its
  // typed text, and the chip's range is resolved again at the new click.
  it("W14-I4 — an unsent draft keeps its text and re-resolves its range at the next click", async () => {
    vi.useFakeTimers({ now: NOW, toFake: ["Date"] });
    try {
      stubSre();
      mount({ sre: true });
      const first = await openPanel();
      fireEvent.change(within(first).getByRole("textbox", { name: "Message" }), { target: { value: "Why?" } });
      escape();
      vi.setSystemTime(NOW + 60_000);
      const reopened = await openPanel();
      expect([(within(reopened).getByRole("textbox", { name: "Message" }) as HTMLTextAreaElement).value, chipHref(reopened)]).toEqual(["Why?", `/hosts/${HOST}/containers/${CONTAINER}?tab=stats&statsRange=${String(NOW)}_${String(NOW + 60_000)}`]);
    } finally {
      vi.useRealTimers();
    }
  });

  // W14-I5 (AC5; D4; *Expected behaviour* 3 rows 3 and 5) — another container, New chat, Open full page
  // and leaving the page each lead to a fresh draft; coming back to the first container is fresh too,
  // because the memory was cleared, not masked, and without a remount.
  it("W14-I5 — another container, New chat, Open full page and leaving each start fresh", async () => {
    const sre = stubSre();
    const fresh = (dialog: HTMLElement, id = CONTAINER): unknown[] => [within(dialog).queryByTestId("sre-case-column"), chipHref(dialog)?.startsWith(`/hosts/${HOST}/containers/${id}?`)];
    const m = mount({ sre: true });
    const chead = m.host.querySelector(".chead");
    await openPanel();
    await pickRecent(sre);
    escape();
    const b: Container = { containerId: "b".repeat(64), name: "db", image: "nginx:1.27", state: "running", status: "", createdAt: null };
    m.rerender(b);
    expect(m.host.querySelector(".chead")).toBe(chead);
    expect(fresh(await openPanel("db"), b.containerId)).toEqual([null, true]);
    escape();
    m.rerender();
    expect(fresh(await openPanel())).toEqual([null, true]);

    await pickRecent(sre);
    fireEvent.click(within(panelHead()).getByRole("button", { name: "New chat" }));
    escape();
    expect(fresh(await openPanel())).toEqual([null, true]);

    await pickRecent(sre);
    const full = within(panelHead()).getByRole("link", { name: "Open full page" });
    full.addEventListener("click", (e) => e.preventDefault());
    fireEvent.click(full);
    escape();
    expect(fresh(await openPanel())).toEqual([null, true]);

    await pickRecent(sre);
    escape();
    m.unmount();
    mount({ sre: true });
    expect(fresh(await openPanel())).toEqual([null, true]);
  });

  // HOTFIX-slide (owner hotfix 2026-12-01) — the body stays in the panel while it slides out, so the
  // panel does not go blank as it leaves. Investigate pressed mid-slide is a fresh open: the remembered
  // text is kept and the range is resolved again. The panel goes once the last slide-out ends.
  it("HOTFIX-slide — the body slides out with the panel, and Investigate mid-slide opens afresh", async () => {
    const pending: (() => void)[] = [];
    Object.defineProperty(Element.prototype, "getAnimations", {
      configurable: true,
      value: () => [{ finished: new Promise<void>((resolve) => pending.push(resolve)) } as unknown as Animation],
    });
    vi.useFakeTimers({ now: NOW, toFake: ["Date"] });
    try {
      stubSre();
      mount({ sre: true });
      const first = await openPanel();
      fireEvent.change(within(first).getByRole("textbox", { name: "Message" }), { target: { value: "Why?" } });
      escape();
      expect([first.className, first.isConnected, within(first).queryByTestId("sre-composer") !== null, document.activeElement]).toEqual(["side-panel side-panel--leaving", true, true, screen.getByRole("button", { name: "Investigate" })]);

      vi.setSystemTime(NOW + 60_000);
      const reopened = await openPanel();
      expect([reopened.className, (within(reopened).getByRole("textbox", { name: "Message" }) as HTMLTextAreaElement).value, chipHref(reopened)]).toEqual([
        "side-panel",
        "Why?",
        `/hosts/${HOST}/containers/${CONTAINER}?tab=stats&statsRange=${String(NOW)}_${String(NOW + 60_000)}`,
      ]);

      escape();
      await act(async () => {
        pending.splice(0).forEach((done) => done());
        await new Promise((resolve) => setTimeout(resolve, 0));
      });
      expect([document.querySelector(".side-panel"), document.querySelector('[data-testid="sre-composer"]')]).toEqual([null, null]);
    } finally {
      vi.useRealTimers();
      Reflect.deleteProperty(Element.prototype, "getAnimations");
    }
  });
});

describe("ContainerPage states (L2-M3-W11)", () => {
  // W11-V8 (L2-M3-W11 AC2; D1, D23, §6.1 D1, R3) — the hooks the redesigned header styles, the
  // Details tab's banner and fields, and the route's unavailable state for each view kind.
  it("W11-V8 — the header's name, badge, id chip and image; Details' banner and fields; and ContainerUnavailable per view", () => {
    for (const [state, word] of [["running", "Running"], ["exited", "Exited"]] as const) {
      const { host, unmount } = mount({ state });
      const badge = host.querySelector(".chead .badge");
      expect([host.querySelector(".chead h1")?.textContent, badge?.querySelector("svg") !== null, badge?.textContent], state).toEqual(["web", true, word]);
      expect([host.querySelector('button.chead__id[title="Copy the full container ID"]')?.textContent, host.querySelector(".chead__meta")?.textContent?.includes("nginx:1.27")], state).toEqual([shortId(CONTAINER), true]);
      unmount();
    }

    const details = mount({ tab: "details" });
    expect(details.host.querySelector(".tabbody .banner")?.textContent).toBe("These are normalized fields from the agent’s inspect, not raw Docker output. Environment variables are deliberately left out.");
    expect([...details.host.querySelectorAll("dl.kv dt")].map((dt) => dt.textContent)).toEqual(["Name", "Container ID", "Image", "State", "Status", "Created"]);
    expect([...details.host.querySelectorAll("dl.kv dd.mono")].map((dd) => dd.textContent)).toEqual([CONTAINER, "nginx:1.27"]);
    details.unmount();

    for (const view of [{ kind: "offline", hostId: HOST }, { kind: "degraded", hostId: HOST }, { kind: "error", code: "bad_gateway" }] as Extract<ContainerView, { kind: "offline" | "degraded" | "error" }>[]) {
      const { container: page, unmount } = render(<ContainerUnavailable hostId={HOST} hostName="local" containerId={CONTAINER} view={view} host={makeHost(HOST, { status: "offline" })} />);
      const empty = page.querySelector(`[data-testid="container-unavailable"][data-state="${view.kind}"]`);
      const retry = empty?.querySelector("a.btn");
      expect([empty?.querySelector(".empty__title")?.textContent, empty?.querySelector(".empty__body")?.textContent?.startsWith("The host’s container list is unavailable"), retry?.textContent, retry?.getAttribute("href")], view.kind).toEqual(["This container can’t be opened right now", true, "Try Again", `/hosts/${HOST}/containers/${CONTAINER}`]);
      unmount();
    }
  });
});
