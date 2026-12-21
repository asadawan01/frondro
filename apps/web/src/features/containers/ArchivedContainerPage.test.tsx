import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The page reads `?tab=` and navigates with the App Router, which has no provider in jsdom.
// `replace` is a spy: a case that follows a navigation sets `nav.search` from it and re-renders (`L2-M2-W02` D21).
const nav = vi.hoisted(() => ({ search: new URLSearchParams(), replace: vi.fn() }));
vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: () => undefined, replace: nav.replace }),
  useSearchParams: () => nav.search,
  usePathname: () => "/hosts/host_01",
}));

import type { ArchivedContainer } from "@/lib/api/types";
import { fakeClientFactory, fakeHistograms, fakePages, fakeStatsHistory, fakeWindow, statsHistoryFixture } from "@/lib/centrifuge/fake";
import { connection } from "@/lib/connection";
import { makeHost } from "@/lib/fleet/fixtures";
import { formatDateTime, shortId } from "@/lib/format";
import { SessionProvider } from "@/lib/session";
import { prefs } from "@/lib/store";
import type { Role } from "@/types/api";

import { StatsProvider } from "../stats/StatsProvider";
import { ArchivedContainerPage } from "./ArchivedContainerPage";
import { HISTORY_DELETE_MAX_POLLS, HISTORY_DELETE_POLL_MS } from "./useHistoryDelete";

const HOST = "host_01";
const CONTAINER = "c".repeat(64);
const URL = "ws://127.0.0.1:8000/connection/websocket";
const RECORD: ArchivedContainer = { id: CONTAINER, name: "web-old", image: "nginx:1.27", composeProject: "shop", composeService: "web", composeNumber: 2, composeOneoff: true, createdAt: "2027-01-10T08:00:00Z", startedAt: "2027-01-10T08:00:05Z", firstArchivedAt: "2027-01-10T08:00:06Z", lastArchivedAt: "2027-01-12T09:00:00Z", removedAt: "2027-01-12T09:00:01Z" };

/** Under the stats owner with the strip on, so a stats window or subscription would show (D10), and a session of `role` (B28). */
function mount(
  tab?: string,
  role: Role = "viewer",
  logsAt?: string,
): { host: HTMLElement; windows: ReturnType<typeof fakeWindow>; pages: ReturnType<typeof fakePages>; history: ReturnType<typeof fakeStatsHistory>; clients: unknown[]; rerender: () => void; unmount: () => void } {
  nav.search = new URLSearchParams(tab === undefined ? "" : `tab=${tab}`);
  if (logsAt !== undefined) nav.search.set("logsAt", logsAt);
  const windows = fakeWindow();
  const pages = fakePages();
  const history = fakeStatsHistory();
  const fetchHistogram = fakeHistograms().fetchHistogram;
  const factory = fakeClientFactory();
  const page = (): React.JSX.Element => (
    <SessionProvider initialMe={{ username: role, displayName: role, email: "", role }}>
      <StatsProvider centrifugoUrl={URL} createClient={factory.createClient} fetchWindow={windows.fetchWindow}>
        <ArchivedContainerPage hostId={HOST} hostName="local" record={RECORD} host={makeHost(HOST, { status: "offline" })} bufferMax={1000} fetchPage={pages.fetchPage} fetchHistogram={fetchHistogram} fetchStatsHistory={history.fetchStatsHistory} />
      </StatsProvider>
    </SessionProvider>
  );
  const { container, unmount, rerender } = render(page());
  return { host: container, windows, pages, history, clients: factory.clients, rerender: () => rerender(page()), unmount };
}

const viewOptions = (host: HTMLElement): (string | null)[] => [...host.querySelectorAll('[role="radiogroup"][aria-label="View"] [role="radio"]')].map((radio) => radio.textContent);
const viewRadio = (host: HTMLElement, label: string): HTMLElement => {
  const radio = [...host.querySelectorAll<HTMLElement>('[role="radiogroup"][aria-label="View"] [role="radio"]')].find((r) => r.textContent === label);
  if (radio === undefined) throw new Error(`no ${label} view`);
  return radio;
};
/** Follow the last spied navigation, as the App Router would. */
const follow = (rerender: () => void): void => {
  const href: unknown = nav.replace.mock.lastCall?.[0];
  if (typeof href !== "string") throw new Error("no navigation to follow");
  nav.search = new URLSearchParams(href.slice(1));
  rerender();
};

beforeEach(() => {
  prefs.set({ showStatsStrip: true });
  connection.reset();
  nav.replace.mockClear();
});

/** The Stats tab's charts (`L2-M2-W02`): jsdom has no ResizeObserver, and a width makes them draw. */
function drawCharts(): void {
  vi.stubGlobal("ResizeObserver", class { observe(): void {} unobserve(): void {} disconnect(): void {} });
  Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 470 });
}

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
});

const DELETE_PATH = `/api/admin/hosts/${HOST}/containers/${CONTAINER}/logs`;
const reply = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

/** The relay's fetch: `DELETE` answers `onDelete`, each `GET` the next of `states`; every call is kept. */
function routeFetch(onDelete: Response, states: string[]): [string, string, RequestCredentials | undefined][] {
  const calls: [string, string, RequestCredentials | undefined][] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit = {}) => {
      const method = init.method ?? "GET";
      calls.push([method, url, init.credentials]);
      if (method === "DELETE") return onDelete;
      // B05's full `GET` body: the narrower reads `state` only (`L2-M2-W03` D10).
      const state = states.shift() ?? "none";
      return reply(200, { version: 1, state, logs: state, metrics: "none" });
    }),
  );
  return calls;
}

describe("ArchivedContainerPage", () => {
  // W20-P1 (AC4; D7, D9, D10; invariants 1/3; rewritten by `L2-M2-W02` AC1, AC6, D5) — the record's
  // metadata with an icon + word badge and the host's state; Logs, Stats and Details; and
  // structurally no stats window, no subscription, no tail and no global fetch — only archive
  // mode's one page, or on Stats one history read over the container's Lifetime (scope §3.5.8
  // `:230` reverses D-164's "no stats"; the tab is history only). Details shows every record field
  // and nothing the protos lack.
  it("W20-P1 — shows the record with a Removed badge and the host state, offers Logs, Stats and Details, and asks nothing live: one archive page, or one history read", async () => {
    const fetchSpy = vi.fn(() => new Promise<Response>(() => undefined));
    vi.stubGlobal("fetch", fetchSpy);
    const logs = mount();
    expect(logs.host.querySelector("h1")?.textContent).toBe("web-old");
    const badge = logs.host.querySelector(".chead .badge");
    expect([badge?.querySelector("svg") !== null, badge?.textContent], "icon + word").toEqual([true, "Removed"]);
    const meta = logs.host.querySelector(".chead__meta")?.textContent ?? "";
    for (const part of ["nginx:1.27", shortId(CONTAINER), `Removed ${formatDateTime(RECORD.removedAt)}`]) expect(meta).toContain(part);
    expect(logs.host.querySelector('[data-testid="host-state"]')?.getAttribute("data-status")).toBe("offline");
    expect(viewOptions(logs.host)).toEqual(["Logs", "Stats", "Details"]);
    expect(logs.host.querySelector(".stats"), "no stats strip").toBeNull();
    expect(logs.host.querySelector('[data-testid="connection-status"]')?.textContent).toBe("Archived");
    expect([logs.windows.calls.length, logs.clients.length, fetchSpy.mock.calls.length, logs.pages.calls.length, logs.history.calls.length], "no window, no client, no fetch, no history read; one page").toEqual([0, 0, 0, 1, 0]);
    logs.unmount();

    const details = mount("details");
    const labels = [...details.host.querySelectorAll("dl.kv dt")].map((dt) => dt.textContent);
    expect(labels).toEqual(["Name", "Container ID", "Image", "Compose project", "Compose service", "Created", "Started", "First archived line", "Last archived line", "Removed"]);
    const value = (label: string): string | null | undefined => [...details.host.querySelectorAll("dl.kv dt")].find((dt) => dt.textContent === label)?.nextElementSibling?.textContent;
    expect([value("Compose service"), value("First archived line"), value("Removed")]).toEqual(["web #2 · one-off", formatDateTime(RECORD.firstArchivedAt), formatDateTime(RECORD.removedAt)]);
    expect(details.host.textContent).not.toMatch(/Exit code|Status/);
    details.unmount();

    drawCharts();
    const stats = mount("stats");
    expect(stats.host.querySelector('[role="radiogroup"][aria-label="View"] [aria-checked="true"]')?.textContent).toBe("Stats");
    expect([stats.host.querySelector("h2")?.textContent, stats.host.querySelector('[data-testid="stats-range"]')?.textContent]).toEqual(["Resource usage", "Lifetime"]);
    expect(stats.history.calls.map((c) => [c.hostId, c.containerId, c.query]), "one read over the Lifetime: createdAt to removedAt").toEqual([[HOST, CONTAINER, { from: "2027-01-10T08:00:00.000Z", to: "2027-01-12T09:00:01.000Z" }]]);
    expect([stats.windows.calls.length, stats.clients.length, fetchSpy.mock.calls.length, stats.host.querySelector('[role="log"]')], "no window, no client, no fetch, no viewer").toEqual([0, 0, 0, null]);
    await act(async () => {
      stats.history.resolve({ ok: true, value: statsHistoryFixture({ end: Date.parse("2027-01-12T09:00:01Z"), stepMs: 600_000, n: 290 }) });
    });
    const avg = [...stats.host.querySelectorAll(".chartcard")].map((card) => card.querySelectorAll('path[data-line="avg"]').length);
    expect(avg, "a removed container shows its history").toEqual([1, 1, 2]);
  });

  // W02-P2, the archive row (AC5; `L2-M2-W02` D2, D19, R7) — a click on the Lifetime chart opens
  // Logs (the default range writes no key) and the archive viewer jumps to the point's window start
  // through its existing jump, superseding the first page; a return to Logs does not jump again.
  it("W02-P2 — a history chart click on the archive page opens Logs at the point's window start, once", async () => {
    drawCharts();
    const m = mount("stats");
    const f = statsHistoryFixture({ end: Date.parse("2027-01-12T09:00:01Z"), stepMs: 600_000, n: 290 });
    await act(async () => {
      m.history.resolve({ ok: true, value: f });
    });
    const svg = m.host.querySelector('svg[aria-label="CPU percent"]') as Element;
    fireEvent.mouseDown(svg, { clientX: 58 + 400 });
    fireEvent.mouseUp(svg, { clientX: 58 + 400 });
    expect(nav.replace).toHaveBeenLastCalledWith("?", { scroll: false });
    follow(m.rerender);
    const jumps = (): unknown[] => m.pages.calls.map((c) => c.query.anchor).filter((a) => a.mode === "at");
    expect(m.pages.calls.at(-1)?.query.anchor).toEqual({ mode: "at", at: new Date((f.times[289] ?? 0) - 600_000).toISOString() });

    fireEvent.click(viewRadio(m.host, "Stats"));
    follow(m.rerender);
    fireEvent.click(viewRadio(m.host, "Logs"));
    follow(m.rerender);
    expect([nav.search.toString(), jumps().length], "back on Logs, no second jump").toEqual(["", 1]);
  });

  // W22-P2 (AC1, AC3; `L2-M4-W22` D2, D9, Q3) — the default Lifetime read sends no `chain`, and its
  // default view stays unchanged when the chain adds nothing on it (a predecessor owning no point; a
  // chain of one starting at the Lifetime's from); a wider range follows the chain backwards.
  it("W22-P2 — the Lifetime default is unchanged, and a wider range shows the predecessor's divider", async () => {
    drawCharts();
    const f = statsHistoryFixture({ end: Date.parse("2027-01-12T09:00:01Z"), stepMs: 600_000, n: 290 });
    const created = Date.parse(RECORD.createdAt ?? "");
    /** Inside the chart's first window `(times[0] − step, times[0]]`, so inside its domain: only D5's "owns a point" rule hides it. */
    const firstWindow = (f.times[0] ?? 0) - 1;
    const OLD = "894dcb33909f".padEnd(64, "0");
    const marks = (host: HTMLElement): number => host.querySelectorAll('[data-boundary], [data-stop], [data-testid="stats-chain-start"]').length;
    const views: { why: string; members: { containerId: string; name: string; from: number | null; to: number | null }[]; startReason: "container-start" | null }[] = [
      { why: "a predecessor owning no point", members: [{ containerId: CONTAINER, name: "web-old", from: firstWindow, to: null }, { containerId: OLD, name: "web-older", from: null, to: firstWindow }], startReason: null },
      { why: "a chain of one from the Lifetime's start", members: [{ containerId: CONTAINER, name: "web-old", from: created, to: null }], startReason: "container-start" },
    ];
    for (const view of views) {
      const m = mount("stats");
      expect(m.history.calls[0]?.query, view.why).toStrictEqual({ from: "2027-01-10T08:00:00.000Z", to: "2027-01-12T09:00:01.000Z" });
      await act(async () => {
        m.history.resolve({ ok: true, value: { ...f, chain: { members: view.members, startReason: view.startReason, candidates: [] } } });
      });
      expect([m.host.querySelectorAll(".chartcard").length, marks(m.host)], view.why).toEqual([3, 0]);
      if (view.startReason !== null) {
        m.unmount();
        continue;
      }
      await act(async () => {
        fireEvent.click(screen.getByTestId("stats-range"));
      });
      fireEvent.click([...document.querySelectorAll('[role="menu"] .menu__item')].find((i) => i.textContent === "30 d") ?? document.body);
      follow(m.rerender);
      const between = (f.times[100] ?? 0) + 60_000;
      await act(async () => {
        m.history.resolve({ ok: true, value: { ...f, chain: { members: [{ containerId: CONTAINER, name: "web-old", from: between, to: null }, { containerId: OLD, name: "web-older", from: null, to: between }], startReason: null, candidates: [] } } });
      });
      expect([m.history.calls.length, [...m.host.querySelectorAll('svg[aria-label="CPU percent"] g[data-boundary] text')].map((t) => t.textContent)], "30 d").toEqual([2, ["Earlier container web-older (894dcb33909f)"]]);
      m.unmount();
    }
  });

  // W06-T3 (L2-M3-W06 AC2; D5) — the archive twin: a removed container's evidence link lands its
  // Logs at the instant, superseding the archive's first page; an invalid value leaves `?tab=` in charge.
  it("W06-T3 — ?logsAt= lands the archive page's Logs at that instant; an invalid value is ignored", () => {
    const checked = (host: HTMLElement): string | null | undefined => host.querySelector('[role="radiogroup"][aria-label="View"] [aria-checked="true"]')?.textContent;
    const m = mount("stats", "viewer", "2027-01-11T12:00:00Z");
    expect([checked(m.host), m.pages.calls.at(-1)?.query.anchor]).toEqual(["Logs", { mode: "at", at: "2027-01-11T12:00:00Z" }]);
    m.unmount();

    const invalid = mount("details", "viewer", "garbage");
    expect([checked(invalid.host), invalid.pages.calls.filter((c) => c.query.anchor.mode === "at")]).toEqual(["Details", []]);
  });

  // B28-P1 (L1-M9-B28 AC1, AC4; D14, D15, §6.7), extended by L2-M2-W03 (AC4; D8–D10) — a viewer
  // sees no action and nothing reaches the admin relay; an admin confirms, sees progress until the
  // status read says none, then the done notice, the viewer re-reads and polling stops; a refused
  // delete is worded and the action returns. The bodies are B05's, whose extra fields the narrower ignores.
  it("B28-P1 — admin-only delete: confirm, progress, done with a re-read and no more polls; a viewer sees nothing", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const accepted = (): Response => reply(202, { version: 1, state: "active", logs: "started", metrics: "deleted" });
    const viewerCalls = routeFetch(accepted(), []);
    const viewer = mount("logs", "viewer");
    expect(screen.queryByRole("button", { name: "Delete history" })).toBeNull();
    expect(viewerCalls).toEqual([]);
    viewer.unmount();

    const calls = routeFetch(accepted(), ["active", "none"]);
    const admin = mount("logs", "admin");
    fireEvent.click(screen.getByRole("button", { name: "Delete history" }));
    const dialog = screen.getByRole("dialog", { name: "Delete the history of “web-old”?" });
    fireEvent.click(buttonIn(dialog, "Delete"));
    await act(() => vi.advanceTimersByTimeAsync(0));
    expect(calls).toEqual([["DELETE", DELETE_PATH, "same-origin"]]);
    expect(admin.host.textContent).toContain("Deleting this container's history. Its metrics go at once; its lines stay visible until the log store finishes, and the store works through deletes one at a time.");
    expect(screen.queryByRole("button", { name: "Delete history" })).toBeNull();

    await act(() => vi.advanceTimersByTimeAsync(2_000));
    expect(calls.map(([method]) => method)).toEqual(["DELETE", "GET"]);
    expect(admin.pages.calls).toHaveLength(1);
    await act(() => vi.advanceTimersByTimeAsync(2_000));
    expect(admin.host.textContent).toContain("History deleted. This container's archived lines and recorded metrics are gone from the viewer, the Stats tab, MCP and search; earlier containers in its chain keep theirs.");
    expect(admin.pages.calls, "the viewer remounted and re-read").toHaveLength(2);
    await act(() => vi.advanceTimersByTimeAsync(10_000));
    expect(calls.map(([method]) => method), "no poll after none").toEqual(["DELETE", "GET", "GET"]);
    admin.unmount();

    routeFetch(reply(409, { version: 1, error: "container_not_removed" }), []);
    const refused = mount("logs", "admin");
    fireEvent.click(screen.getByRole("button", { name: "Delete history" }));
    fireEvent.click(buttonIn(screen.getByRole("dialog"), "Delete"));
    await act(() => vi.advanceTimersByTimeAsync(0));
    expect(refused.host.textContent).toContain("This container is still live in the log archive or the metrics store, so its history can't be deleted. If Docker removed it moments ago, try again shortly.");
    expect(screen.getByRole("button", { name: "Delete history" })).toBeTruthy();
  });

  // MS6 (L2-M2-W03 AC4; D8, D9, D11) — the confirmation names both stores, and each failure B05's
  // delete can answer has its own words: none falls into the old log-store "may not have started".
  it("MS6 — the delete confirmation names both stores and every failure code is worded on its own", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    routeFetch(reply(202, { version: 1, state: "active", logs: "started", metrics: "deleted" }), []);
    const asked = mount("logs", "admin");
    fireEvent.click(screen.getByRole("button", { name: "Delete history" }));
    expect(screen.getByRole("dialog").textContent).toContain("Its archived lines and its recorded metrics are deleted from both stores for everyone: the viewer, the Stats tab, MCP and search. Earlier containers in its chain keep theirs. This cannot be undone.");
    asked.unmount();

    const rows: [number, string, string][] = [
      [503, "metrics_unavailable", "The metrics store didn't answer, so the delete may be incomplete. Try again; repeating it is safe."],
      [503, "busy", "The metrics store is busy, so the delete may be incomplete. Try again in a moment; repeating it is safe."],
      [503, "archive_unavailable", "The log store didn't answer, so the delete may be incomplete. Try again; repeating it is safe."],
      [404, "archive_disabled", "Neither the log archive nor the metrics store holds a record of this container."],
      [500, "internal_error", "The delete failed and may be incomplete. Try again; repeating it is safe."],
    ];
    for (const [status, code, words] of rows) {
      const calls = routeFetch(reply(status, { version: 1, error: code }), []);
      const page = mount("logs", "admin");
      fireEvent.click(screen.getByRole("button", { name: "Delete history" }));
      fireEvent.click(buttonIn(screen.getByRole("dialog"), "Delete"));
      await act(() => vi.advanceTimersByTimeAsync(0));
      const text = page.host.textContent ?? "";
      expect(text, code).toContain(words);
      expect(text, code).not.toContain("may not have started");
      expect(calls.map(([method]) => method), code).toEqual(["DELETE"]);
      expect(screen.getByRole("button", { name: "Delete history" }), code).toBeTruthy();
      page.unmount();
    }
  });

  // W11-V6 (L2-M3-W11 AC2; D2, D15, §6.1 A3, D2) — the archive-mode Stats tab on a host with metrics
  // off is the Not-recorded panel over Lifetime, from one history read and nothing live; Details
  // keeps its neutral archive banner and its mono id and image (W20-P1 pins the labels).
  it("W11-V6 — the removed container's Stats reads Not recorded over Lifetime from one read, and Details keeps its banner and mono fields", async () => {
    const stats = mount("stats");
    expect(stats.host.querySelector('[data-testid="stats-range"]')?.textContent).toBe("Lifetime");
    await act(async () => {
      stats.history.resolve({ ok: false, reason: "metrics_disabled", code: "metrics_disabled" });
    });
    const recorded = stats.host.querySelector('.stats-caption[data-state="not-recorded"]');
    expect([recorded?.textContent?.startsWith("Not recorded."), stats.host.querySelectorAll(".chartcard").length, stats.history.calls.length, stats.clients.length]).toEqual([true, 0, 1, 0]);
    stats.unmount();

    const details = mount("details");
    const banner = details.host.querySelector(".tabbody .banner");
    expect([banner?.className.trim(), banner?.textContent]).toEqual(["banner", "Recorded by the log archive. Docker no longer has this container; its archived lines are under Logs."]);
    expect([...details.host.querySelectorAll("dl.kv dd.mono")].map((dd) => dd.textContent)).toEqual([CONTAINER, "nginx:1.27"]);
  });

  // W11-V7 (L2-M3-W11 AC2; §6.1 A5; invariant 11) — the two stalled notices under the header: a
  // status read that fails is the error tone, a delete still active at the poll cap is neutral, and
  // neither offers Delete history again.
  it("W11-V7 — a failed status read and a delete still active at the poll cap each show their notice and no Delete history", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const accepted = (): Response => reply(202, { version: 1, state: "active", logs: "started", metrics: "deleted" });
    const notice = (host: HTMLElement): [boolean | undefined, string | null | undefined, HTMLElement | null] => {
      const banner = host.querySelector(".chead + .banner");
      return [banner?.classList.contains("banner--error"), banner?.textContent, screen.queryByRole("button", { name: "Delete history" })];
    };
    const start = async (): Promise<void> => {
      fireEvent.click(screen.getByRole("button", { name: "Delete history" }));
      fireEvent.click(buttonIn(screen.getByRole("dialog"), "Delete"));
      await act(() => vi.advanceTimersByTimeAsync(0));
    };

    vi.stubGlobal("fetch", vi.fn(async (_url: string, init: RequestInit = {}) => (init.method === "DELETE" ? accepted() : reply(503, { version: 1, error: "unavailable" }))));
    const unread = mount("logs", "admin");
    await start();
    await act(() => vi.advanceTimersByTimeAsync(HISTORY_DELETE_POLL_MS));
    expect(notice(unread.host), "progress unread").toEqual([true, "Couldn't read the delete's progress. Reload to check.", null]);
    unread.unmount();

    const calls = routeFetch(accepted(), Array<string>(HISTORY_DELETE_MAX_POLLS).fill("active"));
    const stalled = mount("logs", "admin");
    await start();
    for (let poll = 0; poll < HISTORY_DELETE_MAX_POLLS; poll++) await act(() => vi.advanceTimersByTimeAsync(HISTORY_DELETE_POLL_MS));
    expect([calls.length, ...notice(stalled.host)], "still deleting").toEqual([1 + HISTORY_DELETE_MAX_POLLS, false, "Still deleting. Reload this page later to check.", null]);
  });
});

/** The button named `name` inside `scope`. */
function buttonIn(scope: HTMLElement, name: string): HTMLElement {
  const button = [...scope.querySelectorAll("button")].find((b) => b.textContent === name);
  if (button === undefined) throw new Error(`no ${name} button`);
  return button;
}
