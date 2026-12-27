import { act, fireEvent, render, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The URL decides the sidebar's level (`L1-M5-W07` D4), so the pathname is mutable per case; the
// router's spies prove `Hosts` navigates nowhere (D5).
const nav = vi.hoisted(() => ({ pathname: "/overview", push: vi.fn(), replace: vi.fn() }));
vi.mock("next/navigation", () => ({ usePathname: () => nav.pathname, useRouter: () => ({ push: nav.push, replace: nav.replace, refresh: () => undefined }) }));

import type { Container, Host } from "@/lib/api/types";
import { eventsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, only, type FakeCentrifuge } from "@/lib/centrifuge/fake";
import { hostStatusData, makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { meFromResponse } from "@/lib/me";
import { SessionProvider } from "@/lib/session";
import type { Me } from "@/types/api";
import type { DockerAction } from "@/types/envelopes";
import { HOST_DISCONNECTED } from "@/ui/feedback";

import { SreSwitch } from "@/features/sre/switch";

import { APP_NAME } from "./AppIcon";
import { CommandPalette } from "./CommandPalette";
import { Sidebar } from "./Sidebar";

// One GET /api/v1/hosts item for the one deployed host (`resources.go` `hostView`,
// deploy/backend/persistence.json:2-8).
const HOSTS: Host[] = [makeHost("host_01", { name: "Local Docker host", description: "The development machine" })];

const URL = "ws://127.0.0.1:8000/connection/websocket";
const LIST = "/api/hosts";
const inventoryOf = (hostId: string): string => `/api/hosts/${hostId}/containers`;
const id = (n: number): string => `host_${String(n).padStart(2, "0")}`;
const fleetOf = (n: number): Host[] => Array.from({ length: n }, (_, i) => makeHost(id(i + 1)));
/** Container `i` has the same id on every host ("a…", "b…"), as on `multihost`. */
const cid = (i: number): string => String.fromCharCode(97 + i).repeat(64);

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
const json = (body: unknown, status = 200): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const inventory = (...states: Container["state"][]): Response =>
  json({ version: 1, containers: states.map((state, i) => ({ containerId: cid(i), name: `c${String(i)}`, image: "nginx:1.27", state, status: "", createdAt: null })) });
const hostList = (...hosts: Host[]): Response => json({ version: 1, hosts });
let seq = 0;
const dockerEvent = (hostId: string, action: DockerAction) => ({ version: 1, type: "docker_event", eventId: `e-${String((seq += 1))}`, hostId, containerId: cid(0), containerName: "c0", image: "nginx:1.27", action, timestamp: "2026-10-11T10:00:00Z" });

type Call = { url: string; resolve: (response: Response) => void; settled: boolean };

/** `fetch` stubbed with one deferred per call; `answer` settles the oldest pending call to `url`. */
function stubFetch(): { calls: Call[]; answer: (url: string, response: Response) => Promise<void> } {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string) => new Promise<Response>((resolve) => calls.push({ url, resolve, settled: false }))),
  );
  return {
    calls,
    async answer(url, response) {
      const call = calls.find((c) => c.url === url && !c.settled);
      if (call === undefined) throw new Error(`no pending fetch of ${url}`);
      call.settled = true;
      await act(async () => {
        call.resolve(response);
        await tick();
      });
    },
  };
}

type Mounted = ReturnType<typeof render> & { client: () => FakeCentrifuge; fetches: ReturnType<typeof stubFetch>; rerenderWith: (hosts: Host[]) => void };

const VIEWER: Me = { username: "admin", displayName: "admin", email: "", role: "viewer" };

/** The Sidebar inside the provider it reads, as `AppShell` mounts it; `rerenderWith` is a new `hosts` prop. */
function mount(hosts: Host[], me: Me | null = VIEWER): Mounted {
  const fetches = stubFetch();
  const factory = fakeClientFactory();
  const tree = (list: Host[]): React.JSX.Element => (
    <SessionProvider initialMe={me}>
      <FleetProvider hosts={list} centrifugoUrl={URL} createClient={factory.createClient}>
        <Sidebar />
      </FleetProvider>
    </SessionProvider>
  );
  const rendered = render(tree(hosts));
  return { ...rendered, fetches, client: () => only(factory.clients), rerenderWith: (list) => rendered.rerender(tree(list)) };
}

const sub = (client: FakeCentrifuge, hostId: string) => client.subOn(eventsChannel(hostId));
const join = (client: FakeCentrifuge, hostId: string, ctx: Record<string, unknown> = { wasRecovering: false }): void => act(() => sub(client, hostId).emit("subscribed", ctx));
const publish = (client: FakeCentrifuge, hostId: string, data: unknown): void => act(() => sub(client, hostId).emit("publication", { data }));

const rowOf = (view: Mounted, hostId: string): HTMLElement | null => view.container.querySelector<HTMLElement>(`a[href="/hosts/${hostId}"]`);
/** What one host's row shows: its words, its count ("" = none), whether it is muted, and its dot's label. */
function read(view: Mounted, hostId: string): { status: string; count: string; muted: boolean; dot: string | null } {
  const row = rowOf(view, hostId);
  if (row === null) throw new Error(`no row for ${hostId}`);
  const inside = within(row);
  return {
    status: inside.getByTestId("host-status").textContent ?? "",
    count: inside.getByTestId("host-count").textContent ?? "",
    muted: row.classList.contains("is-muted"),
    dot: inside.getByRole("img").getAttribute("aria-label"),
  };
}
const shownIds = (view: Mounted): string[] =>
  view
    .queryAllByRole("link")
    .map((a) => a.getAttribute("href") ?? "")
    .filter((href) => href.startsWith("/hosts/"))
    .map((href) => href.slice("/hosts/".length));

beforeEach(() => {
  vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "");
  nav.pathname = "/overview";
  nav.push.mockClear();
  nav.replace.mockClear();
});

afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

describe("the sidebar host list", () => {
  // B8 (ported from HostSelector.test.tsx T4) — the host list exists even with a single host,
  // because the APIs, subjects and channels are multi-host-shaped (`MVP_SCOPE.md` §5 Q22), and an
  // empty list renders an explicit state. It now reads the fleet provider (`L1-M4-W02` D6, D10),
  // and shows outside a host (`L1-M5-W07` D4) — here at the Overview, which it marks active.
  it("B8 — lists hosts targeting /hosts/{hostId}, and says so explicitly when there are none", () => {
    const listed = mount(HOSTS);
    const link = listed.getByRole("link", { name: /Local Docker host/ });
    expect(link.getAttribute("href")).toBe("/hosts/host_01");
    expect(listed.getByRole("link", { name: "Overview" }).className).toContain("is-active");
    expect(listed.queryByTestId("sidebar-hosts-empty")).toBeNull();
    // Roadmap destinations are not offered while the switch is off; the Overview (L1-M4-W03) and
    // History (🔶22, L1-M9-W22) are wired.
    const hrefs = within(listed.getByTestId("sidebar-nav")).queryAllByRole("link").map((element) => element.getAttribute("href") ?? "");
    expect(hrefs.filter((href) => ["/overview", "/combined", "/events", "/history"].includes(href))).toEqual(["/overview", "/history"]);
    listed.unmount();

    const empty = mount([]);
    expect(empty.getByTestId("sidebar-hosts-empty").textContent ?? "").toMatch(/no hosts/i);
    expect(empty.queryAllByRole("link").filter((element) => (element.getAttribute("href") ?? "").startsWith("/hosts/"))).toEqual([]);
  });

  // W02-S1 (AC1, AC2) — with the switch off, every row shows its dot and its words (never colour
  // alone, design §6.8), and a count only from its own host's known inventory, counting `running`
  // alone (D1/D2). h2 lists h1's container id as exited: invariant 9's browser analogue.
  it("W02-S1 — every row shows its dot, its words and its own host's running count, with the switch off", async () => {
    const rows: { host: Host; status: string; muted: boolean; answer: Response | null; count: string }[] = [
      { host: makeHost(id(1)), status: "Online", muted: false, answer: inventory("running", "running", "paused", "restarting", "exited"), count: "2 running" },
      { host: makeHost(id(2)), status: "Online", muted: false, answer: inventory("exited"), count: "0 running" },
      { host: makeHost(id(3), { status: "unknown" }), status: "Unknown", muted: false, answer: null, count: "" },
      {
        host: makeHost(id(4), { status: "degraded", reasons: ["docker_unreachable", "clock_skew"] }),
        status: "Degraded · Docker unreachable, clock skew",
        muted: false,
        answer: json({ error: "host_unavailable", hostStatus: "degraded", hostId: id(4) }, 503),
        count: "",
      },
      { host: makeHost(id(5), { status: "offline", reasons: ["heartbeat_expired"] }), status: "Offline", muted: true, answer: inventory("running"), count: "" },
    ];
    const view = mount(rows.map((r) => r.host));
    for (const r of rows) {
      expect(read(view, r.host.hostId), `${r.host.hostId} before any join: no count, not even 0`).toEqual({ status: r.status, count: "", muted: r.muted, dot: expect.stringMatching(/\w/) });
    }

    const client = view.client();
    for (const r of rows) join(client, r.host.hostId);
    for (const r of rows) if (r.answer !== null) await view.fetches.answer(inventoryOf(r.host.hostId), r.answer);
    for (const r of rows) {
      expect(read(view, r.host.hostId), r.host.hostId).toEqual({ status: r.status, count: r.count, muted: r.muted, dot: expect.stringMatching(/\w/) });
    }
    const hrefs = within(view.getByTestId("sidebar-nav")).queryAllByRole("link").map((a) => a.getAttribute("href") ?? "");
    expect(hrefs.filter((href) => ["/overview", "/combined", "/events", "/history"].includes(href)), "the switch is off: only the wired Overview and History").toEqual(["/overview", "/history"]);
  });

  // W02-S2 (AC1, AC2) — the rows follow the provider live: a host_status envelope, a docker_event
  // and a reconcile each re-render them, and the sidebar adds no fetch (nothing polls). The
  // reconcile drops h2 with the hosts prop unchanged (`L1-M4-W01` R6).
  it("W02-S2 — host_status, docker_event and a reconcile re-render the rows live, and no fetch follows a publication", async () => {
    const view = mount([makeHost(id(1)), makeHost(id(2))]);
    const client = view.client();
    join(client, id(1));
    join(client, id(2));
    await view.fetches.answer(inventoryOf(id(1)), inventory("running"));
    await view.fetches.answer(inventoryOf(id(2)), inventory("running"));
    await view.fetches.answer(LIST, hostList(makeHost(id(1)), makeHost(id(2))));
    await view.fetches.answer(LIST, hostList(makeHost(id(1)), makeHost(id(2))));
    expect([read(view, id(1)).count, read(view, id(2)).count]).toEqual(["1 running", "1 running"]);
    const fetched = view.fetches.calls.length;

    publish(client, id(2), hostStatusData(id(2), "degraded", ["heartbeat_late"]));
    expect(read(view, id(2))).toMatchObject({ status: "Degraded · heartbeat late", count: "1 running", muted: false });
    publish(client, id(2), hostStatusData(id(2), "offline"));
    expect(read(view, id(2))).toMatchObject({ status: "Offline", count: "", muted: true });
    const h2 = rowOf(view, id(2))?.outerHTML;
    publish(client, id(1), dockerEvent(id(1), "stop"));
    expect(read(view, id(1)).count).toBe("0 running");
    expect(rowOf(view, id(2))?.outerHTML, "h2's row is unchanged by h1's event").toBe(h2);
    expect(view.fetches.calls, "a publication fetches nothing").toHaveLength(fetched);

    join(client, id(1), { wasRecovering: true });
    await view.fetches.answer(LIST, hostList(makeHost(id(1))));
    expect(shownIds(view), "a reconcile drops h2 with the hosts prop unchanged").toEqual([id(1)]);
  });

  // W02-S3 (AC1, AC3) — the filter field appears above eight hosts (D8a), and when the fleet drops
  // back to eight it goes and its stored query is ignored, so every row shows (D8e).
  it("W02-S3 — the filter field appears at nine hosts, and at eight again it goes and every row shows", () => {
    const view = mount(fleetOf(8));
    const field = (): HTMLElement | null => view.queryByRole("textbox", { name: "Filter hosts" });
    expect(field(), "8 hosts: no filter").toBeNull();

    view.rerenderWith(fleetOf(9));
    const input = field();
    if (input === null) throw new Error("9 hosts: no filter field");
    expect(shownIds(view)).toHaveLength(9);
    fireEvent.change(input, { target: { value: "host_09" } });
    expect(shownIds(view)).toEqual([id(9)]);

    view.rerenderWith(fleetOf(8));
    expect(field(), "8 hosts again: the field goes").toBeNull();
    expect(shownIds(view), "and the stored query no longer filters").toEqual(fleetOf(8).map((h) => h.hostId));
  });

  // W02-S4 (AC3) — D8(b)-(d): a trimmed, case-insensitive substring of name or hostId; the active
  // host (host_01) is not exempt; zero matches say so.
  it("W02-S4 — the filter matches name or hostId case-insensitively, exempts no host, and says when nothing matches", () => {
    const names = ["Primary web", "WEB cache", "Database", "Batch runner", "Edge proxy", "Metrics", "Build agent", "Mail relay", "Queue", "Search"];
    const view = mount(names.map((name, i) => makeHost(id(i + 1), { name })));
    const input = view.getByRole("textbox", { name: "Filter hosts" });
    const cases: [query: string, ids: string[]][] = [
      ["WEB", [id(1), id(2)]],
      ["host_07", [id(7)]],
      ["data", [id(3)]],
      ["  zzz ", []],
      ["", names.map((_, i) => id(i + 1))],
    ];
    for (const [query, ids] of cases) {
      fireEvent.change(input, { target: { value: query } });
      expect(shownIds(view), JSON.stringify(query)).toEqual(ids);
      expect(view.queryByTestId("sidebar-hosts-nomatch")?.textContent ?? null, JSON.stringify(query)).toBe(ids.length === 0 ? "No hosts match “zzz”." : null);
    }
  });
});

describe("the drill-down sidebar", () => {
  const FLEET: Host[] = [makeHost(id(1), { name: "Alpha" }), makeHost(id(2), { name: "Beta" })];
  const DEEP = `/hosts/${id(1)}/containers/${cid(0)}`;
  /** Re-render at `pathname` with the same `hosts` prop, as a client-side navigation does. */
  const goTo = (view: Mounted, pathname: string): void => {
    nav.pathname = pathname;
    view.rerenderWith(FLEET);
  };
  const levels = (view: Mounted): { list: boolean; column: boolean } => ({ list: view.queryByTestId("sidebar-nav") !== null, column: view.queryByTestId("containers") !== null });
  const containerRows = (view: Mounted): HTMLElement[] => view.queryAllByTestId("container-row");

  // W07-L1 (AC2; D4, D7, D17) — the URL decides the level: the list outside a host and for a host
  // the fleet does not list; under a member host its column with `Hosts › <name>` and no Overview;
  // a deep link's row selected by more than colour. Brand (a link to the Overview), Quick Open and
  // the user menu at both.
  it("W07-L1 — the URL decides the level: the list outside a host, that host's column inside it, a deep link's row selected", async () => {
    const view = mount(FLEET);
    join(view.client(), id(1));
    await view.fetches.answer(inventoryOf(id(1)), inventory("running", "exited"));

    const rows: { at: string; column: boolean; check: () => void }[] = [
      { at: "/overview", column: false, check: () => expect([view.getByRole("link", { name: "Overview" }).className.includes("is-active"), shownIds(view)]).toEqual([true, [id(1), id(2)]]) },
      {
        at: `/hosts/${id(1)}`,
        column: true,
        check: () => {
          const column = within(view.getByTestId("containers"));
          expect([column.getByRole("button", { name: "Hosts" }).tagName, column.getByText("Alpha").tagName]).toEqual(["BUTTON", "STRONG"]);
          expect(view.queryByRole("link", { name: "Overview" }), "no Overview entry at the host level (D7)").toBeNull();
          expect(containerRows(view).map((row) => row.className.includes("is-active"))).toEqual([false, false]);
        },
      },
      {
        at: DEEP,
        column: true,
        check: () => expect(containerRows(view).map((row) => [row.className.includes("is-active"), row.getAttribute("aria-current")])).toEqual([[true, "page"], [false, null]]),
      },
      { at: "/hosts/host_09", column: false, check: () => expect(shownIds(view), "a non-member route host shows the list").toEqual([id(1), id(2)]) },
    ];
    for (const row of rows) {
      goTo(view, row.at);
      expect(levels(view), row.at).toEqual({ list: !row.column, column: row.column });
      row.check();
      expect(view.container.querySelector(".sidebar__brand")?.textContent, row.at).toBe(APP_NAME);
      expect(view.getByRole("link", { name: `${APP_NAME}, go to Overview` }).getAttribute("href"), `${row.at}: the brand leads home`).toBe("/overview");
      expect(view.getByRole("button", { name: /Quick Open/ }), row.at).toBeTruthy();
      expect(view.container.querySelector(".user-chip")?.textContent, row.at).toContain("admin");
    }
  });

  // W07-L2 (AC3; D5, D16) — `Hosts` shows the list and calls no router method; any pathname change,
  // even back to the same URL, ends browsing; the row of the page already shown returns to the
  // column with its default prevented; a host switch resets the column's search and filter.
  it("W07-L2 — Hosts shows the list without navigating; the current page's row returns to the column; a host switch resets the column", async () => {
    nav.pathname = DEEP;
    const view = mount(FLEET);
    join(view.client(), id(1));
    await view.fetches.answer(inventoryOf(id(1)), inventory("running", "exited"));

    fireEvent.click(view.getByRole("button", { name: "Hosts" }));
    expect(levels(view)).toEqual({ list: true, column: false });
    expect(rowOf(view, id(1))?.className, "the route host's row is the you-are-here cue").toContain("is-active");
    expect([nav.push.mock.calls, nav.replace.mock.calls], "no router call").toEqual([[], []]);

    goTo(view, "/overview");
    goTo(view, DEEP);
    expect(levels(view), "a pathname change ended browsing, even back to the same URL").toEqual({ list: false, column: true });

    goTo(view, `/hosts/${id(1)}`);
    fireEvent.click(view.getByRole("button", { name: "Hosts" }));
    const row = rowOf(view, id(1));
    if (row === null) throw new Error("no row for host_01");
    expect(fireEvent.click(row), "the current page's row prevents its default: no navigation").toBe(false);
    expect(levels(view)).toEqual({ list: false, column: true });

    const search = (): HTMLInputElement => view.getByRole("textbox", { name: "Search containers" }) as HTMLInputElement;
    const checked = (): string[] => view.getAllByRole("radio").filter((radio) => radio.getAttribute("aria-checked") === "true").map((radio) => radio.textContent ?? "");
    fireEvent.change(search(), { target: { value: "c1" } });
    fireEvent.click(view.getByRole("radio", { name: /^Stopped/ }));
    expect([search().value, checked(), containerRows(view).length]).toEqual(["c1", ["Stopped1"], 1]);
    goTo(view, `/hosts/${id(2)}`);
    expect([search().value, checked()], "D16: keyed per host").toEqual(["", ["All"]]);
  });

  // W07-L3 (AC4; D1, D2, D8; invariant 9, design §6.2) — the column never waits on `/containers`:
  // with no seed and no join it is not-yet-known (no counts, never 0) and nothing is fetched; an
  // offline host's unknown inventory is the offline region; the join's reconcile fills it with
  // D8's counts; a publication re-renders it and fetches nothing.
  it("W07-L3 — the column never waits: not-yet-known with no fetch, an offline host's region, the join's counts, and no fetch per publication", async () => {
    const fleet = [makeHost(id(1)), makeHost(id(2), { status: "offline", reasons: ["heartbeat_expired"] })];
    const at = (pathname: string): void => {
      nav.pathname = pathname;
      view.rerenderWith(fleet);
    };
    nav.pathname = `/hosts/${id(1)}`;
    const view = mount(fleet);
    const column = (): HTMLElement => view.getByTestId("containers");

    expect([column().getAttribute("data-state"), within(column()).getByText("Loading").tagName, column().querySelectorAll(".segmented__count").length, containerRows(view)]).toEqual(["loading", "P", 0, []]);
    expect(view.fetches.calls, "the sidebar fetches nothing").toEqual([]);

    at(`/hosts/${id(2)}`);
    expect([column().getAttribute("data-state"), within(column()).getByText(HOST_DISCONNECTED).className]).toEqual(["offline", "empty__title"]);

    at(`/hosts/${id(1)}`);
    const client = view.client();
    join(client, id(1));
    await view.fetches.answer(inventoryOf(id(1)), inventory("running", "paused", "exited"));
    expect([within(column()).getByText(/running ·/).textContent, view.getByRole("radio", { name: /^Running/ }).textContent]).toEqual(["2 running · 1 stopped", "Running2"]);

    const fetched = view.fetches.calls.length;
    const dot = (): string | null | undefined => containerRows(view)[0]?.querySelector('[role="img"]')?.getAttribute("aria-label");
    expect(dot()).toBe("Running");
    publish(client, id(1), dockerEvent(id(1), "stop"));
    expect(dot()).toBe("Exited");
    expect(view.fetches.calls, "a publication fetches nothing").toHaveLength(fetched);
  });
});

describe("the sidebar for an admin", () => {
  // W15-S1 (AC1; D5, D15; `L2-M5-W23` D28) — the `/me` role reaches `can()`: an admin sees the
  // Administration heading and the wired Hosts & Agents with the switch off, the three roadmap pages
  // only with it on, and a viewer none of it either way. Quick Open's `can("admin")` site is W03-Q1's.
  it("W15-S1 — an admin from /me sees Hosts & Agents with the switch off and all four with it on; a viewer sees none", () => {
    const rows: [role: string, roadmap: string, heading: boolean, hrefs: string[]][] = [
      ["admin", "off", true, ["/admin/hosts"]],
      ["admin", "on", true, ["/admin/hosts", "/admin/users", "/admin/audit", "/admin/health"]],
      ["viewer", "off", false, []],
      ["viewer", "on", false, []],
    ];
    for (const [role, roadmap, heading, hrefs] of rows) {
      vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", roadmap);
      const view = mount(HOSTS, meFromResponse({ version: 1, user: { username: "root", role } }));
      expect(view.queryByText("Administration") !== null, `${role}, switch ${roadmap}`).toBe(heading);
      expect([...view.container.querySelectorAll('a[href^="/admin/"]')].map((a) => a.getAttribute("href")), `${role}, switch ${roadmap}`).toEqual(hrefs);
      view.unmount();
    }
  });
});

describe("the SRE agent entry points", () => {
  // T23 (`L2-M3-W05` AC1 leg 5, AC2; D10, D24, D-308) — the sidebar link and the Quick Open item
  // read one switch: with no provider (SRE_AGENT_ADDR blank) neither renders anywhere; with it on,
  // "SRE agent" follows History in the sidebar and is offered, and opened, from Quick Open.
  it("W05-N1 — no SRE agent entry while the switch is off; the sidebar link and Quick Open item while it is on", () => {
    stubFetch();
    const tree = (on: boolean): React.JSX.Element => {
      const shell = (
        <SessionProvider initialMe={VIEWER}>
          <FleetProvider hosts={HOSTS} centrifugoUrl={URL} createClient={fakeClientFactory().createClient}>
            <Sidebar />
            <CommandPalette open onClose={() => undefined} />
          </FleetProvider>
        </SessionProvider>
      );
      return on ? <SreSwitch value>{shell}</SreSwitch> : shell;
    };

    const off = render(tree(false));
    expect(document.querySelector('a[href="/sre"]')).toBeNull();
    expect(document.body.textContent).not.toContain("SRE agent");
    off.unmount();

    const on = render(tree(true));
    const links = [...on.getByTestId("sidebar-nav").querySelectorAll("a")].map((a) => [a.getAttribute("href"), a.textContent]);
    const history = links.findIndex(([href]) => href === "/history");
    expect(links[history + 1]).toEqual(["/sre", "SRE agent"]);
    const palette = within(document.body).getByRole("dialog", { name: "Quick Open" });
    fireEvent.click(within(palette).getByRole("button", { name: /SRE agent/ }));
    expect(nav.push).toHaveBeenCalledWith("/sre");
  });
});

describe("the user menu", () => {
  // W08-A1 (`L2-M3-W08` AC5; D5, D7) — the restyled menu still drives the theme: each Appearance item
  // sets or removes `data-theme` on <html>, persists `porthole.appearance`, and is then the one checked item.
  it("W08-A1 — Dark, Light and Automatic set, set and remove data-theme, persist the choice and mark it", () => {
    const view = mount(HOSTS);
    const open = (): HTMLElement => {
      fireEvent.click(view.container.querySelector<HTMLElement>(".user-chip") ?? document.body);
      return within(document.body).getByRole("menu");
    };
    const rows = [
      { item: "Dark", theme: "dark", stored: "dark" },
      { item: "Light", theme: "light", stored: "light" },
      { item: "Automatic", theme: undefined, stored: "auto" },
    ];
    for (const row of rows) {
      fireEvent.click(within(open()).getByRole("menuitemcheckbox", { name: row.item }));
      const checked = within(open())
        .getAllByRole("menuitemcheckbox")
        .filter((m) => m.getAttribute("aria-checked") === "true")
        .map((m) => m.textContent);
      expect([document.documentElement.dataset.theme, localStorage.getItem("porthole.appearance"), checked], row.item).toEqual([row.theme, row.stored, [row.item]]);
      fireEvent.keyDown(window, { key: "Escape" });
    }
  });
});

describe("owner hotfix 2026-11-30: the user chip toggles its menu", () => {
  // HOTFIX-menu — the owner's report: a press on the user chip opened the menu above it, and a second
  // press replaced the app with Next's "This page couldn't load". `Menu` read the click's target
  // inside a state updater (`docs/issues/menu-trigger-current-target.md`). A second press now closes
  // the menu, a third opens it again, and nothing throws.
  it("HOTFIX-menu — a second press on the user chip closes its menu, a third opens it, and nothing throws", () => {
    const view = mount(HOSTS);
    const chip = view.container.querySelector<HTMLElement>(".user-chip") ?? document.body;
    const errors: string[] = [];
    const onError = (e: ErrorEvent): void => {
      errors.push(String(e.error));
      e.preventDefault();
    };
    const open: boolean[] = [];
    window.addEventListener("error", onError);
    try {
      for (let i = 0; i < 3; i++) {
        fireEvent.mouseDown(chip);
        fireEvent.mouseUp(chip);
        fireEvent.click(chip);
        open.push(within(document.body).queryByRole("menu") !== null);
      }
    } finally {
      window.removeEventListener("error", onError);
    }
    expect(errors).toEqual([]);
    expect([open, chip.isConnected, chip.getAttribute("aria-expanded")]).toEqual([[true, false, true], true, "true"]);
  });
});

describe("the sidebar brand", () => {
  // W13-T2 (`L2-M3-W13` AC2; D7) — the sidebar's mark is 28 px.
  // L2-M3-W15 D6: one drawing at every size (🔶14 answer 2).
  it("W13-T2 — the brand's AppIcon is 28 px with the fern mark", () => {
    const view = mount([], VIEWER);
    const icon = view.container.querySelector<HTMLElement>(".sidebar__brand .app-icon");
    expect([icon?.style.width, icon?.querySelector("svg")?.getAttribute("viewBox")]).toEqual(["28px", "1255 1266 1824 1824"]);
  });

  // W15-T2 (`L2-M3-W15` AC4; D1, D14) — the value itself is pinned, and every rendered text and attribute is scanned.
  it("W15-T2 — the sidebar shows frondro and its icon, and nothing rendered says Porthole", () => {
    const view = mount([], VIEWER);
    const brand = view.container.querySelector<HTMLElement>(".sidebar__brand");
    if (brand === null) throw new Error("no .sidebar__brand");
    expect(brand.querySelector(".sidebar__brand-name")?.textContent).toBe("frondro");
    expect(within(brand).getByRole("img", { name: "frondro icon" })).toBeTruthy();
    expect(saysPorthole(view.container)).toEqual([]);
  });
});

/** Every viewer-visible string under `root` (text and attribute values) that names the old product (D14). */
function saysPorthole(root: HTMLElement): string[] {
  const seen = [root.textContent ?? "", ...[...root.querySelectorAll("*")].flatMap((el) => [...el.attributes].map((a) => `${el.localName}[${a.name}]=${a.value}`))];
  return seen.filter((s) => /porthole/i.test(s));
}
