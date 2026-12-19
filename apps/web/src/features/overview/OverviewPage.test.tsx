import { act, render, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/overview", useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import type { Container, Host, HostDocker } from "@/lib/api/types";
import { eventsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, only, type FakeCentrifuge } from "@/lib/centrifuge/fake";
import { hostStatusData, makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";
import { Sidebar } from "@/shell/Sidebar";
import type { Me } from "@/types/api";
import type { DockerAction } from "@/types/envelopes";

import { OverviewPage } from "./OverviewPage";

const URL = "ws://127.0.0.1:8000/connection/websocket";
const id = (n: number): string => `host_${String(n).padStart(2, "0")}`;
const inventoryOf = (hostId: string): string => `/api/hosts/${hostId}/containers`;
const detailOf = (hostId: string): string => `/api/hosts/${hostId}`;
/** Container `i` has the same id on every host, as on `multihost`. */
const cid = (i: number): string => String.fromCharCode(97 + i).repeat(64);
/** `formatRelative` reads the real clock (no fake timers: the fetch stub settles through `setTimeout`). */
const SEEN = /^(just now|.+ ago)$/;

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
const json = (body: unknown, status = 200): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
/** One inventory; an item is a state, or `[state, Docker's status text]`. */
const inventory = (...items: (Container["state"] | [Container["state"], string])[]): Response =>
  json({
    version: 1,
    containers: items.map((item, i) => {
      const [state, status] = typeof item === "string" ? [item, ""] : item;
      return { containerId: cid(i), name: `c${String(i)}`, image: "nginx:1.27", state, status, createdAt: null };
    }),
  });
const DOCKER: HostDocker = { engineVersion: "27.3.1", os: "linux", architecture: "x86_64", containersTotal: 12, containersRunning: 9, containersPaused: 1, containersStopped: 2 };
const detail = (hostId: string, docker: unknown = DOCKER): Response => json({ version: 1, host: { ...makeHost(hostId), docker } });
let seq = 0;
const dockerEvent = (hostId: string, action: DockerAction) => ({ version: 1, type: "docker_event", eventId: `e-${String((seq += 1))}`, hostId, containerId: cid(0), containerName: "c0", image: "nginx:1.27", action, timestamp: "2026-10-11T10:00:00Z" });

type Call = { url: string; resolve: (response: Response) => void; settled: boolean };

/** `fetch` stubbed with one deferred per call; `answer` settles the oldest pending call to exactly `url`. */
function stubFetch(): { calls: Call[]; count: (url: string) => number; answer: (url: string, response: Response) => Promise<void> } {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string) => new Promise<Response>((resolve) => calls.push({ url, resolve, settled: false }))),
  );
  return {
    calls,
    count: (url) => calls.filter((c) => c.url === url).length,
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

const SIGNED_IN: Me = { username: "admin", displayName: "admin", email: "", role: "viewer" };

type Mounted = ReturnType<typeof render> & { client: () => FakeCentrifuge; fetches: ReturnType<typeof stubFetch> };

/** The Overview inside the provider `AppShell` mounts; `sidebar` mounts the Sidebar beside it on the same provider. */
function mount(hosts: Host[], opts: { sidebar?: boolean; me?: Me | null } = {}): Mounted {
  const fetches = stubFetch();
  const factory = fakeClientFactory();
  const rendered = render(
    <SessionProvider initialMe={opts.me === undefined ? SIGNED_IN : opts.me}>
      <FleetProvider hosts={hosts} centrifugoUrl={URL} createClient={factory.createClient}>
        {opts.sidebar === true && <Sidebar />}
        <OverviewPage />
      </FleetProvider>
    </SessionProvider>,
  );
  return { ...rendered, fetches, client: () => only(factory.clients) };
}

const sub = (client: FakeCentrifuge, hostId: string) => client.subOn(eventsChannel(hostId));
const publish = (client: FakeCentrifuge, hostId: string, data: unknown): void => act(() => sub(client, hostId).emit("publication", { data }));
/** A join, answered with that host's inventory. */
async function joinWith(view: Mounted, hostId: string, answer: Response): Promise<void> {
  act(() => sub(view.client(), hostId).emit("subscribed", { wasRecovering: false }));
  await view.fetches.answer(inventoryOf(hostId), answer);
}

const text = (view: Mounted, testId: string): string => view.getByTestId(testId).textContent ?? "";
/** A stat tile's value and its "of N", by label; `null` when the tile is not rendered. */
function tile(view: Mounted, label: string): { value: string; of: string | null } | null {
  const card = [...view.container.querySelectorAll<HTMLElement>(".ins-stat")].find((el) => el.querySelector(".ins-stat__label")?.textContent === label);
  if (card === undefined) return null;
  const value = card.querySelector(".ins-stat__value");
  return { value: value?.firstChild?.textContent ?? "", of: value?.querySelector("small")?.textContent ?? null };
}
function card(view: Mounted, hostId: string): HTMLElement {
  const el = view.container.querySelector<HTMLElement>(`[data-testid="overview-host-card"][data-host-id="${hostId}"]`);
  if (el === null) throw new Error(`no card for ${hostId}`);
  return el;
}
/** What one card shows: its legend entries and its four facts. */
function facts(view: Mounted, hostId: string): { states: string[]; version: string; counts: string; agent: string; lastSeen: string } {
  const inside = within(card(view, hostId));
  const read = (testId: string): string => inside.getByTestId(testId).textContent ?? "";
  return { states: [...inside.getByTestId("card-states").children].map((el) => el.textContent ?? ""), version: read("card-docker-version"), counts: read("card-docker-counts"), agent: read("card-agent-version"), lastSeen: read("card-last-seen") };
}
const rows = (view: Mounted): { title: string; detail: string; href: string }[] =>
  view.queryAllByTestId("attention-row").map((a) => ({ title: a.querySelector(".t-body-strong")?.textContent ?? "", detail: a.querySelector("small")?.textContent ?? "", href: a.getAttribute("href") ?? "" }));

beforeEach(() => {
  vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "");
});

afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("the fleet Overview", () => {
  // W03-O1 (AC2; D4a, D-117) — counts come from each host's own known inventory: h1 and h2 share
  // container ids and each counts once per host (invariant 9's browser analogue), while an offline
  // host's last-known list and an unjoined host contribute no number, never 0. The running tile is
  // the sidebar's per-host sum, because both read the same provider by the same rule.
  it("W03-O1 — counts by host status and container state come from each host's own known inventory, never 0 for an uncountable host", async () => {
    const view = mount([makeHost(id(1)), makeHost(id(2), { status: "degraded", reasons: ["heartbeat_late"] }), makeHost(id(3), { status: "offline" }), makeHost(id(4), { status: "unknown" })], { sidebar: true });
    expect(tile(view, "Containers running"), "no host joined").toEqual({ value: "—", of: null });
    expect(text(view, "overview-container-counts")).toBe("Not known");
    expect(view.container.querySelector(".page__lede")?.textContent).toBe("4 hosts");

    await joinWith(view, id(1), inventory("running", "running", "exited"));
    await joinWith(view, id(2), inventory("running", "dead"));
    await joinWith(view, id(3), inventory("running"));
    expect(text(view, "overview-host-counts")).toBe("1 online · 1 degraded · 1 offline · 1 unknown");
    expect(text(view, "overview-container-counts")).toBe("3 running · 1 exited · 1 dead · 2 not counted");
    expect(tile(view, "Containers running")).toEqual({ value: "3", of: "of 5" });
    expect(view.container.querySelector(".page__lede")?.textContent).toBe("4 hosts · 3 containers running");
    const sidebarSum = view.getAllByTestId("host-count").reduce((sum, el) => sum + (Number.parseInt(el.textContent ?? "", 10) || 0), 0);
    expect(sidebarSum, "the sidebar's per-host running counts").toBe(3);
    view.unmount();

    const empty = mount([makeHost(id(1)), makeHost(id(2))]);
    await joinWith(empty, id(1), inventory());
    await joinWith(empty, id(2), inventory());
    expect(text(empty, "overview-container-counts"), "every countable host is empty").toBe("No containers");
    expect(tile(empty, "Containers running")).toEqual({ value: "0", of: "of 0" });
  });

  // W03-O2 (AC3; D2, D5) — one row per offline or degraded host in `hostStatusText` words, and
  // container rows only from a countable host. The same restarting container id on h1 and h2 is two
  // rows with host-scoped links and keys (React reports a duplicate key on console.error).
  it("W03-O2 — needs attention: one row per offline or degraded host, and container rows only from countable hosts, host-scoped", async () => {
    const errors = vi.spyOn(console, "error");
    const view = mount([
      makeHost(id(1)),
      makeHost(id(2), { status: "degraded", reasons: ["duplicate_agent", "clock_skew"] }),
      makeHost(id(3), { status: "offline", reasons: ["heartbeat_expired"] }),
      makeHost(id(4), { status: "unknown" }),
    ]);
    await joinWith(view, id(1), inventory(["restarting", "Restarting (1) 3 seconds ago"], "dead", ["exited", "Exited (137) 2 hours ago"], ["exited", "Exited (0) 5 minutes ago"], "exited", ["running", "Up 2 hours"]));
    await joinWith(view, id(2), inventory(["restarting", "Restarting (1) 3 seconds ago"]));
    await joinWith(view, id(3), inventory("dead"));

    expect(rows(view)).toEqual([
      { title: "c0 is restarting", detail: "Host host_01 · Restarting (1) 3 seconds ago", href: `/hosts/host_01/containers/${cid(0)}` },
      { title: "c1 is dead", detail: "Host host_01 · nginx:1.27", href: `/hosts/host_01/containers/${cid(1)}` },
      { title: "c2 exited with code 137", detail: "Host host_01 · Exited (137) 2 hours ago", href: `/hosts/host_01/containers/${cid(2)}` },
      { title: "Host host_02", detail: expect.stringMatching(/^Degraded · duplicate agent, clock skew · last seen (just now|.+ ago)$/), href: "/hosts/host_02" },
      { title: "c0 is restarting", detail: "Host host_02 · Restarting (1) 3 seconds ago", href: `/hosts/host_02/containers/${cid(0)}` },
      { title: "Host host_03", detail: expect.stringMatching(/^Offline · last seen (just now|.+ ago)$/), href: "/hosts/host_03" },
    ]);
    expect(tile(view, "Needs attention")?.value).toBe("6");
    expect(errors.mock.calls.filter((call) => /same key/.test(String(call[0]))), "host-scoped React keys").toEqual([]);
    view.unmount();

    const healthy = mount([makeHost(id(1))]);
    await joinWith(healthy, id(1), inventory("running", ["exited", "Exited (0) 1 minute ago"], "exited"));
    expect(rows(healthy)).toEqual([]);
    expect(healthy.getByText("Everything looks healthy")).toBeTruthy();
  });

  // W03-O3 (AC4; D1, D4b, D15) — each card's Docker facts come from its own relay answer, and a 503,
  // a malformed body or no answer yet shows "—". Status facts come from the provider. The fields
  // with no source (environment, region, capacity) are gone.
  it("W03-O3 — each card shows name, status, last seen, agent version, and the Docker version and counts from the relay", async () => {
    const view = mount([
      makeHost(id(1), { name: "Primary" }),
      makeHost(id(2)),
      makeHost(id(3), { agentVersion: null, lastSeenAt: null }),
      makeHost(id(4), { status: "offline" }),
      makeHost(id(5)),
    ]);
    await joinWith(view, id(1), inventory("running", "running", "paused"));
    await joinWith(view, id(2), inventory());
    await view.fetches.answer(detailOf(id(1)), detail(id(1)));
    await view.fetches.answer(detailOf(id(2)), json({ version: 1, error: "host_unavailable", hostId: id(2), hostStatus: "degraded" }, 503));
    await view.fetches.answer(detailOf(id(3)), detail(id(3), { engineVersion: "27.3.1", containersTotal: "12" }));

    expect(facts(view, id(1))).toEqual({ states: ["2 running", "1 paused"], version: "27.3.1", counts: "12 total · 9 running · 1 paused · 2 stopped", agent: "1.0.0", lastSeen: expect.stringMatching(SEEN) });
    expect(within(card(view, id(1))).getAllByRole("img").length, "a dot beside each state's word").toBeGreaterThanOrEqual(2);
    expect(card(view, id(1)).textContent).toContain("Primary");
    expect(within(card(view, id(1))).getByText("Online")).toBeTruthy();
    expect(facts(view, id(2)), "503 and a known-empty inventory").toMatchObject({ states: ["No containers"], version: "—", counts: "—" });
    expect(facts(view, id(3)), "malformed body, no inventory, no agent, never seen").toEqual({ states: ["Inventory unavailable"], version: "—", counts: "—", agent: "—", lastSeen: "never" });
    expect(facts(view, id(4)), "offline").toMatchObject({ states: ["Inventory unavailable while the agent is offline"], version: "—", counts: "—" });
    expect(facts(view, id(5)), "no answer yet").toMatchObject({ version: "—", counts: "—" });
    expect(card(view, id(4)).classList.contains("is-offline")).toBe(true);
    for (let n = 1; n <= 5; n++) {
      expect(card(view, id(n)).querySelector(".ins-host__env"), id(n)).toBeNull();
      expect(card(view, id(n)).textContent, id(n)).not.toMatch(/Capacity|cores/);
    }
    view.unmount();

    const none = mount([]);
    expect(none.getByTestId("overview-hosts-empty").textContent).toBe("No hosts are authorized for this account.");
    expect(none.getByRole("status")).toBe(none.getByTestId("overview-hosts-empty"));
    expect(text(none, "overview-host-counts")).toBe("No hosts");
    expect(none.queryAllByTestId("overview-host-card")).toEqual([]);
  });

  // W03-O4 (AC5, AC2; D1, invariant 6's "nothing polls") — a host_status and a docker_event change
  // the counts, rows and cards with no reload. The host-detail fetch fires on mount and on a status
  // change into a non-offline status only: never on a publication, never while offline.
  it("W03-O4 — live updates without reload; the host-detail fetch fires only on mount and on a status change into non-offline", async () => {
    const view = mount([makeHost(id(1)), makeHost(id(2), { status: "offline" })]);
    const client = view.client();
    expect([view.fetches.count(detailOf(id(1))), view.fetches.count(detailOf(id(2)))], "on mount: the online card only").toEqual([1, 0]);
    await joinWith(view, id(1), inventory("running", "running"));
    await joinWith(view, id(2), inventory("running"));
    await view.fetches.answer(detailOf(id(1)), detail(id(1)));
    expect(text(view, "overview-container-counts")).toBe("2 running · 1 not counted");

    publish(client, id(1), dockerEvent(id(1), "die"));
    expect(text(view, "overview-container-counts")).toBe("1 running · 1 exited · 1 not counted");
    expect(tile(view, "Containers running")).toEqual({ value: "1", of: "of 2" });
    expect(view.fetches.count(detailOf(id(1))), "a docker_event fetches nothing").toBe(1);

    publish(client, id(1), hostStatusData(id(1), "degraded", ["docker_unreachable"]));
    expect(rows(view)[0]).toMatchObject({ title: "Host host_01", detail: expect.stringMatching(/^Degraded · Docker unreachable · /) });
    expect(view.fetches.count(detailOf(id(1))), "a status change into degraded").toBe(2);

    publish(client, id(1), hostStatusData(id(1), "offline"));
    expect(rows(view)[0]?.detail).toMatch(/^Offline · last seen /);
    expect(facts(view, id(1))).toMatchObject({ version: "27.3.1", counts: "—", states: ["Inventory unavailable while the agent is offline"] });
    expect(text(view, "overview-container-counts")).toBe("Not known");
    expect(view.fetches.count(detailOf(id(1))), "never while offline").toBe(2);

    publish(client, id(2), hostStatusData(id(2), "online"));
    expect(view.fetches.count(detailOf(id(2))), "offline → online").toBe(1);
    expect(text(view, "overview-container-counts")).toBe("1 running · 1 not counted");
  });

  // W03-O5 (AC6; D6, D7, 🔶7) — the active-streams tile, the cards' stream facts and Recent events
  // stay behind the switch; with it on they render their markup with no data (the module imports no
  // src/mock, which A5 proves).
  it("W03-O5 — the streams and recent-events panels exist only behind the switch, and carry no data with it on", () => {
    const off = mount([makeHost(id(1))]);
    for (const label of ["Active streams", "Log streams", "Stats streams", "Recent events"]) expect(off.queryByText(label), `switch off: ${label}`).toBeNull();
    expect(off.container.querySelector('a[href="/events"]')).toBeNull();
    off.unmount();

    vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "on");
    const on = mount([makeHost(id(1))]);
    expect(tile(on, "Active streams")).toEqual({ value: "—", of: null });
    for (const label of ["Log streams", "Stats streams"]) expect(on.getByText(label).nextElementSibling?.textContent, label).toBe("—");
    const recent = on.getByText("Recent events").closest("section");
    expect(recent?.querySelector('a[href="/events"]')?.textContent).toBe("Show All");
    expect(recent?.querySelectorAll(".group__row").length, "no event rows").toBe(0);
  });

  // W10-T3 (AC2) — the restyled states O2 and O3 (spec §6.1): all healthy, then needs attention, each with
  // an icon beside its words and the "Needs attention" tile's value and caption following.
  it("W10-T3 — all healthy, then needs attention, with icon, words and the tile's caption", async () => {
    const view = mount([makeHost(id(1))]);
    await joinWith(view, id(1), inventory("running"));
    const attentionTile = (): { value: string; caption: string } => {
      const el = [...view.container.querySelectorAll(".ins-stat")].find((c) => c.querySelector(".ins-stat__label")?.textContent === "Needs attention");
      return { value: el?.querySelector(".ins-stat__value")?.textContent ?? "", caption: el?.querySelector(".ins-stat__caption")?.textContent ?? "" };
    };
    const healthy = view.container.querySelector(".ins-healthy");
    expect([healthy?.textContent, healthy?.querySelector("svg") !== null]).toEqual(["Everything looks healthy", true]);
    expect(attentionTile()).toEqual({ value: "0", caption: "Nothing to look at right now" });

    publish(view.client(), id(1), hostStatusData(id(1), "degraded", ["heartbeat_late"]));
    expect(view.container.querySelector(".ins-healthy")).toBeNull();
    const [row, ...more] = view.queryAllByTestId("attention-row");
    expect(more, "one row for the one degraded host").toEqual([]);
    expect(row?.querySelectorAll("svg").length ?? 0, "the tint icon and the chevron").toBeGreaterThanOrEqual(2);
    expect(rows(view)[0]).toMatchObject({ title: "Host host_01", detail: expect.stringMatching(/^Degraded · heartbeat late/) });
    expect(attentionTile()).toEqual({ value: "1", caption: "Hosts and containers listed below" });
  });

  // W19-O1 (AC1, AC3; D1, D7, D9) — the central version from the session's /me, once, in the page
  // header and in no card; each card's agent version reads as before; the page fetches no /me.
  it("W19-O1 — the header shows the central version once; each card's agent version is unchanged; no extra request", async () => {
    const view = mount([makeHost(id(1), { agentVersion: "v0.1.0-49-g626e1bf" }), makeHost(id(2), { agentVersion: null })], { me: { ...SIGNED_IN, centralVersion: "v0.1.0-49-g626e1bf" } });
    await joinWith(view, id(1), inventory("running"));
    const versions = view.getAllByTestId("overview-central-version");
    expect(versions.map((el) => el.textContent)).toEqual(["v0.1.0-49-g626e1bf"]);
    expect(text(view, "overview-central")).toBe("Central v0.1.0-49-g626e1bf");
    expect(view.getByTestId("overview-central").closest('[data-testid="overview-host-card"]'), "not inside a card").toBeNull();
    expect([facts(view, id(1)).agent, facts(view, id(2)).agent]).toEqual(["v0.1.0-49-g626e1bf", "—"]);
    expect(view.container.querySelector(".page__lede")?.textContent).toBe("2 hosts · 1 containers running");
    expect(view.fetches.calls.filter((c) => c.url.includes("/me")), "no /me fetch").toEqual([]);
  });

  // W19-O2 (AC3; D8) — `dev` shows verbatim; a Me without the key, or no session user, shows "—".
  it("W19-O2 — dev shows as dev; a missing central version shows —", () => {
    for (const [name, me, want] of [
      ["dev", { ...SIGNED_IN, centralVersion: "dev" }, "dev"],
      ["no key", SIGNED_IN, "—"],
      ["no session user", null, "—"],
    ] as const) {
      const view = mount([makeHost(id(1))], { me });
      expect(text(view, "overview-central-version"), name).toBe(want);
      view.unmount();
    }
  });

  // W20-O1 (AC1, AC3; D2, D5, D6, D9; invariant 3) — an admin's badge beside each card's agent version:
  // none when equal, one differs text for older and newer alike, unknown for dev or nothing. The
  // version text is unchanged, and the page fetches no /me.
  it("W20-O1 — an admin sees none, differs naming central, or unknown beside each card's agent version; no extra request", () => {
    const central = "v0.1.0-49-g626e1bf";
    const agents = [central, "v0.1.0", "v0.2.0", "dev", null];
    const view = mount(
      agents.map((agentVersion, i) => makeHost(id(i + 1), { agentVersion })),
      { me: { ...SIGNED_IN, role: "admin", centralVersion: central } },
    );
    const badges = agents.map((_, i) => within(card(view, id(i + 1))).queryByTestId("agent-version-badge"));
    expect(badges.map((b) => b?.getAttribute("data-state") ?? null)).toEqual([null, "differs", "differs", "unknown", "unknown"]);
    expect(badges.map((b) => b?.textContent ?? null)).toEqual([null, `Differs from central (${central})`, `Differs from central (${central})`, "Version unknown", "Version unknown"]);
    badges.forEach((b, i) => {
      if (b === null) return;
      expect([b.querySelector("svg") !== null, b.closest("dd")?.contains(within(card(view, id(i + 1))).getByTestId("card-agent-version"))], id(i + 1)).toEqual([true, true]);
    });
    expect(agents.map((_, i) => facts(view, id(i + 1)).agent)).toEqual([central, "v0.1.0", "v0.2.0", "dev", "—"]);
    expect(view.fetches.calls.filter((c) => c.url.includes("/me")), "no /me fetch").toEqual([]);
  });

  // W20-O2 (AC1, AC3; D7, D12) — the badge is an admin presentation; other roles see the text as before.
  it("W20-O2 — a viewer and an operator see the version exactly as before and no badge", () => {
    for (const role of ["viewer", "operator"] as const) {
      const view = mount([makeHost(id(1), { agentVersion: "v0.1.0" }), makeHost(id(2), { agentVersion: "dev" })], { me: { ...SIGNED_IN, role, centralVersion: "v0.1.0-49-g626e1bf" } });
      expect([view.queryAllByTestId("agent-version-badge"), facts(view, id(1)).agent, facts(view, id(2)).agent], role).toEqual([[], "v0.1.0", "dev"]);
      view.unmount();
    }
  });
});
