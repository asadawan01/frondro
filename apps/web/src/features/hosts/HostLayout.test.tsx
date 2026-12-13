import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { act, render, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/hosts/host_01", useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import type { Container } from "@/lib/api/types";
import { containerView, type ContainerView } from "@/features/containers/view";
import { eventsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, only } from "@/lib/centrifuge/fake";
import { hostStatusData, makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import type { DockerAction, HostStatusValueType } from "@/types/envelopes";

import { HostColumn, HostColumnView } from "./HostColumn";
import { HostLayout } from "./HostLayout";

const HOST = "host_01";
const here = dirname(fileURLToPath(import.meta.url));

function makeContainer(overrides: Partial<Container>): Container {
  return {
    containerId: "a".repeat(64),
    name: "web",
    image: "nginx:1.27",
    state: "running",
    status: "Up 3 hours",
    createdAt: "2026-09-17T10:00:00Z",
    ...overrides,
  };
}

const noop = (): void => undefined;

/** The column's markup alone (`L1-M5-W07` D3: it left `HostLayout` for the sidebar). */
const mount = (status: number, body: unknown): ReturnType<typeof render> => render(<HostColumnView hostId={HOST} hostName="Local Docker host" view={containerView(status, body)} onHosts={noop} />);

describe("the host's container column", () => {
  // B4 (ported from ContainerList.test.tsx T1) — the happy list renders the card-mandated
  // columns, and the wire's permissive corners render without throwing and without leaking
  // "null"/"undefined" into the page: `createdAt` may be null, `state` may be "unknown" and
  // `status` may be the empty string (`containers/models.go:18-25`).
  it("B4 — renders name/image/state per container, tolerating null and empty wire fields", () => {
    for (const row of [
      { name: "normal", containers: [makeContainer({})] },
      {
        name: "permissive",
        containers: [makeContainer({ containerId: "b".repeat(64), name: "orphan", image: "scratch", state: "unknown", status: "", createdAt: null })],
      },
    ]) {
      const view = mount(200, { version: 1, containers: row.containers });
      const region = view.getByTestId("containers");
      expect(region.getAttribute("data-state"), row.name).toBe("list");
      const cells = within(region).getAllByTestId("container-row");
      expect(cells, row.name).toHaveLength(row.containers.length);
      const container = row.containers[0] as Container;
      const text = cells[0]?.textContent ?? "";
      expect(text, row.name).toContain(container.name);
      expect(text, row.name).toContain(container.image);
      // The state is carried as an accessible name on the dot, not as raw text.
      expect(within(cells[0] as HTMLElement).getByRole("img").getAttribute("aria-label")?.toLowerCase(), row.name).toContain(
        container.state === "unknown" ? "unknown" : container.state,
      );
      expect(region.textContent, row.name).not.toMatch(/\b(null|undefined)\b/);
      view.unmount();
    }
  });

  // B5 (ported from T2) — the three non-happy outcomes, driven from the verbatim upstream
  // bodies the backend actually sends (`api/errors.go:31-49`, `api/resources.go`). Each must
  // render its own distinct terminal region: never a blank list, never a table of nothing,
  // never a lingering busy indicator. "Degraded" in particular must not read as "empty" — the
  // inventory is unknown, which is a different fact. The gate's offline 503 (`L1-M4-W05` AC2) is
  // its own region in arch §29.3's words, not "Host unavailable".
  it("B5 — degraded, offline, host-not-found and no-containers each render a distinct terminal region", () => {
    const rows = [
      { name: "degraded", status: 503, body: { version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "degraded" }, state: "degraded" },
      { name: "offline", status: 503, body: { version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "offline" }, state: "offline" },
      { name: "host_not_found", status: 404, body: { version: 1, error: "host_not_found" }, state: "not_found" },
      { name: "no_containers", status: 200, body: { version: 1, containers: [] }, state: "empty" },
      { name: "upstream_error", status: 502, body: { version: 1, error: "bad_gateway" }, state: "error" },
    ];

    const texts: string[] = [];
    for (const row of rows) {
      const view = mount(row.status, row.body);
      const region = view.getByTestId("containers");
      expect(region.getAttribute("data-state"), row.name).toBe(row.state);
      expect(within(region).queryAllByTestId("container-row"), row.name).toEqual([]);
      expect(region.querySelector('[aria-busy="true"], [role="progressbar"]'), row.name).toBeNull();
      const text = within(region).getByText(/./, { selector: ".empty__title" }).textContent ?? "";
      expect(text.trim().length, row.name).toBeGreaterThan(0);
      if (row.state === "offline") expect([text, region.textContent?.includes("Attempting to reconnect…")]).toEqual(["Host disconnected", true]);
      texts.push(text);
      view.unmount();
    }
    expect(new Set(texts).size, "each terminal state says something different").toBe(rows.length);
  });

  // B6 (ported from T10) — the name cell is the way into the log page, and the href must carry
  // the **full 64-hex** container id. A truncated id builds a channel the backend never
  // publishes to, so the page connects, subscribes successfully and shows nothing: a failure
  // with no error anywhere (`channel.go:11-13`). The non-list states have no container to open,
  // so none of them may offer a log link.
  it("B6 — each row links with the full 64-hex container id, and no non-list state offers one", () => {
    const ids = ["a".repeat(64), "b".repeat(64)];
    const view = mount(200, { version: 1, containers: ids.map((containerId, index) => makeContainer({ containerId, name: `svc-${String(index)}` })) });
    const rowElements = view.getAllByTestId("container-row");
    expect(rowElements).toHaveLength(ids.length);
    ids.forEach((containerId, index) => {
      expect(rowElements[index]?.getAttribute("href")).toBe(`/hosts/${HOST}/containers/${containerId}`);
      expect(rowElements[index]?.textContent).toContain(`svc-${String(index)}`);
    });
    view.unmount();

    for (const row of [
      { name: "degraded", status: 503, body: { version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "degraded" } },
      { name: "offline", status: 503, body: { version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "offline" } },
      { name: "host_not_found", status: 404, body: { version: 1, error: "host_not_found" } },
      { name: "no_containers", status: 200, body: { version: 1, containers: [] } },
      { name: "error", status: 502, body: { version: 1, error: "bad_gateway" } },
    ]) {
      const rendered = mount(row.status, row.body);
      const logLinks = rendered.queryAllByRole("link").filter((link) => (link.getAttribute("href") ?? "").includes("/containers/"));
      expect(logLinks, row.name).toEqual([]);
      rendered.unmount();
    }
  });
});

// B7 (ported from T12) — regression, MVP-M2-W01 M1 drill 2026-09-17. `containerView` is pure
// and the Server Component *calls* it to choose a state before handing plain props to the
// Client Component. A function exported from a `"use client"` module cannot be invoked on the
// server: React substitutes a client reference and the call throws at request time. `pnpm
// build` leaves the host routes dynamic, so that path never runs at build, and jsdom has no
// server/client boundary to violate — this source-level assertion is the only cheap guard that
// sees it. The route that imports it moved to the `(app)` group with the rest of the tree.
describe("server/client boundary", () => {
  it("B7 — containerView lives in a module the server may call, and the route imports it there", () => {
    const viewModule = readFileSync(join(here, "..", "containers", "view.ts"), "utf8");
    expect(viewModule).not.toMatch(/^\s*["']use client["']/);

    const route = readFileSync(join(here, "..", "..", "..", "app", "(app)", "hosts", "[hostId]", "layout.tsx"), "utf8");
    expect(route).toMatch(/import\s*\{\s*containerView\s*\}\s*from\s*["'][^"']*\/view["']/);
    // The markup component stays client-side, so the route must not pull containerView from it.
    expect(route).not.toMatch(/containerView[^;]*from\s*["'][^"']*HostLayout["']/);
    expect(readFileSync(join(here, "HostLayout.tsx"), "utf8")).toMatch(/^\s*["']use client["']/);
  });
});

describe("the host column's live status badges", () => {
  const URL = "ws://127.0.0.1:8000/connection/websocket";
  const OTHER = "host_02";
  const A = "a".repeat(64);
  const B = "b".repeat(64);
  const C = "c".repeat(64);
  const D = "d".repeat(64);
  const nameOf = (id: string): string => `svc-${id.charAt(0)}`;
  const box = (containerId: string, state: Container["state"]): Container => makeContainer({ containerId, name: nameOf(containerId), state, status: state === "running" ? "Up 3 hours" : "Exited (0) 1 hour ago" });
  const reply = (...containers: Container[]): Response => new Response(JSON.stringify({ version: 1, containers }), { status: 200, headers: { "content-type": "application/json" } });
  const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));

  type Call = { url: string; init: RequestInit; resolve: (response: Response) => void; reject: (reason: unknown) => void };
  type Mounted = ReturnType<typeof render> & { factory: ReturnType<typeof fakeClientFactory> };

  /**
   * `fetch` stubbed with one deferred per call (G6). The provider also asks for the `/api/hosts`
   * list on every join (`L1-M4-W01` D7); those stay pending, so `inventory()` is this host's relay.
   */
  function stubFetch(): { calls: Call[]; inventory: () => Call[] } {
    const calls: Call[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn((url: string, init: RequestInit) => new Promise<Response>((resolve, reject) => calls.push({ url, init, resolve, reject }))),
    );
    return { calls, inventory: () => calls.filter((call) => call.url === `/api/hosts/${HOST}/containers`) };
  }

  /**
   * The host page under the one fleet provider, which follows a second host too (invariant 9):
   * the sidebar's column beside the route's layout, whose server list seeds it (`L1-M5-W07` D1).
   */
  function mountLive(view: ContainerView, url: string | null = URL): Mounted {
    const factory = fakeClientFactory();
    const rendered = render(
      <FleetProvider hosts={[makeHost(HOST), makeHost(OTHER)]} centrifugoUrl={url ?? undefined} createClient={factory.createClient}>
        <HostColumn hostId={HOST} onHosts={noop} />
        <HostLayout hostId={HOST} hostName="Local Docker host" view={view}>
          <p>detail</p>
        </HostLayout>
      </FleetProvider>,
    );
    return { ...rendered, factory };
  }

  let seq = 0;
  function publish(view: Mounted, action: DockerAction, containerId: string, overrides: { eventId?: string; containerName?: string; hostId?: string } = {}): string {
    const hostId = overrides.hostId ?? HOST;
    const eventId = overrides.eventId ?? `evt-${String((seq += 1))}`;
    const data = { version: 1, type: "docker_event", eventId, hostId, containerId, containerName: overrides.containerName ?? nameOf(containerId), image: "nginx:1.27", action, timestamp: "2026-09-24T10:00:00Z" };
    act(() => only(view.factory.clients).subOn(eventsChannel(hostId)).emit("publication", { channel: eventsChannel(hostId), data }));
    return eventId;
  }
  function join(view: Mounted, ctx: Record<string, unknown> = { wasRecovering: false, recovered: false }): void {
    act(() => only(view.factory.clients).subOn(eventsChannel(HOST)).emit("subscribed", { channel: eventsChannel(HOST), ...ctx }));
  }
  async function settled(fn: () => void): Promise<void> {
    await act(async () => {
      fn();
      await tick();
    });
  }
  const rows = (view: Mounted): string[] => view.getAllByTestId("container-row").map((row) => row.querySelector(".crow__name")?.textContent ?? "");
  function dot(view: Mounted, name: string): string | null {
    const row = view.getAllByTestId("container-row").find((r) => r.querySelector(".crow__name")?.textContent === name);
    return row === undefined ? null : within(row).getByRole("img").getAttribute("aria-label");
  }

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  // W01-H1 (AC1, AC6) — supersedes W11-H1. The Done-when's "the host page renders live inventory
  // from the provider without opening a second client" (design §6.2): one client in total, the
  // provider's, carrying both hosts. The join's reconcile through the same-origin relay drives the
  // list; each lifecycle publication then flips its badge synchronously, a re-delivered event_id
  // is not re-applied, and an event for the same container id on the other host changes nothing.
  it("W01-H1 — the host page renders the provider's live inventory and opens no client of its own", async () => {
    const fetches = stubFetch();
    const view = mountLive({ kind: "list", containers: [box(A, "running")] });
    expect(view.factory.clients, "one client in total: the provider's").toHaveLength(1);
    expect(only(view.factory.clients).subscriptions.map((s) => s.channel)).toEqual([eventsChannel(HOST), eventsChannel(OTHER)]);
    expect(fetches.calls, "nothing is fetched before the join").toEqual([]);
    expect(rows(view), "the server list seeds the view").toEqual(["svc-a"]);

    join(view);
    expect(fetches.inventory()).toHaveLength(1);
    const { init } = fetches.inventory()[0] as Call;
    expect([init.credentials, init.cache, init.signal instanceof AbortSignal]).toEqual(["same-origin", "no-store", true]);
    await settled(() => fetches.inventory()[0]?.resolve(reply(box(A, "running"), box(B, "exited"))));
    expect(rows(view), "the join's reconcile drives the list").toEqual(["svc-a", "svc-b"]);

    publish(view, "stop", A, { hostId: OTHER });
    expect(dot(view, "svc-a"), "the other host's event for the same container id changes no row").toBe("Running");

    const region = view.getByTestId("containers");
    publish(view, "stop", A);
    expect(dot(view, "svc-a")).toBe("Exited");
    expect(region.textContent).toContain("0 running · 2 stopped");
    const start = publish(view, "start", A);
    expect(dot(view, "svc-a")).toBe("Running");
    publish(view, "restart", B);
    expect(dot(view, "svc-b")).toBe("Running");
    publish(view, "create", C);
    expect(rows(view)).toEqual(["svc-c", "svc-a", "svc-b"]);
    expect(dot(view, "svc-c")).toBe("Created");
    publish(view, "rename", C, { containerName: "svc-c-renamed" });
    expect(rows(view)).toContain("svc-c-renamed");
    publish(view, "destroy", C);
    expect(rows(view)).toEqual(["svc-a", "svc-b"]);
    publish(view, "stop", A);
    publish(view, "start", A, { eventId: start });
    expect(dot(view, "svc-a"), "a re-delivered event_id is not applied twice").toBe("Exited");

    expect(fetches.inventory(), "no request per event: still the one reconcile").toHaveLength(1);
    expect(view.factory.clients).toHaveLength(1);
  });

  // W11-H2 (AC1, AC3, AC4) — "reconciles via REST … on reconnect": every later `subscribed` fetches
  // once more, events accepted while it is in flight are replayed over its snapshot, a failed
  // fetch changes nothing, a degraded server render recovers, and teardown is ordered with nothing
  // landing after it. With no URL there is no client and no request (D18). Re-plumbed under the
  // fleet provider (`L1-M4-W01`): per-join counts read this host's relay calls only.
  it("W11-H2 — each re-join reconciles with in-flight replay; failure is inert; degraded recovers; teardown is clean", async () => {
    const fetches = stubFetch();
    const view = mountLive({ kind: "list", containers: [box(A, "running"), box(B, "exited")] });
    join(view);
    await settled(() => fetches.inventory()[0]?.resolve(reply(box(A, "running"), box(B, "exited"))));

    // The drop script (W10 F1-F3): the SDK re-joins with recovery after the socket comes back.
    const client = only(view.factory.clients);
    act(() => {
      client.emit("connecting", { code: 1, reason: "transport closed" });
      client.subOn(eventsChannel(HOST)).emit("subscribing", { code: 1, reason: "transport closed" });
      client.emit("connected", { client: "c-2", transport: "websocket" });
    });
    join(view, { wasRecovering: true, recovered: true });
    expect(fetches.inventory()).toHaveLength(2);
    publish(view, "stop", A);
    expect(dot(view, "svc-a"), "applied at once, not held for the fetch").toBe("Exited");
    await settled(() => fetches.inventory()[1]?.resolve(reply(box(A, "running"), { ...box(D, "created"), status: "Created" })));
    expect(rows(view)).toEqual(["svc-a", "svc-d"]);
    expect(dot(view, "svc-a"), "the in-flight stop is replayed over the snapshot").toBe("Exited");

    join(view, { wasRecovering: true, recovered: false });
    expect(fetches.inventory()).toHaveLength(3);
    await settled(() => fetches.inventory()[2]?.reject(new TypeError("Failed to fetch")));
    expect(rows(view), "a failed reconcile leaves the list as it was").toEqual(["svc-a", "svc-d"]);
    expect(dot(view, "svc-a")).toBe("Exited");

    // Teardown with a reconcile still in flight: ordered stop, and the late answer lands nowhere.
    join(view, { wasRecovering: true, recovered: true });
    const noise = [vi.spyOn(console, "error"), vi.spyOn(console, "warn")];
    view.unmount();
    expect(client.trace.slice(-3)).toEqual(["unsubscribe", "removeSubscription", "disconnect"]);
    await settled(() => fetches.inventory()[3]?.resolve(reply(box(A, "running"))));
    for (const spy of noise) expect(spy).not.toHaveBeenCalled();

    // A degraded server render is not a dead end: the join's reconcile turns it into the list.
    const degraded = mountLive(containerView(503, { version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "degraded" }));
    expect(degraded.getByTestId("containers").getAttribute("data-state")).toBe("degraded");
    join(degraded);
    await settled(() => fetches.inventory()[4]?.resolve(reply(box(A, "running"))));
    expect(degraded.getByTestId("containers").getAttribute("data-state")).toBe("list");
    degraded.unmount();

    const before = fetches.calls.length;
    const offline = mountLive({ kind: "list", containers: [box(A, "running")] }, null);
    expect(offline.factory.clients, "no URL, no client").toEqual([]);
    expect(fetches.calls, "no URL, no request").toHaveLength(before);
  });

  // W05-H1 (AC1, AC5; D5, invariants 6 and 9) — "a host that returns to online triggers a
  // re-reconcile, so a view never sticks": a status change into `online`, or out of `offline`, by
  // envelope or by list, fetches that host's inventory exactly once and the list leaves `offline`.
  // A repeat `online` and the other host — whose own fetch hangs throughout — start nothing.
  it("W05-H1 — a recovery by envelope or by list re-reconciles that host once, and no other", async () => {
    const fetches = stubFetch();
    const intervals = vi.spyOn(globalThis, "setInterval");
    const view = mountLive({ kind: "list", containers: [box(A, "running")] });
    const client = only(view.factory.clients);
    const status = (hostId: string, value: HostStatusValueType): void => act(() => client.subOn(eventsChannel(hostId)).emit("publication", { channel: eventsChannel(hostId), data: hostStatusData(hostId, value) }));
    const lists = (): Call[] => fetches.calls.filter((call) => call.url === "/api/hosts");
    const other = (): Call[] => fetches.calls.filter((call) => call.url === `/api/hosts/${OTHER}/containers`);
    const hostList = (): Response => new Response(JSON.stringify({ version: 1, hosts: [makeHost(HOST), makeHost(OTHER)] }), { status: 200 });
    const state = (): string | null => view.getByTestId("containers").getAttribute("data-state");

    join(view);
    await settled(() => fetches.inventory()[0]?.resolve(new Response(JSON.stringify({ version: 1, error: "host_unavailable", hostId: HOST, hostStatus: "offline" }), { status: 503 })));
    expect(state()).toBe("offline");
    act(() => client.subOn(eventsChannel(OTHER)).emit("subscribed", { channel: eventsChannel(OTHER), wasRecovering: false, recovered: false }));
    expect(other(), "the other host's join fetch, left hanging").toHaveLength(1);

    status(HOST, "offline");
    expect(fetches.inventory(), "into offline starts nothing").toHaveLength(1);
    status(HOST, "online");
    expect(fetches.inventory(), "offline → online: exactly one reconcile").toHaveLength(2);
    await settled(() => fetches.inventory()[1]?.resolve(reply(box(A, "running"))));
    expect(state(), "the list leaves offline with no reload").toBe("list");
    status(HOST, "online");
    expect(fetches.inventory(), "online → online starts nothing").toHaveLength(2);

    // The list path: the envelope lands first, so the trailing list (started after it) is what flips the host.
    status(HOST, "offline");
    await settled(() => lists()[0]?.resolve(hostList()));
    expect(fetches.inventory(), "the in-flight list is replayed under the newer offline").toHaveLength(2);
    expect(lists(), "the one trailing list fetch").toHaveLength(2);
    await settled(() => lists()[1]?.resolve(hostList()));
    expect(fetches.inventory(), "offline → online by list: exactly one reconcile").toHaveLength(3);
    await settled(() => fetches.inventory()[2]?.resolve(reply(box(A, "running"), box(B, "exited"))));
    expect(rows(view)).toEqual(["svc-a", "svc-b"]);

    await act(tick);
    expect([other().length, fetches.calls.length], "the other host started nothing, and nothing fires on its own").toEqual([1, 6]);
    expect(intervals).not.toHaveBeenCalled();
  });
});
