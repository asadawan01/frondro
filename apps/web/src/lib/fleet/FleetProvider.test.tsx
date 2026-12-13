import { act, render } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { Container, Host } from "@/lib/api/types";
import { eventsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, only, type FakeCentrifuge } from "@/lib/centrifuge/fake";
import type { DockerAction } from "@/types/envelopes";

import { hostStatusData, makeHost } from "./fixtures";
import { FleetProvider, useFleet, useFleetHost } from "./FleetProvider";
import type { FleetHost, FleetSnapshot } from "./fleetStore";

const URL = "ws://127.0.0.1:8000/connection/websocket";
const LIST = "/api/hosts";
const inventoryOf = (hostId: string): string => `/api/hosts/${hostId}/containers`;
const A = "a".repeat(64);
const H1 = "host_01";
const H2 = "host_02";

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
const json = (body: unknown, status = 200): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const containers = (state: Container["state"]): Response => json({ version: 1, containers: [{ containerId: A, name: "web", image: "nginx:1.27", state, status: "", createdAt: null }] });
const hostList = (...hosts: Host[]): Response => json({ version: 1, hosts });

type Call = { url: string; init: RequestInit; resolve: (response: Response) => void; reject: (reason: unknown) => void; settled: boolean };

/** `fetch` stubbed with one deferred per call, settled by URL — the oldest pending one, or call `index` to that URL. */
function stubFetch(): { calls: Call[]; to: (url: string) => Call[]; answer: (url: string, outcome: Response | Error, index?: number) => Promise<void> } {
  const calls: Call[] = [];
  const to = (url: string): Call[] => calls.filter((call) => call.url === url);
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string, init: RequestInit) => new Promise<Response>((resolve, reject) => calls.push({ url, init, resolve, reject, settled: false }))),
  );
  return {
    calls,
    to,
    async answer(url, outcome, index) {
      const call = index === undefined ? to(url).find((c) => !c.settled) : to(url)[index];
      if (call === undefined) throw new Error(`no pending fetch of ${url}`);
      call.settled = true;
      await act(async () => {
        if (outcome instanceof Error) call.reject(outcome);
        else call.resolve(outcome);
        await tick();
      });
    },
  };
}

function Capture({ onFleet }: { onFleet: (fleet: FleetSnapshot) => void }): null {
  onFleet(useFleet());
  return null;
}

function Probe({ hostId, onRender }: { hostId: string; onRender: (entry: FleetHost | undefined) => void }): React.JSX.Element {
  const entry = useFleetHost(hostId);
  onRender(entry);
  return <span data-testid={hostId}>{entry?.host.status}</span>;
}

type Mounted = ReturnType<typeof render> & { factory: ReturnType<typeof fakeClientFactory>; fleet: () => FleetSnapshot };

/** The provider under test, with `null` for "no URL". */
function mount(hosts: Host[], url: string | null = URL, extra?: React.ReactNode): Mounted {
  const factory = fakeClientFactory();
  let latest: FleetSnapshot = { hosts: [], overCap: 0 };
  const rendered = render(
    <FleetProvider hosts={hosts} centrifugoUrl={url ?? undefined} createClient={factory.createClient}>
      <Capture onFleet={(fleet) => (latest = fleet)} />
      {extra}
    </FleetProvider>,
  );
  return { ...rendered, factory, fleet: () => latest };
}

const sub = (client: FakeCentrifuge, hostId: string) => client.subOn(eventsChannel(hostId));
const join = (client: FakeCentrifuge, hostId: string, ctx: Record<string, unknown> = { wasRecovering: false }): void => act(() => sub(client, hostId).emit("subscribed", ctx));
const publish = (client: FakeCentrifuge, hostId: string, data: unknown): void => act(() => sub(client, hostId).emit("publication", { data }));
let seq = 0;
const dockerEvent = (hostId: string, action: DockerAction) => ({ version: 1, type: "docker_event", eventId: `e-${String((seq += 1))}`, hostId, containerId: A, containerName: "web", image: "nginx:1.27", action, timestamp: "2026-10-11T10:00:00Z" });
const stateOf = (entry: FleetHost | undefined): string | undefined => {
  const view = entry?.inventory?.view;
  return view?.kind === "list" ? view.containers[0]?.state : view?.kind;
};

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("FleetProvider", () => {
  // W01-P1 (AC1, AC2) — "one client serves N hosts" (design §6.2): twenty hosts, one client, one
  // subscription each, and nothing fetched before a join (nothing polls). No URL, or no hosts,
  // opens nothing. Unmounting stops in order, and a reconcile still in flight lands nowhere.
  it("W01-P1 — one client and one subscription per host for N = 20; no URL or no hosts opens nothing; a clean unmount", async () => {
    const fetches = stubFetch();
    const hosts = Array.from({ length: 20 }, (_, i) => makeHost(`host_${String(i + 1).padStart(2, "0")}`));
    const view = mount(hosts);
    const client = only(view.factory.clients);
    expect(view.factory.clients).toHaveLength(1);
    expect(client.subscriptions.map((s) => s.channel)).toEqual(hosts.map((h) => eventsChannel(h.hostId)));
    expect(client.connectCalls).toBe(1);
    expect(view.fleet().hosts.every((h) => h.live)).toBe(true);
    expect(fetches.calls, "nothing is fetched before a join").toEqual([]);

    const offline = mount(hosts, null);
    const empty = mount([], URL);
    expect([offline.factory.clients, empty.factory.clients], "no URL, or an empty fleet, opens no client").toEqual([[], []]);
    expect(offline.fleet().hosts.map((h) => h.live).includes(true)).toBe(false);
    expect(fetches.calls).toEqual([]);

    join(client, H1);
    const noise = [vi.spyOn(console, "error"), vi.spyOn(console, "warn")];
    const before = client.trace.length;
    view.unmount();
    expect(client.trace.slice(before)).toEqual([...hosts.flatMap(() => ["unsubscribe", "removeSubscription"]), "disconnect"]);
    await fetches.answer(inventoryOf(H1), containers("running"));
    await fetches.answer(LIST, hostList(...hosts));
    expect(fetches.calls, "nothing more after the unmount").toHaveLength(2);
    for (const spy of noise) expect(spy).not.toHaveBeenCalled();
  });

  // W01-P2 (AC1, AC4) — "each join triggers a REST reconcile" (D7): a join fetches its host's
  // inventory and asks for the status list; the list fetch is single-flight with exactly one
  // trailing run; a reconnect's N re-joins cost N inventory fetches and at most two list fetches;
  // every fetch is same-origin, uncached and time-bounded; once settled, nothing more is fetched.
  it("W01-P2 — each join fetches its inventory and a single-flight status list with one trailing fetch", async () => {
    const fetches = stubFetch();
    const view = mount([makeHost(H1), makeHost(H2)]);
    const client = only(view.factory.clients);

    join(client, H1);
    expect(fetches.calls.map((c) => c.url)).toEqual([inventoryOf(H1), LIST]);
    for (const { init } of fetches.calls) {
      expect([init.credentials, init.cache, init.signal instanceof AbortSignal]).toEqual(["same-origin", "no-store", true]);
    }
    join(client, H2);
    expect(fetches.calls.map((c) => c.url), "h2's inventory, and no second list fetch while one is in flight").toEqual([inventoryOf(H1), LIST, inventoryOf(H2)]);

    await fetches.answer(LIST, hostList(makeHost(H1, { status: "offline" }), makeHost(H2)));
    expect(view.fleet().hosts.map((h) => h.host.status), "the settled list updates useFleet()").toEqual(["offline", "online"]);
    expect(fetches.to(LIST), "exactly one trailing fetch, started after the join").toHaveLength(2);
    await fetches.answer(LIST, hostList(makeHost(H1, { status: "offline" }), makeHost(H2)));
    await fetches.answer(inventoryOf(H1), containers("running"));
    await fetches.answer(inventoryOf(H2), containers("exited"));
    expect(view.fleet().hosts.map((h) => stateOf(h))).toEqual(["running", "exited"]);
    expect(fetches.calls).toHaveLength(4);

    // The drop script (W10 F1-F3): the SDK re-joins every subscription after the socket returns.
    // H1 stays offline, so no `L1-M4-W05` D5 recovery fetch joins the count (W05-H1 covers that).
    act(() => {
      client.emit("connecting", { code: 1, reason: "transport closed" });
      client.emit("connected", { client: "c-2", transport: "websocket" });
    });
    join(client, H1, { wasRecovering: true, recovered: true });
    join(client, H2, { wasRecovering: true, recovered: true });
    expect(fetches.calls.slice(4).filter((c) => c.url !== LIST).map((c) => c.url)).toEqual([inventoryOf(H1), inventoryOf(H2)]);
    await fetches.answer(LIST, hostList(makeHost(H1, { status: "offline" }), makeHost(H2)));
    await fetches.answer(LIST, hostList(makeHost(H1, { status: "offline" }), makeHost(H2)));
    await fetches.answer(inventoryOf(H1), containers("running"));
    await fetches.answer(inventoryOf(H2), containers("running"));
    expect(fetches.to(LIST).length - 2, "a reconnect costs at most two list fetches").toBeLessThanOrEqual(2);
    expect(fetches.calls.every((c) => c.settled), "settling everything leaves no further fetch").toBe(true);
    await act(tick);
    expect(fetches.calls).toHaveLength(8);
  });

  // W01-P3 (AC5) — invariant 9, two hosts and one misbehaving (`L1_DESIGN.md:349`): h2's
  // reconcile hangs and then fails while its subscription floods envelopes and events for a
  // container id h1 also lists. h1 is neither delayed nor altered: its reconcile renders, its
  // events apply, and its `FleetHost` changes only on its own inputs.
  it("W01-P3 — a hanging, failing, flooding host leaves the other host's status and inventory untouched", async () => {
    const fetches = stubFetch();
    const seen: (FleetHost | undefined)[] = [];
    const view = mount([makeHost(H1), makeHost(H2)], URL, <Probe hostId={H1} onRender={(entry) => seen.push(entry)} />);
    const client = only(view.factory.clients);

    join(client, H2);
    join(client, H1);
    const flood = (n: number): void => {
      for (let i = 0; i < n; i += 1) {
        publish(client, H2, hostStatusData(H2, i % 2 === 0 ? "offline" : "degraded", ["heartbeat_late"]));
        publish(client, H2, dockerEvent(H2, i % 2 === 0 ? "stop" : "start"));
      }
    };
    flood(50);
    await fetches.answer(inventoryOf(H1), containers("running"));
    expect(stateOf(seen.at(-1)), "h1's reconcile renders while h2's hangs").toBe("running");
    const settledEntry = seen.at(-1);
    const renders = seen.length;

    flood(50);
    join(client, H2, { wasRecovering: true });
    await fetches.answer(inventoryOf(H2), new TypeError("Failed to fetch"), 1);
    expect(seen.at(-1), "h2's flood and failure never touch h1's entry").toBe(settledEntry);
    expect(seen).toHaveLength(renders);
    expect(view.fleet().hosts[1]?.inventory, "h2 knows nothing yet").toBeNull();
    expect(view.fleet().hosts[1]?.host.status).toBe("degraded");

    publish(client, H1, dockerEvent(H1, "stop"));
    expect(stateOf(seen.at(-1)), "h1's own event applies at once").toBe("exited");
    expect(seen.at(-1)?.host.status).toBe("online");
  });

  // W01-P4 (AC1, AC3) — "a host_status envelope updates the provider's state for that host only",
  // through the hooks: h2's probe re-renders to the new status; h1's renders no further time and
  // keeps its identical object.
  it("W01-P4 — a host_status on h2 re-renders h2's hook only", () => {
    stubFetch();
    const renders: Record<string, (FleetHost | undefined)[]> = { [H1]: [], [H2]: [] };
    const view = mount(
      [makeHost(H1), makeHost(H2)],
      URL,
      <>
        <Probe hostId={H1} onRender={(entry) => renders[H1]?.push(entry)} />
        <Probe hostId={H2} onRender={(entry) => renders[H2]?.push(entry)} />
      </>,
    );
    const client = only(view.factory.clients);
    const h1Before = renders[H1]?.slice();

    publish(client, H2, hostStatusData(H2, "offline", ["heartbeat_expired"]));
    expect(view.getByTestId(H2).textContent).toBe("offline");
    expect(renders[H2]?.at(-1)?.host.reasons).toEqual(["heartbeat_expired"]);
    expect(renders[H1], "h1's probe renders no further time").toEqual(h1Before);
    expect(view.fleet().hosts[0], "and h1's object is identical").toBe(renders[H1]?.at(-1));
    expect(view.getByTestId(H1).textContent).toBe("online");
  });

  // W01-P5 (AC7) — membership follows the registry (D5, D6): a new `hosts` prop subscribes and
  // removes on the same client; a server-ended subscription asks for one list fetch, which drops a
  // delisted host and never resubscribes one the list still returns — only a new prop does.
  it("W01-P5 — hosts props and list reconciles add and remove hosts on one client; an ended host is never resubscribed by a list", async () => {
    const fetches = stubFetch();
    const H3 = "host_03";
    const factory = fakeClientFactory();
    let fleet: FleetSnapshot = { hosts: [], overCap: 0 };
    const tree = (hosts: Host[]): React.JSX.Element => (
      <FleetProvider hosts={hosts} centrifugoUrl={URL} createClient={factory.createClient}>
        <Capture onFleet={(next) => (fleet = next)} />
      </FleetProvider>
    );
    const view = render(tree([makeHost(H1), makeHost(H2)]));
    const client = only(factory.clients);
    const channels = (hostId: string) => client.subscriptions.filter((s) => s.channel === eventsChannel(hostId));

    view.rerender(tree([makeHost(H1), makeHost(H3)]));
    expect(factory.clients).toHaveLength(1);
    expect(channels(H3)).toHaveLength(1);
    expect(channels(H2)[0]?.unsubscribeCalls, "h2's subscription is removed").toBe(1);
    expect(fleet.hosts.map((h) => h.host.hostId)).toEqual([H1, H3]);

    act(() => sub(client, H3).emit("unsubscribed", { code: 403, reason: "permission denied" }));
    expect(fetches.calls.map((c) => c.url), "a server-ended subscription triggers exactly one list fetch").toEqual([LIST]);
    await fetches.answer(LIST, hostList(makeHost(H1)));
    expect(fleet.hosts.map((h) => h.host.hostId), "a delisted host leaves the fleet").toEqual([H1]);
    expect(channels(H3), "with no subscription left").toHaveLength(1);

    view.rerender(tree([makeHost(H1), makeHost(H3)]));
    expect(channels(H3)).toHaveLength(2);
    act(() => sub(client, H3).emit("unsubscribed", { code: 403, reason: "permission denied" }));
    await fetches.answer(LIST, hostList(makeHost(H1), makeHost(H3)));
    expect(fleet.hosts.map((h) => [h.host.hostId, h.live]), "a listed ended host stays, not live").toEqual([
      [H1, true],
      [H3, false],
    ]);
    expect(channels(H3), "and is not resubscribed by the list").toHaveLength(2);

    view.rerender(tree([makeHost(H1), makeHost(H3)]));
    expect(channels(H3), "a new hosts prop resubscribes it once").toHaveLength(3);
    expect(fetches.calls).toHaveLength(2);
  });
});
