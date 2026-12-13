import { describe, expect, it } from "vitest";

import type { ContainerView } from "@/features/containers/view";
import type { Container } from "@/lib/api/types";
import type { DockerAction, DockerEvent, HostStatusReasonType, HostStatusValueType } from "@/types/envelopes";

import { hostStatusData, makeHost } from "./fixtures";
import { FleetStore, recoveredHosts } from "./fleetStore";

const A = "a".repeat(64);
const box = (state: Container["state"], containerId = A): Container => ({ containerId, name: "web", image: "nginx:1.27", state, status: "", createdAt: null });
const list = (...containers: Container[]): ContainerView => ({ kind: "list", containers });
const event = (hostId: string, action: DockerAction, eventId: string, containerId = A): DockerEvent => ({
  version: 1,
  type: "docker_event",
  eventId,
  hostId,
  containerId,
  containerName: "web",
  image: "nginx:1.27",
  action,
  timestamp: "2026-10-11T10:00:00Z",
});
const stateOf = (store: FleetStore, hostId: string): string | undefined => {
  const view = store.host(hostId)?.inventory?.view;
  return view?.kind === "list" ? view.containers.find((c) => c.containerId === A)?.state : view?.kind;
};
const ids = (store: FleetStore): string[] => store.get().hosts.map((h) => h.host.hostId);

/** Load a known list into `hostId` through a join's reconcile. */
function loaded(store: FleetStore, hostId: string, view: ContainerView): void {
  store.endInventoryReconcile(hostId, store.beginInventoryReconcile(hostId), view);
}

describe("FleetStore", () => {
  // W01-F1 (AC3) — the Done-when's "a host_status updates that host only" at the store: the other
  // host keeps its identical object (so its hook does not re-render), an identical repeat changes
  // nothing, and a non-member or a payload naming another host is refused (D10).
  it("W01-F1 — a host_status changes that host's six fields only", () => {
    const store = new FleetStore([makeHost("h1"), makeHost("h2", { name: "Second" })], { streaming: true });
    const h1 = store.host("h1");
    let notified = 0;
    store.subscribe(() => (notified += 1));

    expect(store.applyStatus("h2", hostStatusData("h2", "degraded", ["clock_skew"]))).toBe(true);
    expect(store.host("h2")?.host).toEqual(makeHost("h2", { name: "Second", status: "degraded", reasons: ["clock_skew"] }));
    expect(store.host("h1")).toBe(h1);
    expect(store.get().hosts[0]).toBe(h1);
    expect(notified).toBe(1);

    const snapshot = store.get();
    expect(store.applyStatus("h2", hostStatusData("h2", "degraded", ["clock_skew"]))).toBe(true);
    expect(store.applyStatus("h3", hostStatusData("h3", "offline")), "a non-member").toBe(false);
    expect(store.applyStatus("h1", hostStatusData("h2", "offline")), "a payload naming another host").toBe(false);
    expect(store.get(), "an identical repeat and the refusals change nothing").toBe(snapshot);
    expect(notified).toBe(1);
  });

  // W01-F2 (AC3, AC5) — invariant 9's browser key: two hosts list the same container id and see
  // the same `eventId`, and neither host's inventory moves on the other's event.
  it("W01-F2 — inventory is host-scoped across shared container ids and eventIds", () => {
    const store = new FleetStore([makeHost("h1"), makeHost("h2")], { streaming: true });
    loaded(store, "h1", list(box("running")));
    loaded(store, "h2", list(box("running")));
    const h2 = store.host("h2");

    expect(store.applyEvent("h1", event("h1", "stop", "e1"))).toBe(true);
    expect([stateOf(store, "h1"), stateOf(store, "h2")]).toEqual(["exited", "running"]);
    expect(store.host("h2")).toBe(h2);
    expect(store.applyEvent("h2", event("h2", "stop", "e1")), "the same eventId applies once per host").toBe(true);
    expect(store.applyEvent("h1", event("h1", "start", "e1")), "and only once").toBe(false);
    expect(stateOf(store, "h2")).toBe("exited");
    expect(store.applyEvent("h1", event("h2", "start", "e9")), "a payload naming h2 on h1 is rejected").toBe(false);
    expect(store.applyEvent("h3", event("h3", "start", "e9")), "a non-member").toBe(false);
    expect(stateOf(store, "h1")).toBe("exited");
  });

  // W01-F3 (AC4, AC7) — D7's status reconcile: envelopes accepted mid-flight are replayed over the
  // list; a stale or failed fetch changes nothing; the list's membership is adopted; an ended host
  // stays ended across a reconcile, and only a new `hosts` prop clears it (D5).
  it("W01-F3 — a status reconcile replays mid-flight envelopes, adopts membership, and ignores stale or failed answers", () => {
    const store = new FleetStore([makeHost("h1"), makeHost("h2")], { streaming: true });
    const stale = store.beginStatusReconcile();
    const ticket = store.beginStatusReconcile();
    store.applyStatus("h1", hostStatusData("h1", "offline"));
    const snapshot = store.get();
    store.endStatusReconcile(stale, [makeHost("h1")]);
    expect(store.get(), "a stale ticket is ignored").toBe(snapshot);

    store.endStatusReconcile(ticket, [makeHost("h1", { name: "Renamed" }), makeHost("h3", { status: "unknown" })]);
    expect(ids(store)).toEqual(["h1", "h3"]);
    expect(store.host("h1")?.host.status, "the mid-flight envelope is replayed over the list").toBe("offline");
    expect(store.host("h1")?.host.name).toBe("Renamed");
    expect(store.host("h3")).toMatchObject({ inventory: null, live: true, host: { status: "unknown" } });

    const failed = store.beginStatusReconcile();
    const before = store.get();
    store.endStatusReconcile(failed, null);
    expect(store.get(), "a failed fetch changes nothing").toBe(before);

    store.markEnded("h1");
    store.endStatusReconcile(store.beginStatusReconcile(), [makeHost("h1"), makeHost("h3")]);
    expect(store.host("h1")?.live, "ended survives a reconcile").toBe(false);
    expect(store.channelHosts()).toEqual(["h3"]);
    store.adoptHosts([makeHost("h1"), makeHost("h3")]);
    expect(store.host("h1")?.live, "a new hosts prop clears it").toBe(true);
  });

  // W01-F4 (AC4, AC6) — D11: `inventory` is null until something is known; a page-load seed fills
  // an unknown or outage view but never replaces a known one; a join's reconcile replays in-flight
  // events, and `cancel()` supersedes every ticket so a late answer lands nowhere.
  it("W01-F4 — inventory is null until known; seeds fill only unknown views; reconcile replays; cancel supersedes", () => {
    const store = new FleetStore([makeHost("h1"), makeHost("h2")], { streaming: true });
    expect(store.host("h1")?.inventory).toBeNull();
    store.endInventoryReconcile("h1", store.beginInventoryReconcile("h1"), null);
    expect(store.host("h1")?.inventory, "a failed first reconcile keeps it null").toBeNull();
    expect(store.beginInventoryReconcile("h9"), "a non-member").toBe(0);

    const degraded: ContainerView = { kind: "degraded", hostId: "h1" };
    store.seedInventory("h1", degraded);
    expect(stateOf(store, "h1"), "a seed over not-loaded replaces").toBe("degraded");
    store.seedInventory("h1", list(box("running")));
    expect(stateOf(store, "h1"), "a seed over degraded replaces").toBe("running");
    store.seedInventory("h1", list(box("exited")));
    expect(stateOf(store, "h1"), "a seed over a known list is ignored").toBe("running");

    const ticket = store.beginInventoryReconcile("h1");
    store.applyEvent("h1", event("h1", "stop", "e1"));
    store.endInventoryReconcile("h1", ticket, list(box("running"), box("running", "b".repeat(64))));
    expect(stateOf(store, "h1"), "the in-flight stop is replayed over the snapshot").toBe("exited");

    const inventory = store.beginInventoryReconcile("h1");
    const status = store.beginStatusReconcile();
    store.cancel();
    const snapshot = store.get();
    store.endInventoryReconcile("h1", inventory, { kind: "empty" });
    store.endStatusReconcile(status, []);
    expect(store.get(), "after cancel() no answer lands").toBe(snapshot);
  });

  // W01-F5 (AC7) — D8's overflow policy: past the channel cap a host keeps its REST status with
  // `live: false`, counted in `overCap`; an ended host frees its slot; not streaming, nothing is live.
  it("W01-F5 — the channel cap: the first maxChannels hosts are live, the rest are counted in overCap", () => {
    const hosts = [makeHost("h1"), makeHost("h2"), makeHost("h3", { status: "offline" })];
    const store = new FleetStore(hosts, { streaming: true, maxChannels: 2 });
    expect(store.channelHosts()).toEqual(["h1", "h2"]);
    expect(store.get().hosts.map((h) => h.live)).toEqual([true, true, false]);
    expect(store.get().overCap).toBe(1);
    expect(store.host("h3")?.host.status, "over the cap it keeps its REST status").toBe("offline");

    store.markEnded("h1");
    expect(store.channelHosts()).toEqual(["h2", "h3"]);
    expect(store.get().hosts.map((h) => h.live)).toEqual([false, true, true]);
    expect(store.get().overCap).toBe(0);

    const idle = new FleetStore(hosts, { streaming: false });
    expect(idle.get().hosts.some((h) => h.live)).toBe(false);
  });

  // W05-F1 (AC5; `L1-M4-W05` D5) — which transitions re-reconcile an inventory: into `online`, or
  // out of `offline`, by envelope or by list. In every row h2 stays put (only h1 may recover), and
  // the list arm adds a new member h3, which never does — its join reconciles it.
  it("W05-F1 — recoveredHosts names hosts that moved into online or out of offline, per host, never a new member", () => {
    const LATER = "2026-10-11T10:00:05.000Z";
    const rows: { from: HostStatusValueType; to: HostStatusValueType; reasons?: HostStatusReasonType[]; recovered: boolean }[] = [
      { from: "offline", to: "online", recovered: true },
      { from: "degraded", to: "online", recovered: true },
      { from: "unknown", to: "online", recovered: true },
      { from: "offline", to: "degraded", reasons: ["clock_skew"], recovered: true },
      { from: "offline", to: "unknown", recovered: true },
      { from: "online", to: "online", recovered: false },
      { from: "degraded", to: "degraded", reasons: ["heartbeat_late"], recovered: false },
      { from: "online", to: "degraded", reasons: ["heartbeat_late"], recovered: false },
      { from: "degraded", to: "offline", recovered: false },
      { from: "online", to: "offline", recovered: false },
    ];
    for (const row of rows) {
      const name = `${row.from} → ${row.to}`;
      const expected = row.recovered ? ["h1"] : [];
      const start = (): FleetStore => new FleetStore([makeHost("h1", { status: row.from }), makeHost("h2", { status: row.from })], { streaming: true });

      const byEnvelope = start();
      const before = byEnvelope.get();
      byEnvelope.applyStatus("h1", { ...hostStatusData("h1", row.to, row.reasons), lastSeenAt: LATER });
      expect(byEnvelope.get(), `${name}: the envelope changed h1`).not.toBe(before);
      expect(recoveredHosts(before, byEnvelope.get()), `${name}, by envelope`).toEqual(expected);

      const byList = start();
      const listed = byList.get();
      byList.endStatusReconcile(byList.beginStatusReconcile(), [makeHost("h1", { status: row.to, reasons: row.reasons ?? [], lastSeenAt: LATER }), makeHost("h2", { status: row.from }), makeHost("h3")]);
      expect(recoveredHosts(listed, byList.get()), `${name}, by list`).toEqual(expected);
    }

    const both = new FleetStore([makeHost("h1", { status: "offline" }), makeHost("h2", { status: "unknown" })], { streaming: true });
    const before = both.get();
    both.endStatusReconcile(both.beginStatusReconcile(), [makeHost("h2"), makeHost("h1")]);
    expect(recoveredHosts(before, both.get()), "order follows the after snapshot").toEqual(["h2", "h1"]);
  });
});
