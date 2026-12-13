import { describe, expect, it } from "vitest";

import type { Container } from "@/lib/api/types";
import type { DockerAction, DockerEvent } from "@/types/envelopes";

import type { ContainerView } from "../containers/view";
import { LiveContainerStore, PENDING_EVENTS_MAX, SEEN_EVENT_IDS_MAX, applyEvent, lookupContainer } from "./liveInventory";

const HOST = "host_01";
const A = "a".repeat(64);
const B = "b".repeat(64);
const C = "c".repeat(64);

const box = (containerId: string, overrides: Partial<Container> = {}): Container => ({
  containerId,
  name: `svc-${containerId.charAt(0)}`,
  image: "nginx:1.27",
  state: "running",
  status: "Up 3 hours",
  createdAt: "2026-09-17T10:00:00Z",
  ...overrides,
});

let seq = 0;
const ev = (action: DockerAction, containerId: string, overrides: Partial<DockerEvent> = {}): DockerEvent => ({
  version: 1,
  type: "docker_event",
  eventId: `e${String((seq += 1))}`,
  hostId: HOST,
  containerId,
  containerName: `svc-${containerId.charAt(0)}`,
  image: "redis:7",
  action,
  timestamp: "2026-09-24T10:00:00Z",
  ...overrides,
});

/** Deep-frozen, so any in-place mutation by `applyEvent` throws in strict mode. */
const frozen = (view: ContainerView): ContainerView => {
  if (view.kind === "list") view.containers.forEach((c) => Object.freeze(c));
  if (view.kind === "list") Object.freeze(view.containers);
  return Object.freeze(view);
};
const list = (...containers: Container[]): ContainerView => ({ kind: "list", containers });
const containersOf = (view: ContainerView): Container[] => (view.kind === "list" ? view.containers : []);
const stateOf = (store: LiveContainerStore, id: string): string | undefined => containersOf(store.get().view).find((c) => c.containerId === id)?.state;

describe("applyEvent", () => {
  // W11-L1 (AC2) — §6.3's table, one row per line, each on a frozen input: the seven actions
  // derive state (the event carries none, D10), every state set blanks Docker's now-stale status
  // text, a no-op returns the same object (what keeps useSyncExternalStore from re-rendering), and
  // an inventory that is not a known list is never touched.
  it("W11-L1 — applies the seven actions per the table, purely, returning the same object on a no-op", () => {
    const running = () => frozen(list(box(A)));
    const exitedView = () => frozen(list(box(A, { state: "exited", status: "Exited (0) 1 minute ago" })));
    const rows: { why: string; view: ContainerView; event: DockerEvent; expected: ContainerView | "same" }[] = [
      { why: "stop", view: running(), event: ev("stop", A), expected: list(box(A, { state: "exited", status: "" })) },
      { why: "die", view: running(), event: ev("die", A), expected: list(box(A, { state: "exited", status: "" })) },
      { why: "start", view: exitedView(), event: ev("start", A), expected: list(box(A, { state: "running", status: "" })) },
      { why: "restart", view: exitedView(), event: ev("restart", A), expected: list(box(A, { state: "running", status: "" })) },
      { why: "a state already set with a blank status", view: frozen(list(box(A, { status: "" }))), event: ev("start", A), expected: "same" },
      { why: "rename keeps the state", view: running(), event: ev("rename", A, { containerName: "web-2" }), expected: list(box(A, { name: "web-2" })) },
      { why: "rename to the same name", view: running(), event: ev("rename", A), expected: "same" },
      { why: "destroy one of two", view: frozen(list(box(A), box(B))), event: ev("destroy", A), expected: list(box(B)) },
      { why: "destroy the last", view: running(), event: ev("destroy", A), expected: { kind: "empty" } },
      { why: "destroy an unknown id", view: running(), event: ev("destroy", B), expected: "same" },
      { why: "create a new id", view: running(), event: ev("create", B), expected: list({ containerId: B, name: "svc-b", image: "redis:7", state: "created", status: "", createdAt: null }, box(A)) },
      { why: "create an existing id", view: running(), event: ev("create", A), expected: "same" },
      { why: "start an unknown id", view: running(), event: ev("start", C), expected: list({ containerId: C, name: "svc-c", image: "redis:7", state: "running", status: "", createdAt: null }, box(A)) },
      { why: "rename an unknown id", view: running(), event: ev("rename", C), expected: list({ containerId: C, name: "svc-c", image: "redis:7", state: "unknown", status: "", createdAt: null }, box(A)) },
      { why: "empty + create", view: frozen({ kind: "empty" }), event: ev("create", A), expected: list({ containerId: A, name: "svc-a", image: "redis:7", state: "created", status: "", createdAt: null }) },
      { why: "degraded", view: frozen({ kind: "degraded", hostId: HOST }), event: ev("start", A), expected: "same" },
      { why: "error", view: frozen({ kind: "error", code: "bad_gateway" }), event: ev("create", A), expected: "same" },
      { why: "not_found", view: frozen({ kind: "not_found" }), event: ev("destroy", A), expected: "same" },
    ];
    for (const row of rows) {
      const result = applyEvent(row.view, row.event);
      if (row.expected === "same") expect(result, row.why).toBe(row.view);
      else expect(result, row.why).toEqual(row.expected);
    }
  });
});

describe("LiveContainerStore", () => {
  // W11-L2 (AC1, AC2) — "a duplicated event_id causes no double-apply": an old duplicate never
  // regresses a newer state, including after a reconcile, and the ledger is a bounded FIFO
  // (invariant 5) — past SEEN_EVENT_IDS_MAX the oldest id is forgotten, the newest still held.
  it("W11-L2 — applies an eventId at most once, ignores other hosts, and bounds the ledger", () => {
    const store = new LiveContainerStore(HOST, list(box(A)));
    const die = ev("die", A);
    expect(store.apply(die)).toBe(true);
    expect(store.apply(ev("start", A))).toBe(true);
    expect(store.apply(die), "a redelivered die").toBe(false);
    expect(stateOf(store, A)).toBe("running");

    const before = store.get();
    expect(store.apply(ev("stop", A, { hostId: "host_02" })), "another host's event").toBe(false);
    expect(store.get()).toBe(before);

    const t = store.beginReconcile();
    store.endReconcile(t, list(box(A, { state: "exited", status: "Exited (0) now" })));
    expect(store.apply(die), "still a duplicate after a reconcile").toBe(false);
    expect(stateOf(store, A)).toBe("exited");

    const ids = Array.from({ length: SEEN_EVENT_IDS_MAX + 1 }, (_, i) => `ledger-${String(i)}`);
    for (const eventId of ids) expect(store.apply(ev("rename", A, { eventId, containerName: "svc-a" }))).toBe(true);
    expect(store.apply(ev("rename", A, { eventId: ids[0] })), "the oldest id was evicted").toBe(true);
    expect(store.apply(ev("rename", A, { eventId: ids[SEEN_EVENT_IDS_MAX] })), "the newest is still held").toBe(false);
  });

  // W11-L3 (AC3, AC5) — D16: a snapshot replaces the view and the events accepted while its fetch
  // was in flight are replayed over it in arrival order; a failed, superseded or cancelled fetch
  // changes nothing; the in-flight queue is a bounded drop-oldest FIFO; and `lookupContainer`
  // distinguishes "left the inventory" (null) from "never known" (undefined), which is what the
  // container page reads.
  it("W11-L3 — reconcile merges snapshot + in-flight replay, ignores failed/stale tickets, and lookup tells gone from unknown", () => {
    // (a) replay over the snapshot, in §6.3 order
    const store = new LiveContainerStore(HOST, list(box(A)));
    const t1 = store.beginReconcile();
    store.apply(ev("die", A));
    expect(stateOf(store, A), "applied immediately, not held for the fetch").toBe("exited");
    store.apply(ev("create", B));
    store.endReconcile(t1, list(box(A), box(C, { state: "exited" })));
    expect(containersOf(store.get().view).map((c) => [c.containerId, c.state])).toEqual([
      [B, "created"],
      [A, "exited"],
      [C, "exited"],
    ]);

    // (b) a failed fetch: view unchanged, pending cleared
    const t2 = store.beginReconcile();
    store.apply(ev("start", A));
    const beforeFailure = store.get();
    store.endReconcile(t2, null);
    expect(store.get()).toBe(beforeFailure);
    const t3 = store.beginReconcile();
    store.endReconcile(t3, list(box(A, { state: "exited" })));
    expect(stateOf(store, A), "the failed round's events are not replayed later").toBe("exited");

    // (c) a superseded ticket is ignored; (d) so is one after cancel
    const old = store.beginReconcile();
    const latest = store.beginReconcile();
    store.endReconcile(old, list(box(B)));
    expect(stateOf(store, A)).toBe("exited");
    store.endReconcile(latest, list(box(A, { state: "running" })));
    expect(stateOf(store, A)).toBe("running");
    const cancelled = store.beginReconcile();
    store.cancelReconcile();
    store.endReconcile(cancelled, list(box(B)));
    expect(stateOf(store, A)).toBe("running");

    // (e) a degraded SSR view recovers; a degraded snapshot is taken as-is, with no replay
    const degraded = new LiveContainerStore(HOST, { kind: "degraded", hostId: HOST });
    const t4 = degraded.beginReconcile();
    degraded.apply(ev("stop", A));
    expect(degraded.get().view.kind, "an event cannot build a list out of an unknown inventory").toBe("degraded");
    degraded.endReconcile(t4, list(box(A)));
    expect(stateOf(degraded, A), "the in-flight stop is replayed over the recovered list").toBe("exited");
    const t5 = degraded.beginReconcile();
    degraded.apply(ev("start", A));
    degraded.endReconcile(t5, { kind: "degraded", hostId: HOST });
    expect(degraded.get().view).toEqual({ kind: "degraded", hostId: HOST });

    // (f) lookupContainer
    const lookups = new LiveContainerStore(HOST, list(box(A), box(B), box(C)));
    lookups.apply(ev("destroy", B));
    const t6 = lookups.beginReconcile();
    lookups.endReconcile(t6, list(box(A)));
    expect(lookupContainer(lookups.get(), A)).toEqual(box(A));
    expect(lookupContainer(lookups.get(), B), "destroyed").toBeNull();
    expect(lookupContainer(lookups.get(), C), "dropped by a snapshot").toBeNull();
    expect(lookupContainer(lookups.get(), "d".repeat(64)), "never seen").toBeUndefined();
    expect(lookupContainer(degraded.get(), A), "view not known").toBeUndefined();
    expect(lookupContainer(null, A), "no provider").toBeUndefined();

    // (g) more than PENDING_EVENTS_MAX in flight: the oldest is dropped, the newest replayed
    const flood = new LiveContainerStore(HOST, list(box(A)));
    const t7 = flood.beginReconcile();
    flood.apply(ev("stop", A));
    for (let i = 1; i <= PENDING_EVENTS_MAX; i += 1) flood.apply(ev("rename", C, { containerName: `n${String(i)}` }));
    flood.endReconcile(t7, list(box(A)));
    expect(stateOf(flood, A), "the oldest in-flight event fell off the bounded queue").toBe("running");
    expect(containersOf(flood.get().view).find((c) => c.containerId === C)?.name).toBe(`n${String(PENDING_EVENTS_MAX)}`);

    // G1: one snapshot object until something changes
    const same = flood.get();
    expect(flood.get()).toBe(same);
    flood.apply(ev("rename", C, { containerName: `n${String(PENDING_EVENTS_MAX)}` }));
    expect(flood.get(), "a no-op event keeps the snapshot").toBe(same);
    flood.apply(ev("stop", A));
    expect(flood.get()).not.toBe(same);
  });
});
