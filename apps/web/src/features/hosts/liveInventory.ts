import type { Container, ContainerState } from "@/lib/api/types";
import type { DockerAction, DockerEvent } from "@/types/envelopes";

import type { ContainerView } from "../containers/view";

/**
 * The live container inventory for one host (`MVP-M4-W11`): the server-rendered list, kept current
 * from `events:<hostId>` and reconciled against the containers relay on every join.
 *
 * **This module deliberately carries no `"use client"` directive** — the `view.ts` rule: it is
 * pure (no React, no DOM, no timer), so the server and the tests can call it. The hook that drives
 * it lives in `LiveContainers.tsx`; the names differ on purpose, because this Windows checkout
 * resolves `./LiveContainers` to a `.ts` before a `.tsx` case-insensitively (spec G8).
 *
 * The event carries no state, status text or exit code (`telemetry.proto:72-84`), so the state is
 * **derived** from the action (D10) and every state an event sets blanks Docker's status text —
 * the next reconcile restores it. Arrival order is the order; timestamps are not compared (R6).
 *
 * Invariant 5: the three FIFO sets below are the store's only growth, each bounded at the
 * `events` namespace's `history_size`, so a full recovery cannot outrun the ledger (D15).
 */

export const SEEN_EVENT_IDS_MAX = 1_000;
export const PENDING_EVENTS_MAX = 1_000;
export const REMOVED_IDS_MAX = 1_000;

/** D10. A state to set, `"keep"` (state untouched), or `"remove"`. */
export const ACTION_EFFECT: Readonly<Record<DockerAction, ContainerState | "keep" | "remove">> = {
  create: "created",
  start: "running",
  restart: "running",
  stop: "exited",
  die: "exited",
  rename: "keep",
  destroy: "remove",
};

type KnownView = Extract<ContainerView, { kind: "list" } | { kind: "empty" }>;

/** "Known" = the inventory is a fact (a list, possibly empty), not an outage or an error. */
export const isKnown = (view: ContainerView): view is KnownView => view.kind === "list" || view.kind === "empty";

const listOf = (containers: Container[]): KnownView => (containers.length === 0 ? { kind: "empty" } : { kind: "list", containers });

/** Pure. Returns the **same** object when nothing changes (spec §6.3's table). */
export function applyEvent(view: ContainerView, event: DockerEvent): ContainerView {
  if (!isKnown(view)) {
    return view;
  }
  const containers = view.kind === "list" ? view.containers : [];
  const effect = ACTION_EFFECT[event.action];
  const index = containers.findIndex((c) => c.containerId === event.containerId);
  const existing = containers[index];

  if (effect === "remove") {
    return existing === undefined ? view : listOf(containers.filter((_, i) => i !== index));
  }
  if (existing === undefined) {
    // An event for a container the view never listed (born between the server render and the join,
    // or while the socket was down): add it from what the event carries.
    const added: Container = {
      containerId: event.containerId,
      name: event.containerName,
      image: event.image,
      state: effect === "keep" ? "unknown" : effect,
      status: "",
      createdAt: null,
    };
    return listOf([added, ...containers]);
  }

  if (event.action === "create") {
    // Already listed: a replayed or late `create` must not regress a newer state (D16).
    return view;
  }
  let next: Container;
  if (effect === "keep") {
    if (existing.name === event.containerName) return view;
    next = { ...existing, name: event.containerName };
  } else {
    if (existing.state === effect && existing.status === "") return view;
    next = { ...existing, state: effect, status: "" };
  }
  return listOf(containers.map((c, i) => (i === index ? next : c)));
}

export type LiveSnapshot = { view: ContainerView; removed: ReadonlySet<string> };

/** Insert `value` as the newest member of a FIFO set, evicting the oldest past `max`. */
function remember(set: Set<string>, value: string, max: number): void {
  set.delete(value);
  set.add(value);
  while (set.size > max) {
    const oldest = set.values().next();
    if (oldest.done === true) break;
    set.delete(oldest.value);
  }
}

const idsOf = (view: KnownView): Set<string> => new Set(view.kind === "list" ? view.containers.map((c) => c.containerId) : []);

/**
 * The external store `useSyncExternalStore` reads. `get` and `subscribe` are arrow properties so
 * their identities are stable, and `get` returns the same snapshot until something changes (G1).
 */
export class LiveContainerStore {
  private readonly hostId: string;
  private view: ContainerView;
  private lastServerView: ContainerView;
  private snapshot: LiveSnapshot;
  private readonly removed = new Set<string>();
  private readonly seen = new Set<string>();
  private readonly listeners = new Set<() => void>();
  private pending: DockerEvent[] = [];
  private reconciling = false;
  private ticket = 0;

  constructor(hostId: string, initial: ContainerView) {
    this.hostId = hostId;
    this.view = initial;
    this.lastServerView = initial;
    this.snapshot = { view: initial, removed: new Set() };
  }

  readonly get = (): LiveSnapshot => this.snapshot;

  readonly subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  /** `false` = another host, or an `eventId` already seen (the dedupe ledger, D15). */
  apply(event: DockerEvent): boolean {
    if (event.hostId !== this.hostId || this.seen.has(event.eventId)) {
      return false;
    }
    remember(this.seen, event.eventId, SEEN_EVENT_IDS_MAX);
    if (this.reconciling) {
      this.pending.push(event);
      if (this.pending.length > PENDING_EVENTS_MAX) this.pending.shift();
    }
    this.setView(applyEvent(this.view, event));
    return true;
  }

  /** A new server-rendered `view` prop. No-op for the identity it already holds; never replayed over. */
  replace(view: ContainerView): void {
    if (view === this.lastServerView) return;
    this.lastServerView = view;
    this.setView(view);
  }

  /** A relay fetch is starting. Events accepted from now on are replayed over its snapshot (D16). */
  beginReconcile(): number {
    this.ticket += 1;
    if (!this.reconciling) {
      this.pending = [];
      this.reconciling = true;
    }
    return this.ticket;
  }

  /** `null` = the fetch failed: view unchanged. A stale ticket is ignored. */
  endReconcile(ticket: number, snapshot: ContainerView | null): void {
    if (ticket !== this.ticket) return;
    this.reconciling = false;
    const replay = this.pending;
    this.pending = [];
    if (snapshot === null) return;
    this.setView(isKnown(snapshot) ? replay.reduce(applyEvent, snapshot) : snapshot);
  }

  /** The stream stopped: any fetch still in flight is superseded. */
  cancelReconcile(): void {
    this.ticket += 1;
    this.reconciling = false;
    this.pending = [];
  }

  private setView(next: ContainerView): void {
    if (next === this.view) return;
    const before = this.view;
    if (isKnown(before) && isKnown(next)) {
      const now = idsOf(next);
      for (const id of idsOf(before)) {
        if (!now.has(id)) remember(this.removed, id, REMOVED_IDS_MAX);
      }
      for (const id of now) this.removed.delete(id);
    }
    this.view = next;
    this.snapshot = { view: next, removed: new Set(this.removed) };
    this.listeners.forEach((listener) => {
      listener();
    });
  }
}

/** `undefined` = the live view knows nothing (keep the prop); `null` = it left the inventory. */
export function lookupContainer(s: LiveSnapshot | null, containerId: string): Container | null | undefined {
  if (s === null || !isKnown(s.view)) {
    return undefined;
  }
  const found = s.view.kind === "list" ? s.view.containers.find((c) => c.containerId === containerId) : undefined;
  if (found !== undefined) return found;
  return s.removed.has(containerId) ? null : undefined;
}
