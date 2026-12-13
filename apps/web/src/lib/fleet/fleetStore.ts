import type { ContainerView } from "@/features/containers/view";
import { isKnown, LiveContainerStore, type LiveSnapshot } from "@/features/hosts/liveInventory";
import type { Host, HostStatusFields } from "@/lib/api/types";
import type { DockerEvent, HostStatus } from "@/types/envelopes";

/**
 * The fleet status provider's state (`L1-M4-W01` §6.4): every viewable host's status fields and
 * its live container inventory, one `LiveContainerStore` per host.
 *
 * **Pure** — no React, no DOM, no timer, no fetch — and so no `"use client"` directive: the
 * provider drives it, and the tests call it directly. `get`/`host`/`subscribe` are arrow
 * properties with stable identities for `useSyncExternalStore`, and an unchanged host keeps its
 * identical `FleetHost` object, so a hook for one host never re-renders for another's change
 * (invariant 9's browser analogue). Every key is host-scoped.
 *
 * Invariant 5: the per-host ledgers are `liveInventory.ts`'s bounded FIFOs; pending status
 * envelopes are at most one per host; channels are capped at `FLEET_CHANNEL_LIMIT`, past which a
 * host keeps its REST status with `live: false`, counted in `overCap` (D8).
 */

/** Centrifugo v6.9.7's per-connection `client.channel_limit` (D8, spec §7 F6). */
export const FLEET_CHANNEL_LIMIT = 128;

export type FleetHost = {
  readonly host: Host;
  /** `null` until a REST view for this host is known (a join's reconcile, or a seed). */
  readonly inventory: LiveSnapshot | null;
  /** Following `events:<hostId>` now: streaming, within the cap, not ended. */
  readonly live: boolean;
};

export type FleetSnapshot = { readonly hosts: readonly FleetHost[]; readonly overCap: number };

/** The "nothing loaded yet" view. Module-private and never exposed: `inventory` is `null` while a store holds it. */
const NOT_LOADED: ContainerView = { kind: "error", code: "not_loaded" };

type Member = {
  host: Host;
  readonly store: LiveContainerStore;
  /** The fleet-level ticket of the latest inventory reconcile, and the store's own ticket for it. */
  inventoryTicket: number;
  storeTicket: number;
  entry: FleetHost | null;
};

/** D6: one member per `hostId`, the first occurrence winning, in list order. */
function dedupe(hosts: readonly Host[]): Host[] {
  const seen = new Set<string>();
  const out: Host[] = [];
  for (const host of hosts) {
    if (seen.has(host.hostId)) continue;
    seen.add(host.hostId);
    out.push(host);
  }
  return out;
}

const sameReasons = (a: readonly string[], b: readonly string[]): boolean => a.length === b.length && a.every((reason, i) => reason === b[i]);

/** `base` with the given identity and status fields, or `base` itself when nothing differs. */
function withFields(base: Host, identity: Pick<Host, "name" | "description">, fields: HostStatusFields): Host {
  if (
    base.name === identity.name &&
    base.description === identity.description &&
    base.status === fields.status &&
    sameReasons(base.reasons, fields.reasons) &&
    base.lastSeenAt === fields.lastSeenAt &&
    base.agentId === fields.agentId &&
    base.agentVersion === fields.agentVersion &&
    base.clockOffsetMs === fields.clockOffsetMs
  ) {
    return base;
  }
  return {
    hostId: base.hostId,
    name: identity.name,
    description: identity.description,
    status: fields.status,
    reasons: [...fields.reasons],
    lastSeenAt: fields.lastSeenAt,
    agentId: fields.agentId,
    agentVersion: fields.agentVersion,
    clockOffsetMs: fields.clockOffsetMs,
  };
}

/**
 * `L1-M4-W05` D5: members of `after` whose status changed into `online`, or out of `offline`, since
 * `before` — the hosts whose inventory the provider re-reconciles. A member absent from `before` is
 * excluded (its join reconciles). Pure; order follows `after.hosts`.
 */
export function recoveredHosts(before: FleetSnapshot, after: FleetSnapshot): string[] {
  const was = new Map(before.hosts.map((entry) => [entry.host.hostId, entry.host.status]));
  const out: string[] = [];
  for (const { host } of after.hosts) {
    const prior = was.get(host.hostId);
    if (prior !== undefined && prior !== host.status && (host.status === "online" || prior === "offline")) out.push(host.hostId);
  }
  return out;
}

export class FleetStore {
  private readonly streaming: boolean;
  private readonly maxChannels: number;
  private members = new Map<string, Member>();
  private readonly ended = new Set<string>();
  private readonly listeners = new Set<() => void>();
  private snapshot: FleetSnapshot = { hosts: [], overCap: 0 };
  private inventoryTickets = 0;
  private statusTicket = 0;
  private statusReconciling = false;
  /** The latest `host_status` per host accepted while a list fetch is in flight (D7). */
  private pendingStatus = new Map<string, HostStatus>();

  constructor(hosts: readonly Host[], opts: { streaming: boolean; maxChannels?: number }) {
    this.streaming = opts.streaming;
    this.maxChannels = opts.maxChannels ?? FLEET_CHANNEL_LIMIT;
    this.setMembers(dedupe(hosts), (_, host) => host);
    this.commit();
  }

  readonly get = (): FleetSnapshot => this.snapshot;

  readonly host = (hostId: string): FleetHost | undefined => this.members.get(hostId)?.entry ?? undefined;

  readonly subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  /** The hosts that get an `events:` channel: members not ended, in order, at most `maxChannels`. */
  channelHosts(): string[] {
    return [...this.members.keys()].filter((hostId) => !this.ended.has(hostId)).slice(0, this.maxChannels);
  }

  /**
   * A `hosts` prop (D5a, D11): membership becomes `hosts`. Existing members keep their status and
   * inventory; new ones take the REST fields; removed ones are dropped with their store. Ended
   * hosts are cleared, so a new prop is the one thing that resubscribes them.
   */
  adoptHosts(hosts: readonly Host[]): void {
    this.ended.clear();
    this.setMembers(dedupe(hosts), (existing, host) => withFields(existing, host, existing));
    this.commit();
  }

  /** `false` for a non-member or a payload naming another host (D10). */
  applyStatus(hostId: string, envelope: HostStatus): boolean {
    const member = this.members.get(hostId);
    if (member === undefined || envelope.hostId !== hostId) return false;
    if (this.statusReconciling) this.pendingStatus.set(hostId, envelope);
    member.host = withFields(member.host, member.host, envelope);
    this.commit();
    return true;
  }

  /** Delegates to the host's own store, which rejects another host's event and a seen `eventId`. */
  applyEvent(hostId: string, event: DockerEvent): boolean {
    const member = this.members.get(hostId);
    if (member === undefined) return false;
    const applied = member.store.apply(event);
    this.commit();
    return applied;
  }

  /** The server ended this host's subscription (D5c): no longer live, and its channel slot is freed. */
  markEnded(hostId: string): void {
    if (!this.members.has(hostId)) return;
    this.ended.add(hostId);
    this.commit();
  }

  /** A page-load view seeds the host only while its inventory is not known (D11). */
  seedInventory(hostId: string, view: ContainerView): void {
    const member = this.members.get(hostId);
    if (member === undefined) return;
    const current = member.store.get().view;
    if (current === NOT_LOADED || !isKnown(current)) {
      member.store.replace(view);
      this.commit();
    }
  }

  /** A join's inventory fetch is starting. `0` for a non-member. */
  beginInventoryReconcile(hostId: string): number {
    const member = this.members.get(hostId);
    if (member === undefined) return 0;
    member.storeTicket = member.store.beginReconcile();
    this.inventoryTickets += 1;
    member.inventoryTicket = this.inventoryTickets;
    return member.inventoryTicket;
  }

  /**
   * `view` `null` = the fetch failed: unchanged. A stale ticket, or one from a store a re-added
   * host has since replaced, is ignored — tickets are fleet-wide, so they never collide.
   */
  endInventoryReconcile(hostId: string, ticket: number, view: ContainerView | null): void {
    const member = this.members.get(hostId);
    if (member === undefined || ticket !== member.inventoryTicket) return;
    member.store.endReconcile(member.storeTicket, view);
    this.commit();
  }

  /** A list fetch is starting. Status envelopes accepted from now on are replayed over it. */
  beginStatusReconcile(): number {
    this.statusTicket += 1;
    if (!this.statusReconciling) {
      this.pendingStatus.clear();
      this.statusReconciling = true;
    }
    return this.statusTicket;
  }

  /**
   * `hosts` `null` = the fetch failed: nothing changes. Otherwise membership becomes the list
   * (ended kept), every member's fields come from it, and each surviving pending envelope is
   * replayed over it. A stale ticket is ignored.
   */
  endStatusReconcile(ticket: number, hosts: readonly Host[] | null): void {
    if (ticket !== this.statusTicket) return;
    this.statusReconciling = false;
    const pending = this.pendingStatus;
    this.pendingStatus = new Map();
    if (hosts === null) return;
    this.setMembers(dedupe(hosts), (existing, host) => withFields(existing, host, host));
    for (const hostId of [...this.ended]) {
      if (!this.members.has(hostId)) this.ended.delete(hostId);
    }
    for (const [hostId, envelope] of pending) {
      const member = this.members.get(hostId);
      if (member !== undefined) member.host = withFields(member.host, member.host, envelope);
    }
    this.commit();
  }

  /** The provider unmounted: every ticket in flight is superseded and nothing pending survives. */
  cancel(): void {
    this.statusTicket += 1;
    this.statusReconciling = false;
    this.pendingStatus.clear();
    for (const member of this.members.values()) member.store.cancelReconcile();
  }

  /** Rebuild the member map in `hosts` order: `merge` decides an existing member's `Host`. */
  private setMembers(hosts: readonly Host[], merge: (existing: Host, incoming: Host) => Host): void {
    const next = new Map<string, Member>();
    for (const host of hosts) {
      const existing = this.members.get(host.hostId);
      if (existing !== undefined) {
        existing.host = merge(existing.host, host);
        next.set(host.hostId, existing);
      } else {
        next.set(host.hostId, { host, store: new LiveContainerStore(host.hostId, NOT_LOADED), inventoryTicket: 0, storeTicket: 0, entry: null });
      }
    }
    for (const [hostId, member] of this.members) {
      if (!next.has(hostId)) {
        member.store.cancelReconcile();
        this.pendingStatus.delete(hostId);
      }
    }
    this.members = next;
  }

  /** Recompute the snapshot, reusing every unchanged `FleetHost`; notify once if anything changed. */
  private commit(): void {
    const channel = new Set(this.channelHosts());
    const hosts: FleetHost[] = [];
    for (const member of this.members.values()) {
      const view = member.store.get();
      const inventory = view.view === NOT_LOADED ? null : view;
      const live = this.streaming && channel.has(member.host.hostId);
      const previous = member.entry;
      member.entry = previous !== null && previous.host === member.host && previous.inventory === inventory && previous.live === live ? previous : { host: member.host, inventory, live };
      hosts.push(member.entry);
    }
    let ended = 0;
    for (const hostId of this.ended) if (this.members.has(hostId)) ended += 1;
    const overCap = Math.max(0, this.members.size - ended - this.maxChannels);
    const before = this.snapshot;
    if (before.overCap === overCap && before.hosts.length === hosts.length && hosts.every((entry, i) => entry === before.hosts[i])) return;
    this.snapshot = { hosts, overCap };
    this.listeners.forEach((listener) => {
      listener();
    });
  }
}
