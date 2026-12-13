"use client";

/**
 * The fleet status provider (`L1-M4-W01`, scope §3.5.1): **one** Centrifuge client for the whole
 * fleet, one bare `events:<hostId>` subscription per viewable host, mounted once by `AppShell`
 * inside the authenticated layout (D13). Design §6.2: no screen opens a client for fleet status —
 * every screen reads these hooks.
 *
 * It applies `host_status` and `docker_event` per host, attributed by the subscription that
 * delivered them (D10), and reconciles from REST on every join (D7): the joining host's inventory
 * through `/api/hosts/{h}/containers`, and the fleet's status and membership through the NATS-free
 * `/api/hosts` list — single-flight, with at most one trailing fetch. A subscription the server
 * ends (a removed host's refused `sub_refresh`) asks for one list fetch too (D5c). A host whose
 * status changes into `online`, or out of `offline` — by envelope or by list — re-reconciles its
 * own inventory once (`L1-M4-W05` D5), so a view never sticks at "Host disconnected".
 *
 * **Nothing polls** (invariant 6's house rule): there is no timer. Fetches happen on a join, a
 * server-ended subscription, or a recovery transition, and nowhere else.
 * It writes nothing to `src/lib/connection.ts`, whose label stays the log streams' (D16). Absent
 * or empty `centrifugoUrl` opens nothing and fetches nothing.
 */

import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";

import type { Host } from "@/lib/api/types";
import type { CentrifugeLike, LogStreamClientOptions } from "@/lib/centrifuge/client";
import { createEventsStream, type EventsStreamHandle } from "@/lib/centrifuge/eventsStream";

import { FleetStore, recoveredHosts, type FleetHost, type FleetSnapshot } from "./fleetStore";
import { fetchContainerView, fetchHosts } from "./rest";

const FleetContext = createContext<FleetStore | null>(null);

/** What `useFleet()` reads outside a provider. */
export const EMPTY_FLEET: FleetSnapshot = { hosts: [], overCap: 0 };

const subscribeNothing = (): (() => void) => () => undefined;
const getEmpty = (): FleetSnapshot => EMPTY_FLEET;

export function FleetProvider({
  hosts,
  centrifugoUrl,
  createClient,
  children,
}: {
  hosts: Host[];
  /** `CENTRIFUGO_BROWSER_URL`, read on the server. Absent or `""` = no client and no fetch. */
  centrifugoUrl?: string;
  /** Test-only seam, forwarded to the events client. */
  createClient?: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
  children: ReactNode;
}): React.JSX.Element {
  const [store] = useState(() => new FleetStore(hosts, { streaming: centrifugoUrl !== undefined && centrifugoUrl !== "" }));
  const streamRef = useRef<EventsStreamHandle | null>(null);

  useEffect(() => {
    if (centrifugoUrl === undefined || centrifugoUrl === "") return;
    let stopped = false;
    let listInFlight = false;
    let listAgain = false;

    const sync = (): void => {
      if (!stopped) stream.setHosts(store.channelHosts());
    };

    // D7's inventory step for one host; its ticket supersedes that host's own in-flight one only (invariant 9).
    const reconcileInventory = (hostId: string): void => {
      const ticket = store.beginInventoryReconcile(hostId);
      if (ticket === 0) return;
      fetchContainerView(hostId).then(
        (view) => {
          if (!stopped) store.endInventoryReconcile(hostId, ticket, view);
        },
        () => {
          if (!stopped) store.endInventoryReconcile(hostId, ticket, null);
        },
      );
    };

    // W05 D5: a transition, never a timer — each recovered host re-reconciles once.
    const afterStatus = (before: FleetSnapshot): void => {
      for (const hostId of recoveredHosts(before, store.get())) reconcileInventory(hostId);
    };

    // D7: single-flight, and a join during a fetch gets exactly one more fetch that starts after it.
    const requestStatus = (): void => {
      if (stopped) return;
      if (listInFlight) {
        listAgain = true;
        return;
      }
      listInFlight = true;
      const ticket = store.beginStatusReconcile();
      fetchHosts()
        .catch(() => null)
        .then((list) => {
          if (stopped) return;
          const before = store.get();
          store.endStatusReconcile(ticket, list);
          afterStatus(before);
          sync();
          listInFlight = false;
          if (listAgain) {
            listAgain = false;
            requestStatus();
          }
        });
    };

    const stream = createEventsStream({
      url: centrifugoUrl,
      createClient,
      handlers: {
        onEvent: (hostId, event) => {
          store.applyEvent(hostId, event);
        },
        onHostStatus: (hostId, status) => {
          const before = store.get();
          store.applyStatus(hostId, status);
          afterStatus(before);
        },
        onSubscribed: (hostId) => {
          reconcileInventory(hostId);
          requestStatus();
        },
        onEnded: (hostId) => {
          store.markEnded(hostId);
          sync();
          requestStatus();
        },
      },
    });
    streamRef.current = stream;
    sync();

    return () => {
      stopped = true;
      streamRef.current = null;
      stream.stop();
      store.cancel();
    };
  }, [store, centrifugoUrl, createClient]);

  // D5a: a new `hosts` prop (a reload or `router.refresh()`) adopts membership on the same client.
  useEffect(() => {
    store.adoptHosts(hosts);
    streamRef.current?.setHosts(store.channelHosts());
  }, [store, hosts]);

  return <FleetContext.Provider value={store}>{children}</FleetContext.Provider>;
}

/** Every host's status, inventory and liveness. `EMPTY_FLEET` outside a provider. */
export function useFleet(): FleetSnapshot {
  const store = useContext(FleetContext);
  // The third argument is the server snapshot (`MVP-M4-W03` D5(a)): the store is pure and starts
  // from the server's own list, so the prerender and the first client render agree.
  return useSyncExternalStore(store?.subscribe ?? subscribeNothing, store?.get ?? getEmpty, store?.get ?? getEmpty);
}

/** One host's entry; re-renders only when that host changes. `undefined` outside a provider or for a non-member. */
export function useFleetHost(hostId: string): FleetHost | undefined {
  const store = useContext(FleetContext);
  const get = useCallback(() => store?.host(hostId), [store, hostId]);
  return useSyncExternalStore(store?.subscribe ?? subscribeNothing, get, get);
}

/** The store itself — for the host page's seed (D11) only. `null` outside a provider. */
export function useFleetStore(): FleetStore | null {
  return useContext(FleetContext);
}
