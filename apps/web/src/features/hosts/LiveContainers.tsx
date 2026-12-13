"use client";

/**
 * The host layout's live container inventory, and the context that shares it with the container
 * page under the same layout (`MVP-M4-W11` D5).
 *
 * `L1-M4-W01` (D18): the fleet status provider owns the one events client (design §6.2; D-68's
 * per-host client is superseded). This hook opens no client and fetches nothing: it reads the
 * provider's live inventory for its host — kept from `events:<hostId>` and reconciled once per
 * `subscribed` by the provider — and seeds it with the server-rendered `view` while the provider
 * knows nothing better (D11). With no provider, the host not in the fleet, or nothing loaded yet,
 * the server `view` stands. **Nothing polls** (invariant 6).
 */

import { createContext, useContext, useEffect, useMemo } from "react";

import type { Container } from "@/lib/api/types";
import { useFleetHost, useFleetStore } from "@/lib/fleet/FleetProvider";

import type { ContainerView } from "../containers/view";
import { lookupContainer, type LiveSnapshot } from "./liveInventory";

/** `null` outside a host layout: the container page then keeps its page-load prop. */
export const LiveContainersContext = createContext<LiveSnapshot | null>(null);

/** The live view for one host: the provider's inventory, else the server-rendered `view`. */
export function useLiveContainers({ hostId, view }: { hostId: string; view: ContainerView }): LiveSnapshot {
  const store = useFleetStore();
  const fleetHost = useFleetHost(hostId);

  // D11: a page-load snapshot seeds only an inventory the provider does not know yet.
  useEffect(() => {
    store?.seedInventory(hostId, view);
  }, [store, hostId, view]);

  const fallback = useMemo<LiveSnapshot>(() => ({ view, removed: new Set() }), [view]);
  return fleetHost?.inventory ?? fallback;
}

/**
 * The live entry for one container: `undefined` = no provider or the live view knows nothing
 * (keep the page-load prop); `null` = it left the inventory (D10).
 */
export function useLiveContainer(containerId: string): Container | null | undefined {
  return lookupContainer(useContext(LiveContainersContext), containerId);
}
