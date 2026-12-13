"use client";

/**
 * The one stats owner (`L1-M5-W11` D1, design §6.8; rewritten by `L1-M5-W13`, 🔶19): mounted once
 * by `AppShell`, around every screen. It is the only importer of `createStatsStream` and of
 * `fetchStatsWindow` (W11-G1): each stream still owns its own client (W09 D3), opened through the
 * unchanged module (invariant 2), and each window is one same-origin GET through the relay.
 *
 * It builds one `StatsRegistry`: a container's subscription is open only while its strip or Stats
 * tab is on screen, and each open fetches the agent's 5-minute window once and merges it (🔶19
 * 5(a): no hold and no sweep, so it reads nothing from the fleet store, W13 D13). It opens no events
 * client (design §6.2). Its unmount — a navigation out of the authenticated layout — releases
 * everything. Absent or empty `centrifugoUrl` opens nothing and fetches nothing (W13 D9).
 */

import { createContext, useEffect, useState, type ReactNode } from "react";

import { fetchStatsWindow, type FetchWindow } from "@/lib/api/statsWindow";
import { statsChannel } from "@/lib/centrifuge/channel";
import type { CentrifugeLike, LogStreamClientOptions } from "@/lib/centrifuge/client";
import { createStatsStream } from "@/lib/centrifuge/statsStream";

import { StatsRegistry, type OpenStats } from "./statsRegistry";

/** `null` outside a provider: `useStats` then opens nothing and reads idle (W11 D2). */
export const StatsRegistryContext = createContext<StatsRegistry | null>(null);

export function StatsProvider({
  centrifugoUrl,
  createClient,
  fetchWindow,
  staleAfterMs,
  children,
}: {
  /** `CENTRIFUGO_BROWSER_URL` from the layout. Absent or `""` = nothing opens and nothing is fetched. */
  centrifugoUrl?: string;
  /** Test-only seams (W11 D2, W13 D11), read once at construction; never on `AppShell`. */
  createClient?: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
  fetchWindow?: FetchWindow;
  staleAfterMs?: number;
  children: ReactNode;
}): React.JSX.Element {
  // Construction has no side effect: a stream opens and a window is fetched only from `useStats`' effect.
  const [registry] = useState(() => {
    const url = centrifugoUrl ?? "";
    const open: OpenStats | null = url === "" ? null : (hostId, containerId, onSample) => createStatsStream({ url, channel: statsChannel(hostId, containerId), createClient, handlers: { onSample } });
    return new StatsRegistry({ open, fetchWindow: fetchWindow ?? fetchStatsWindow, staleAfterMs });
  });

  useEffect(() => () => registry.releaseAll(), [registry]);

  return <StatsRegistryContext.Provider value={registry}>{children}</StatsRegistryContext.Provider>;
}
