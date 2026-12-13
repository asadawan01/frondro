"use client";

/**
 * The two hooks that read the mock layer, moved here verbatim from `@/lib/hooks` by
 * `MVP-M4-W03` D3.
 *
 * They live under `src/mock/` because `MVP_DESIGN.md` §5 :196 says that folder is for roadmap
 * surfaces and never a wired one, and `MVP_SCOPE.md:383` requires that no wired module import
 * the mock layer in either position. Only roadmap modules may import this file.
 *
 * `useWorldVersion`'s wired replacement is REST on load (`MVP-M4-W03`) and then live from
 * `events:<hostId>` (`MVP-M4-W11`, §4.0 :116); `useChannel`'s is `createLogStream` over the
 * real Centrifugo channel.
 */

import { useEffect, useRef, useSyncExternalStore } from "react";

import { realtime } from "@/mock/realtime";
import { world } from "@/mock/world";
import type { Envelope } from "@/types/envelopes";

/** Re-render when hosts or containers change (what `events:<host>` drives in the real app). */
export function useWorldVersion(): number {
  return useSyncExternalStore(world.subscribe, world.version, world.version);
}

/** Subscribe to a channel for the lifetime of the component. `null` means "not now". */
export function useChannel(channelName: string | null, handler: (envelope: Envelope) => void, options?: { tailLines?: number }): void {
  const handlerRef = useRef(handler);
  useEffect(() => {
    handlerRef.current = handler;
  });
  const tailLines = options?.tailLines;
  useEffect(() => {
    if (!channelName) return;
    return realtime.subscribe(channelName, (envelope) => handlerRef.current(envelope), { tailLines });
  }, [channelName, tailLines]);
}

/** Channel names for the mock realtime layer. The wired spellings live in `@/lib/centrifuge`. */
export const mockChannel = {
  logs: (hostId: string, containerId: string): string => `logs:${hostId}:${containerId}`,
  stats: (hostId: string, containerId: string): string => `stats:${hostId}:${containerId}`,
  events: (hostId: string): string => `events:${hostId}`,
};
