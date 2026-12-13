"use client";

/**
 * Host screen: the detail pane, and the live inventory it shares with the pages below it.
 *
 * `L1-M5-W07` (🔶15 option (a)) moved the container column into the sidebar (`HostColumn.tsx`),
 * which reads the fleet status provider and never waits on this route (D1). What stays here is
 * the route's half (D3): the props are unchanged, so the route still hands down the server list,
 * and this layout still keeps the seed and the context.
 *
 * The list is server-rendered once over REST (§5.1): the route's Server Component fetches the
 * `GET /api/v1/hosts/{hostId}/containers` relay, maps the upstream status and body onto one
 * terminal state with the pure `containerView` (`view.ts:8-19`), and hands the result down as a
 * plain prop. `useLiveContainers` seeds the provider with it while the provider knows nothing
 * better (`L1-M4-W01` D11) — which is what fills the sidebar's column on a page load — and
 * returns the provider's live inventory for this host, or the server list with no provider.
 * Nothing polls. That live view is provided to the container page below, so its logs and stats
 * follow the container's live state (`MVP-M4-W11` D5).
 *
 * `HostLayoutPending` is the route's `<Suspense>` fallback while the agent round trip runs
 * (`L1-M4-W05` D1): a busy detail pane, and no column — the column is the sidebar's.
 */

import type { ReactNode } from "react";

import { SkeletonRows } from "@/ui/feedback";

import type { ContainerView } from "../containers/view";
import { LiveContainersContext, useLiveContainers } from "./LiveContainers";

type Props = {
  hostId: string;
  hostName: string;
  /** The server-rendered list: the live view's seed, and the whole view with no provider. */
  view: ContainerView;
  children: ReactNode;
};

export function HostLayout({ hostId, hostName, view, children }: Props): React.JSX.Element {
  const live = useLiveContainers({ hostId, view });
  return (
    <section className="detail" aria-label={hostName}>
      <LiveContainersContext.Provider value={live}>{children}</LiveContainersContext.Provider>
    </section>
  );
}

/** The route's `<Suspense>` fallback while the host's container list is asked for (`L1-M4-W05` D1): the detail pane, busy. */
export function HostLayoutPending({ hostName }: { hostName: string }): React.JSX.Element {
  return (
    <section className="detail" aria-label={hostName} aria-busy="true">
      <SkeletonRows />
    </section>
  );
}
