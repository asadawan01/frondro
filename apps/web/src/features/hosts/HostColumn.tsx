"use client";

/**
 * One host's container column, in the sidebar (`L1-M5-W07`, 🔶15 option (a); design §6.8): under
 * `/hosts/<host_id>/…` the sidebar drills down from the host list to this column, beneath a
 * `Hosts › <host name>` header whose `Hosts` returns to the list without navigating.
 *
 * D1, D2: the column reads the fleet status provider — `useFleetHost(hostId).inventory` — so the
 * sidebar never waits on the `/containers` agent round trip. The route's server list still seeds
 * the provider (`HostLayout`, `L1-M4-W01` D11). Until something is known the column says so: an
 * offline host's column is the offline region from the status the provider already holds (scope
 * §3.5.5), and otherwise it is the **not-yet-known** state — "Loading", skeleton rows, and no
 * counts at all, never `0` (D-116). It opens no client, fetches nothing and sets no timer.
 *
 * D16: the sidebar keys it on the host, so search and the state filter reset on a host switch.
 * D17: the selected row is `aria-current="page"` as well as `is-active` — never colour alone
 * (design §6.8) — and is scrolled into view when the URL selects it.
 *
 * `HostColumnView` is the markup, moved from `HostLayout` with its counts, terminal regions and
 * rows unchanged (`MVP-M4-W11`, `L1-M4-W05`): the running count is `running | restarting | paused`
 * because it labels the Running filter it sits on (D8). The compose-project header and the
 * live-updates footer stay behind `<Roadmap>` (scope §4.1).
 */

import { Box, ChevronRight, RefreshCw, SearchX, ServerOff, WifiOff } from "lucide-react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useMemo, useRef, useState } from "react";

import type { Container } from "@/lib/api/types";
import { useFleetHost } from "@/lib/fleet/FleetProvider";
import { Roadmap } from "@/lib/roadmap";
import { SearchField, Segmented } from "@/ui/controls";
import { ATTEMPTING_TO_RECONNECT, Empty, HOST_DISCONNECTED, ScopeTag, SkeletonRows, StateDot } from "@/ui/feedback";

import type { ContainerView } from "../containers/view";

type StateFilter = "all" | "running" | "stopped";
const isRunning = (c: Container): boolean => c.state === "running" || c.state === "restarting" || c.state === "paused";

type ViewProps = {
  hostId: string;
  hostName: string;
  /** `null` = not yet known (D2). */
  view: ContainerView | null;
  /** The `Hosts` crumb: back to the host list, without navigating (D5). */
  onHosts: () => void;
};

export function HostColumnView({ hostId, hostName, view, onHosts }: ViewProps): React.JSX.Element {
  const pathname = usePathname();
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState<StateFilter>("all");
  const region = useRef<HTMLElement | null>(null);

  const all = useMemo(() => (view?.kind === "list" ? view.containers : []), [view]);
  const shown = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return all.filter((c) => (filter === "all" || (filter === "running") === isRunning(c)) && (!needle || c.name.toLowerCase().includes(needle) || c.image.toLowerCase().includes(needle)));
  }, [all, query, filter]);

  const runningCount = all.filter(isRunning).length;
  // Counts are only shown when the inventory is actually known.
  const known = view?.kind === "list" || view?.kind === "empty";
  const selected = shown.find((c) => pathname === `/hosts/${hostId}/containers/${c.containerId}`)?.containerId ?? null;

  // D17: on mount, on a pathname change, and when the selected row first appears (a deep link's
  // list arrives after hydration). jsdom has no `scrollIntoView` (§7 F7).
  useEffect(() => {
    if (selected === null) return;
    region.current?.querySelector('[aria-current="page"]')?.scrollIntoView?.({ block: "nearest" });
  }, [pathname, selected]);

  return (
    <section ref={region} className="sidebar__column" aria-label={`Containers on ${hostName}`} data-testid="containers" data-state={view?.kind ?? "loading"}>
      <div className="sidebar__crumbs">
        <button type="button" className="sidebar__back" onClick={onHosts}>
          Hosts
        </button>
        <ChevronRight aria-hidden="true" />
        <strong className="t-truncate" title={hostName}>
          {hostName}
        </strong>
        <ScopeTag scope="mvp" section="§5.1" />
      </div>
      <p className="sidebar__counts">{known ? `${String(runningCount)} running · ${String(all.length - runningCount)} stopped` : view === null ? "Loading" : "Unavailable"}</p>
      <div className="listpane__head">
        <SearchField value={query} onChange={setQuery} placeholder="Search containers" />
        <Segmented
          label="State"
          value={filter}
          onChange={setFilter}
          options={[
            { value: "all", label: "All", count: known ? all.length : undefined },
            { value: "running", label: "Running", count: known ? runningCount : undefined },
            { value: "stopped", label: "Stopped", count: known ? all.length - runningCount : undefined },
          ]}
        />
      </div>

      <div className="listpane__scroll">
        {view === null && <SkeletonRows />}
        {view?.kind === "degraded" && (
          <Empty
            icon={ServerOff}
            title="Host unavailable"
            actions={
              <Link className="btn" href={`/hosts/${hostId}`}>
                <RefreshCw />
                Try Again
              </Link>
            }
          >
            The agent on {view.hostId === "" ? hostId : view.hostId} isn’t answering, so its containers can’t be listed right now. The list is unknown, not empty.
          </Empty>
        )}
        {view?.kind === "offline" && (
          <Empty icon={WifiOff} title={HOST_DISCONNECTED}>
            {ATTEMPTING_TO_RECONNECT} The containers on {view.hostId === "" ? hostId : view.hostId} are listed again as soon as it is back.
          </Empty>
        )}
        {view?.kind === "not_found" && (
          <Empty icon={ServerOff} title="This host doesn’t exist" actions={<Link className="btn" href="/overview">Back to Overview</Link>}>
            Host {hostId} is not in this deployment’s host registry.
          </Empty>
        )}
        {view?.kind === "error" && (
          <Empty icon={ServerOff} title="The container list could not be loaded" actions={<Link className="btn" href={`/hosts/${hostId}`}>Try Again</Link>}>
            The request failed with {view.code}.
          </Empty>
        )}
        {view?.kind === "empty" && (
          <Empty icon={Box} title="No containers">
            This host is reachable and reports no containers at all. They appear here as soon as they are created.
          </Empty>
        )}
        {view?.kind === "list" && shown.length === 0 && (
          <Empty icon={SearchX} title="No matches">
            Try a different name, image or state.
          </Empty>
        )}
        {view?.kind === "list" && shown.length > 0 && (
          <div>
            <Roadmap>
              <div className="listpane__group t-section">Compose project</div>
            </Roadmap>
            {shown.map((c) => {
              const href = `/hosts/${hostId}/containers/${c.containerId}`;
              const active = c.containerId === selected;
              return (
                <Link key={c.containerId} href={href} data-testid="container-row" className={`crow ${active ? "is-active" : ""}`} aria-current={active ? "page" : undefined}>
                  <StateDot state={c.state} />
                  <span className="col">
                    <span className="crow__name t-truncate">{c.name}</span>
                    <span className="crow__image t-truncate">{c.image.replace("registry.example.com/", "")}</span>
                  </span>
                  <span className="crow__meta">{c.status.replace(/^Up /, "").replace(/Less than a second( ago)?/, "just now").replace(/ \(Paused\)$/, "").replace(/^Exited \((\d+)\).*/, "exit $1").replace(/^Restarting.*/, "restarting")}</span>
                </Link>
              );
            })}
          </div>
        )}
      </div>
      <Roadmap>
        <div className="listpane__foot">Updates live from Docker events</div>
      </Roadmap>
    </section>
  );
}

/**
 * D2: the column for one fleet member, read from the provider. `null` for a non-member — the
 * sidebar shows the host list then (D4), so this never claims a host does not exist.
 */
export function HostColumn({ hostId, onHosts }: { hostId: string; onHosts: () => void }): React.JSX.Element | null {
  const entry = useFleetHost(hostId);
  const inventory = entry?.inventory ?? null;
  const status = entry?.host.status;
  const view = useMemo<ContainerView | null>(() => inventory?.view ?? (status === "offline" ? { kind: "offline", hostId } : null), [inventory, status, hostId]);
  if (entry === undefined) return null;
  return <HostColumnView hostId={hostId} hostName={entry.host.name} view={view} onHosts={onHosts} />;
}
