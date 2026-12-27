"use client";

/**
 * What the detail pane shows before a container is chosen: the host itself.
 *
 * This surface renders only the wired `Host`'s `hostId`, `name` and `description`
 * (`Host` in `src/lib/api/types.ts`), as `MVP-M4-W03` D8 rules, plus the host's state: a live
 * `HostStatusNotice` read from the fleet provider, the route's server `Host` as fallback
 * (`L1-M4-W05` D4). Capacity, open streams and the "Recent events" panel have no L1 source and
 * stay behind `<Roadmap>` (scope §4.1): hidden, not disabled, markup unchanged.
 *
 * It also lists the archive's removed containers (`L1-M9-W20` D1): `RemovedContainers` reads them
 * client-side, so the route still waits on nothing new (D-120). `fetchArchived` is its test seam.
 *
 * "About this host" shows the live agent version to every role, with the admin-only version badge
 * beside it (`L2-M4-W20` D10). The badge reads the session, so this surface needs a `SessionProvider`
 * (D11), as the app shell always gives it.
 *
 * Right after the status notice, an admin finds **Upgrade this host** while that badge says
 * "differs" or "unknown" (`L2-M4-W21` D1): copy-ready commands, following the live version.
 * `HostUpgrade` reads what the one command needs (`L2-M5-W24` D11).
 *
 * The sections run About this host, Containers, Removed (the owner's order, 2026-12-26): the removed
 * list arrives late and can be long, so nothing that is already on screen sits below it.
 */

import { Cpu, Server, SquareActivity } from "lucide-react";
import Link from "next/link";

import type { Host } from "@/lib/api/types";
import { useFleetHost } from "@/lib/fleet/FleetProvider";
import { Roadmap } from "@/lib/roadmap";
import { Toolbar } from "@/shell/AppShell";
import { AgentVersionBadge, HostStatusNotice } from "@/ui/feedback";

import { HostUpgrade } from "./HostUpgrade";
import { RemovedContainers, type FetchArchived } from "./RemovedContainers";

export function HostSummary({ host, fetchArchived }: { host: Host; fetchArchived?: FetchArchived }): React.JSX.Element {
  const live = useFleetHost(host.hostId)?.host ?? host;
  return (
    <>
      <Toolbar crumbs={[{ label: "Hosts", to: "/overview" }, { label: host.name }]} />

      <div className="tabbody">
        <div className="tabbody__inner page-enter">
          <div className="hosthead">
            <span className="tile tile--lg tile--ink">
              <Server />
            </span>
            <div className="col grow">
              <div className="row">
                <h1 className="t-title2" data-testid="host-name">
                  {host.name}
                </h1>
              </div>
              <p className="t-secondary">{host.description}</p>
            </div>
          </div>
          <HostStatusNotice status={live.status} reasons={live.reasons} />
          <HostUpgrade key={host.hostId} hostId={host.hostId} agentVersion={live.agentVersion} />

          <div className="section">
            <div className="group-title t-section">About this host</div>
            <dl className="card kv">
              <dt>Host ID</dt>
              <dd className="mono">{host.hostId}</dd>
              <dt>Description</dt>
              <dd>{host.description}</dd>
              <dt>Agent</dt>
              <dd>
                <span data-testid="host-agent-version">{live.agentVersion ?? "—"}</span>
                <AgentVersionBadge agentVersion={live.agentVersion} />
              </dd>
            </dl>
          </div>

          <div className="section hint-panel">
            <span className="t-body-strong">Containers</span>
            <span className="t-secondary t-footnote">Select one on the left to see its logs and stats</span>
          </div>

          <RemovedContainers key={host.hostId} hostId={host.hostId} fetchArchived={fetchArchived} />

          <Roadmap>
            <div className="grid grid--2" style={{ marginTop: "var(--s-4)" }}>
              <div className="card card--pad">
                <div className="stat__label">
                  <Cpu /> Capacity
                </div>
              </div>
              <div className="card card--pad">
                <div className="stat__label">
                  <SquareActivity /> Open streams
                </div>
                <p className="t-caption t-tertiary" style={{ marginTop: 2 }}>
                  One Docker stream per container, however many people are watching.
                </p>
              </div>
            </div>
          </Roadmap>

          <Roadmap>
            <div className="section">
              <div className="section__head">
                <div className="group-title t-section" style={{ margin: "0 0 0 var(--s-4)" }}>
                  Recent events
                </div>
                <span className="spacer" />
                <Link className="btn btn--link" href="/events">
                  Show All
                </Link>
              </div>
            </div>
          </Roadmap>
        </div>
      </div>
    </>
  );
}
