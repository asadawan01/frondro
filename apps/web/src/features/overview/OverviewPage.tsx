"use client";

/**
 * The fleet at a glance (scope §3.5.3, arch §2.6), on the fleet status provider (`L1-M4-W03`,
 * D-116) and promoted out of the roadmap (🔶7, ruled 2026-09-29; design §6.8's six steps).
 * Every status comes from `useFleet()`, and every count from that host's own known inventory
 * (D-117, D4a): `running` is `state === "running"`, and an offline host, or one whose inventory
 * is not known, contributes no number — never `0`.
 *
 *  - Needs attention (D5): one row per offline or degraded host in `hostStatusText` words, so a
 *    duplicate agent or clock skew reads as a degraded reason; then the restarting, dead and
 *    exited-non-zero containers of a countable host. The exit code is read from Docker's own
 *    status text, the only place the inventory carries one (D2); `restarting` and `dead` are as
 *    fresh as the host's last join (D3). Keys and links are host-scoped (invariant 9).
 *  - Each card's Docker facts are `host_info`, through the host-detail relay (D1): fetched on
 *    mount and on a status change into a non-offline status, never on a timer, keeping the last
 *    answer. Environment, region and capacity had no source and are gone (D15).
 *  - The active-streams tile, the cards' stream facts and Recent events stay behind
 *    `<Roadmap>`, with no data (D6, D7). Nothing here imports `src/mock`.
 *
 * Still deliberately absent: live CPU or memory per host. Stats are demand-driven per container
 * (§5.3), so showing them here would open a Docker stats stream for every container on every host.
 */

import { Box, ChevronRight, CircleAlert, CircleCheck, CircleX, Radio, RefreshCw, Server, TriangleAlert, WifiOff, type LucideIcon } from "lucide-react";
import Link from "next/link";
import { useEffect, useState } from "react";

import { isKnown } from "@/features/hosts/liveInventory";
import { fetchHostDocker } from "@/lib/api/hostDetail";
import type { Container, ContainerState, Host, HostDocker } from "@/lib/api/types";
import { useFleet } from "@/lib/fleet/FleetProvider";
import type { FleetHost } from "@/lib/fleet/fleetStore";
import { formatRelative } from "@/lib/format";
import { useNow } from "@/lib/hooks";
import { Roadmap } from "@/lib/roadmap";
import { useSession } from "@/lib/session";
import { Toolbar } from "@/shell/AppShell";
import type { Me } from "@/types/api";
import { AgentVersionBadge, containerStateText, HostBadge, hostStatusText, StateDot } from "@/ui/feedback";

type Attention = { key: string; icon: LucideIcon; tone: "red" | "orange" | "gray"; title: string; detail: string; to: string };
type Tally = Record<ContainerState, number>;

const HOST_ORDER = ["online", "degraded", "offline", "unknown"] as const;
const STATE_ORDER: readonly ContainerState[] = ["running", "restarting", "paused", "exited", "dead", "created", "removing", "unknown"];

/** D4a: the inventory a host may be counted from, or null. */
function countable({ host, inventory }: FleetHost): readonly Container[] | null {
  if (host.status === "offline" || inventory === null || !isKnown(inventory.view)) return null;
  return inventory.view.kind === "list" ? inventory.view.containers : [];
}

function tally(lists: readonly (readonly Container[])[]): Tally {
  const t: Tally = { running: 0, restarting: 0, paused: 0, exited: 0, dead: 0, created: 0, removing: 0, unknown: 0 };
  for (const list of lists) for (const c of list) t[c.state] += 1;
  return t;
}

const totalOf = (t: Tally): number => STATE_ORDER.reduce((sum, s) => sum + t[s], 0);

/** "3 running · 1 exited": the non-zero states, in `STATE_ORDER`, in the shared words. */
const stateWords = (t: Tally): string[] => STATE_ORDER.filter((s) => t[s] > 0).map((s) => `${t[s]} ${containerStateText(s).toLowerCase()}`);

/** D2: the exit code in Docker's "Exited (N) … ago", or null for a blank or other status. */
function exitCodeOf(status: string): number | null {
  const code = /^Exited \((-?\d+)\)/.exec(status)?.[1];
  return code === undefined ? null : Number(code);
}

/** D5: hosts in fleet order, each host's row followed by its countable containers' rows. */
function attentionItems(hosts: readonly FleetHost[]): Attention[] {
  const items: Attention[] = [];
  for (const entry of hosts) {
    const { host } = entry;
    if (host.status === "offline" || host.status === "degraded") {
      const offline = host.status === "offline";
      const detail = `${hostStatusText(host)} · last seen ${formatRelative(host.lastSeenAt)}`;
      items.push({ key: `host:${host.hostId}`, icon: offline ? WifiOff : TriangleAlert, tone: offline ? "gray" : "orange", title: host.name, detail, to: `/hosts/${host.hostId}` });
    }
    for (const c of countable(entry) ?? []) {
      const row = { key: `container:${host.hostId}:${c.containerId}`, to: `/hosts/${host.hostId}/containers/${c.containerId}` };
      if (c.state === "restarting") {
        items.push({ ...row, icon: RefreshCw, tone: "orange", title: `${c.name} is restarting`, detail: c.status === "" ? host.name : `${host.name} · ${c.status}` });
      } else if (c.state === "dead") {
        items.push({ ...row, icon: CircleAlert, tone: "red", title: `${c.name} is dead`, detail: `${host.name} · ${c.image}` });
      } else if (c.state === "exited") {
        const code = exitCodeOf(c.status);
        if (code !== null && code !== 0) items.push({ ...row, icon: CircleX, tone: "red", title: `${c.name} exited with code ${code}`, detail: `${host.name} · ${c.status}` });
      }
    }
  }
  return items;
}

/** D1: this host's `host_info`, on mount and on each status change, never while offline; the last answer is kept. */
function useHostDocker(hostId: string, status: Host["status"]): HostDocker | null {
  const [docker, setDocker] = useState<HostDocker | null>(null);
  useEffect(() => {
    if (status === "offline") return;
    let cancelled = false;
    fetchHostDocker(hostId).then(
      (answer) => {
        if (!cancelled && answer !== null) setDocker(answer);
      },
      () => undefined,
    );
    return () => {
      cancelled = true;
    };
  }, [hostId, status]);
  return docker;
}

function StateLegend({ entry }: { entry: FleetHost }): React.JSX.Element {
  const containers = countable(entry);
  if (containers === null || containers.length === 0) {
    const text = containers !== null ? "No containers" : entry.host.status === "offline" ? "Inventory unavailable while the agent is offline" : "Inventory unavailable";
    return (
      <>
        <div className="ins-statebar" aria-hidden="true">
          <i />
        </div>
        <div className="ins-statelegend" data-testid="card-states">
          <span>{text}</span>
        </div>
      </>
    );
  }
  const t = tally([containers]);
  const bar: [string, number][] = [
    ["running", t.running],
    ["restarting", t.restarting],
    ["paused", t.paused],
    ["stopped", totalOf(t) - t.running - t.restarting - t.paused],
  ];
  return (
    <>
      <div className="ins-statebar" aria-hidden="true">
        {bar.map(([bucket, n]) => (n > 0 ? <i key={bucket} className={`ins-statebar__${bucket}`} style={{ flex: n }} /> : null))}
      </div>
      <div className="ins-statelegend" data-testid="card-states">
        {STATE_ORDER.map((s) =>
          t[s] > 0 ? (
            <span key={s}>
              <StateDot state={s} />
              {t[s]} {containerStateText(s).toLowerCase()}
            </span>
          ) : null,
        )}
      </div>
    </>
  );
}

function HostCard({ entry }: { entry: FleetHost }): React.JSX.Element {
  const { host } = entry;
  const offline = host.status === "offline";
  const docker = useHostDocker(host.hostId, host.status);
  return (
    <Link href={`/hosts/${host.hostId}`} className={`card card--hover ins-host ${offline ? "is-offline" : ""}`} data-testid="overview-host-card" data-host-id={host.hostId}>
      <div className="ins-host__head">
        <span className={`tile tile--lg ins-host__icon ${offline ? "" : "tile--ink"}`}>
          <Server />
        </span>
        <div className="col grow">
          <span className="ins-host__name t-truncate">{host.name}</span>
        </div>
        <HostBadge status={host.status} reasons={host.reasons} />
      </div>
      <p className="ins-host__desc">{host.description}</p>

      <div>
        <StateLegend entry={entry} />
      </div>

      <dl className="ins-facts">
        <div>
          <dt>Docker</dt>
          <dd data-testid="card-docker-version">{docker !== null && docker.engineVersion !== "" ? docker.engineVersion : "—"}</dd>
        </div>
        <div>
          <dt>Docker containers</dt>
          <dd data-testid="card-docker-counts">{offline || docker === null ? "—" : `${docker.containersTotal} total · ${docker.containersRunning} running · ${docker.containersPaused} paused · ${docker.containersStopped} stopped`}</dd>
        </div>
        <div>
          <dt>Agent</dt>
          {/* `L2-M4-W20` D9: the test id stays on the version text alone; the badge is admin-only. */}
          <dd>
            <span data-testid="card-agent-version">{host.agentVersion ?? "—"}</span>
            <AgentVersionBadge agentVersion={host.agentVersion} />
          </dd>
        </div>
        <div>
          <dt>Last seen</dt>
          <dd data-testid="card-last-seen">{formatRelative(host.lastSeenAt)}</dd>
        </div>
        <Roadmap>
          <div>
            <dt>Log streams</dt>
            <dd>—</dd>
          </div>
          <div>
            <dt>Stats streams</dt>
            <dd>—</dd>
          </div>
        </Roadmap>
      </dl>
    </Link>
  );
}

function StatTile({ icon: Icon, tone, value, of, label, caption, captionTestId }: { icon: LucideIcon; tone: string; value: number | null; of?: number; label: string; caption: string; captionTestId?: string }): React.JSX.Element {
  return (
    <div className="card card--pad ins-stat">
      <span className="ins-stat__value t-title1">
        {value ?? "—"}
        {of !== undefined && <small>of {of}</small>}
      </span>
      <span className={`tile ins-tint ins-tint--${tone}`}>
        <Icon />
      </span>
      <span className="ins-stat__label t-body-strong">{label}</span>
      <span className="ins-stat__caption" data-testid={captionTestId}>
        {caption}
      </span>
    </div>
  );
}

/** The central stack's version from `/me`, verbatim (`dev` included), or "—" when none came (`L2-M4-W19` D8). */
const centralVersionText = (me: Me | null): string => me?.centralVersion ?? "—";

export function OverviewPage(): React.JSX.Element {
  // A display timer for the relative times; it fetches nothing.
  useNow(5000);
  const { hosts } = useFleet();
  // The session `AppShell` mounts already carries `/me`'s central version: no request (`L2-M4-W19` D6, D7).
  const { me } = useSession();

  const online = hosts.filter((entry) => entry.host.status === "online").length;
  const counted = hosts.map(countable).filter((list): list is readonly Container[] => list !== null);
  const fleet = tally(counted);
  const running = counted.length === 0 ? null : fleet.running;
  const notCounted = hosts.length - counted.length;
  const words = stateWords(fleet);
  const containerCounts =
    counted.length === 0 ? "Not known" : `${words.length === 0 ? "No containers" : words.join(" · ")}${notCounted > 0 ? ` · ${notCounted} not counted` : ""}`;
  const hostCounts =
    hosts.length === 0
      ? "No hosts"
      : HOST_ORDER.map((status) => [status, hosts.filter((entry) => entry.host.status === status).length] as const)
          .filter(([, n]) => n > 0)
          .map(([status, n]) => `${n} ${hostStatusText({ status }).toLowerCase()}`)
          .join(" · ");
  const attention = attentionItems(hosts);

  return (
    <>
      <Toolbar title="Overview" />
      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <div className="col grow">
              <div className="row">
                <h1 className="t-title1">Overview</h1>
              </div>
              <p className="page__lede">{running === null ? `${hosts.length} hosts` : `${hosts.length} hosts · ${running} containers running`}</p>
            </div>
            <p className="t-secondary t-footnote" data-testid="overview-central">
              Central <span data-testid="overview-central-version">{centralVersionText(me)}</span>
            </p>
          </div>

          <div className="grid grid--tiles">
            <StatTile icon={Server} tone={online === hosts.length ? "green" : "blue"} value={online} of={hosts.length} label="Hosts online" caption="Agents with a current heartbeat" />
            <StatTile icon={Box} tone="blue" value={running} of={running === null ? undefined : totalOf(fleet)} label="Containers running" caption={containerCounts} captionTestId="overview-container-counts" />
            <StatTile icon={TriangleAlert} tone={attention.length > 0 ? "orange" : "green"} value={attention.length} label="Needs attention" caption={attention.length > 0 ? "Hosts and containers listed below" : "Nothing to look at right now"} />
            <Roadmap>
              <StatTile icon={Radio} tone="purple" value={null} label="Active streams" caption="Docker streams open right now" />
            </Roadmap>
          </div>

          <section className="section">
            <div className="section__head">
              <h2 className="t-title3">Needs attention</h2>
            </div>
            {attention.length === 0 ? (
              <div className="group">
                <div className="group__row ins-healthy">
                  <CircleCheck />
                  Everything looks healthy
                </div>
              </div>
            ) : (
              <div className="group">
                {attention.map((item) => (
                  <Link key={item.key} href={item.to} className="group__row ins-row-link" data-testid="attention-row">
                    <span className={`tile ins-tint ins-tint--${item.tone}`}>
                      <item.icon />
                    </span>
                    <span className="group__label">
                      <span className="t-body-strong">{item.title}</span>
                      <small>{item.detail}</small>
                    </span>
                    <ChevronRight className="ins-chevron" />
                  </Link>
                ))}
              </div>
            )}
          </section>

          <section className="section">
            <div className="section__head">
              <h2 className="t-title3">Hosts</h2>
              <span className="t-secondary t-footnote" data-testid="overview-host-counts">
                {hostCounts}
              </span>
            </div>
            {hosts.length === 0 ? (
              <p className="t-secondary hint-panel" role="status" data-testid="overview-hosts-empty">
                No hosts are authorized for this account.
              </p>
            ) : (
              <div className="grid grid--cards">
                {hosts.map((entry) => (
                  <HostCard key={entry.host.hostId} entry={entry} />
                ))}
              </div>
            )}
          </section>

          <Roadmap>
            <section className="section">
              <div className="section__head">
                <h2 className="t-title3">Recent events</h2>
                <Link href="/events" className="ins-more">
                  Show All
                </Link>
              </div>
            </section>
          </Roadmap>
        </div>
      </div>
    </>
  );
}
