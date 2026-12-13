"use client";

/**
 * System Health (ARCHITECTURE.md §30 health checks, §31 metrics, §6.8 JetStream limits).
 *
 * The platform watching itself, laid out in the order data travels: agents, Core NATS,
 * JetStream, backend, Centrifugo, browsers. The counters are the MVP metric set — the ones that
 * prove the lease and backpressure machinery is doing its job — so a calm page means "bounded
 * and keeping up", and the two numbers that should stay at zero are easy to find.
 */

import { AppWindow, CircleCheck, CircleMinus, Database, Radio, Server, ServerCog, TriangleAlert, Waypoints, type LucideIcon } from "lucide-react";
import { useEffect, useState } from "react";

import { formatBytes, formatClock, formatCount } from "@/lib/format";
import { useWorldVersion } from "@/mock/hooks";
import { realtime } from "@/mock/realtime";
import { world } from "@/mock/world";
import { Toolbar } from "@/shell/AppShell";
import { Meter, Sparkline } from "@/ui/charts";
import { Badge, ScopeTag } from "@/ui/feedback";

const MB = 1024 ** 2;
const GB = 1024 ** 3;
const HISTORY = 60;
/** `Sparkline` places by time (`L1-M5-W11` D9): the mock ticks every 1 s, so sample i sits at i s. */
const TICKS = Array.from({ length: HISTORY }, (_, i) => i * 1_000);

// ---------------------------------------------------------------- live numbers
type Metrics = {
  connections: number;
  logSubs: number;
  statsSubs: number;
  dockerStreams: number;
  leases: number;
  dropped: number;
  overflows: number;
  publishErrors: number;
  latencyMs: number;
  pending: number;
  ackPending: number;
  redeliveries: number;
  logsBytes: number;
  eventsBytes: number;
};
type MetricKey = keyof Metrics;

const clamp = (v: number, min: number, max: number): number => Math.min(max, Math.max(min, v));
/** Mostly holds still; occasionally steps by one. Counts of people and streams move like this. */
const drift = (v: number, min: number, max: number, p = 0.18): number => (Math.random() < p ? clamp(v + (Math.random() < 0.5 ? -1 : 1), min, max) : v);

function upstreamLogStreams(): number {
  // Streams other viewers hold open, as the agents' heartbeats report them, plus this browser's own.
  return world.hosts().reduce((sum, h) => sum + (h.status === "offline" ? 0 : h.activeLogStreams), 0) + realtime.activeSources().logs;
}

function step(m: Metrics): Metrics {
  const dockerStreams = upstreamLogStreams();
  const logSubs = Math.max(dockerStreams, drift(m.logSubs, dockerStreams, dockerStreams + 5));
  const statsSubs = drift(m.statsSubs, 2, 7);
  const spike = Math.random() < 0.05;
  return {
    connections: drift(m.connections, 8, 16),
    logSubs,
    statsSubs,
    dockerStreams,
    leases: dockerStreams + Math.min(statsSubs, 4),
    dropped: m.dropped + (Math.random() < 0.0015 ? 40 + Math.floor(Math.random() * 300) : 0),
    overflows: m.overflows,
    publishErrors: m.publishErrors,
    latencyMs: clamp(m.latencyMs * 0.7 + (spike ? 96 : 38 + (Math.random() - 0.5) * 16) * 0.3, 22, 140),
    pending: clamp(Math.round(m.pending * 0.5 + (spike ? 38 : Math.random() * 9)), 0, 40),
    ackPending: clamp(Math.round(m.ackPending * 0.5 + Math.random() * 5), 0, 12),
    redeliveries: m.redeliveries + (Math.random() < 0.004 ? 1 : 0),
    logsBytes: clamp(m.logsBytes + (Math.random() - 0.48) * 3 * MB, 380 * MB, 470 * MB),
    eventsBytes: clamp(m.eventsBytes + (Math.random() - 0.4) * 0.02 * MB, 17 * MB, 22 * MB),
  };
}

function useMetrics(): { now: Metrics; series: Record<MetricKey, number[]>; updatedAt: string } {
  const [state, setState] = useState(() => {
    let m: Metrics = { connections: 12, logSubs: 6, statsSubs: 4, dockerStreams: upstreamLogStreams(), leases: 7, dropped: 0, overflows: 0, publishErrors: 0, latencyMs: 38, pending: 3, ackPending: 2, redeliveries: 3, logsBytes: 412 * MB, eventsBytes: 18 * MB };
    const keys = Object.keys(m) as MetricKey[];
    const series = Object.fromEntries(keys.map((k) => [k, [] as number[]])) as Record<MetricKey, number[]>;
    // A minute of history up front, so the sparklines open full rather than drawing in.
    for (let i = 0; i < HISTORY; i++) {
      m = step(m);
      for (const k of keys) series[k].push(m[k]);
    }
    return { now: m, series, updatedAt: new Date().toISOString() };
  });

  useEffect(() => {
    const id = window.setInterval(() => {
      setState((prev) => {
        const now = step(prev.now);
        const series = {} as Record<MetricKey, number[]>;
        for (const k of Object.keys(now) as MetricKey[]) series[k] = [...prev.series[k].slice(-(HISTORY - 1)), now[k]];
        return { now, series, updatedAt: new Date().toISOString() };
      });
    }, 1000);
    return () => window.clearInterval(id);
  }, []);

  return state;
}

// ---------------------------------------------------------------- pieces
type Health = "ok" | "warn";

function Stage({ icon: Icon, name, health, status, facts }: { icon: LucideIcon; name: string; health: Health; status: string; facts: [string, string] }): React.JSX.Element {
  return (
    <li className="card adm-stage">
      <div className="row">
        <span className="tile tile--ink">
          <Icon />
        </span>
        <span className="adm-stage__name t-truncate">{name}</span>
      </div>
      <div>
        <Badge tone={health === "ok" ? "green" : "orange"} icon={health === "ok" ? CircleCheck : TriangleAlert}>
          {status}
        </Badge>
      </div>
      <div className="adm-stage__facts">
        <span>{facts[0]}</span>
        <span>{facts[1]}</span>
      </div>
    </li>
  );
}

function Fact({ label, children }: { label: string; children: React.ReactNode }): React.JSX.Element {
  return (
    <div className="adm-fact">
      <small>{label}</small>
      <span className="t-num">{children}</span>
    </div>
  );
}

type StreamCardProps = { name: string; carries: string; used: number; max: number; maxAge: string; consumer: string; pending: number; ackPending: number; redeliveries: number };

function StreamCard({ name, carries, used, max, maxAge, consumer, pending, ackPending, redeliveries }: StreamCardProps): React.JSX.Element {
  return (
    <section className="card card--pad adm-stream" aria-label={name}>
      <div className="row">
        <span className="tile tile--ink">
          <Database />
        </span>
        <div className="col grow">
          <h3 className="t-headline mono">{name}</h3>
          <span className="t-footnote t-secondary">{carries}</span>
        </div>
      </div>

      <div>
        <div className="adm-stream__usage">
          <span className="t-title3 t-num">{formatBytes(used)}</span>
          <span className="t-secondary">of {formatBytes(max, 0)}</span>
          <span className="spacer" />
          <span className="t-footnote t-secondary t-num">{Math.round((used / max) * 100)}% used</span>
        </div>
        <div style={{ marginTop: 8 }}>
          <Meter value={used} max={max} label={`${name} storage used`} size="lg" />
        </div>
        <p className="t-footnote t-tertiary" style={{ marginTop: 8 }}>
          Bounded by design — oldest data is discarded at the limit.
        </p>
      </div>

      <div className="adm-stream__facts">
        <Fact label="Max age">{maxAge}</Fact>
        <Fact label="Storage">File</Fact>
        <Fact label="Replicas">1</Fact>
        <Fact label="Discard">Old</Fact>
      </div>

      <div className="adm-consumer">
        <div className="col">
          <span className="t-caption t-secondary">Durable consumer</span>
          <span className="inline-id t-truncate">{consumer}</span>
        </div>
        <Fact label="Pending">{pending}</Fact>
        <Fact label="Ack pending">{ackPending}</Fact>
        <Fact label="Redeliveries">{formatCount(redeliveries)}</Fact>
      </div>
    </section>
  );
}

function StatTile({ label, value, unit, series, max, alert }: { label: string; value: string; unit?: string; series: number[]; max?: number; alert?: boolean }): React.JSX.Element {
  return (
    <div className="card adm-stat">
      <span className="adm-stat__label t-footnote t-secondary">
        {alert && <TriangleAlert aria-label="Needs attention" />}
        {label}
      </span>
      <span className="t-title2">
        {value}
        {unit && <span className="adm-stat__unit">{unit}</span>}
      </span>
      <Sparkline times={TICKS} values={series} windowMs={(HISTORY - 1) * 1_000} height={30} max={max} color={alert ? "var(--orange-fill)" : "var(--series-1)"} label={`${label}, last minute`} />
    </div>
  );
}

function ReadyRow({ label, detail, value, off }: { label: string; detail?: string; value: string; off?: boolean }): React.JSX.Element {
  return (
    <div className="group__row">
      {off ? <CircleMinus className="adm-ready-icon is-off" /> : <CircleCheck className="adm-ready-icon" />}
      <span className="group__label">
        {label}
        {detail && <small>{detail}</small>}
      </span>
      <span className="group__value">{value}</span>
    </div>
  );
}

// ---------------------------------------------------------------- page
export function HealthPage(): React.JSX.Element {
  useWorldVersion();
  const { now, series, updatedAt } = useMetrics();

  const hosts = world.hosts();
  const online = hosts.filter((h) => h.status === "online").length;
  const degraded = hosts.filter((h) => h.status === "degraded").length;
  const offline = hosts.filter((h) => h.status === "offline").length;
  const agentsOk = online === hosts.length;
  const fleet = [degraded > 0 ? `${degraded} degraded` : null, offline > 0 ? `${offline} offline` : null].filter(Boolean).join(" · ");

  return (
    <>
      <Toolbar title="System Health" subtitle={`Updated ${formatClock(updatedAt)}`} />

      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <div className="col">
              <h1 className="t-title1 adm-h1">
                System Health
                <ScopeTag scope="later" section="§30" />
              </h1>
              <p className="page__lede">How the platform itself is doing, in the order data travels from a Docker host to a browser.</p>
            </div>
          </div>

          <div className={`card adm-overall ${agentsOk ? "" : "is-warn"}`} role="status">
            {agentsOk ? <CircleCheck /> : <TriangleAlert />}
            <div className="col grow">
              <span className="t-headline">{agentsOk ? "All systems operational" : "Core services are operational"}</span>
              <span className="t-secondary">
                {agentsOk ? `All ${hosts.length} agents are reporting.` : `${online} of ${hosts.length} agents are reporting. ${fleet.replace(" · ", ", ")}.`}{" "}
                {now.dropped === 0 ? "Nothing is being dropped." : `${formatCount(now.dropped)} log entries dropped since start.`}
              </span>
            </div>
            <span className="t-footnote t-tertiary">Updated just now</span>
          </div>

          <section className="section">
            <div className="section__head">
              <h2 className="t-title3">Pipeline</h2>
              <span className="t-secondary">Docker host to browser</span>
            </div>
            <ol className="adm-pipeline">
              <Stage icon={Server} name="Agents" health={agentsOk ? "ok" : "warn"} status={agentsOk ? "Reporting" : `${online} of ${hosts.length} reporting`} facts={[`Heartbeats ${online} of ${hosts.length}`, fleet || "None degraded or offline"]} />
              <Stage icon={Waypoints} name="NATS Core" health="ok" status="Healthy" facts={["Request/reply healthy", "Reconnects 0 · no-responder 0"]} />
              <Stage icon={Database} name="JetStream" health="ok" status="Healthy" facts={["2 streams · file storage", `Consumer pending ${now.pending}`]} />
              <Stage icon={ServerCog} name="Backend" health="ok" status="Ready" facts={["4 of 4 required checks", "1 replica · shared durable consumer"]} />
              <Stage icon={Radio} name="Centrifugo" health="ok" status="Healthy" facts={[`${now.connections} connections`, "1 node · in-memory engine"]} />
              <Stage icon={AppWindow} name="Browsers" health="ok" status="Live" facts={[`${now.logSubs} log subscriptions`, `${now.statsSubs} stats subscriptions`]} />
            </ol>
          </section>

          <section className="section">
            <div className="section__head">
              <h2 className="t-title3">JetStream streams</h2>
              <ScopeTag scope="mvp" section="§6.8" />
            </div>
            <div className="grid grid--2">
              <StreamCard name="OBS_LOGS" carries="Log batches from every agent" used={now.logsBytes} max={1 * GB} maxAge="10 min" consumer="backend-realtime-logs" pending={now.pending} ackPending={now.ackPending} redeliveries={now.redeliveries} />
              <StreamCard name="OBS_EVENTS" carries="Docker lifecycle events and stream status" used={now.eventsBytes} max={256 * MB} maxAge="24 h" consumer="backend-realtime-events" pending={0} ackPending={0} redeliveries={0} />
            </div>
          </section>

          <section className="section">
            <div className="section__head">
              <h2 className="t-title3">Backend readiness</h2>
            </div>
            <div className="group">
              <ReadyRow label="Configuration loaded" value="Loaded" />
              <ReadyRow label="Core NATS connected" detail="Request/reply and live stats" value="1 server · 3 ms" />
              <ReadyRow label="JetStream stream and consumer access" detail="OBS_LOGS, OBS_EVENTS" value="2 consumers bound" />
              <ReadyRow label="Centrifugo publish" value="Reachable · 4 ms" />
              <ReadyRow label="Database" detail="Not required until users and permissions are stored" value="Not configured" off />
            </div>
            <p className="group-note">This is what the backend’s readiness endpoint reports. Agents expose no inbound health port; their liveness is the heartbeat they publish.</p>
          </section>

          <section className="section">
            <div className="section__head">
              <h2 className="t-title3">Live counters</h2>
              <span className="t-secondary">Last minute</span>
              <ScopeTag scope="mvp" section="§31" />
            </div>
            <div className="grid grid--tiles">
              <StatTile label="Browser connections" value={formatCount(now.connections)} series={series.connections} max={20} />
              <StatTile label="Log subscriptions" value={formatCount(now.logSubs)} series={series.logSubs} max={16} />
              <StatTile label="Docker log streams" value={formatCount(now.dockerStreams)} series={series.dockerStreams} max={16} />
              <StatTile label="Stream leases" value={formatCount(now.leases)} series={series.leases} max={20} />
              <StatTile label="Entries dropped" value={formatCount(now.dropped)} series={series.dropped} alert={now.dropped > 0} />
              <StatTile label="Queue overflows" value={formatCount(now.overflows)} series={series.overflows} alert={now.overflows > 0} />
              <StatTile label="Publish errors" value={formatCount(now.publishErrors)} series={series.publishErrors} alert={now.publishErrors > 0} />
              <StatTile label="End-to-end latency" value={String(Math.round(now.latencyMs))} unit="ms" series={series.latencyMs} max={150} />
            </div>
            <p className="group-note">Several browsers watching one container still count as one Docker log stream. Leases expire on their own, so a stream never outlives the people watching it.</p>
          </section>
        </div>
      </div>
    </>
  );
}
