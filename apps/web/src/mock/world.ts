/**
 * The mock "world": the hosts and containers every screen reads, plus a change signal.
 *
 * It stands in for the backend's host registry and the agents' container inventory. The
 * prototype panel mutates it (stop a container, take an agent offline) and the realtime layer
 * reacts, so state changes flow through the same channels they would in the real system.
 */

import type { Container, ContainerDetail, ContainerState, Host, HostStatus } from "@/types/api";

/** Drives which log lines and which resource curve a container produces. */
export type Profile =
  | "nginx"
  | "api"
  | "postgres"
  | "redis"
  | "worker"
  | "tailscale"
  | "traefik"
  | "nats"
  | "mailhog"
  | "job"
  | "crashloop";

export type WorldContainer = ContainerDetail & { profile: Profile };

// A small seeded PRNG so ids are stable across reloads (deep links keep working).
function mulberry32(seed: number): () => number {
  let a = seed;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const seeded = mulberry32(20260907);
function hexId(length = 64): string {
  let out = "";
  while (out.length < length) out += Math.floor(seeded() * 16).toString(16);
  return out;
}

const MIN = 60_000;
const HOUR = 60 * MIN;
const DAY = 24 * HOUR;
const GB = 1024 ** 3;
const MB = 1024 ** 2;
const ago = (ms: number): string => new Date(Date.now() - ms).toISOString();

const hosts: Host[] = [
  {
    hostId: "host_01",
    name: "production-01",
    description: "Primary application host",
    status: "online",
    lastSeenAt: ago(4_000),
    environment: "production",
    region: "eu-central",
    agentId: "agent_8ef21c",
    agentVersion: "0.4.2",
    dockerVersion: "28.3.1",
    os: "Ubuntu 24.04 LTS",
    cpuCores: 8,
    memoryBytes: 32 * GB,
    activeLogStreams: 3,
    activeStatsStreams: 2,
    enrolledAt: ago(212 * DAY),
  },
  {
    hostId: "host_prod_eu_02",
    name: "production-02",
    description: "Secondary application host",
    status: "online",
    lastSeenAt: ago(7_000),
    environment: "production",
    region: "eu-west",
    agentId: "agent_31b09d",
    agentVersion: "0.4.2",
    dockerVersion: "28.3.1",
    os: "Ubuntu 24.04 LTS",
    cpuCores: 8,
    memoryBytes: 32 * GB,
    activeLogStreams: 1,
    activeStatsStreams: 1,
    enrolledAt: ago(180 * DAY),
  },
  {
    hostId: "host_stg_01",
    name: "staging-01",
    description: "Pre-release environment",
    status: "degraded",
    lastSeenAt: ago(38_000),
    environment: "staging",
    region: "eu-central",
    agentId: "agent_c77a10",
    agentVersion: "0.4.1",
    dockerVersion: "27.5.0",
    os: "Debian 12",
    cpuCores: 4,
    memoryBytes: 16 * GB,
    activeLogStreams: 0,
    activeStatsStreams: 0,
    enrolledAt: ago(96 * DAY),
  },
  {
    hostId: "host_lab_03",
    name: "lab-03",
    description: "Bench machine under the desk",
    status: "offline",
    lastSeenAt: ago(2 * DAY + 3 * HOUR),
    environment: "lab",
    region: "on-prem",
    agentId: "agent_02fd4e",
    agentVersion: "0.3.9",
    dockerVersion: "26.1.4",
    os: "Fedora 41",
    cpuCores: 16,
    memoryBytes: 64 * GB,
    activeLogStreams: 0,
    activeStatsStreams: 0,
    enrolledAt: ago(40 * DAY),
  },
];

type Seed = {
  name: string;
  image: string;
  profile: Profile;
  state?: ContainerState;
  upMs?: number;
  ports?: [number, number][];
  memLimit?: number;
  cpuLimit?: number | null;
  project?: string;
  exitCode?: number | null;
  restarts?: number;
  command?: string;
};

function uptimeText(ms: number): string {
  if (ms < HOUR) return `Up ${Math.max(1, Math.round(ms / MIN))} minutes`;
  if (ms < 2 * DAY) return `Up ${Math.round(ms / HOUR)} hours`;
  return `Up ${Math.round(ms / DAY)} days`;
}

function build(hostId: string, s: Seed): WorldContainer {
  const state = s.state ?? "running";
  const upMs = s.upMs ?? 3 * HOUR;
  const project = s.project ?? "shop";
  const status =
    state === "running"
      ? uptimeText(upMs)
      : state === "exited"
        ? `Exited (${s.exitCode ?? 0}) ${Math.round(upMs / HOUR)} hours ago`
        : state === "restarting"
          ? "Restarting (1) 4 seconds ago"
          : state === "paused"
            ? `${uptimeText(upMs)} (Paused)`
            : "";
  return {
    hostId,
    containerId: hexId(),
    name: s.name,
    image: s.image,
    state,
    status,
    createdAt: ago(upMs + 9 * DAY),
    startedAt: state === "exited" ? ago(upMs + 40_000) : ago(upMs),
    restartCount: s.restarts ?? 0,
    restartPolicy: s.profile === "job" ? "no" : "unless-stopped",
    command: s.command ?? "",
    ports: (s.ports ?? []).map(([host, container]) => ({ host, container, protocol: "tcp" as const })),
    mounts:
      s.profile === "postgres"
        ? [{ source: "pgdata", target: "/var/lib/postgresql/data", mode: "rw" }]
        : s.profile === "nginx" || s.profile === "traefik"
          ? [{ source: `/srv/${project}/conf`, target: "/etc/conf.d", mode: "ro" }]
          : [],
    networks: [`${project}_default`],
    labels: {
      "com.docker.compose.project": project,
      "com.docker.compose.service": s.name.replace(`${project}-`, ""),
      "org.opencontainers.image.source": `https://git.example.com/${project}/${s.name}`,
    },
    composeProject: project,
    cpuLimitCores: s.cpuLimit ?? null,
    memoryLimitBytes: s.memLimit ?? 2 * GB,
    exitCode: s.exitCode ?? null,
    profile: s.profile,
  };
}

const containers = new Map<string, WorldContainer[]>([
  [
    "host_01",
    [
      { name: "api", image: "registry.example.com/shop/api:2.14.0", profile: "api", upMs: 3 * HOUR, ports: [[8080, 8080]], memLimit: 1 * GB, cpuLimit: 2, command: "/app/server --config /etc/api.yaml" },
      { name: "web", image: "nginx:1.29-alpine", profile: "nginx", upMs: 6 * DAY, ports: [[443, 443], [80, 80]], memLimit: 512 * MB, command: "nginx -g 'daemon off;'" },
      { name: "worker", image: "registry.example.com/shop/worker:2.14.0", profile: "worker", upMs: 3 * HOUR, memLimit: 1 * GB, cpuLimit: 1, command: "/app/worker --queues default,mail" },
      { name: "postgres", image: "postgres:17.4", profile: "postgres", upMs: 21 * DAY, ports: [[5432, 5432]], memLimit: 4 * GB, command: "postgres -c shared_buffers=1GB" },
      { name: "redis", image: "redis:8.0-alpine", profile: "redis", upMs: 21 * DAY, memLimit: 512 * MB, command: "redis-server --appendonly yes" },
      { name: "tailscale", image: "tailscale/tailscale:latest", profile: "tailscale", upMs: 12 * DAY, memLimit: 256 * MB, project: "infra", command: "/usr/local/bin/containerboot" },
      { name: "traefik", image: "traefik:v3.4", profile: "traefik", upMs: 12 * DAY, ports: [[8443, 443]], memLimit: 256 * MB, project: "infra", command: "traefik --providers.docker" },
      { name: "thumbnailer", image: "registry.example.com/shop/thumbnailer:0.9.1", profile: "crashloop", state: "restarting", upMs: 4_000, restarts: 14, memLimit: 512 * MB, command: "/app/thumbnailer" },
      { name: "db-migrate", image: "registry.example.com/shop/api:2.14.0", profile: "job", state: "exited", upMs: 3 * HOUR, exitCode: 0, command: "/app/migrate up" },
    ].map((s) => build("host_01", s as Seed)),
  ],
  [
    "host_prod_eu_02",
    [
      { name: "api", image: "registry.example.com/shop/api:2.14.0", profile: "api", upMs: 3 * HOUR, ports: [[8080, 8080]], memLimit: 1 * GB, cpuLimit: 2 },
      { name: "web", image: "nginx:1.29-alpine", profile: "nginx", upMs: 6 * DAY, ports: [[443, 443]], memLimit: 512 * MB },
      { name: "worker", image: "registry.example.com/shop/worker:2.14.0", profile: "worker", upMs: 3 * HOUR, memLimit: 1 * GB },
      { name: "nats", image: "nats:2.12-alpine", profile: "nats", upMs: 30 * DAY, ports: [[4222, 4222]], memLimit: 1 * GB, project: "infra" },
      { name: "tailscale", image: "tailscale/tailscale:latest", profile: "tailscale", upMs: 30 * DAY, memLimit: 256 * MB, project: "infra" },
    ].map((s) => build("host_prod_eu_02", s as Seed)),
  ],
  [
    "host_stg_01",
    [
      { name: "api", image: "registry.example.com/shop/api:2.15.0-rc.2", profile: "api", upMs: 40 * MIN, ports: [[8080, 8080]], memLimit: 1 * GB },
      { name: "web", image: "nginx:1.29-alpine", profile: "nginx", upMs: 2 * DAY, ports: [[80, 80]], memLimit: 256 * MB },
      { name: "postgres", image: "postgres:17.4", profile: "postgres", upMs: 9 * DAY, memLimit: 2 * GB },
      { name: "mailhog", image: "mailhog/mailhog:v1.0.1", profile: "mailhog", state: "paused", upMs: 9 * DAY, ports: [[8025, 8025]], memLimit: 128 * MB },
    ].map((s) => build("host_stg_01", s as Seed)),
  ],
  ["host_lab_03", []],
]);

// ---- change signal ----
type Listener = () => void;
const listeners = new Set<Listener>();
let version = 0;

function touch(): void {
  version++;
  listeners.forEach((l) => l());
}

export const world = {
  subscribe(listener: Listener): () => void {
    listeners.add(listener);
    return () => listeners.delete(listener);
  },
  version: (): number => version,
  /** Signal a change the world itself made no record of (MVP-M4-W03: the unforwarded pause). */
  touch,

  hosts: (): Host[] => hosts,
  host: (hostId: string): Host | undefined => hosts.find((h) => h.hostId === hostId),
  containers: (hostId: string): WorldContainer[] => containers.get(hostId) ?? [],
  container: (hostId: string, containerId: string): WorldContainer | undefined =>
    (containers.get(hostId) ?? []).find((c) => c.containerId === containerId),
  allContainers: (): WorldContainer[] => [...containers.values()].flat(),

  setHostStatus(hostId: string, status: HostStatus): void {
    const host = hosts.find((h) => h.hostId === hostId);
    if (!host) return;
    host.status = status;
    if (status === "online") host.lastSeenAt = new Date().toISOString();
    touch();
  },

  setContainerState(hostId: string, containerId: string, state: ContainerState, exitCode?: number): void {
    const c = this.container(hostId, containerId);
    if (!c) return;
    c.state = state;
    if (state === "running") {
      c.startedAt = new Date().toISOString();
      c.status = "Up Less than a second";
      c.exitCode = null;
    } else if (state === "exited") {
      c.exitCode = exitCode ?? 0;
      c.status = `Exited (${c.exitCode}) Less than a second ago`;
    } else if (state === "restarting") {
      c.restartCount++;
      c.status = "Restarting";
    } else if (state === "paused") {
      c.status = `${c.status.replace(" (Paused)", "")} (Paused)`;
    }
    touch();
  },

  addHost(host: Host): void {
    hosts.push(host);
    containers.set(host.hostId, []);
    touch();
  },

  /** Heartbeats keep "last seen" honest for hosts that are online. */
  tickHeartbeats(): void {
    const now = Date.now();
    for (const h of hosts) if (h.status === "online") h.lastSeenAt = new Date(now - Math.random() * 9000).toISOString();
    touch();
  },
};

export function toContainer(c: WorldContainer): Container {
  return {
    containerId: c.containerId,
    name: c.name,
    image: c.image,
    state: c.state,
    status: c.status,
    createdAt: c.createdAt,
  };
}
