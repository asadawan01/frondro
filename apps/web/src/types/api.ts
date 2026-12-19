/**
 * The mock layer's REST shapes, for **roadmap screens only**. `Container` and `ContainerState`
 * match `apps/web/src/lib/api/types.ts`; `Host` and `HostStatus` do **not**: the one wired `Host`
 * (with the six status fields) lives in `@/lib/api/types`, and the envelope `HostStatus` in
 * `@/types/envelopes` (`L1-M4-W01` D17). No wired module imports either name from here — the
 * `mockBoundary.test.ts` A7 guard enforces it. Everything marked "beyond MVP" is what
 * ARCHITECTURE.md describes but the MVP defers, shaped the way §33's domain model suggests so the
 * screens have something honest to render.
 */

export type ContainerState =
  | "created"
  | "running"
  | "paused"
  | "restarting"
  | "removing"
  | "exited"
  | "dead"
  | "unknown";

/** Derived from agent heartbeats (§6.7, §29.3). */
export type HostStatus = "online" | "degraded" | "offline";

export type Host = {
  hostId: string;
  name: string;
  description: string;
  // ---- beyond MVP: the registry + heartbeat detail §19 and §33 describe ----
  status: HostStatus;
  lastSeenAt: string;
  environment: "production" | "staging" | "lab";
  region: string;
  agentId: string;
  agentVersion: string;
  dockerVersion: string;
  os: string;
  cpuCores: number;
  memoryBytes: number;
  activeLogStreams: number;
  activeStatsStreams: number;
  enrolledAt: string;
};

export type PortMapping = { host: number; container: number; protocol: "tcp" | "udp" };
export type Mount = { source: string; target: string; mode: "rw" | "ro" };

export type Container = {
  containerId: string;
  name: string;
  image: string;
  state: ContainerState;
  status: string;
  createdAt: string | null;
};

/** `GET /hosts/:hostId/containers/:containerId` — the normalized inspect (§5.1), never raw Docker. */
export type ContainerDetail = Container & {
  hostId: string;
  startedAt: string | null;
  restartCount: number;
  restartPolicy: string;
  command: string;
  ports: PortMapping[];
  mounts: Mount[];
  networks: string[];
  labels: Record<string, string>;
  composeProject: string | null;
  cpuLimitCores: number | null;
  memoryLimitBytes: number;
  exitCode: number | null;
};

export type Role = "admin" | "operator" | "viewer";

export type Me = {
  username: string;
  displayName: string;
  email: string;
  role: Role;
  /** The central stack's build version from `/me`; absent when the backend sent none (`L2-M4-W19` D6). */
  centralVersion?: string;
};

// ---- beyond MVP ----

export type AccessGrant = { hostId: string; containers: "all" | string[] };

export type User = {
  userId: string;
  displayName: string;
  email: string;
  role: Role;
  lastActiveAt: string | null;
  status: "active" | "invited" | "suspended";
  identity: "password" | "oidc";
  access: AccessGrant[] | "all";
};

export type AuditCategory = "auth" | "host" | "agent" | "permission" | "container" | "access";

export type AuditEvent = {
  auditId: string;
  timestamp: string;
  actor: string;
  category: AuditCategory;
  action: string;
  target: string;
  detail: string;
  ip: string;
  outcome: "success" | "denied";
};

export type HistoricalLogHit = {
  id: string;
  timestamp: string;
  hostId: string;
  containerId: string;
  containerName: string;
  stream: "stdout" | "stderr";
  message: string;
};

export type ApiErrorCode = "unauthenticated" | "forbidden" | "host_not_found" | "host_unavailable" | "not_found";

export class ApiError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: ApiErrorCode,
    public readonly hostId?: string,
  ) {
    super(code);
  }
}
