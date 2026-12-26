/**
 * The REST response shapes the browser consumes, mirrored from the backend's own models —
 * `apps/backend/internal/api/resources.go`, `internal/containers/models.go` and
 * `internal/api/errors.go`. Field names are exactly what is on the wire (camelCase in the
 * browser, per `MVP_DESIGN.md` §6.4).
 */

import type { LogLevel } from "@/lib/logLevel";
import type { HostStatusReasonType, HostStatusValueType, LogStream, Stats } from "@/types/envelopes";

/** Every browser-visible body carries `version` (MVP_SCOPE.md §5 Q24). */
export const RESPONSE_VERSION = 1;

/**
 * The error codes the backend defines (`api/errors.go:15-53`). Only the ones a caller
 * branches on are named; any other code lands in the generic error state.
 */
export const ErrorCode = {
  Unauthenticated: "unauthenticated",
  HostNotFound: "host_not_found",
  HostUnavailable: "host_unavailable",
  BadGateway: "bad_gateway",
  /** Every agent tail slot is taken; transient, and the only status the tail fetch retries (`MVP-M5-W13` D11). */
  Busy: "busy",
  /**
   * A non-admin on an admin route (`api/errors.go:22`), and the admin relays' own cross-origin
   * refusal (`L1-M7-W15` D10): one code, so a caller branches once.
   */
  Forbidden: "forbidden",
  // The admin MCP-token API's own codes (`L1-M7-B22` §6.3); each is a branch in the Settings MCP access card (`L1-M7-W16`).
  BadRequest: "bad_request",
  UnsupportedMediaType: "unsupported_media_type",
  InvalidLabel: "invalid_label",
  InvalidExpiry: "invalid_expiry",
  TokenNotFound: "token_not_found",
  TooManyTokens: "too_many_tokens",
  // The history routes' own codes (`L1-M9-B26` §6.7), each a distinct outcome in `logHistory.ts` (`L1-M9-W17` D7).
  ArchiveDisabled: "archive_disabled",
  ArchiveUnavailable: "archive_unavailable",
  InvalidCursor: "invalid_cursor",
  /** The admin history delete refused for a container Docker still has (`L1-M9-B28` D6): 409. */
  ContainerNotRemoved: "container_not_removed",
  // The metrics history's own codes (`L2-M2-B05` D9/D25, §6.10), each a distinct outcome in `statsHistory.ts` (`L2-M2-W01` D15).
  MetricsDisabled: "metrics_disabled",
  MetricsUnavailable: "metrics_unavailable",
  // The admin host API's own codes the page branches on (`L2-M5-B12`); every other one shows its `message` (`L2-M5-W23` D22).
  NotFound: "not_found",
  NotPending: "not_pending",
  NoRotation: "no_rotation",
  OutcomeUnknown: "outcome_unknown",
} as const;

/** The two `hostStatus` values a `503 host_unavailable` carries (`api/errors.go:31-39`, `L1-M2-B07` D7). */
export const HOST_STATUS_DEGRADED = "degraded"; // per-request: asked, no usable answer
export const HOST_STATUS_OFFLINE = "offline"; // derived offline: refused unasked by the gate

/**
 * Every error body. `hostId` and `hostStatus` appear on the `503 host_unavailable` only
 * (`api/errors.go:31-48`).
 */
export type ApiError = {
  version: number;
  error: string;
  hostId?: string;
  hostStatus?: string;
};

/**
 * The six status fields both host routes carry (`resources.go` `hostView` embeds
 * `centrifugo.HostStatusFields`; `L1-M2-B06` D5–D8). Always present: the four record fields are
 * `null` until the backend has a heartbeat, and `reasons` is `[]`, never `null`.
 */
export type HostStatusFields = {
  status: HostStatusValueType;
  reasons: HostStatusReasonType[];
  /** UTC RFC 3339 with three fractional digits. Parse it — never string-compare it. */
  lastSeenAt: string | null;
  agentId: string | null;
  agentVersion: string | null;
  clockOffsetMs: number | null;
};

/**
 * One viewable Docker host: a `GET /api/v1/hosts` item (`resources.go` `hostView`). The one wired
 * `Host` type (`L1_SCOPE.md` §3.5.7); the mock `Host` in `@/types/api` is for roadmap screens only.
 */
export type Host = { hostId: string; name: string; description: string } & HostStatusFields;

/** The container lifecycle states the agent normalizes to (`containers/models.go:68-97`). */
export type ContainerState =
  | "created"
  | "running"
  | "paused"
  | "restarting"
  | "removing"
  | "exited"
  | "dead"
  | "unknown";

/**
 * One container in a host's inventory (`containers/models.go:18-25`). `containerId` is the
 * full 64-hex id, `status` may be `""`, and `createdAt` is second-precision RFC 3339 UTC or
 * `null`.
 */
export type Container = {
  containerId: string;
  name: string;
  image: string;
  state: ContainerState;
  status: string;
  createdAt: string | null;
};

/** `GET /api/v1/hosts` (`resources.go` `listHosts`) — `hosts` is `[]`, never `null`. Narrow it with `hostsFromBody`. */
export type HostsResponse = { version: number; hosts: Host[] };

/** `GET /api/v1/hosts/{hostId}`'s `docker` object (`resources.go` `dockerView`, from `HostInfo`, `control.proto:42-52`). */
export type HostDocker = {
  engineVersion: string;
  os: string;
  architecture: string;
  containersTotal: number;
  containersRunning: number;
  containersPaused: number;
  containersStopped: number;
};

/** `GET /api/v1/hosts/{hostId}` (`resources.go` `getHost`). The Overview reads only `docker` (`L1-M4-W03` D1). Narrow it with `hostDockerFromBody`. */
export type HostDetailResponse = { version: number; host: Host & { docker: HostDocker } };

/** `GET /api/v1/hosts/{hostId}/containers` (`resources.go` `listContainers`). */
export type ContainersResponse = { version: number; containers: Container[] };

/**
 * `GET /api/v1/me` (`resources.go` `me`). `role` is one of `admin`, `operator`, `viewer` for a
 * store-backed user (`L1-M7-B20`), but typed as a plain optional string: `meFromResponse` narrows it.
 * `centralVersion` is the backend's build version, a stamped string or `dev` (`L2-M4-W19` D1, D2);
 * `meFromResponse` keeps it only as a non-empty string.
 */
export type MeResponse = { version: number; user: { username: string; role?: string }; centralVersion?: string };

/**
 * One line of a log tail (`api/logstail.go:72-78`, from `TailEntry`, `control.proto:143-148`). It
 * carries no sequence and no generation. `message` is byte-identical to the live entry's, and
 * `dataTruncated` marks a rune-aligned prefix of the line.
 */
export type LogTailEntry = { timestamp: string; stream: LogStream; message: string; dataTruncated: boolean };

/** `GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/tail` (`api/logstail.go:80-85`); entries oldest first. */
export type LogTailResponse = { version: number; entries: LogTailEntry[]; truncated: boolean; until: string };

/**
 * `GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/window` (`api/statswindow.go:39-44`,
 * `L1-M5-B15`): oldest first and never sorted; each sample is exactly the live `stats` envelope;
 * `[]` = no window (unsampled, aged out, nonexistent or the sampler off — the agent cannot tell
 * these apart).
 */
export type StatsWindowResponse = { version: number; samples: Stats[]; truncated: boolean };

/**
 * One MCP token record (`L1-M7-B22` D3): no hash, no secret, no `expired` field — a client derives
 * that from `expiresAt <= now`. Times are RFC 3339, whole seconds, `Z`.
 */
export type McpToken = { id: string; label: string; owner: string; createdAt: string; expiresAt: string };

/** `GET /api/admin/mcp-tokens` 200: every owner's tokens, in creation order, `[]` when none. */
export type McpTokenList = { version: number; mcpEnabled: boolean; tokens: McpToken[] };

/** `POST /api/admin/mcp-tokens` 201 — the only body that ever carries `secret`. */
export type McpTokenCreated = { version: number; token: McpToken; secret: string };

/** `PATCH /api/admin/mcp-tokens/{id}` 200. */
export type McpTokenUpdated = { version: number; token: McpToken };

// The admin host API (`api/adminhosts.go`, `L2-M5-B12`), narrowed in `adminHosts.ts` (`L2-M5-W23` §6.3).
/** The issuer's states (`issuer/issuer.go`); a host has exactly one. */
export type AdminHostState = "pending" | "active" | "rotation_waiting" | "rotation_interrupted" | "removal_interrupted" | "needs_cli";
/** What the issuer allows for a host now. It is the only judge of that (D-400). */
export type AdminHostAction = "edit" | "new_token" | "restart_rotation" | "cancel_token" | "cancel" | "finish" | "remove";
export type AdminHostProtection = "" | "central_agent" | "multihost_agent" | "last_host";
export type HostTokenKind = "enroll" | "rotate";
/** An outstanding token's facts, never its text. */
export type AdminHostToken = { kind: HostTokenKind; issuedAt: string; expiresAt: string; expired: boolean };
/**
 * A rotation that waits for **Finish** (`L2-M5-W24` D1, D5). `restartedAt` is when a new agent session
 * replaced another one after the identity was issued, as far as the backend saw it: a restart, never
 * proof of the identity in use. `previousRevoked`: a Finish has begun and only needs completing.
 */
export type AdminHostRotation = { restartedAt: string | null; previousRevoked: boolean };
/** One host of the admin list: its identity and what may be done, with no status, version or last-seen time. */
export type AdminHost = {
  hostId: string;
  name: string;
  description: string;
  state: AdminHostState;
  holdsOwnKey: boolean;
  protected: AdminHostProtection;
  identityIssuedAt: string | null;
  token: AdminHostToken | null;
  actions: AdminHostAction[];
  cliHint: string;
  /** `null` except in `rotation_waiting`. */
  rotation: AdminHostRotation | null;
};
/** Why a new host could not reach central now; `""` = it can. */
export type EnrollmentProblem = "" | "loopback" | "not_on_certificate";
/** `GET /api/admin/hosts` 200. */
export type AdminHostList = { hosts: AdminHost[]; tokenTtlSeconds: number; enrollment: { url: string; pin: string; problem: EnrollmentProblem } };
/** The two 201 answers' token: the only bodies that ever carry `secret`. */
export type IssuedToken = { hostId: string; kind: HostTokenKind; secret: string; expiresAt: string };

/**
 * One archived container's record (`api/history.go:315-328` `recordView`, `L1-M9-B26`): a divider's
 * container, a page's `container` and `candidates`, and the archived list's items. Each time is UTC
 * RFC3339Nano or `null` (never recorded). `removedAt != null` marks a removed container (B26 H4).
 */
export type ArchivedContainer = {
  id: string;
  name: string;
  image: string;
  composeProject: string;
  composeService: string;
  composeNumber: number;
  composeOneoff: boolean;
  createdAt: string | null;
  startedAt: string | null;
  firstArchivedAt: string | null;
  lastArchivedAt: string | null;
  removedAt: string | null;
};

/**
 * One stored row of a history page (`api/history.go:364-373` `lineView`): the live line plus its
 * kind, level, opaque cursor and container. The wire's `level: ""` is `null` here.
 */
export type HistoryLine = {
  kind: "line" | "gap";
  timestamp: string;
  stream: LogStream;
  message: string;
  dataTruncated: boolean;
  level: LogLevel | null;
  cursor: string;
  containerId: string;
};

/** The seam between two chain members (`api/history.go:393-398` `dividerView`); `container` is the earlier one. */
export type HistoryDivider = { kind: "divider"; olderCursor: string; newerCursor: string; container: ArchivedContainer };

export type HistoryEntry = HistoryLine | HistoryDivider;

/** Why a page reached the chain's start (`L1-M9-B26` D-160: `archive-start` is typed but never emitted). */
export type HistoryStartReason = "container-start" | "ambiguous-predecessor" | "retention" | "archive-start";

/**
 * `GET /api/v1/hosts/{hostId}/containers/{containerId}/logs` (`api/history.go:400-411` `pageBody`).
 * `entries` ascend; `older` and `newer` are opaque cursors, `null` at an end.
 */
export type LogPage = {
  version: number;
  entries: HistoryEntry[];
  older: string | null;
  newer: string | null;
  reachedStart: boolean;
  startReason: HistoryStartReason | null;
  candidates: ArchivedContainer[];
  scannedTo: string | null;
  archiveHorizon: string | null;
  container: ArchivedContainer;
};

/** One histogram bucket (`api/history.go:440-444` `bucketView`). */
export type HistogramBucket = { start: string; stdout: number; stderr: number };

/** `GET …/logs/histogram` (`api/history.go:447-455` `histogramBody`). */
export type LogHistogram = {
  version: number;
  from: string;
  to: string;
  stepSeconds: number;
  buckets: HistogramBucket[];
  total: number;
  scannedTo: string | null;
};

/** One line of a cross-container search (`api/logsearch.go` `searchLineView`, `L1-M9-W22`): a history line plus its host. */
export type SearchLine = HistoryLine & { hostId: string };

/** One record of a search page's `containers` (`searchRecordView`): an archived container plus its host. */
export type SearchContainer = ArchivedContainer & { hostId: string };

/** A viewable host the search left out (`L1-M9-W22` D9): `error` is `"archive_unavailable"` or `"archive_disabled"` today. */
export type UnsearchedHost = { hostId: string; error: string };

/**
 * `GET /api/v1/logs/search` (`api/logsearch.go` `searchBody`, `L1-M9-W22` §6.3). `entries` are
 * newest first; `older` is an opaque cursor, `null` iff `reachedStart`.
 */
export type LogSearchPage = {
  version: number;
  entries: SearchLine[];
  older: string | null;
  reachedStart: boolean;
  scannedTo: string | null;
  containers: SearchContainer[];
  searched: number;
  notSearched: number;
  unsearched: UnsearchedHost[];
};

/** `GET /api/v1/logs/histogram` (`searchHistogramBody`): the histogram plus the selection's counts. */
export type LogSearchHistogram = LogHistogram & { searched: number; notSearched: number; unsearched: UnsearchedHost[] };

/**
 * `GET /api/v1/admin/archive/status` (`api/archivestatus.go` `archiveStatusBody`; `L1-M9-W21` §6.2),
 * the admin Archive status card's one read. Each section and host row carries its own status; a
 * section that is not `"ok"` holds zero values to be ignored. Times are UTC RFC 3339 with
 * nanoseconds; byte counts are numbers. Narrow it with `asArchiveStatus` (`archiveStatus.ts`).
 */
export type ArchiveSectionStatus = "ok" | "unavailable";
export type ArchiveContentsStatus = ArchiveSectionStatus | "busy";
export type ArchiveWarning = "filesystem_full" | "filesystem_low" | "near_limit" | "below_two_days";

export type ArchiveStore = {
  status: ArchiveSectionStatus;
  sizeBytes: number;
  limit: { mode: "bytes" | "percent" | "none"; percent: number; bytes: number };
  filesystem: { totalBytes: number; freeBytes: number; readOnly: boolean };
  settings: { retention: string; memoryPercent: number; memoryAllowedBytes: number; memoryLimitBytes: number };
};

export type ArchiveContents = { status: ArchiveContentsStatus; oldestLine: string | null; rows: number; rowsLast24h: number };

/** `maxBytes` −1 is unlimited and `maxAgeSeconds` 0 is unlimited (the NATS conventions). */
export type ArchiveTransport = { status: ArchiveSectionStatus; bytes: number; messages: number; maxBytes: number; maxAgeSeconds: number };

export type ArchiveProjection = {
  bytesPerDay: number;
  diskDays: number | null;
  retentionDays: number | null;
  reachDays: number;
  limitedBy: "disk" | "retention";
  belowTwoDays: boolean;
};

export type ArchiveCollector = {
  status: "reported" | "not_reported" | "no_heartbeat";
  reportedAt: string | null;
  maxContainers: number;
  following: number;
  backfilling: number;
  drained: number;
  overCap: number;
};

export type ArchiveHostRow = {
  hostId: string;
  name: string;
  registered: boolean;
  stateStatus: "ok" | "unavailable" | "not_read";
  containers: number;
  horizon: string | null;
  oldestLine: string | null;
  rowsLast24h: number;
  storedBytesPerDay: number | null;
  collector: ArchiveCollector;
};

export type ArchiveStatus = {
  version: number;
  generatedAt: string;
  store: ArchiveStore;
  contents: ArchiveContents;
  transport: ArchiveTransport;
  projection: ArchiveProjection | null;
  hosts: ArchiveHostRow[];
  warnings: ArchiveWarning[];
};

/**
 * `GET /api/v1/admin/metrics/status` (`api/metricsstatus.go` `metricsStatusBody`; `L2-M2-B05` §6.11),
 * the admin Metrics status card's one read (`L2-M2-W03`). Each section and host row carries its own
 * status; a section that is not `"ok"` holds zero values and nulls to be ignored. The warnings are
 * derived by the backend (D-221). Narrow it with `asMetricsStatus` (`metricsStatus.ts`).
 */
export type MetricsSectionStatus = "ok" | "unavailable";
export type MetricsWarning = "read_only" | "near_floor" | "over_budget" | "budget_exceeded" | "rollup_gaps";
export type MetricsTier = { status: MetricsSectionStatus; dataBytes: number; freeBytes: number; floorBytes: number; readOnly: boolean; retention: string | null; startedAt: string | null };
/** `limitBytes` 0 is no budget; `usedBytes`/`overBudget` are null while the rollup tier is unavailable. */
export type MetricsBudget = { limitBytes: number; usedBytes: number | null; overBudget: boolean | null };
export type MetricsWriter = { status: MetricsSectionStatus; rollupBudgetExceeded: boolean };
export type MetricsClient = { authRetries: number; deleteAuthRetries: number };
export type MetricsPublisher = { status: "on" | "off" | "not_reported" | "no_heartbeat"; reportedAt: string | null; resolutionMs: number; batchesPublished: number; batchesDropped: number; bufferedBytes: number };
/** `none`/`unavailable` ⇒ every state field null and `containers` 0; ages may be negative (host clock skew); `gapWindows` null while the writer is unavailable. */
export type MetricsHostRow = {
  hostId: string;
  name: string;
  state: "ok" | "none" | "unavailable";
  resolutionMs: number | null;
  newestSampleAt: string | null;
  newestSampleAgeSeconds: number | null;
  rollupWatermark: string | null;
  rollupLagSeconds: number | null;
  containers: number;
  gapWindows: number | null;
  publisher: MetricsPublisher;
};
export type MetricsStatus = {
  version: number;
  generatedAt: string;
  tiers: { raw: MetricsTier; rollup: MetricsTier };
  budget: MetricsBudget;
  writer: MetricsWriter;
  transport: ArchiveTransport;
  client: MetricsClient;
  hosts: MetricsHostRow[];
  warnings: MetricsWarning[];
};

/**
 * `GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/history` (`api/statshistory.go:174-200`,
 * `L2-M2-B05` §6.10), as narrowed by `asStatsHistory` (`L2-M2-W01` D13): the wire body with every
 * instant as epoch ms. `times` are window ends, uniform at `stepSeconds`; each column has
 * `times.length` elements and `null` is a gap — a hole, the trailing 30 s at a step under 1 min, or
 * an `unavailable` segment (D9). CPU is percent of one CPU; bytes as stored; network bytes/s.
 */
export type MetricsColumn = readonly (number | null)[];
export type AvgMaxColumns = { avg: MetricsColumn; max: MetricsColumn };
/**
 * A contiguous piece `(from, to]` of the range, in time order, rollup first; each piece's `to` is the
 * next one's `from` (B05 D23). One or two per tier run, more when a chain member's tier failed: that
 * member's share is its own `unavailable` piece (`L2-M4-B10` D7, D-217; `L2-M4-W22` D12).
 */
export type StatsHistorySegment = { from: number; to: number; stepSeconds: number; tier: "raw" | "rollup"; status: "ok" | "unavailable" };
/** `L2-M4-B10` D6 / D-378: why a stats chain stops inside the range. Not `HistoryStartReason`: the log routes never send `chain-limit`. */
export type StatsStartReason = "container-start" | "ambiguous-predecessor" | "chain-limit";
/** One chain member (`api/statshistory.go:271-277`), newest first; `from` = its start, `to` = the next newer member's start, epoch ms floored; `null` = unknown / open (B10 D4). */
export type StatsChainMember = { containerId: string; name: string; from: number | null; to: number | null };
/** `L2-M4-W22` D3: present iff the body carried a valid, non-empty `containers`. `candidates` only with `ambiguous-predecessor`. */
export type StatsChain = { members: readonly StatsChainMember[]; startReason: StatsStartReason | null; candidates: readonly ArchivedContainer[] };
export type StatsHistory = {
  version: number;
  /** The covered interval `(times[0] − step, times[n−1]]` (B05 D23), epoch ms. */
  from: number;
  to: number;
  stepSeconds: number;
  segments: StatsHistorySegment[];
  times: readonly number[];
  cpuPercent: AvgMaxColumns;
  memoryBytes: AvgMaxColumns;
  memoryLimitBytes: MetricsColumn;
  networkRxBytesPerSecond: MetricsColumn;
  networkTxBytesPerSecond: MetricsColumn;
  onlineCpus: MetricsColumn;
  /** `L2-M4-W22` D3: the redeploy chain the backend followed (`L2-M4-B10`); absent = one container. */
  chain?: StatsChain;
};
