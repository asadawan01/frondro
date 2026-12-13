/**
 * The browser mirror of the six publication envelopes (ARCHITECTURE.md §40, and `L1_SCOPE.md`
 * §3.2.3 for `host_status` until its §40 row lands with the `L1-M5-X11` fold-back).
 *
 * The authority is the envelope structs of `apps/backend/internal/centrifugo/envelope.go`
 * (`LogBatch`, `Stats`, `StreamStatus`, `StreamWarning`, `DockerEvent`, `HostStatus`): this file
 * mirrors them field-for-field, including `version`, and adds nothing they do not carry.
 * It declares no channel name and no transport subject — those belong to `MVP-M2-W02`.
 *
 * Two traps the compiler cannot catch:
 *  - `sequence` and the byte counters are `uint64` on the wire. JS numbers are exact to
 *    2^53, which is far above any value this system produces.
 *  - Timestamps are RFC 3339 strings rendered with Go's `RFC3339Nano`, which **trims
 *    trailing fractional zeros**. Two spellings of one instant are unequal as strings.
 *    Always `Date.parse` before comparing; never string-compare.
 */

/** The envelope version every browser-visible payload carries (`envelope.go`'s `EnvelopeVersion`). */
export const ENVELOPE_VERSION = 1;

/** The §40 type discriminators (`envelope.go`'s `Type*` constants). */
export const EnvelopeType = {
  LogBatch: "log_batch",
  Stats: "stats",
  StreamStatus: "stream_status",
  StreamWarning: "stream_warning",
  DockerEvent: "docker_event",
  HostStatus: "host_status",
} as const;

export type EnvelopeTypeValue = (typeof EnvelopeType)[keyof typeof EnvelopeType];

/** The `stream_status` value domain (`envelope.go`'s `Status*` constants). */
export const StreamStatusValue = {
  Connected: "connected",
  Ended: "ended",
  ContainerStopped: "container_stopped",
  GenerationChanged: "generation_changed",
} as const;

export type StreamStatusValueType = (typeof StreamStatusValue)[keyof typeof StreamStatusValue];

/** The `stream_warning` reason domain (`envelope.go`'s `ReasonMessagesDropped`). */
export const REASON_MESSAGES_DROPPED = "messages_dropped";

/** The two demultiplexed log streams (`envelope.go`'s `LogEntry.Stream`). */
export type LogStream = "stdout" | "stderr";

/** One rendered line inside a `log_batch` (`envelope.go`'s `LogEntry`). */
export type LogEntry = {
  /** uint64 on the wire; restarts at 0 for each new `streamGeneration`. */
  sequence: number;
  /** UTC RFC 3339, always present. Parse it — never string-compare it. */
  timestamp: string;
  stream: LogStream;
  message: string;
};

/** The `log_batch` envelope (`envelope.go`'s `LogBatch`). */
export type LogBatch = {
  version: number;
  type: typeof EnvelopeType.LogBatch;
  batchId: string;
  hostId: string;
  containerId: string;
  streamGeneration: string;
  entries: LogEntry[];
};

/**
 * The `stats` envelope (`envelope.go`'s `Stats`).
 *
 * The three rate fields are `number | null`: the agent leaves them unset when they cannot be
 * derived — the first sample of a stream, after a counter reset, and permanently on a Windows
 * container — and the backend publishes that as `null`, never `0` (D-52, `MVP-M3-B12` D1).
 * A consumer must render `null` as **stale**, never as zero.
 */
export type Stats = {
  version: number;
  type: typeof EnvelopeType.Stats;
  hostId: string;
  containerId: string;
  timestamp: string;
  cpuPercent: number | null;
  memoryUsedBytes: number;
  memoryLimitBytes: number;
  networkRxBytesPerSecond: number | null;
  networkTxBytesPerSecond: number | null;
};

/** The `stream_status` envelope (`envelope.go`'s `StreamStatus`). */
export type StreamStatus = {
  version: number;
  type: typeof EnvelopeType.StreamStatus;
  hostId: string;
  containerId: string;
  streamGeneration: string;
  status: StreamStatusValueType;
};

/** The `stream_warning` envelope (`envelope.go`'s `StreamWarning`). */
export type StreamWarning = {
  version: number;
  type: typeof EnvelopeType.StreamWarning;
  hostId: string;
  containerId: string;
  streamGeneration: string;
  reason: string;
  count: number;
};

/**
 * The seven container lifecycle actions the agent forwards (`MVP_SCOPE.md:229`,
 * `apps/agent/internal/docker/events.go`). The agent's filter is the single enforcement point:
 * the backend passes `action` through verbatim (`MVP-M3-B13` D4), so this union is the only
 * place the domain is declared. It is seven, not the nine of `ARCHITECTURE.md` §20 — `pause`
 * and `unpause` are not forwarded.
 */
export type DockerAction =
  | "create"
  | "start"
  | "stop"
  | "die"
  | "destroy"
  | "restart"
  | "rename";

/**
 * The `docker_event` envelope (`envelope.go`'s `DockerEvent`), carried on `events:<hostId>`.
 *
 * Nine keys. It carries `image`, which `telemetry.proto` has, and it has no `exitCode`, which
 * the proto does not (`MVP-M3-B13` D3) — the design prototype guessed the opposite of both.
 */
export type DockerEvent = {
  version: number;
  type: typeof EnvelopeType.DockerEvent;
  eventId: string;
  hostId: string;
  containerId: string;
  containerName: string;
  image: string;
  action: DockerAction;
  /** UTC RFC 3339, when Docker recorded the event. Parse it — never string-compare it. */
  timestamp: string;
};

/** The `host_status` status domain (`agents.Statuses()`, declaration order). */
export const HostStatusValue = {
  Unknown: "unknown",
  Online: "online",
  Degraded: "degraded",
  Offline: "offline",
} as const;

export type HostStatusValueType = (typeof HostStatusValue)[keyof typeof HostStatusValue];

/** The closed `host_status` reason set (`agents.Reasons()`, canonical order). */
export const HostStatusReason = {
  HeartbeatLate: "heartbeat_late",
  HeartbeatExpired: "heartbeat_expired",
  DockerUnreachable: "docker_unreachable",
  DuplicateAgent: "duplicate_agent",
  ClockSkew: "clock_skew",
  PublishErrors: "publish_errors",
} as const;

export type HostStatusReasonType = (typeof HostStatusReason)[keyof typeof HostStatusReason];

/**
 * The `host_status` envelope (`envelope.go`'s `HostStatus`), carried on `events:<hostId>` once per
 * status transition (`L1-M2-B06`).
 *
 * Nine keys, every one always present. The four record fields are `null` until the backend has
 * accepted a heartbeat from the host since it started; `reasons` is `[]` when there are none,
 * never `null`. The envelope carries no transition time, and a failed publish is not retried, so
 * a consumer applies envelopes in arrival order and reconciles from REST on every join.
 */
export type HostStatus = {
  version: number;
  type: typeof EnvelopeType.HostStatus;
  hostId: string;
  status: HostStatusValueType;
  reasons: HostStatusReasonType[];
  /** UTC RFC 3339 with three fractional digits, the backend's receive time. Parse it — never string-compare it. */
  lastSeenAt: string | null;
  agentId: string | null;
  agentVersion: string | null;
  /** Backend receive time minus agent send time, in ms; `null` with no heartbeat yet or no agent send time. */
  clockOffsetMs: number | null;
};

/** Every payload a browser channel can carry. Narrow it on `type`. */
export type Envelope = LogBatch | Stats | StreamStatus | StreamWarning | DockerEvent | HostStatus;
