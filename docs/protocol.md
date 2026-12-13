# Internal message protocol

The source of this page is [`proto/observability/messaging/v1/`](../proto/observability/messaging/v1).

This is the message contract between the agent and the backend: every `control.proto`, `telemetry.proto`,
`archive.proto` and `metrics.proto` type, what publishes it, what consumes it, and which NATS transport carries it. **The `.proto` files outrank this
document.** Where they disagree, the proto is right and this file is stale.

The subjects themselves (the exact shape, and the identity allowed to publish and subscribe) are in
[`nats-subjects.md`](nats-subjects.md), which a test keeps in step with `packages/subjects`. This file names subjects
only by their `packages/subjects` constructor.

## Encoding

- **Protobuf binary on NATS.** One NATS message carries exactly one root message, and the subject decides which root
  it is. A consumer never guesses the type by trying decodes.
- **Messages only.** No proto file has a `service` block. RPCs are Core NATS
  request/reply, and the subject decides which request it is.
- **Roots and elements** (`telemetry.proto:11-16`). The five telemetry roots are `LogBatch`, `ContainerStats`,
  `DockerEvent`, `AgentHeartbeat` and `StreamStatus`. Each one starts with `schema_version = 1`, and consumers never
  reject a higher value. `LogEntry` and `StreamWarning` are elements, versioned by the root that carries them.
- **Duplicate-safe roots** (`telemetry.proto`; the archive and metrics roots below have their own rule). The three durable
  roots carry a unique id in field 2: `batch_id`, `event_id` and
  `status_id`. The agent sends that id as the JetStream `Nats-Msg-Id` header when it publishes
  (`apps/agent/internal/natsclient/publishers.go:148-150`, `events.go:139-141`, `status.go:113-115`), so a re-publish
  inside the stream's two-minute `duplicate_window` is dropped by the server. The backend dedupes again on its side,
  for redeliveries (`apps/backend/internal/jetstream/dedupe.go`, `events_dedupe.go`).
- **Ephemeral roots.** `ContainerStats` and `AgentHeartbeat` carry no id, sequence or generation. A newer sample
  supersedes an older one.
- **Wire conventions.** Timestamps are `int64 *_unix_nano`, UTC. `container_id` is Docker's full 64-hex id.
  `sequence` restarts at 0 for each new `stream_generation`.

## The transport split

| | JetStream | Core NATS |
|---|---|---|
| **What rides it** | `LogBatch` (container logs), `DockerEvent` (lifecycle events) and `StreamStatus` (stream lifecycle and warnings); the log archive's `ArchiveLogBatch` and `ArchiveState` ([below](#archive-messages-archiveproto)); the durable metrics' `ContainerMetricsBatch` and `MetricsState` ([below](#metrics-messages-metricsproto)) | the eleven RPC requests and replies, `ContainerStats` and `AgentHeartbeat` |
| **Guarantee** | durable, acknowledged, replayable, dedupe-safe | at most once. A message is lost if nobody is listening or a buffer is full |
| **Why** | Logs and events are the data the user came for. A backend restart or a slow consumer must not lose them, so they are stored and replayed, and redelivery is safe | Requests need an answer now or a timeout, not a queue. Stats and heartbeats are superseded within seconds, so storing them would only replay stale numbers |
| **Streams and limits** | `OBS_LOGS`: 10 minutes or 1 GB, and at most 2,000 batches per container subject. `OBS_EVENTS`: 1 hour or 128 MB, at most 10,000 per subject. Both are file storage, discard old, one replica, 2-minute duplicate window ([`deploy/nats/streams/`](../deploy/nats/streams)). The limits are placeholders that have not been load-tested. The archive's `OBS_ARCHIVE` (7 days or 1 GB, shared by every host) and `KV_OBS_ARCHIVE_STATE` (16 MB, history 1) are **discard new**: a full stream refuses the publish rather than drop anything. The metrics' `OBS_METRICS` (12 hours or 256 MB, shared by every host, at most 43,200 batches per host subject) is **discard old**, because a sample has no replayable upstream and the loss is counted; its `KV_OBS_METRICS_STATE` (16 MB, history 1) is discard new | none. The backend bounds its stats subscription's pending buffer instead (`apps/backend/internal/natsclient/stats.go`) |

The split is enforced in code:

- the JetStream stream filters match no Core subject (`TestWildcardsKeepTransportSplit`);
- the Core roots have no id, sequence or generation fields (`TestTelemetryTransportSplit`);
- the backend's stats path names nothing from JetStream or dedupe (`TestStatsPathNamesNoJetStreamOrDedupe`).

**The one sanctioned exception: `TailLogsResponse`.** When a log view opens, the backend asks the agent for that
container's most recent lines with `AgentRPCLogsTail`, and they come back in a Core NATS **reply**. That is container
log content on Core NATS. It is allowed because the read is **bounded and one-shot**:

- one request gets one reply of at most N entries (`tail_lines`, default `DEFAULT_TAIL_LINES`, clamped to 5000) and
  at most 768 KiB encoded (`apps/agent/internal/docker/logs.go:44`, `:56`);
- each line is capped at 16 KiB;
- the agent serves at most 4 of these reads at once (`apps/agent/internal/natsclient/logstail.go:28`);
- the read opens no stream, takes no lease and mints no generation.

If the reply is lost, the view simply opens without backfill and shows a "from here" marker. The live log path is
unchanged: every followed line still travels as a `LogBatch` over JetStream.

**A second bounded reply: `GetStatsWindowResponse`.** `AgentRPCStatsWindow` returns
a container's in-memory stats window from the always-on sampler: at most 600 samples
(`apps/agent/internal/sampler/sampler.go:59`), oldest first, with the oldest dropped first to stay within 768 KiB
encoded (`apps/agent/internal/natsclient/statswindow.go:32`). The agent serves at most 4 at once (`statswindow.go:28`).
The read opens no stream, takes no lease and mints no generation, and an unsampled container gets an empty window.
Its samples are `ContainerStats` in their published shape, carried as elements of the one root
`GetStatsWindowResponse`. Stats already ride Core NATS, so this is not log content on Core; it
is bounded like the tail.

## Control messages (`control.proto`)

All eleven RPCs are Core NATS request/reply. The backend is the only caller, through
`apps/backend/internal/natsclient/requests.go`, which sends every request with a bounded `RequestWithContext`
(`:408`). The agent is the only handler. Its whole surface is the eleven-row route table at
`apps/agent/internal/natsclient/requests.go:146-156`, and `TestRequestSurfaceIsEnumerated` pins it.

| Subject (constructor) | Request → reply | Backend caller | Agent handler |
|---|---|---|---|
| `AgentRPCHostInfo` | `GetHostInfoRequest` → `HostInfo` | `GetHostInfo`, `requests.go:145` | `hostInfo`, `requests.go:208` |
| `AgentRPCContainersList` | `ListContainersRequest` → `ListContainersResponse` | `ListContainers`, `:164` | `containersList`, `:235` |
| `AgentRPCContainerGet` | `GetContainerRequest` → `ContainerDetail` | `GetContainer`, `:183` | `containerGet`, `:262` |
| `AgentRPCLogsStart` | `StartStreamRequest` → `StreamControlResponse` | `StartLogStream`, `:288` | `logsStart`, `streamcontrol.go:83` |
| `AgentRPCLogsRenew` | `RenewStreamRequest` → `StreamControlResponse` | `RenewLogStream`, `:295` | `logsRenew`, `streamcontrol.go:131` |
| `AgentRPCLogsStop` | `StopStreamRequest` → `StreamControlResponse` | `StopLogStream`, `:301` | `logsStop`, `streamcontrol.go:148` |
| `AgentRPCLogsTail` | `TailLogsRequest` → `TailLogsResponse` | `TailLogs`, `:217` | `logsTail`, `logstail.go:39` |
| `AgentRPCStatsStart` | `StartStreamRequest` → `StreamControlResponse` | `StartStatsStream`, `:308` | `statsStart`, `streamcontrol.go:171` |
| `AgentRPCStatsRenew` | `RenewStreamRequest` → `StreamControlResponse` | `RenewStatsStream`, `:313` | `statsRenew`, `streamcontrol.go:192` |
| `AgentRPCStatsStop` | `StopStreamRequest` → `StreamControlResponse` | `StopStatsStream`, `:318` | `statsStop`, `streamcontrol.go:207` |
| `AgentRPCStatsWindow` | `GetStatsWindowRequest` → `GetStatsWindowResponse` | `StatsWindow`, `:253` | `statsWindow`, `statswindow.go:46` |

The backend caller files are in `apps/backend/internal/natsclient/` and the agent handler files are in
`apps/agent/internal/natsclient/`.

**Errors travel in the reply, never as a NATS error.** Every reply carries the shared `ErrorCode` enum:
`ERROR_CODE_UNSPECIFIED`, `CONTAINER_NOT_FOUND`, `CONTAINER_NOT_RUNNING`, `DOCKER_UNAVAILABLE`, `LIMIT_EXCEEDED` and
`INVALID_REQUEST`.

- **Metadata, tail and window replies** (`HostInfo`, `ListContainersResponse`, `ContainerDetail`, `TailLogsResponse`,
  `GetStatsWindowResponse`) succeed exactly when the code is `ERROR_CODE_UNSPECIFIED`. On failure the payload is empty.
- **`StreamControlResponse`**: `accepted` is authoritative, and a rejection names its code.
- **The backend maps each code** to a sentinel error at `apps/backend/internal/natsclient/requests.go:378-396`, and
  the REST handlers turn those into HTTP statuses. A number it does not recognise is an unclassified failure.
- **No reply.** When no agent answers in time, the backend returns `503`. It never hangs.

**Stream control.** `StartStreamRequest`, `RenewStreamRequest` and `StopStreamRequest` drive the agent's lease model:

- a start opens, or joins, one Docker source per (host, container, stream type), under a lease of `lease_seconds`;
- the backend renews every lease it still has demand for;
- a stop, or a lease that expires without renewal followed by the idle grace, closes the source;
- `StreamControlResponse.stream_generation` names the generation the start or renew landed on.

**Component types.**

- `ContainerSummary` is one container in `ListContainersResponse` and inside `ContainerDetail`.
- `ContainerState` is its normalized lifecycle state.
- `TailEntry` is one line of a `TailLogsResponse`. It reuses `LogEntry.Stream`, which is why `control.proto` imports
  `telemetry.proto`, and it has no sequence and no generation, because a backfilled line sits outside every
  generation's sequence space.

## Telemetry messages (`telemetry.proto`)

Only the agent publishes telemetry. The table gives, for each root, where the agent builds the subject and publishes,
and where the backend consumes it. The agent files are in `apps/agent/internal/natsclient/`.

| Root | Subject (constructor) | Transport | Agent publishes | Backend consumes |
|---|---|---|---|---|
| `LogBatch` | `TelemetryLogs` | JetStream `OBS_LOGS` | `publishers.go:97` (subject), `:148` (publish) | durable `backend-realtime-logs`: `LogsConsumer.handle` (`apps/backend/internal/jetstream/logs_consumer.go`) parses the subject with `admission.Parse` (`ParseTelemetry`) and checks the batch and every entry with `admission.MatchLogBatch`, then checks registry membership with `admission.CheckRegistered` (an unregistered host is counted and Acked, never published); then `NewLogBatchHandler` (`apps/backend/internal/centrifugo/handler.go`) publishes to the `logs:` channel of the subject's host and container |
| `ContainerStats` | `TelemetryStats` | Core NATS | `stats.go:55` (subject), `:92` (publish) | queue group `backend-realtime-stats`: `StatsSubscriber.handle` (`apps/backend/internal/natsclient/stats.go`) parses the subject with `admission.Parse` and checks the sample with `admission.Match`, then checks registry membership with `admission.CheckRegistered` (an unregistered host is counted and dropped); then `NewStatsHandler` (`apps/backend/internal/centrifugo/stats_handler.go`) publishes to the `stats:` channel of the subject's host and container |
| `DockerEvent` | `TelemetryEvents` | JetStream `OBS_EVENTS` | `events.go:97` (subject), `:139` (publish) | durable `backend-realtime-events`: `EventsConsumer.handle` (`apps/backend/internal/jetstream/events_consumer.go`) parses the subject with `admission.Parse` (`ParseTelemetry`), switches on its `Kind`, and checks the host with `admission.Match`, then checks registry membership with `admission.CheckRegistered` (an unregistered host is counted and Acked, never published); then `NewDockerEventHandler` (`apps/backend/internal/centrifugo/events_handler.go`) publishes to the `events:` channel of the subject's host |
| `StreamStatus` | `TelemetryStreamStatus` | JetStream `OBS_EVENTS` | `status.go:66` (subject), `:113` (publish) | the same durable, parsed by `ParseTelemetry` and switched on `Kind`, the host and container checked with `admission.Match`, then registry membership with `admission.CheckRegistered`; then `NewStreamStatusHandler` publishes to the `logs:` or `stats:` channel its `stream_type` names, built from the subject's host and container |
| `AgentHeartbeat` | `AgentHeartbeat` | Core NATS | `heartbeat.go:58` (subject), `:144` (publish) | plain subscription on `AgentHeartbeatAll`, no queue group, so every backend replica sees every host: `Consumer.handle` (`apps/backend/internal/agents/consumer.go`) parses the subject with `admission.Parse` and decodes the heartbeat (an undecodable one is dropped uncounted), checks the host with `admission.Match`, then checks registry membership with `admission.CheckRegistered` (an unregistered host is counted and dropped); then the agent registry (`apps/backend/internal/agents/registry.go`) records the newest heartbeat by receive order. `scripts/read-agent-heartbeat/main.go` (`subjects.AgentHeartbeat`) also reads it for measurement, as the `provisioner` identity |

Elements and enums, under their root:

- **`LogBatch`** carries `LogEntry` elements in sequence order. Each `LogEntry` has a `sequence`, the Docker timestamp,
  `LogEntry.Stream` (stdout or stderr) and raw `data` bytes, which are never assumed to be UTF-8. A batch is one
  `(host, container, stream_generation)` with `first_sequence`..`last_sequence`.
- **`StreamStatus`** is exactly one of two kinds:
  - a `StreamState`: connected, ended, container stopped, or generation changed;
  - a `StreamWarning`, whose `StreamWarningReason` today has one value, messages dropped. It carries the dropped count
    and the sequence range, so the browser can say how many lines are missing.
- **`AgentHeartbeat`** carries `DockerConnectivity`, the active log and stats stream counts and lease count, and the
  drop, overflow and publish-error totals. The totals reset when `session_id` changes. Two nested blocks follow the
  same rule (an agent built with the block always sets it; unset means an agent that predates it):
  `AgentHeartbeat.ArchiveCollector` (field 14) and `AgentHeartbeat.MetricsPublisher` (field 15), the durable metrics publisher's `resolution_ms` (0: off) and its published, dropped and buffered
  counters.
- **`ContainerStats`** rates are `optional`: unset, never 0, when they cannot be derived. Field 14,
  `cpu_usage_nanoseconds_total`, is Docker's cumulative CPU time, which the durable metrics samples
  carry; 0 from an agent that predates it. The live `stats:` envelope does not forward it.
- **`DockerEvent`** has a deterministic `event_id`, so a re-read after an agent reconnect is deduped rather than shown
  twice.

## Archive messages (`archive.proto`)

The log archive keeps every container's log centrally. Its two roots live in their own file because one of them is
written by the archiver, not by an agent. Both start with `schema_version = 1`. The producer is the agent's archive
collector (`apps/agent/internal/archive`), and the consumer is the archiver (`apps/backend/cmd/archiver`).

| Root | Subject (constructor) | Transport | Written by | Read by |
|---|---|---|---|---|
| `ArchiveLogBatch` | `ArchiveLogs` | JetStream `OBS_ARCHIVE` (discard new: a full stream refuses the publish) | the agent's archive collector, with a content-derived `Nats-Msg-Id` | the archiver's durable `log-archiver`, admitted with `ParseArchive` |
| `ArchiveState` | `ArchiveStateSubject` (the KV bucket `OBS_ARCHIVE_STATE`, stream `KV_OBS_ARCHIVE_STATE`, key = host id) | JetStream publish, awaited PubAck | the archiver only | that host's agent, by a direct get on `ArchiveStateDirectGet`; the backend, by the bucket-wide direct get with `last_by_subj` |

- **No id in field 2.** Unlike the `telemetry.proto` durable roots, neither archive root carries one. An
  `ArchiveLogBatch` is duplicate-safe by its content-derived `Nats-Msg-Id` and by the archiver's per-(container,
  stream) high-water mark on the line key. An `ArchiveState` is replaced whole (history 1).
- **The line key.** Within a container, an `ArchiveLogEntry` is identified by `(stream, timestamp_unix_nano,
  ordinal)`. `ordinal` orders lines of one stream that share a timestamp, and `split` marks one piece of a line cut at
  the agent's bound (the pieces share the timestamp and take consecutive ordinals). `stream` reuses `LogEntry.Stream`,
  which is why `archive.proto` imports `telemetry.proto`.
- **`ArchiveContainer`** is the container's identity metadata from `ContainerInspect`: name, image, the compose
  project, service, replica number and one-off flag, and its created and started times. It is set on every batch
  with entries.
- **The removal marker** is an `ArchiveLogBatch` with no entries, no `container` and
  `removed_unix_nano` > 0: when the container was seen destroyed. The agent sends one on the container's own subject
  after its last acknowledged batch, on a live `destroy` (Docker's event time) and at start for each unmarked state
  record whose container is gone (the time it found it gone). Its `Nats-Msg-Id` is the container's alone, so a re-send
  dedupes. A batch with entries has `removed_unix_nano` 0.
- **`ArchiveState`** holds one `ArchiveState.ContainerRecord` per archived container: an `ArchiveState.Cursor`
  (timestamp and ordinal of the newest stored line) for stdout and for stderr, the container's metadata, its first and
  last archived times, and `removed_unix_nano` once it was seen destroyed.

## Metrics messages (`metrics.proto`)

The durable metrics history keeps every sampled container's CPU, memory and network samples. Its two roots live in
their own file, apart from the live stats path: `ContainerStats` stays the Core NATS root, and nothing in
`metrics.proto` embeds it. Both start with `schema_version = 1`. The publisher is in the agent; the writer is
`apps/backend/cmd/metrics-writer` (ingest, rollups and cleanup).

**The comments in `metrics.proto` are behind the code**, and this section states the behaviour as built. Its header
(`:14-16`) describes a per-host newest-sample filter the writer does not keep; `rollup_watermark_unix_nano` (`:69`)
says "written" where the watermark also passes windows skipped past the raw retention; and the `MetricsState` records
(`:57-71`) do not say when a record is dropped. The wire (names, numbers and types) is unaffected.

| Root | Subject (constructor) | Transport | Written by | Read by |
|---|---|---|---|---|
| `ContainerMetricsBatch` | `MetricsStats` | JetStream `OBS_METRICS` (discard old: a full stream drops its oldest batch, counted) | the agent's metrics publisher: one batch per host per flush, split only past 512 KiB, with the deterministic `Nats-Msg-Id` `<host_id>.<oldest sample time>`, raised past the previous batch's so ids in a session strictly increase | the metrics-writer's durable `metrics-writer`, admitted with `ParseMetrics` |
| `MetricsState` | `MetricsStateSubject` (the KV bucket `OBS_METRICS_STATE`, stream `KV_OBS_METRICS_STATE`, key = host id) | JetStream publish, awaited PubAck | the metrics-writer only | the metrics-writer and the backend, by the bucket-wide direct get `MetricsStateDirectGetAll` with `last_by_subj` |

- **No id in field 2.** Like the archive roots, field 2 is `host_id`. A `ContainerMetricsBatch` is duplicate-safe by
  its `Nats-Msg-Id` inside the two-minute window; past that window, an exact replay is absorbed by the raw tier's
  500 ms dedup; the writer keeps no newest-time filter. A `MetricsState` is replaced whole (history 1).
- **`ContainerMetrics`** is one container's part of a batch: its `ContainerMetrics.Identity` (name, compose project and
  service: the labels on every series), its `ContainerMetrics.Sample` points, oldest first, and `removed_unix_nano`,
  the removal marker (0 otherwise; the container's last appearance).
- **`ContainerMetrics.Sample`** carries counters (cumulative CPU nanoseconds, network bytes received and sent, never
  rates) and gauges (memory working set and limit, online CPUs). Its two peaks, `cpu_percent_peak` and
  `memory_used_bytes_peak`, are `optional`: set only when the host's `resolution_ms` exceeds the sampling interval, so
  their presence tells the writer to write the peak series.
- **`MetricsState`** holds the host's `resolution_ms`, its newest ingested sample time, its rollup watermark (the end
  of the newest window final in the rollup tier: every window ending at or before it is written, or skipped past the
  raw retention and counted (`metrics_writer_rollup_gap_windows_total`); 0 before the first) and at most 4096
  `MetricsState.ContainerRecord`s (each container's last-seen and removal times). A container's record is dropped once
  removed-container retention or the rollup budget has deleted its series from both tiers. The largest
  legal document encodes to about 352 KiB, bounded at 512 KiB (`TestMetricsStateDocumentFitsItsBound`).

## Consumers

| Consumer | Kind | Reads | Where |
|---|---|---|---|
| `backend-realtime-logs` | JetStream durable pull consumer | `OBS_LOGS` | `apps/backend/internal/jetstream/names.go:13`, `logs_consumer.go` |
| `backend-realtime-events` | JetStream durable pull consumer | `OBS_EVENTS` (events and stream status) | `names.go:14`, `events_consumer.go` |
| `backend-realtime-stats` | Core NATS queue group | `TelemetryStatsAll` | `apps/backend/internal/natsclient/stats.go:44` |
| agent registry | Core NATS plain subscription (every replica) | `AgentHeartbeatAll` | `apps/backend/internal/agents/consumer.go` |
| `metrics-writer` | JetStream durable pull consumer, unfiltered, of the `metrics-writer` identity | `OBS_METRICS` | `apps/backend/cmd/metrics-writer` (granted in `deploy/nats/permissions.json`) |

The two backend durables are bounded by `BACKEND_JETSTREAM_MAX_ACK_PENDING` and `BACKEND_JETSTREAM_PULL_MAX_MESSAGES`
([`.env.example`](../.env.example)); `metrics-writer`'s by the writer's own tuning (ack wait 60 s, at most 1024
unacknowledged shared by every host, pulls of 256: `apps/backend/cmd/metrics-writer/config.go` `defaultTuning`). The
durables and their grants are exact names in the NATS conf, so they are constants, not configuration.
