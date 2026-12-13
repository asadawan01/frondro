# NATS subjects

This is the list of every NATS subject frondro uses, with the identity that may publish it and the identity that may
read it. It is hand-written, and a test checks it. The three tables between the `subjects`, `wildcards` and `inbox`
markers are compared with [`packages/subjects`](../packages/subjects) (the constructors, their doc comments and the
test `catalogue`) and with the grants in [`deploy/nats/permissions.json`](../deploy/nats/permissions.json), the agent
template rendered for two hosts, `host_01` and `host_02`. `go test ./packages/subjects` fails when they disagree. If
you add, rename or re-grant a subject, edit this file, the constructor, `catalogue` and `permissions.json` in the same
change.

Subjects are built by `packages/subjects`, never written by hand. This file is the only document that
spells them out. [`protocol.md`](protocol.md) and [`security.md`](security.md) refer to them by constructor name.

## Placeholders and IDs

`<host_id>` and `<container_id>` are placeholders. A real ID is 1 to 64 bytes from `[A-Za-z0-9_-]`, and the dev host
is `host_01`. A container ID is Docker's full 64-hex ID. The constructors **reject** an invalid ID and never encode
it: they return `""` and an error wrapping `ErrInvalidHostID` or `ErrInvalidContainerID`, and they check the host
first (`packages/subjects/subjects.go:10-13`, `:48-63`). So the token in a subject is always byte-identical to the
proto field it names.

## Subjects

The table has one row per exported constructor, in `catalogue` order. **Publisher** and **Subscriber** are not
opinions. They are derived from `permissions.json`, the agent template rendered per host:

- the **publishers** are the identities whose publish allow-list matches the subject;
- the **subscribers** are the identities whose subscribe allow-list matches it;
- for a JetStream subject, the subscribers are also the identities that may pull from its stream's durable consumer.

<!-- subjects:begin -->
| Constructor | Subject | Transport | Payload | Publisher | Subscriber |
|---|---|---|---|---|---|
| `AgentRPCHostInfo` | `obs.agent.<host_id>.rpc.host_info` | Core NATS request/reply | `GetHostInfoRequest` → `HostInfo` | `backend` | `agent` |
| `AgentRPCContainersList` | `obs.agent.<host_id>.rpc.containers.list` | Core NATS request/reply | `ListContainersRequest` → `ListContainersResponse` | `backend` | `agent` |
| `AgentRPCContainerGet` | `obs.agent.<host_id>.rpc.container.get` | Core NATS request/reply | `GetContainerRequest` → `ContainerDetail` | `backend` | `agent` |
| `AgentRPCLogsStart` | `obs.agent.<host_id>.rpc.logs.start` | Core NATS request/reply | `StartStreamRequest` → `StreamControlResponse` | `backend` | `agent` |
| `AgentRPCLogsRenew` | `obs.agent.<host_id>.rpc.logs.renew` | Core NATS request/reply | `RenewStreamRequest` → `StreamControlResponse` | `backend` | `agent` |
| `AgentRPCLogsStop` | `obs.agent.<host_id>.rpc.logs.stop` | Core NATS request/reply | `StopStreamRequest` → `StreamControlResponse` | `backend` | `agent` |
| `AgentRPCLogsTail` | `obs.agent.<host_id>.rpc.logs.tail` | Core NATS request/reply | `TailLogsRequest` → `TailLogsResponse` | `backend` | `agent` |
| `AgentRPCStatsStart` | `obs.agent.<host_id>.rpc.stats.start` | Core NATS request/reply | `StartStreamRequest` → `StreamControlResponse` | `backend` | `agent` |
| `AgentRPCStatsRenew` | `obs.agent.<host_id>.rpc.stats.renew` | Core NATS request/reply | `RenewStreamRequest` → `StreamControlResponse` | `backend` | `agent` |
| `AgentRPCStatsStop` | `obs.agent.<host_id>.rpc.stats.stop` | Core NATS request/reply | `StopStreamRequest` → `StreamControlResponse` | `backend` | `agent` |
| `AgentRPCStatsWindow` | `obs.agent.<host_id>.rpc.stats.window` | Core NATS request/reply | `GetStatsWindowRequest` → `GetStatsWindowResponse` | `backend` | `agent` |
| `TelemetryStats` | `obs.telemetry.stats.<host_id>.<container_id>` | Core NATS publish, droppable | `ContainerStats` | `agent` | `backend` ³ |
| `AgentHeartbeat` | `obs.agent.<host_id>.heartbeat` | Core NATS publish, droppable | `AgentHeartbeat` | `agent` | `backend`, `provisioner` ² |
| `TelemetryLogs` | `obs.telemetry.logs.<host_id>.<container_id>` | JetStream, stream OBS_LOGS | `LogBatch` | `agent` | `backend` ¹ |
| `TelemetryEvents` | `obs.telemetry.events.<host_id>` | JetStream, stream OBS_EVENTS | `DockerEvent` | `agent` | `backend` ¹ |
| `TelemetryStreamStatus` | `obs.telemetry.stream_status.<host_id>.<container_id>` | JetStream, stream OBS_EVENTS | `StreamStatus` | `agent` | `backend` ¹ |
| `ArchiveLogs` | `obs.archive.logs.<host_id>.<container_id>` | JetStream, stream OBS_ARCHIVE | `ArchiveLogBatch` | `agent` | `archiver` ¹ |
| `ArchiveStateSubject` | `$KV.OBS_ARCHIVE_STATE.<host_id>` | JetStream, stream KV_OBS_ARCHIVE_STATE | `ArchiveState` | `archiver` | none ⁴ |
| `ArchiveStateDirectGet` | `$JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE.$KV.OBS_ARCHIVE_STATE.<host_id>` | Core NATS request, answered by the JetStream direct-get API | none (an empty request); the reply is the host's `ArchiveState`, or a Status 404 header when it has none | `agent` | none ⁴ |
| `MetricsStats` | `obs.metrics.stats.<host_id>` | JetStream, stream OBS_METRICS | `ContainerMetricsBatch` | `agent` | `metrics-writer` ¹ |
| `MetricsStateSubject` | `$KV.OBS_METRICS_STATE.<host_id>` | JetStream, stream KV_OBS_METRICS_STATE | `MetricsState` | `metrics-writer` | none ⁵ |
<!-- subjects:end -->

- ¹ **A pull consumer, not a subscription.** The backend holds no subscribe grant on any JetStream subject. It reads
  its durables `backend-realtime-logs` (on `OBS_LOGS`) and `backend-realtime-events` (on `OBS_EVENTS`) through
  `$JS.API.CONSUMER.MSG.NEXT` grants (`permissions.json` `users.backend.publish`;
  `apps/backend/internal/jetstream/names.go:11-14`). The archiver reads every host's `ArchiveLogs` the same way,
  through its one durable `log-archiver` on `OBS_ARCHIVE`, created with no filter subject (`users.archiver.publish`), and the metrics-writer every host's `MetricsStats` through its one durable `metrics-writer` on
  `OBS_METRICS`, also with no filter subject (`users.metrics-writer.publish`). No identity may
  subscribe to these subjects directly.
- ² **Two grants, two purposes.** `backend` is the product consumer: it subscribes every host's heartbeat through
  `AgentHeartbeatAll` as a plain subscription, not a queue group, so every replica sees the whole fleet. `provisioner` holds a read-only measurement grant, so that `scripts/read-agent-heartbeat`
  can read `AgentHeartbeat` from outside the agent process (`permissions.json` `users.provisioner.subscribe`). `read-agent-heartbeat` and the drills use this grant.
- ³ The backend reads stats through the `TelemetryStatsAll` wildcard in the queue group `backend-realtime-stats`
  (`apps/backend/internal/natsclient/stats.go:44`, `:112`). Each sample is therefore handled once, however many
  backend replicas run.
- ⁴ **The archive state is read by direct get only.** `ArchiveStateSubject` is the key of
  the KV bucket `OBS_ARCHIVE_STATE`, written only by the archiver with a JetStream publish. Nobody subscribes to it, and
  nobody binds the bucket with `js.KeyValue`, which would need `STREAM.INFO` on it. An agent reads its own key with
  `ArchiveStateDirectGet`, an empty request on its own inbox. The backend and the archiver read any host's key with
  one exact grant, the bucket-wide direct get `ArchiveStateDirectGetAll` with a `last_by_subj` body, which is not
  per host and so not a row here (it is in the constants table below). The archiver reads each host's document once
  per run before it writes it, because a document is replaced whole.
- ⁵ **The metrics state is read by the bucket-wide direct get only.** `MetricsStateSubject`
  is the key of the KV bucket `OBS_METRICS_STATE`, written only by the metrics-writer with a JetStream publish. Nobody
  subscribes to it, nobody binds the bucket with `js.KeyValue`, and no agent reads it, so it has no per-host direct
  get. The metrics-writer and the backend read any host's key with one exact grant, the bucket-wide direct get
  `MetricsStateDirectGetAll` with a `last_by_subj` body (in the constants table below). The metrics-writer reads a
  host's document before it replaces it whole.

`TelemetryEvents` has **no container token**. A grant or filter ending in `<host_id>.>` would not match it, which is
why the agent's events grant is exact (`packages/subjects/jetstream.go:14-15`).

## Wildcards

The nine exported patterns are not subjects: nothing publishes to them. They are the filters that the backend and the
JetStream streams match subjects against. The other two constants, `ArchiveStateDirectGetAll` and
`MetricsStateDirectGetAll`, are the two exact request subjects that are not per host: the bucket-wide reads of the two
state buckets (footnotes ⁴ and ⁵).

<!-- wildcards:begin -->
| Constant | Pattern | Transport | Used by |
|---|---|---|---|
| `TelemetryStatsAll` | `obs.telemetry.stats.>` | Core NATS | the backend's queue subscription, group `backend-realtime-stats` (`apps/backend/internal/natsclient/stats.go:112`) |
| `TelemetryLogsAll` | `obs.telemetry.logs.>` | JetStream | the `OBS_LOGS` stream's only subject filter (`deploy/nats/streams/OBS_LOGS.json`) |
| `TelemetryEventsAll` | `obs.telemetry.events.>` | JetStream | one of the two `OBS_EVENTS` filters (`deploy/nats/streams/OBS_EVENTS.json`); the events consumer routes a message to `DockerEvent` by this prefix (`apps/backend/internal/jetstream/events_consumer.go:61`) |
| `TelemetryStreamStatusAll` | `obs.telemetry.stream_status.>` | JetStream | the other `OBS_EVENTS` filter; the events consumer routes a message to `StreamStatus` by this prefix (`apps/backend/internal/jetstream/events_consumer.go:62`) |
| `AgentHeartbeatAll` | `obs.agent.*.heartbeat` | Core NATS | the backend's plain heartbeat subscription, no queue group (`apps/backend/internal/agents/consumer.go`), granted in `permissions.json` (`users.backend.subscribe`), and the provisioner's read-only measurement grant (`users.provisioner.subscribe`) |
| `ArchiveLogsAll` | `obs.archive.logs.>` | JetStream | the `OBS_ARCHIVE` stream's only subject filter (`deploy/nats/streams/OBS_ARCHIVE.json`) |
| `ArchiveStateAll` | `$KV.OBS_ARCHIVE_STATE.>` | JetStream | the subject filter of `KV_OBS_ARCHIVE_STATE`, the stream behind the KV bucket `OBS_ARCHIVE_STATE` (`deploy/nats/streams/KV_OBS_ARCHIVE_STATE.json`) |
| `ArchiveStateDirectGetAll` | `$JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE` | Core NATS request, answered by the JetStream direct-get API | not a pattern: the bucket-wide direct get with a `last_by_subj` body, granted exactly to the archiver and the backend (footnote ⁴) |
| `MetricsStatsAll` | `obs.metrics.stats.>` | JetStream | the `OBS_METRICS` stream's only subject filter (`deploy/nats/streams/OBS_METRICS.json`) |
| `MetricsStateAll` | `$KV.OBS_METRICS_STATE.>` | JetStream | the subject filter of `KV_OBS_METRICS_STATE`, the stream behind the KV bucket `OBS_METRICS_STATE` (`deploy/nats/streams/KV_OBS_METRICS_STATE.json`) |
| `MetricsStateDirectGetAll` | `$JS.API.DIRECT.GET.KV_OBS_METRICS_STATE` | Core NATS request, answered by the JetStream direct-get API | not a pattern: the bucket-wide direct get with a `last_by_subj` body, granted exactly to the metrics-writer and the backend (footnote ⁵) |
<!-- wildcards:end -->

No JetStream filter matches a Core NATS subject, and the stats wildcard matches only `TelemetryStats`
(`TestWildcardsKeepTransportSplit`). There is no RPC wildcard; `AgentHeartbeatAll` is Core NATS and
matches only `AgentHeartbeat`.

## Reply inboxes

The agent passes its reply-inbox prefix to `nats.CustomInboxPrefix`, so its JetStream publish acks and its request
replies arrive at `<prefix>.<nuid>.<token>`, which the grant `<prefix>.>` covers. The prefix is
`_INBOX_agent.<host_id>`: the host id is its own token, the same token `{{tag(host)}}` fills in the operator-mode
template (`permissions.json` `agent_template.subscribe`). The **Subscriber** is derived as
above, from the identities whose subscribe allow-list matches a reply under the prefix. The backend (`_INBOX_backend`)
and the provisioner (`_INBOX_provisioner`) use fixed prefixes owned by their own packages, so they are not rows. After
changing a grant in the conf, run `make down && make up`: `make up` alone keeps the running `nats` and its old grant.

<!-- inbox:begin -->
| Constructor | Prefix | Subscriber |
|---|---|---|
| `InboxPrefix` | `_INBOX_agent.<host_id>` | `agent` |
<!-- inbox:end -->

## Identities

Every grant lives in [`deploy/nats/permissions.json`](../deploy/nats/permissions.json) and nowhere else;
`internal/natsgrants` is its only reader. The server runs in operator mode. Each identity is a JWT user of
the APP account, minted by `hostctl` from this file:

- `hostctl init` mints `users.<name>`;
- `hostctl add <host_id>` mints `agent-<host_id>`, through the scoped signing key whose template is `agent_template`.

Each identity's `.creds` lives in `HOSTCTL_STATE_DIR` and is mounted only into its own service. No grant reaches
outside its identity's host or role: there is no bare `>`, no default `_INBOX.>`, no `$JS.API.>` and no
system-account subject. The `agent-grants-host-scoped` gate (`make gates`) enforces the agent's host scope, and that
no plain user holds a wildcard first token, a JetStream API wildcard or a system-account subject; the cross-check
below enforces the rest.

- **`agent`** (`agent_template`). `agent` is the role. In operator mode each host's identity is
  `agent-<host_id>`, minted from the template with `{{tag(host)}}` filled in; the file stores no per-host user.
  - *Publish:* its own host's logs, stats and stream status (each `…<host_id>.>`), its host's events subject
    exactly, its own heartbeat, its own host's archive batches (`obs.archive.logs.<host_id>.>`), its own archive
    state key's direct get (`ArchiveStateDirectGet`, exact) and its own host's durable metrics batches
    (`obs.metrics.stats.<host_id>`, exact: the subject has no container token).
  - *Subscribe:* its own host's RPC subjects (`obs.agent.<host_id>.rpc.>`) and its reply prefix
    `_INBOX_agent.<host_id>.>`. With the dotted shape, `_INBOX_agent.*.>` or `_INBOX_agent.>` would reach every
    host's inbox; no grant may hold either.
  - It answers requests through its response permission (`responses`: one reply within `2m`, the conf's
    `allow_responses: true`). A reply the server refuses after the 2m is dropped and counted, not fatal; a second reply to one request is still fatal. Its one `$JS.API` grant is its own state key's
    direct get, because JetStream publish acks and direct-get replies come back on its own inbox. It holds no
    `STREAM.INFO` on the bucket and no write to any state key, so `js.KeyValue` fails for it.
- **`backend`** (`users.backend`).
  - *Publish:* RPC requests to any host's agent (`obs.agent.*.rpc.>`).
  - *JetStream, read side only:* `$JS.API.INFO`, `STREAM.INFO` on the two streams **and on `OBS_ARCHIVE` (its fill, for the
    admin Archive status card)**, and `CONSUMER.CREATE`,
    `DURABLE.CREATE`, `INFO`, `MSG.NEXT` and `$JS.ACK` for its two durables, the bucket-wide archive state
    direct get `$JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE` (exact; footnote ⁴) and the bucket-wide metrics state
    direct get `$JS.API.DIRECT.GET.KV_OBS_METRICS_STATE` (exact; footnote ⁵), and nothing else.
  - *Subscribe:* `obs.telemetry.stats.>`, every host's heartbeat (`AgentHeartbeatAll`, footnote ² above) and its
    reply prefix `_INBOX_backend.>`.
- **`provisioner`** (`users.provisioner`), run by `make up` through `scripts/provision-streams`.
  - *Publish:* `STREAM.INFO`, `STREAM.CREATE` and `STREAM.UPDATE` on the six committed streams only: `OBS_LOGS`,
    `OBS_EVENTS`, `OBS_ARCHIVE`, `KV_OBS_ARCHIVE_STATE`, `OBS_METRICS` and `KV_OBS_METRICS_STATE`. No identity may
    delete or purge a stream.
  - *Subscribe:* its reply prefix `_INBOX_provisioner.>`, and every host's heartbeat, read-only (footnote ² above).
- **`archiver`** (`users.archiver`; the archiver service).
  - *JetStream:* `$JS.API.INFO`: granted, **not used** by the archiver as built (`/health/ready` checks its durable
    without it). `STREAM.INFO` on `OBS_ARCHIVE`, and `CONSUMER.CREATE`,
    `DURABLE.CREATE`, `INFO`, `MSG.NEXT` and `$JS.ACK` for its one durable `log-archiver` on `OBS_ARCHIVE`.
  - *Publish:* every host's archive state key (`$KV.OBS_ARCHIVE_STATE.*`), a JetStream publish awaiting the PubAck,
    and the bucket-wide direct get `$JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE` (exact; footnote ⁴), with which it reads
    each host's document once per run. It never binds the bucket with `js.KeyValue`.
  - *Subscribe:* its reply prefix `_INBOX_archiver.>` only.
- **`metrics-writer`** (`users.metrics-writer`; the metrics-writer service).
  - *JetStream:* `CONSUMER.CREATE`, `DURABLE.CREATE`, `INFO`, `MSG.NEXT` and `$JS.ACK` for its one durable
    `metrics-writer` on `OBS_METRICS`, in the six-token forms, so the durable has no filter subject.
  - *Publish:* every host's metrics state key (`$KV.OBS_METRICS_STATE.*`), a JetStream publish awaiting the PubAck,
    and the bucket-wide direct get `$JS.API.DIRECT.GET.KV_OBS_METRICS_STATE` (exact; footnote ⁵), with which it reads
    a host's document before replacing it whole.
  - Nothing else: no `$JS.API.INFO`, no `STREAM.INFO`, so never `js.KeyValue`.
  - *Subscribe:* its reply prefix `_INBOX_metrics-writer.>` only.

`TestNATSAllowListsHonourSubjectContract` cross-checks these grants against the constructors in detail, for
`agent-host_01`, `agent-host_02` and every plain user, including what each identity must **not** be able to do.

## The archive's stream, durable and bucket

These are configuration, not subjects, so no marker table holds them.

- **`OBS_ARCHIVE`** ([`deploy/nats/streams/OBS_ARCHIVE.json`](../deploy/nats/streams/OBS_ARCHIVE.json)): subject
  `obs.archive.logs.>` (`ArchiveLogsAll`), file storage, limits retention, discard new with
  `discard_new_per_subject`, 10,000,000 messages per subject, `max_bytes` `1GB`, `max_age` `168h` and a `2m`
  duplicate window. It is a transit buffer shared by every host: a full stream, or a full subject, refuses the
  publish and the agent's collector waits, so nothing is trimmed; only `max_age` removes a batch, and the archiver
  counts it (`archive_expired_unarchived_total`). Override with `OBS_ARCHIVE_MAX_AGE`, `_MAX_BYTES` and
  `_MAX_MSGS_PER_SUBJECT` (`.env.example`).
- **`log-archiver`**, the archiver's one durable on `OBS_ARCHIVE` (`apps/backend/internal/archive/names.go`): a pull
  consumer with explicit ack, deliver all, no filter subject and `max_ack_pending` `ARCHIVER_MAX_ACK_PENDING`
  (2,048). It acks a batch only once the store holds it durably.
- **`KV_OBS_ARCHIVE_STATE`**, the stream behind the KV bucket `OBS_ARCHIVE_STATE`
  ([`deploy/nats/streams/KV_OBS_ARCHIVE_STATE.json`](../deploy/nats/streams/KV_OBS_ARCHIVE_STATE.json)): subject
  `$KV.OBS_ARCHIVE_STATE.>` (`ArchiveStateAll`), key = host id, file storage, discard new, direct get allowed,
  history 1, `16MB` and `max_age` `876000h`. Only the archiver writes it; the backend and the archiver read it by the
  exact bucket-wide direct get (footnote ⁴), and an agent its own key.

## The metrics stream, durable and bucket

These are configuration, not subjects, so no marker table holds them. The publisher is in the agent; the writer is
`apps/backend/cmd/metrics-writer` (ingest, rollups and cleanup).

- **`OBS_METRICS`** ([`deploy/nats/streams/OBS_METRICS.json`](../deploy/nats/streams/OBS_METRICS.json)): subject
  `obs.metrics.stats.>` (`MetricsStatsAll`), file storage, limits retention, **discard old**, 43,200 messages per
  subject (one subject per host: 12 h at one batch a second), `max_bytes` `256MB` shared by every host, `max_age`
  `12h` and a `2m` duplicate window. A sample has no replayable upstream, so a full stream drops its oldest batch, and
  the writer counts the loss. Override with `OBS_METRICS_MAX_AGE`, `_MAX_BYTES` and `_MAX_MSGS_PER_SUBJECT`
  (`.env.example`).
- **`metrics-writer`**, the metrics-writer's one durable on `OBS_METRICS` (created by the writer): a pull consumer with
  explicit ack, deliver all, no filter subject; ack wait 60 s and at most 1024 unacknowledged, shared by every host (the
  writer's tuning, not configuration). Its grant admits only the unfiltered six-token create.
- **`KV_OBS_METRICS_STATE`**, the stream behind the KV bucket `OBS_METRICS_STATE`
  ([`deploy/nats/streams/KV_OBS_METRICS_STATE.json`](../deploy/nats/streams/KV_OBS_METRICS_STATE.json)): subject
  `$KV.OBS_METRICS_STATE.>` (`MetricsStateAll`), key = host id, file storage, discard new, direct get allowed,
  history 1, `16MB` and `max_age` `876000h`. Only the metrics-writer writes it; the metrics-writer and the backend read
  it by the exact bucket-wide direct get (footnote ⁵).

## One host per identity

The server configuration names no host. The agent's `HOST_ID` must equal the host its `.creds` was minted
for (`hostctl add <host_id>`, tag `host:<host_id>`; compose binds `agent-host_01.creds` beside `HOST_ID: host_01`).
Otherwise the agent's first subscribe or publish is a permissions violation. The template in `permissions.json` is
rendered per host, and the gate and the drift test render it for two. Multi-host isolation is proven live: with two
agents on separate hosts, each was refused on the other's subjects, and `TestAgentIsolationMatrixLive`
(`internal/skeleton/nats_permissions_integration_test.go`) repeats the check on the local stack.
