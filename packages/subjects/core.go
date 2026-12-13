package subjects

// Core NATS subjects (ARCHITECTURE.md §6.1, "Core NATS"): request/reply RPCs addressed to
// one agent, ephemeral telemetry that is allowed to drop, and the agent's direct-get request
// for its archive state. None may be matched by a JetStream filter in jetstream.go
// (invariant 6). Payload roots are messagingv1 types.

// AgentRPCHostInfo builds obs.agent.<host_id>.rpc.host_info.
// Transport: Core NATS request/reply. Payload: GetHostInfoRequest → HostInfo.
// Publisher → subscriber: backend (MVP-M1-B02) → agent (MVP-M1-A03).
func AgentRPCHostInfo(hostID string) (string, error) {
	return agent(hostID, "rpc.host_info")
}

// AgentRPCContainersList builds obs.agent.<host_id>.rpc.containers.list.
// Transport: Core NATS request/reply. Payload: ListContainersRequest → ListContainersResponse.
// Publisher → subscriber: backend (MVP-M1-B02) → agent (MVP-M1-A03).
func AgentRPCContainersList(hostID string) (string, error) {
	return agent(hostID, "rpc.containers.list")
}

// AgentRPCContainerGet builds obs.agent.<host_id>.rpc.container.get.
// Transport: Core NATS request/reply. Payload: GetContainerRequest → ContainerDetail.
// Publisher → subscriber: backend (MVP-M1-B02) → agent (MVP-M1-A03).
func AgentRPCContainerGet(hostID string) (string, error) {
	return agent(hostID, "rpc.container.get")
}

// AgentRPCLogsStart builds obs.agent.<host_id>.rpc.logs.start.
// Transport: Core NATS request/reply. Payload: StartStreamRequest → StreamControlResponse.
// Publisher → subscriber: backend (MVP-M3-B09) → agent (MVP-M3-A10).
func AgentRPCLogsStart(hostID string) (string, error) {
	return agent(hostID, "rpc.logs.start")
}

// AgentRPCLogsRenew builds obs.agent.<host_id>.rpc.logs.renew.
// Transport: Core NATS request/reply. Payload: RenewStreamRequest → StreamControlResponse.
// Publisher → subscriber: backend (MVP-M3-B09) → agent (MVP-M3-A10).
func AgentRPCLogsRenew(hostID string) (string, error) {
	return agent(hostID, "rpc.logs.renew")
}

// AgentRPCLogsStop builds obs.agent.<host_id>.rpc.logs.stop.
// Transport: Core NATS request/reply. Payload: StopStreamRequest → StreamControlResponse.
// Publisher → subscriber: backend (MVP-M3-B09) → agent (MVP-M3-A10).
func AgentRPCLogsStop(hostID string) (string, error) {
	return agent(hostID, "rpc.logs.stop")
}

// AgentRPCLogsTail builds obs.agent.<host_id>.rpc.logs.tail.
// Transport: Core NATS request/reply. Payload: TailLogsRequest → TailLogsResponse.
// Publisher → subscriber: backend (MVP-M5-B14) → agent (MVP-M5-A14).
func AgentRPCLogsTail(hostID string) (string, error) {
	return agent(hostID, "rpc.logs.tail")
}

// AgentRPCStatsStart builds obs.agent.<host_id>.rpc.stats.start.
// Transport: Core NATS request/reply. Payload: StartStreamRequest → StreamControlResponse.
// Publisher → subscriber: backend (MVP-M3-B09) → agent (MVP-M3-A10).
func AgentRPCStatsStart(hostID string) (string, error) {
	return agent(hostID, "rpc.stats.start")
}

// AgentRPCStatsRenew builds obs.agent.<host_id>.rpc.stats.renew.
// Transport: Core NATS request/reply. Payload: RenewStreamRequest → StreamControlResponse.
// Publisher → subscriber: backend (MVP-M3-B09) → agent (MVP-M3-A10).
func AgentRPCStatsRenew(hostID string) (string, error) {
	return agent(hostID, "rpc.stats.renew")
}

// AgentRPCStatsStop builds obs.agent.<host_id>.rpc.stats.stop.
// Transport: Core NATS request/reply. Payload: StopStreamRequest → StreamControlResponse.
// Publisher → subscriber: backend (MVP-M3-B09) → agent (MVP-M3-A10).
func AgentRPCStatsStop(hostID string) (string, error) {
	return agent(hostID, "rpc.stats.stop")
}

// AgentRPCStatsWindow builds obs.agent.<host_id>.rpc.stats.window.
// Transport: Core NATS request/reply. Payload: GetStatsWindowRequest → GetStatsWindowResponse.
// Publisher → subscriber: backend (L1-M5-B15) → agent (L1-M5-A05).
func AgentRPCStatsWindow(hostID string) (string, error) {
	return agent(hostID, "rpc.stats.window")
}

// TelemetryStats builds obs.telemetry.stats.<host_id>.<container_id>.
// Transport: Core NATS publish, droppable. Payload: ContainerStats.
// Publisher → subscriber: agent (MVP-M3-A12) → backend (MVP-M3-B12, via TelemetryStatsAll).
func TelemetryStats(hostID, containerID string) (string, error) {
	return telemetry(string(KindStats), hostID, containerID)
}

// AgentHeartbeat builds obs.agent.<host_id>.heartbeat.
// Transport: Core NATS publish, droppable. Payload: AgentHeartbeat.
// Publisher → subscriber: agent (MVP-M1-A01) → the backend's agent registry through
// AgentHeartbeatAll (apps/backend/internal/agents/consumer.go, L1-M2-B04), and the provisioner
// identity, read-only measurement (MVP-M2-X04 D3).
func AgentHeartbeat(hostID string) (string, error) {
	return agent(hostID, string(KindHeartbeat))
}

// ArchiveStateDirectGet builds $JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE.$KV.OBS_ARCHIVE_STATE.<host_id>.
// It is an agent's exact read of its own archive state key, sent with an empty body on its own
// inbox (spec L1-M8-X15 R5; D-145). It is the only $JS.API subject an agent may name.
// Transport: Core NATS request, answered by the JetStream direct-get API. Payload: none (an empty
// request); the reply is the host's ArchiveState, or a Status 404 header when it has none.
// Publisher → subscriber: agent (L1-M8-A07) → the KV_OBS_ARCHIVE_STATE stream's direct-get responder.
func ArchiveStateDirectGet(hostID string) (string, error) {
	key, err := ArchiveStateSubject(hostID)
	if err != nil {
		return "", err
	}
	return "$JS.API.DIRECT.GET." + archiveStateStream + "." + key, nil
}

// ArchiveStateDirectGetAll is the bucket-wide direct get $JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE,
// sent with a {"last_by_subj": ArchiveStateSubject(h)} body. It is not per host, so it is a
// constant, not a constructor: the archiver reads each host's document with it once per run
// (spec L1-M8-B25 D4, D21), and the backend's history API reads any host's (L1-M9-B26).
const ArchiveStateDirectGetAll = "$JS.API.DIRECT.GET." + archiveStateStream

// MetricsStateDirectGetAll is the bucket-wide direct get $JS.API.DIRECT.GET.KV_OBS_METRICS_STATE,
// sent with a {"last_by_subj": MetricsStateSubject(h)} body. It is not per host, so it is a
// constant, not a constructor: the metrics-writer reads a host's document with it before replacing
// it whole (L2-M1-B02), and the backend reads any host's (L2-M2-B05). No agent reads metrics state,
// so there is no per-host form (spec L2-M1-P01 D7).
const MetricsStateDirectGetAll = "$JS.API.DIRECT.GET." + metricsStateStream

// TelemetryStatsAll matches every TelemetryStats subject and no other subject in this
// package: the backend's queue subscription (MVP-M3-B12). Core NATS only.
const TelemetryStatsAll = prefix + ".telemetry.stats.>"

// AgentHeartbeatAll matches every AgentHeartbeat subject and no other subject in this
// package: the backend's heartbeat subscription filter (L1-M2-B04; granted by L1-M1-P02).
// Core NATS only — heartbeats stay droppable (invariant 6).
const AgentHeartbeatAll = prefix + ".agent.*.heartbeat"

// agentInboxRoot is the first token of every agent reply inbox.
const agentInboxRoot = "_INBOX_agent"

// InboxPrefix builds _INBOX_agent.<host_id>, the agent's reply-inbox prefix, passed to
// nats.CustomInboxPrefix. The host id is its own token, the token {{tag(host)}} fills in
// the operator-mode template _INBOX_agent.{{tag(host)}}.> (L1-M1-P02; D-81). JetStream
// publish acks and request replies arrive under <prefix>.<nuid>.<token>, which the grant
// <prefix>.> covers. An invalid host returns "" and an error wrapping ErrInvalidHostID.
func InboxPrefix(hostID string) (string, error) {
	if err := ValidateHostID(hostID); err != nil {
		return "", err
	}
	return agentInboxRoot + "." + hostID, nil
}
