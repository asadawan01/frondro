package subjects

// JetStream subjects (ARCHITECTURE.md §6.1, "JetStream"; §6.9 for the archive; §5.3 for the
// metrics): durable, acked, dedupe-safe telemetry, the log archive and its state bucket, and the
// durable metrics stream OBS_METRICS and its state bucket OBS_METRICS_STATE (L2-M1-P01). Each is
// captured by exactly one filter constant below, and no filter captures a Core NATS subject from
// core.go (invariant 6). Payload roots are messagingv1 types.

// TelemetryLogs builds obs.telemetry.logs.<host_id>.<container_id>.
// Transport: JetStream, stream OBS_LOGS. Payload: LogBatch.
// Publisher → subscriber: agent (MVP-M2-A07) → backend consumer (MVP-M2-B05).
func TelemetryLogs(hostID, containerID string) (string, error) {
	return telemetry(string(KindLogs), hostID, containerID)
}

// TelemetryEvents builds obs.telemetry.events.<host_id> — no trailing token, so a grant or
// filter ending in <host_id>.> does not match it.
// Transport: JetStream, stream OBS_EVENTS. Payload: DockerEvent.
// Publisher → subscriber: agent (MVP-M3-A13) → backend consumer (MVP-M3-B13).
func TelemetryEvents(hostID string) (string, error) {
	return telemetryHost(string(KindEvents), hostID)
}

// TelemetryStreamStatus builds obs.telemetry.stream_status.<host_id>.<container_id>.
// Transport: JetStream, stream OBS_EVENTS. Payload: StreamStatus.
// Publisher → subscriber: agent (MVP-M2-A05, MVP-M3-A08/A11/A13) → backend consumer (MVP-M3-B13).
func TelemetryStreamStatus(hostID, containerID string) (string, error) {
	return telemetry(string(KindStreamStatus), hostID, containerID)
}

// ArchiveLogs builds obs.archive.logs.<host_id>.<container_id>.
// Transport: JetStream, stream OBS_ARCHIVE. Payload: ArchiveLogBatch.
// Publisher → subscriber: agent (L1-M8-A07) → the archiver's durable log-archiver (L1-M8-B25),
// which admits it with ParseArchive. ParseTelemetry rejects it: it is not live telemetry.
func ArchiveLogs(hostID, containerID string) (string, error) {
	if err := ValidateHostID(hostID); err != nil {
		return "", err
	}
	if err := ValidateContainerID(containerID); err != nil {
		return "", err
	}
	return prefix + ".archive.logs." + hostID + "." + containerID, nil
}

// ArchiveStateSubject builds $KV.OBS_ARCHIVE_STATE.<host_id> — the host's key in the KV bucket
// OBS_ARCHIVE_STATE (key = host_id, history 1).
// Transport: JetStream, stream KV_OBS_ARCHIVE_STATE. Payload: ArchiveState.
// Publisher → subscriber: the archiver (L1-M8-B25), by a JetStream publish awaiting the PubAck →
// no subscriber; it is read only by direct get (ArchiveStateDirectGet, and the backend's
// bucket-wide form, L1-M9-B26).
func ArchiveStateSubject(hostID string) (string, error) {
	if err := ValidateHostID(hostID); err != nil {
		return "", err
	}
	return archiveStateKeyRoot + "." + hostID, nil
}

// MetricsStats builds obs.metrics.stats.<host_id> — one subject per host, no container token.
// Transport: JetStream, stream OBS_METRICS. Payload: ContainerMetricsBatch.
// Publisher → subscriber: agent (L2-M1-A01) → the metrics-writer's durable metrics-writer
// (L2-M1-B02), which admits it with ParseMetrics. ParseTelemetry rejects it: it is not live telemetry.
func MetricsStats(hostID string) (string, error) {
	if err := ValidateHostID(hostID); err != nil {
		return "", err
	}
	return prefix + ".metrics.stats." + hostID, nil
}

// MetricsStateSubject builds $KV.OBS_METRICS_STATE.<host_id> — the host's key in the KV bucket
// OBS_METRICS_STATE (key = host_id, history 1).
// Transport: JetStream, stream KV_OBS_METRICS_STATE. Payload: MetricsState.
// Publisher → subscriber: the metrics-writer (L2-M1-B02), by a JetStream publish awaiting the
// PubAck → no subscriber; it is read only by MetricsStateDirectGetAll.
func MetricsStateSubject(hostID string) (string, error) {
	if err := ValidateHostID(hostID); err != nil {
		return "", err
	}
	return metricsStateKeyRoot + "." + hostID, nil
}

// The archive and metrics state buckets and their backing streams (nats.go's KV layout: stream
// KV_<bucket>, subjects $KV.<bucket>.>). Unexported: an exported const would be a wildcard row.
const (
	archiveStateBucket  = "OBS_ARCHIVE_STATE"
	archiveStateStream  = "KV_" + archiveStateBucket
	archiveStateKeyRoot = "$KV." + archiveStateBucket

	metricsStateBucket  = "OBS_METRICS_STATE"
	metricsStateStream  = "KV_" + metricsStateBucket
	metricsStateKeyRoot = "$KV." + metricsStateBucket
)

// JetStream stream filters (MVP-M1-I03 writes them into deploy/nats/streams/).
const (
	// TelemetryLogsAll is the OBS_LOGS subject filter; it matches TelemetryLogs only.
	TelemetryLogsAll = prefix + ".telemetry.logs.>"
	// TelemetryEventsAll is one OBS_EVENTS subject filter; it matches TelemetryEvents only.
	TelemetryEventsAll = prefix + ".telemetry.events.>"
	// TelemetryStreamStatusAll is the other OBS_EVENTS filter; it matches TelemetryStreamStatus only.
	TelemetryStreamStatusAll = prefix + ".telemetry.stream_status.>"
	// ArchiveLogsAll is the OBS_ARCHIVE subject filter; it matches ArchiveLogs only.
	ArchiveLogsAll = prefix + ".archive.logs.>"
	// ArchiveStateAll is the KV_OBS_ARCHIVE_STATE subject filter; it matches ArchiveStateSubject only.
	ArchiveStateAll = archiveStateKeyRoot + ".>"
	// MetricsStatsAll is the OBS_METRICS subject filter; it matches MetricsStats only.
	MetricsStatsAll = prefix + ".metrics.stats.>"
	// MetricsStateAll is the KV_OBS_METRICS_STATE subject filter; it matches MetricsStateSubject only.
	MetricsStateAll = metricsStateKeyRoot + ".>"
)
