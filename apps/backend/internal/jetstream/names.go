// Package jetstream holds the backend's JetStream code (MVP_DESIGN.md §2 invariant 6). B01
// adds the stream and durable names and the readiness probe; MVP-M2-B05 adds the durable pull
// consumer for OBS_LOGS (logs_consumer.go) and makes its durable a readiness requirement;
// MVP-M3-B13 adds the OBS_EVENTS consumer beside it (events_consumer.go, events_dedupe.go) and
// makes its durable required too.
package jetstream

// Stream and durable names, locked by MVP_SCOPE.md §5 Q11 and granted literally in
// deploy/nats/permissions.json (users.backend), so they are constants, not env keys (spec MVP-M1-B01 D8).
const (
	StreamLogs     = "OBS_LOGS"
	StreamEvents   = "OBS_EVENTS"
	ConsumerLogs   = "backend-realtime-logs"
	ConsumerEvents = "backend-realtime-events"

	// StreamArchive is read only for its fill, through the exact STREAM.INFO grant the admin
	// Archive status card added to users.backend (spec L1-M9-W21 D3). The backend never consumes it.
	StreamArchive = "OBS_ARCHIVE"

	// StreamMetrics is read only for its fill, through the exact STREAM.INFO grant the admin
	// Metrics status card added to users.backend (spec L2-M2-B05 D13). The backend never consumes it.
	StreamMetrics = "OBS_METRICS"
)
