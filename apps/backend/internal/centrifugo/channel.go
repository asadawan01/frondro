package centrifugo

// Centrifugo channel names (ARCHITECTURE.md:282-284). Every channel string in the backend
// comes from one of these three helpers; none is ever built at a call site, so the browser's
// subscription (MVP-M2-W02) and the publish cannot drift apart.
//
// Centrifugo takes a channel's namespace from the part before the FIRST ":", so these land in
// the logs, stats and events namespaces of deploy/centrifugo/config.json:10-12 exactly as
// written, and the remaining colon inside the id pair is just channel text.
//
// D11 — the container id is the full 64-hex id from the batch, never truncated: §40's short
// "a82fd3119b4e" is an example value, not a format, and a truncation here would make the
// browser's subscribe miss.
//
// MVP-M3-B13 D1 — the routing, settled with the producer. docker_event publishes to
// events:<host_id>. stream_status and stream_warning publish to the *per-container* channel
// their proto's stream_type selects: "logs" → LogsChannel, "stats" → StatsChannel, any other
// value is acked without publishing. That is what makes "a container dying with an open viewer
// delivers a stream_status to that container's logs: channel" true
// (MVP_MILESTONE_3_TASK_LIST.md:369), and it is why neither envelope carries a streamType
// field — the channel carries the distinction instead. This supersedes B07's D3 comment, which
// said events:<host_id> before either had a producer.
//
// These are Centrifugo channels, not NATS subjects: packages/subjects is untouched and
// nothing here may be reused as a subject.

const (
	logsNamespace   = "logs"
	statsNamespace  = "stats"
	eventsNamespace = "events"
)

// LogsChannel is logs:<host_id>:<container_id>, the channel one container's log batches are
// published to. It is total — validation of the two ids belongs to the caller (D12).
func LogsChannel(hostID, containerID string) string {
	return logsNamespace + ":" + hostID + ":" + containerID
}

// StatsChannel is stats:<host_id>:<container_id>, the channel one container's stats samples
// are published to (MVP-M3-B12, H2).
func StatsChannel(hostID, containerID string) string {
	return statsNamespace + ":" + hostID + ":" + containerID
}

// EventsChannel is events:<host_id>, the channel one host's container lifecycle events are
// published to (MVP-M3-B13 D1; MVP_SCOPE.md:293 drives the status badges from it, with no
// polling). The host's own host_status envelope is published here too, on each status
// transition (L1_SCOPE.md §3.2.3; spec L1-M2-B06). Stream status and warnings do not come
// here — see D1 above.
func EventsChannel(hostID string) string {
	return eventsNamespace + ":" + hostID
}
