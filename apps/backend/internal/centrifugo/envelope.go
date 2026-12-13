package centrifugo

import (
	"slices"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// This file is the browser publication contract (ARCHITECTURE.md §40) and carries the
// sharpest exposure of invariant 2 in the system: it is the only place internal state is
// serialised *into* a browser-visible payload (MVP_DESIGN.md §2, ARCHITECTURE.md:2551).
//
// D10 — the four envelopes are closed structs built field by field, never a protojson
// passthrough of a LogBatch. version is the literal EnvelopeVersion, never
// LogBatch.schema_version, and nothing reachable from the transport is surfaced:
// no schema_version, no first_sequence/last_sequence, no ingest_timestamp_unix_nano, no
// JetStream stream or consumer sequence, no NATS subject, URL or API key.
//
// D7 — the four §40 types landed here in MVP-M2-B07; only log_batch had a producer then.
// MVP-M3-B12 added the stats converter. MVP-M3-B13 adds the stream_status and stream_warning
// converters and the fifth envelope, docker_event: the backend's OBS_EVENTS consumer is the
// single producer of all three (spec MVP-M3-B13 D2, D3, D14 — the earlier MVP-M3-A11
// attribution named the agent, which publishes the proto, not the browser envelope).
//
// MVP-M3-B13 D3 — docker_event is nine keys and carries image; it has no exitCode (the design
// prototype guessed one, telemetry.proto:72-84 has none) and no schemaVersion. Its action is
// passed through verbatim from the agent, which is the single enforcement point for the seven
// of MVP_SCOPE.md:229 (D4). MVP-M4-W11 conforms to this shape rather than guessing again.
//
// MVP-M3-B13 D1 — neither stream_status nor stream_warning gains a streamType field: the
// proto's stream_type selects the Centrifugo channel instead (channel.go), so the browser
// learns it from the subscription it already holds.
//
// MVP-M3-B12 D1 — the three optional ContainerStats rates are *float64 with no omitempty, so
// an unset value marshals as null rather than 0 (D-52: "not derivable, never zero"; on a
// Windows container cpu_percent is permanently absent). The ten-key §40 set therefore stays
// invariant for every sample, and the browser mirror apps/web/src/types/envelopes.ts declares
// them number | null. EnvelopeVersion stays 1: nothing has ever been published on this
// envelope.
//
// D1 — stream_warning carries reason and count and nothing else; count is fed from
// StreamWarning.dropped_entries and the two dropped-sequence bounds are not surfaced,
// because §40 is the authority for the browser envelope even though protos outrank prose
// on the NATS wire.
//
// D2 — stream_status.status is the lower-snake tail of StreamState (telemetry.proto:110-116);
// STREAM_STATE_UNSPECIFIED is never published, and the envelope gains no streamType or
// timestamp field §40 does not show (R2).
//
// L1-M2-B06 — host_status is the sixth envelope, published to events:<host_id> on each host
// status transition (host_status.go). Its authority is L1_SCOPE.md §3.2.3 and spec L1-M2-B06
// until the ARCHITECTURE.md §40 row lands with the L1-M5-X11 fold-back (D11). It is nine keys,
// every one always present (D6): the six HostStatusFields are rendered once, by
// HostStatusFieldsOf, and the REST host views embed the same struct, so the two cannot drift
// (D5). Status and reasons are confined to agents.Statuses() and agents.Reasons(), and hostId
// is always the tracker's id, never the record's (D7, D8). No session id, send time, counter,
// connectivity value, subject, URL or key is reachable from it (invariant 2).

// EnvelopeVersion is the browser envelope version every §40 payload carries (D10,
// MVP_SCOPE.md:404 Q24). It is the contract the browser mirror versions on, not the
// transport's LogBatch.schema_version.
const EnvelopeVersion = 1

// The §40 type discriminators. docker_event is the fifth, added with its producer by
// MVP-M3-B13 (D3, D6 — ARCHITECTURE.md §40 and MVP_SCOPE.md:275 are amended in the same change).
// host_status is the sixth (L1_SCOPE.md §3.2.3; spec L1-M2-B06 D11).
const (
	TypeLogBatch      = "log_batch"
	TypeStats         = "stats"
	TypeStreamStatus  = "stream_status"
	TypeStreamWarning = "stream_warning"
	TypeDockerEvent   = "docker_event"
	TypeHostStatus    = "host_status"
)

// lastSeenLayout renders lastSeenAt: UTC, exactly three fractional digits (truncated, never
// rounded) and a Z suffix, as L1_SCOPE.md §3.2.3's example literal shows (spec L1-M2-B06 D7).
const lastSeenLayout = "2006-01-02T15:04:05.000Z07:00"

// The stream_status value domain: the lower-snake tail of StreamState (D2). Declared with
// the type so MVP-M3-B13's converter and MVP-M2-W02's mirror share one spelling.
const (
	StatusConnected         = "connected"
	StatusEnded             = "ended"
	StatusContainerStopped  = "container_stopped"
	StatusGenerationChanged = "generation_changed"
)

// ReasonMessagesDropped is the stream_warning reason domain (D1, telemetry.proto:119-122).
const ReasonMessagesDropped = "messages_dropped"

// replacement is the rune invalid UTF-8 becomes (D8). strings.ToValidUTF8 replaces each
// *run* of invalid bytes with one of these, never one per byte.
const replacement = "�"

// LogBatch is the log_batch envelope (ARCHITECTURE.md:2477-2492).
type LogBatch struct {
	Version          int        `json:"version"`
	Type             string     `json:"type"`
	BatchID          string     `json:"batchId"`
	HostID           string     `json:"hostId"`
	ContainerID      string     `json:"containerId"`
	StreamGeneration string     `json:"streamGeneration"`
	Entries          []LogEntry `json:"entries"`
}

// LogEntry is one rendered line inside a log_batch envelope. The browser's identity scope is
// hostId + containerId + streamGeneration + sequence (ARCHITECTURE.md:2498), so the entry
// carries no container id of its own — the batch carries it once.
type LogEntry struct {
	Sequence  uint64 `json:"sequence"`
	Timestamp string `json:"timestamp"` // UTC RFC 3339, always present (D4)
	Stream    string `json:"stream"`    // "stdout" or "stderr" (D5)
	Message   string `json:"message"`   // valid UTF-8 by construction (D8)
}

// Stats is the stats envelope (ARCHITECTURE.md:2508-2519). Producer: MVP-M3-B12 (D7, H2).
//
// The three rate fields are pointers *without* omitempty (MVP-M3-B12 D1): an unset one
// marshals as null, never 0, and the key is still present, so the ten §40 keys are the same
// ten for every sample.
type Stats struct {
	Version                 int      `json:"version"`
	Type                    string   `json:"type"`
	HostID                  string   `json:"hostId"`
	ContainerID             string   `json:"containerId"`
	Timestamp               string   `json:"timestamp"`
	CPUPercent              *float64 `json:"cpuPercent"` // null when not derivable (D-52)
	MemoryUsedBytes         uint64   `json:"memoryUsedBytes"`
	MemoryLimitBytes        uint64   `json:"memoryLimitBytes"`
	NetworkRxBytesPerSecond *float64 `json:"networkRxBytesPerSecond"` // null when not derivable (D-52)
	NetworkTxBytesPerSecond *float64 `json:"networkTxBytesPerSecond"` // null when not derivable (D-52)
}

// DockerEvent is the docker_event envelope (ARCHITECTURE.md §40). Producer: MVP-M3-B13 (D3).
// Nine keys, frozen here so MVP-M4-W11 conforms rather than guesses: image is carried because
// telemetry.proto:84 has it, and there is no exitCode because the proto has none.
type DockerEvent struct {
	Version       int    `json:"version"`
	Type          string `json:"type"`
	EventID       string `json:"eventId"`
	HostID        string `json:"hostId"`
	ContainerID   string `json:"containerId"`   // full 64-hex, never truncated (D11)
	ContainerName string `json:"containerName"` // no leading slash (the agent already trims)
	Image         string `json:"image"`
	Action        string `json:"action"`    // one of the seven of MVP_SCOPE.md:229 (D4), passed through
	Timestamp     string `json:"timestamp"` // UTC RFC 3339, when Docker recorded the event
}

// StreamStatus is the stream_status envelope (ARCHITECTURE.md:2527-2534). Producer:
// MVP-M3-B13 (D2, D7, H3).
type StreamStatus struct {
	Version          int    `json:"version"`
	Type             string `json:"type"`
	HostID           string `json:"hostId"`
	ContainerID      string `json:"containerId"`
	StreamGeneration string `json:"streamGeneration"`
	Status           string `json:"status"`
}

// StreamWarning is the stream_warning envelope (ARCHITECTURE.md:2540-2548). Producer:
// MVP-M3-B13 (D1, D7, H3).
type StreamWarning struct {
	Version          int    `json:"version"`
	Type             string `json:"type"`
	HostID           string `json:"hostId"`
	ContainerID      string `json:"containerId"`
	StreamGeneration string `json:"streamGeneration"`
	Reason           string `json:"reason"`
	Count            uint64 `json:"count"`
}

// HostStatusFields are the six values the REST host views and the host_status envelope share
// (spec L1-M2-B06 D5). Every key is always present: a value with no source is null, never an
// absent key, and reasons is [] rather than null (D6).
type HostStatusFields struct {
	Status        string   `json:"status"`        // an agents.Statuses() member, else "unknown" (D7)
	Reasons       []string `json:"reasons"`       // never nil; agents.Reasons() members in canonical order
	LastSeenAt    *string  `json:"lastSeenAt"`    // ReceivedAt.UTC() in lastSeenLayout; nil = no record
	AgentID       *string  `json:"agentId"`       // the record's clamped string; nil = no record
	AgentVersion  *string  `json:"agentVersion"`  // the record's clamped string; nil = no record
	ClockOffsetMs *int64   `json:"clockOffsetMs"` // ClockOffset.Milliseconds(); nil = no record or offset unknown
}

// HostStatus is the host_status envelope, on events:<host_id>: exactly nine keys, in this order.
// The embedded fields marshal inline, so reflect's NumField is 4 while the wire has nine keys.
type HostStatus struct {
	Version int    `json:"version"`
	Type    string `json:"type"`
	HostID  string `json:"hostId"` // the tracker's host id, never the record's (D8)
	HostStatusFields
}

// LogBatchEnvelope converts a consumed LogBatch into its browser envelope. The conversion is
// total: no input makes it fail and no entry is ever dropped, so a single bad byte can never
// nak a batch into endless redelivery (D8). Entries is always non-nil, so an entry-less batch
// marshals as [] rather than null for the browser mirror (H1).
func LogBatchEnvelope(b *messagingv1.LogBatch) LogBatch {
	env := LogBatch{
		Version:          EnvelopeVersion,
		Type:             TypeLogBatch,
		BatchID:          b.GetBatchId(),
		HostID:           b.GetHostId(),
		ContainerID:      b.GetContainerId(), // full 64-hex, never truncated (D11)
		StreamGeneration: b.GetStreamGeneration(),
		Entries:          make([]LogEntry, 0, len(b.GetEntries())),
	}
	for _, e := range b.GetEntries() {
		env.Entries = append(env.Entries, LogEntry{
			Sequence:  e.GetSequence(),
			Timestamp: entryTimestamp(e.GetTimestampUnixNano()),
			Stream:    entryStream(e.GetStream()),
			Message:   entryMessage(e.GetData()),
		})
	}
	return env
}

// StatsEnvelope converts one Core NATS ContainerStats sample into its browser envelope. Like
// LogBatchEnvelope it is total: nil and every field combination convert, and no input makes it
// fail — a sample is dropped, never retried (ARCHITECTURE.md:609, :2522).
//
// D2 — the converter is the narrowing point into §40's ten keys. schema_version (transport,
// invariant 2), memory_percent, online_cpus and the two cumulative byte totals
// (network_rx_bytes_total, network_tx_bytes_total) exist on the wire and deliberately do not
// reach the browser: §40 does not show them and adding one would be a §40 amendment (D-38).
func StatsEnvelope(s *messagingv1.ContainerStats) Stats {
	env := Stats{
		Version:          EnvelopeVersion,
		Type:             TypeStats,
		HostID:           s.GetHostId(),
		ContainerID:      s.GetContainerId(), // full 64-hex, never truncated (D11)
		Timestamp:        entryTimestamp(s.GetTimestampUnixNano()),
		MemoryUsedBytes:  s.GetMemoryUsedBytes(),
		MemoryLimitBytes: s.GetMemoryLimitBytes(),
	}
	// D1 — the three optional fields are read off the struct and copied, NEVER through
	// GetCpuPercent()/GetNetworkRxBytesPerSecond()/GetNetworkTxBytesPerSecond(): the generated
	// accessors return 0 for an absent value, which is exactly the reading D-52 forbids.
	if s != nil {
		env.CPUPercent = copyRate(s.CpuPercent)
		env.NetworkRxBytesPerSecond = copyRate(s.NetworkRxBytesPerSecond)
		env.NetworkTxBytesPerSecond = copyRate(s.NetworkTxBytesPerSecond)
	}
	return env
}

// DockerEventEnvelope converts one consumed DockerEvent into its browser envelope. Like the two
// converters above it is total: nil and every field combination convert, and no input makes it
// fail, so a surprising action can never nak a lifecycle event into endless redelivery.
//
// MVP-M3-B13 D4 — action is passed through verbatim. The agent's Docker-side filter
// (apps/agent/internal/docker/events.go:64-72) is the single enforcement point of the seven of
// MVP_SCOPE.md:229; a second allowlist here would silently drop an action the producer starts
// forwarding, and the browser's DockerAction union is the place the domain is declared.
//
// Invariant 2 — schema_version is transport and stays on the wire, and no JetStream stream or
// consumer sequence, NATS subject, URL or key is reachable from this struct (ARCHITECTURE.md:2558).
func DockerEventEnvelope(e *messagingv1.DockerEvent) DockerEvent {
	return DockerEvent{
		Version:       EnvelopeVersion,
		Type:          TypeDockerEvent,
		EventID:       e.GetEventId(),
		HostID:        e.GetHostId(),
		ContainerID:   e.GetContainerId(), // full 64-hex, never truncated (D11)
		ContainerName: e.GetContainerName(),
		Image:         e.GetImage(),
		Action:        e.GetAction(),
		Timestamp:     entryTimestamp(e.GetTimestampUnixNano()),
	}
}

// StreamStatusEnvelope converts a StreamStatus carrying a state into its browser envelope. It
// reports false — never an error — when the oneof kind is not a state or the state is
// STREAM_STATE_UNSPECIFIED: D2 forbids publishing an unspecified state, and a status the
// backend cannot render is acked rather than retried (spec MVP-M3-B13 D2).
func StreamStatusEnvelope(s *messagingv1.StreamStatus) (StreamStatus, bool) {
	if _, ok := s.GetKind().(*messagingv1.StreamStatus_State); !ok {
		return StreamStatus{}, false
	}
	status, ok := statusValue(s.GetState())
	if !ok {
		return StreamStatus{}, false
	}
	return StreamStatus{
		Version:          EnvelopeVersion,
		Type:             TypeStreamStatus,
		HostID:           s.GetHostId(),
		ContainerID:      s.GetContainerId(), // full 64-hex, never truncated (D11)
		StreamGeneration: s.GetStreamGeneration(),
		Status:           status,
	}, true
}

// StreamWarningEnvelope converts a StreamStatus carrying a warning into its browser envelope. It
// reports false when the oneof kind is not a warning or the reason is unspecified. Count is
// StreamWarning.dropped_entries; first_dropped_sequence and last_dropped_sequence are on the wire
// and deliberately do not reach the browser, because §40 does not show them (D1).
func StreamWarningEnvelope(s *messagingv1.StreamStatus) (StreamWarning, bool) {
	if _, ok := s.GetKind().(*messagingv1.StreamStatus_Warning); !ok {
		return StreamWarning{}, false
	}
	w := s.GetWarning()
	reason, ok := warningReason(w.GetReason())
	if !ok {
		return StreamWarning{}, false
	}
	return StreamWarning{
		Version:          EnvelopeVersion,
		Type:             TypeStreamWarning,
		HostID:           s.GetHostId(),
		ContainerID:      s.GetContainerId(),
		StreamGeneration: s.GetStreamGeneration(),
		Reason:           reason,
		Count:            w.GetDroppedEntries(),
	}, true
}

// HostStatusFieldsOf renders one host's six status fields from its derived state and its newest
// heartbeat record; seen=false means no record. It is total and the one conversion REST and the
// envelope share (spec L1-M2-B06 D5).
//
// D7 — a status outside agents.Statuses() renders "unknown" with [], and a reason outside
// agents.Reasons() is dropped, so the browser's closed unions never widen. lastSeenAt is the
// backend's receive time at millisecond precision; clockOffsetMs truncates toward zero and is
// positive when the receive time is later than the agent's send time. agentId and agentVersion
// are the record's strings verbatim, so "" stays "".
//
// D6 — every key is present: with no record the four record fields are null, and clockOffsetMs is
// also null when the agent sent no send time (B04 H2's "absent" is no value, not no key).
func HostStatusFieldsOf(st agents.State, rec agents.Liveness, seen bool) HostStatusFields {
	f := HostStatusFields{Status: string(agents.StatusUnknown), Reasons: []string{}}
	if slices.Contains(agents.Statuses(), st.Status) {
		f.Status = string(st.Status)
		known := agents.Reasons()
		f.Reasons = make([]string, 0, len(st.Reasons))
		for _, r := range st.Reasons {
			if slices.Contains(known, r) {
				f.Reasons = append(f.Reasons, string(r))
			}
		}
	}
	if !seen {
		return f
	}
	lastSeen, agentID, agentVersion := rec.ReceivedAt.UTC().Format(lastSeenLayout), rec.AgentID, rec.AgentVersion
	f.LastSeenAt, f.AgentID, f.AgentVersion = &lastSeen, &agentID, &agentVersion
	if rec.ClockOffsetKnown {
		ms := rec.ClockOffset.Milliseconds()
		f.ClockOffsetMs = &ms
	}
	return f
}

// HostStatusEnvelope is the host_status envelope for hostID. hostID is the tracker's id — the
// subject-verified registry key — and never rec.HostID or rec.AgentID (invariant 8, D8).
func HostStatusEnvelope(hostID string, st agents.State, rec agents.Liveness, seen bool) HostStatus {
	return HostStatus{
		Version:          EnvelopeVersion,
		Type:             TypeHostStatus,
		HostID:           hostID,
		HostStatusFields: HostStatusFieldsOf(st, rec, seen),
	}
}

// statusValue maps the committed StreamState enum to §40's lower-snake browser value (D2). An
// unspecified or unknown state reports false: the browser union is closed, and widening it for a
// value the agent cannot produce would be permanent.
func statusValue(s messagingv1.StreamState) (string, bool) {
	switch s {
	case messagingv1.StreamState_STREAM_STATE_CONNECTED:
		return StatusConnected, true
	case messagingv1.StreamState_STREAM_STATE_ENDED:
		return StatusEnded, true
	case messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED:
		return StatusContainerStopped, true
	case messagingv1.StreamState_STREAM_STATE_GENERATION_CHANGED:
		return StatusGenerationChanged, true
	case messagingv1.StreamState_STREAM_STATE_UNSPECIFIED:
		return "", false
	default:
		return "", false
	}
}

// warningReason maps the committed StreamWarningReason enum to §40's reason domain (D1), with the
// same closed-union rule as statusValue.
func warningReason(r messagingv1.StreamWarningReason) (string, bool) {
	if r == messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED {
		return ReasonMessagesDropped, true
	}
	return "", false
}

// copyRate copies an optional rate so the envelope never aliases the decoded proto message.
func copyRate(v *float64) *float64 {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// RenderLogLine renders one log line's timestamp, stream and message exactly as LogBatchEnvelope
// does, for the REST log tail (spec MVP-M5-B14 D10): byte identity with the live entry is what
// lets MVP-M5-W13 merge a backfilled line with its live twin, so there is one conversion, not two.
func RenderLogLine(unixNano int64, s messagingv1.LogEntry_Stream, data []byte) (timestamp, stream, message string) {
	return entryTimestamp(unixNano), entryStream(s), entryMessage(data)
}

// entryTimestamp renders the source instant as UTC RFC 3339 (ARCHITECTURE.md §43). D-33
// preserves "Docker gave no timestamp" as 0, which D4 encodes as the epoch rather than an
// absent field, so the browser mirror keeps a required string. RFC3339Nano trims trailing
// fractional zeros: the wire string may differ from §40's example literal while naming the
// same instant, so the browser must parse it, never string-compare it (R5).
func entryTimestamp(unixNano int64) string {
	return time.Unix(0, unixNano).UTC().Format(time.RFC3339Nano)
}

// entryStream maps the committed proto enum to §40's browser values. An unspecified stream
// renders as stdout (D5): a third value would widen the browser union forever for a case the
// agent's demultiplexer cannot produce, and failing the batch is worse.
func entryStream(s messagingv1.LogEntry_Stream) string {
	if s == messagingv1.LogEntry_STREAM_STDERR {
		return "stderr"
	}
	return "stdout"
}

// entryMessage makes raw container bytes JSON-safe (D8). telemetry.proto:31 never assumes
// data is UTF-8, so invalid bytes become U+FFFD here at the boundary — explicitly, rather
// than leaning on encoding/json's implicit coercion, so the policy is testable on the struct.
func entryMessage(data []byte) string {
	return strings.ToValidUTF8(string(data), replacement)
}
