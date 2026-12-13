package centrifugo

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// These cases hold the §40 browser contract MVP-M2-W02 mirrors: the envelope's exact field
// set, and the promise that nothing from the transport ever reaches it (invariant 2).
const (
	testHostID      = "host_01"
	testContainerID = "b1c2d3e4f5a60718293a4b5c6d7e8f90b1c2d3e4f5a60718293a4b5c6d7e8f90"
	testGeneration  = "8d2f1a6b4c9e037582d1f4a6b8c0e2d4"
)

// protoBatch is a LogBatch as the agent publishes it: every internal transport field set, so
// a leak of one is visible in the marshalled envelope.
func protoBatch(entries ...*messagingv1.LogEntry) *messagingv1.LogBatch {
	return &messagingv1.LogBatch{
		SchemaVersion: 1, BatchId: "batch_7f4a", HostId: testHostID, ContainerId: testContainerID,
		StreamGeneration: testGeneration, FirstSequence: 101, LastSequence: 102,
		IngestTimestampUnixNano: time.Date(2026, 9, 7, 6, 49, 19, 0, time.UTC).UnixNano(),
		Entries:                 entries,
	}
}

func protoEntry(seq uint64, nanos int64, stream messagingv1.LogEntry_Stream, data []byte) *messagingv1.LogEntry {
	return &messagingv1.LogEntry{
		Sequence: seq, ContainerId: testContainerID, TimestampUnixNano: nanos, Stream: stream, Data: data,
	}
}

// jsonKeys returns the sorted top-level keys of a marshalled JSON object.
func jsonKeys(t *testing.T, raw json.RawMessage) []string {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("unmarshalling %s: %v", raw, err)
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func wantKeys(t *testing.T, what string, raw json.RawMessage, want ...string) {
	t.Helper()
	sort.Strings(want)
	if got := jsonKeys(t, raw); !reflect.DeepEqual(got, want) {
		t.Errorf("%s keys %v, want exactly %v", what, got, want)
	}
}

// T1 — a consumed LogBatch converts to §40's log_batch exactly: the documented field set and
// camelCase spelling, version 1, the full 64-hex container id, and an entry-less batch that
// marshals entries as [] rather than null (spec AC2, AC3, D10, D11).
func TestLogBatchEnvelope(t *testing.T) {
	at := time.Date(2026, 9, 7, 6, 49, 18, 100_000_000, time.UTC)
	env := LogBatchEnvelope(protoBatch(
		protoEntry(101, at.UnixNano(), messagingv1.LogEntry_STREAM_STDOUT, []byte("request started")),
		protoEntry(102, at.Add(time.Second).UnixNano(), messagingv1.LogEntry_STREAM_STDERR, []byte("boom")),
	))

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshalling the envelope: %v", err)
	}
	wantKeys(t, "log_batch", raw,
		"version", "type", "batchId", "hostId", "containerId", "streamGeneration", "entries")

	var got struct {
		Version          int             `json:"version"`
		Type             string          `json:"type"`
		BatchID          string          `json:"batchId"`
		HostID           string          `json:"hostId"`
		ContainerID      string          `json:"containerId"`
		StreamGeneration string          `json:"streamGeneration"`
		Entries          json.RawMessage `json:"entries"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decoding the envelope: %v", err)
	}
	switch {
	case got.Version != 1:
		t.Errorf("version %d, want the literal 1", got.Version)
	case got.Type != "log_batch":
		t.Errorf("type %q, want log_batch", got.Type)
	case got.BatchID != "batch_7f4a" || got.HostID != testHostID || got.StreamGeneration != testGeneration:
		t.Errorf("ids %q/%q/%q, want the batch's own", got.BatchID, got.HostID, got.StreamGeneration)
	case got.ContainerID != testContainerID:
		t.Errorf("containerId %q, want the full 64-hex id %q", got.ContainerID, testContainerID)
	}

	var entries []json.RawMessage
	if err := json.Unmarshal(got.Entries, &entries); err != nil {
		t.Fatalf("decoding entries: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("%d entries, want 2", len(entries))
	}
	wantKeys(t, "entry", entries[0], "sequence", "timestamp", "stream", "message")
	if want := `{"sequence":101,"timestamp":"2026-09-07T06:49:18.1Z","stream":"stdout","message":"request started"}`; string(entries[0]) != want {
		t.Errorf("entry 0 = %s, want %s", entries[0], want)
	}

	empty, err := json.Marshal(LogBatchEnvelope(protoBatch()))
	if err != nil {
		t.Fatalf("marshalling an entry-less envelope: %v", err)
	}
	if !strings.Contains(string(empty), `"entries":[]`) {
		t.Errorf("entry-less envelope = %s, want entries as [] (the browser mirrors an array)", empty)
	}
}

// T2 — invariant 2: the envelope is a closed struct built field by field, so no transport
// state reaches the browser. A protojson passthrough or one extra field would fail here
// (spec AC1, AC2, D10; ARCHITECTURE.md:2551).
func TestEnvelopeCarriesNoInternalState(t *testing.T) {
	b := protoBatch(protoEntry(101, time.Now().UnixNano(), messagingv1.LogEntry_STREAM_STDOUT, []byte("line")))
	raw, err := json.Marshal(LogBatchEnvelope(b))
	if err != nil {
		t.Fatalf("marshalling the envelope: %v", err)
	}
	wire := strings.ToLower(string(raw))

	// The NATS subject namespace is read from packages/subjects rather than written here, so
	// the assertion tracks the real prefix and the no-subject-literals gate stays satisfied.
	subjectNamespace, _, _ := strings.Cut(subjects.TelemetryLogsAll, ".")
	for _, forbidden := range []string{
		"schemaversion", "schema_version", // the transport's version is not the browser's (D10)
		"firstsequence", "first_sequence", "lastsequence", "last_sequence",
		"ingest",                    // ingest_timestamp_unix_nano
		"stream_seq", "consumerseq", // any JetStream sequence
		subjectNamespace + ".", "$js.", "nats://", // a NATS subject, the stream API, the server URL
		"x-api-key", "apikey", "credential",
	} {
		if strings.Contains(wire, forbidden) {
			t.Errorf("envelope contains %q: %s", forbidden, raw)
		}
	}

	// The struct is closed: a field added without a §40 amendment breaks the browser mirror.
	if n := reflect.TypeOf(LogBatch{}).NumField(); n != 7 {
		t.Errorf("LogBatch has %d fields, want §40's 7", n)
	}
	if n := reflect.TypeOf(LogEntry{}).NumField(); n != 4 {
		t.Errorf("LogEntry has %d fields, want §40's 4", n)
	}
	// The entry carries no container id of its own even though LogEntry.container_id exists.
	if strings.Count(string(raw), testContainerID) != 1 {
		t.Errorf("container id appears %d times, want once at batch level: %s",
			strings.Count(string(raw), testContainerID), raw)
	}
}

// T3 — invalid UTF-8 becomes replacement characters rather than a publish failure: conversion
// is total, an entry is never dropped and a run of bad bytes collapses to one U+FFFD
// (spec AC1, AC5, D8).
func TestMessageInvalidUTF8(t *testing.T) {
	for _, tc := range []struct {
		name         string
		data         []byte
		want         string
		replacements int
	}{
		{"valid_text", []byte("héllo ✓"), "héllo ✓", 0},
		{"lone_invalid_byte", []byte{'a', 0xFF, 'b'}, "a�b", 1},
		{"truncated_rune", []byte{'a', 0xE2, 0x82}, "a�", 1},
		{"run_of_three", []byte{'a', 0xFF, 0xFE, 0xFD, 'b'}, "a�b", 1},
		{"embedded_nul", []byte("a\x00b"), "a\x00b", 0},
		{"empty", []byte{}, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := LogBatchEnvelope(protoBatch(
				protoEntry(0, 0, messagingv1.LogEntry_STREAM_STDOUT, tc.data)))
			if len(env.Entries) != 1 {
				t.Fatalf("%d entries, want the entry kept", len(env.Entries))
			}
			msg := env.Entries[0].Message
			if !utf8.ValidString(msg) {
				t.Errorf("message %q is not valid UTF-8", msg)
			}
			if msg != tc.want {
				t.Errorf("message %q, want %q", msg, tc.want)
			}
			if n := strings.Count(msg, "�"); n != tc.replacements {
				t.Errorf("%d replacement runes, want %d (one per run of invalid bytes)", n, tc.replacements)
			}
			if _, err := json.Marshal(env); err != nil {
				t.Errorf("marshalling the envelope: %v", err)
			}
		})
	}
}

// T4 — timestamp is always present, always UTC RFC 3339, and the epoch when Docker gave none
// (spec AC5, D4, D-33; R5's trailing-zero trimming).
func TestEntryTimestampFormat(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nanos int64
		want  string
	}{
		{"no_source_timestamp", 0, "1970-01-01T00:00:00Z"},
		{"whole_second", time.Date(2026, 9, 7, 6, 49, 18, 0, time.UTC).UnixNano(), "2026-09-07T06:49:18Z"},
		{"trailing_zeros_trimmed", time.Date(2026, 9, 7, 6, 49, 18, 100_000_000, time.UTC).UnixNano(), "2026-09-07T06:49:18.1Z"},
		{"nanos_kept", time.Date(2026, 9, 7, 6, 49, 18, 123_456_789, time.UTC).UnixNano(), "2026-09-07T06:49:18.123456789Z"},
		{"non_utc_source_rendered_utc", time.Date(2026, 9, 7, 8, 49, 18, 0, time.FixedZone("CEST", 2*3600)).UnixNano(), "2026-09-07T06:49:18Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := LogBatchEnvelope(protoBatch(
				protoEntry(0, tc.nanos, messagingv1.LogEntry_STREAM_STDOUT, []byte("x"))))
			got := env.Entries[0].Timestamp
			if got != tc.want {
				t.Errorf("timestamp %q, want %q", got, tc.want)
			}
			if _, err := time.Parse(time.RFC3339, got); err != nil {
				t.Errorf("timestamp %q does not parse as RFC 3339: %v", got, err)
			}
		})
	}
}

// T5 — the stream mapping is written against the committed proto enum, and an unspecified
// stream renders as stdout rather than failing the batch (spec AC5, D5).
func TestStreamMapping(t *testing.T) {
	for _, tc := range []struct {
		in   messagingv1.LogEntry_Stream
		want string
	}{
		{messagingv1.LogEntry_STREAM_STDOUT, "stdout"},
		{messagingv1.LogEntry_STREAM_STDERR, "stderr"},
		{messagingv1.LogEntry_STREAM_UNSPECIFIED, "stdout"},
	} {
		env := LogBatchEnvelope(protoBatch(protoEntry(0, 0, tc.in, []byte("x"))))
		if got := env.Entries[0].Stream; got != tc.want {
			t.Errorf("%v maps to %q, want %q", tc.in, got, tc.want)
		}
	}
}

// T13 — the §40 field sets and casing the browser mirror is held to; stream_warning surfaces
// count alone, not the proto's dropped-sequence bounds (spec AC3, D1, D2). MVP-M3-B13 adds the
// fifth discriminator, docker_event, and with it every §40 type now has a producer. L1-M2-B06
// appends the sixth, host_status (L1_SCOPE.md §3.2.3).
func TestEnvelopeTypesMatchSection40(t *testing.T) {
	// The six discriminators, in the order apps/web/src/types/envelopes.ts declares them.
	if got := []string{TypeLogBatch, TypeStats, TypeStreamStatus, TypeStreamWarning, TypeDockerEvent, TypeHostStatus}; !reflect.DeepEqual(
		got, []string{"log_batch", "stats", "stream_status", "stream_warning", "docker_event", "host_status"}) {
		t.Errorf("the discriminators are %v, want the six the browser mirror declares", got)
	}

	stats, err := json.Marshal(Stats{
		Version: EnvelopeVersion, Type: TypeStats, HostID: testHostID, ContainerID: testContainerID,
		Timestamp: "2026-09-07T06:50:19Z", CPUPercent: rate(0.33), MemoryUsedBytes: 59653365,
		MemoryLimitBytes: 4080218931, NetworkRxBytesPerSecond: rate(8908), NetworkTxBytesPerSecond: rate(795136),
	})
	if err != nil {
		t.Fatalf("marshalling stats: %v", err)
	}
	wantKeys(t, "stats", stats, "version", "type", "hostId", "containerId", "timestamp",
		"cpuPercent", "memoryUsedBytes", "memoryLimitBytes", "networkRxBytesPerSecond", "networkTxBytesPerSecond")

	for _, status := range []string{StatusConnected, StatusEnded, StatusContainerStopped, StatusGenerationChanged} {
		raw, err := json.Marshal(StreamStatus{
			Version: EnvelopeVersion, Type: TypeStreamStatus, HostID: testHostID,
			ContainerID: testContainerID, StreamGeneration: testGeneration, Status: status,
		})
		if err != nil {
			t.Fatalf("marshalling stream_status: %v", err)
		}
		wantKeys(t, "stream_status", raw, "version", "type", "hostId", "containerId", "streamGeneration", "status")
		if !strings.Contains(string(raw), `"status":"`+status+`"`) {
			t.Errorf("stream_status = %s, want status %q (the lower-snake StreamState tail)", raw, status)
		}
	}

	warning, err := json.Marshal(StreamWarning{
		Version: EnvelopeVersion, Type: TypeStreamWarning, HostID: testHostID, ContainerID: testContainerID,
		StreamGeneration: testGeneration, Reason: ReasonMessagesDropped, Count: 1842,
	})
	if err != nil {
		t.Fatalf("marshalling stream_warning: %v", err)
	}
	wantKeys(t, "stream_warning", warning, "version", "type", "hostId", "containerId",
		"streamGeneration", "reason", "count")

	for _, raw := range []json.RawMessage{stats, warning} {
		if !strings.Contains(string(raw), `"version":1`) {
			t.Errorf("envelope %s carries no version 1", raw)
		}
	}
}

// rate is an optional ContainerStats rate as a pointer, the shape D1 gives both the proto and
// the envelope.
func rate(v float64) *float64 { return &v }

// protoStats is a ContainerStats as MVP-M3-A12 publishes it: every wire field set, including
// the five D2 drops, so a leak of one is visible in the marshalled envelope.
func protoStats(cpu, rx, tx *float64) *messagingv1.ContainerStats {
	return &messagingv1.ContainerStats{
		SchemaVersion: 1, HostId: testHostID, ContainerId: testContainerID,
		TimestampUnixNano:   time.Date(2026, 9, 7, 6, 50, 19, 250_000_000, time.UTC).UnixNano(),
		CpuPercent:          cpu,
		MemoryUsedBytes:     59653365,
		MemoryLimitBytes:    4080218931,
		NetworkRxBytesTotal: 81_920_000, NetworkTxBytesTotal: 40_960_000,
		NetworkRxBytesPerSecond: rx, NetworkTxBytesPerSecond: tx,
		MemoryPercent: 1.46, OnlineCpus: 8,
	}
}

// T-A — a fully populated sample maps to §40's stats exactly: the ten documented keys, version
// 1, the full 64-hex container id, a UTC RFC3339Nano timestamp and the three rates carrying the
// sample's own numbers (spec AC2, D1, D2).
func TestStatsEnvelope(t *testing.T) {
	env := StatsEnvelope(protoStats(rate(0.33), rate(8908), rate(795136)))
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshalling the envelope: %v", err)
	}
	wantKeys(t, "stats", raw, "version", "type", "hostId", "containerId", "timestamp",
		"cpuPercent", "memoryUsedBytes", "memoryLimitBytes", "networkRxBytesPerSecond", "networkTxBytesPerSecond")

	want := `{"version":1,"type":"stats","hostId":"host_01","containerId":"` + testContainerID +
		`","timestamp":"2026-09-07T06:50:19.25Z","cpuPercent":0.33,"memoryUsedBytes":59653365,` +
		`"memoryLimitBytes":4080218931,"networkRxBytesPerSecond":8908,"networkTxBytesPerSecond":795136}`
	if string(raw) != want {
		t.Errorf("envelope = %s,\n want %s", raw, want)
	}
	// The values are copied, not aliased: mutating the decoded sample cannot rewrite a
	// payload already handed to the publish.
	sample := protoStats(rate(0.33), rate(8908), rate(795136))
	env = StatsEnvelope(sample)
	*sample.CpuPercent = 99
	if env.CPUPercent == nil || *env.CPUPercent != 0.33 {
		t.Errorf("cpuPercent follows the sample after conversion: %v", env.CPUPercent)
	}
	// Conversion is total: a nil sample must not panic (the log path's D8 precedent).
	if got := StatsEnvelope(nil); got.Version != EnvelopeVersion || got.CPUPercent != nil {
		t.Errorf("StatsEnvelope(nil) = %+v, want a version-1 envelope with null rates", got)
	}
}

// T-B — the D-52 guard. An unset rate marshals as null, never 0, and the key set stays exactly
// §40's ten either way, so the five wire fields D2 drops never reach the browser and the
// browser mirror never sees a conditional shape (spec AC2, D1, D2, D-52).
func TestStatsEnvelopeUnsetRatesAreNull(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cpu, rx, tx   *float64
		wantFragments []string
	}{
		{"none_set", nil, nil, nil, []string{
			`"cpuPercent":null`, `"networkRxBytesPerSecond":null`, `"networkTxBytesPerSecond":null`}},
		{"cpu_only", rate(0.33), nil, nil, []string{
			`"cpuPercent":0.33`, `"networkRxBytesPerSecond":null`, `"networkTxBytesPerSecond":null`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(StatsEnvelope(protoStats(tc.cpu, tc.rx, tc.tx)))
			if err != nil {
				t.Fatalf("marshalling the envelope: %v", err)
			}
			wantKeys(t, "stats", raw, "version", "type", "hostId", "containerId", "timestamp",
				"cpuPercent", "memoryUsedBytes", "memoryLimitBytes",
				"networkRxBytesPerSecond", "networkTxBytesPerSecond")
			for _, fragment := range tc.wantFragments {
				if !strings.Contains(string(raw), fragment) {
					t.Errorf("envelope %s lacks %s: an absent rate must be null, never 0", raw, fragment)
				}
			}
			// The five fields D2 drops at the converter (schema_version is also invariant 2).
			for _, forbidden := range []string{
				"schemaVersion", "schema_version", "memoryPercent", "onlineCpus",
				"networkRxBytesTotal", "networkTxBytesTotal",
			} {
				if strings.Contains(string(raw), forbidden) {
					t.Errorf("envelope %s carries %q, which §40 does not show", raw, forbidden)
				}
			}
		})
	}
}

// protoEvent is a DockerEvent as the agent publishes it, every transport field set, so a leak
// of one is visible in the marshalled envelope.
func protoEvent(action string) *messagingv1.DockerEvent {
	return &messagingv1.DockerEvent{
		SchemaVersion: 1, EventId: "evt_3f9a", HostId: testHostID, ContainerId: testContainerID,
		Action: action, TimestampUnixNano: time.Date(2026, 9, 7, 6, 51, 2, 0, time.UTC).UnixNano(),
		ContainerName: "api", Image: "nginx:1.27",
	}
}

// C9 — the docker_event envelope is exactly the nine keys MVP-M4-W11 conforms to: camelCase,
// version 1, the full 64-hex container id, image present, and no exitCode, schemaVersion or
// statusId — wantKeys is an exact set, so any of those three would fail here (spec AC2, D3).
func TestDockerEventEnvelope(t *testing.T) {
	at := time.Date(2026, 9, 7, 6, 51, 2, 0, time.UTC)
	raw, err := json.Marshal(DockerEventEnvelope(protoEvent("die")))
	if err != nil {
		t.Fatalf("marshalling the envelope: %v", err)
	}
	wantKeys(t, "docker_event", raw, "version", "type", "eventId", "hostId", "containerId",
		"containerName", "image", "action", "timestamp")

	var got DockerEvent
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshalling %s: %v", raw, err)
	}
	switch {
	case got.Version != EnvelopeVersion || got.Type != TypeDockerEvent:
		t.Errorf("version/type %d/%q, want %d/%q", got.Version, got.Type, EnvelopeVersion, TypeDockerEvent)
	case got.EventID != "evt_3f9a" || got.HostID != testHostID:
		t.Errorf("identity %+v, want the event's own ids", got)
	case got.ContainerID != testContainerID:
		t.Errorf("containerId %q, want the full 64-hex id %q", got.ContainerID, testContainerID)
	case got.ContainerName != "api" || got.Image != "nginx:1.27":
		t.Errorf("containerName/image %q/%q, want api/nginx:1.27 — image is carried, the prototype's guess lacked it",
			got.ContainerName, got.Image)
	case got.Action != "die":
		t.Errorf("action %q, want it passed through verbatim (D4: the agent is the only allowlist)", got.Action)
	}
	// RFC3339Nano trims trailing fractional zeros, so the instant is parsed, never string-compared.
	parsed, err := time.Parse(time.RFC3339Nano, got.Timestamp)
	if err != nil || !parsed.Equal(at) || parsed.Location() != time.UTC {
		t.Errorf("timestamp %q parses to %v (err %v), want UTC RFC 3339 naming %v", got.Timestamp, parsed, err, at)
	}
}

// protoStatus is a StreamStatus with every non-kind field set; the two builders below add the
// oneof. The Kind field's own interface type is unexported in messagingv1, so the wrapper is
// assigned rather than named.
func protoStatus() *messagingv1.StreamStatus {
	return &messagingv1.StreamStatus{
		SchemaVersion: 1, StatusId: "st_9c1", HostId: testHostID, ContainerId: testContainerID,
		StreamType: "logs", StreamGeneration: testGeneration,
		TimestampUnixNano: time.Date(2026, 9, 7, 6, 51, 3, 0, time.UTC).UnixNano(),
	}
}

func protoState(state messagingv1.StreamState) *messagingv1.StreamStatus {
	s := protoStatus()
	s.Kind = &messagingv1.StreamStatus_State{State: state}
	return s
}

func protoWarning(w *messagingv1.StreamWarning) *messagingv1.StreamStatus {
	s := protoStatus()
	s.Kind = &messagingv1.StreamStatus_Warning{Warning: w}
	return s
}

// C10 — the two status converters. Every StreamState maps to its §40 constant; an unspecified
// state, an absent oneof kind and an unspecified warning reason are never published; and a
// warning surfaces reason and count alone, dropping both proto sequence bounds (spec AC4, D1, D2).
func TestStreamStatusConverters(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     *messagingv1.StreamStatus
		wantOK     bool
		wantStatus string
	}{
		{"connected", protoState(messagingv1.StreamState_STREAM_STATE_CONNECTED), true, StatusConnected},
		{"ended", protoState(messagingv1.StreamState_STREAM_STATE_ENDED), true, StatusEnded},
		{"container_stopped", protoState(messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED), true, StatusContainerStopped},
		{"generation_changed", protoState(messagingv1.StreamState_STREAM_STATE_GENERATION_CHANGED), true, StatusGenerationChanged},
		{"unspecified_state_is_never_published", protoState(messagingv1.StreamState_STREAM_STATE_UNSPECIFIED), false, ""},
		{"absent_kind_is_never_published", protoStatus(), false, ""},
		{"a_warning_is_not_a_state", protoWarning(&messagingv1.StreamWarning{
			Reason: messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED,
		}), false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ok := StreamStatusEnvelope(tc.status)
			if ok != tc.wantOK {
				t.Fatalf("StreamStatusEnvelope ok = %v, want %v", ok, tc.wantOK)
			}
			if !ok {
				return
			}
			if env.Status != tc.wantStatus || env.Type != TypeStreamStatus || env.StreamGeneration != testGeneration {
				t.Errorf("envelope %+v, want status %q on the lower-snake StreamState tail", env, tc.wantStatus)
			}
		})
	}

	t.Run("a_warning_maps_reason_and_count_only", func(t *testing.T) {
		env, ok := StreamWarningEnvelope(protoWarning(&messagingv1.StreamWarning{
			Reason:               messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED,
			DroppedEntries:       1842,
			FirstDroppedSequence: 900,
			LastDroppedSequence:  2741,
		}))
		if !ok {
			t.Fatal("StreamWarningEnvelope refused a messages_dropped warning")
		}
		if env.Reason != ReasonMessagesDropped || env.Count != 1842 {
			t.Errorf("warning %+v, want reason %q count 1842", env, ReasonMessagesDropped)
		}
		raw, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshalling: %v", err)
		}
		// The exact key set is what drops first_dropped_sequence and last_dropped_sequence (D1).
		wantKeys(t, "stream_warning", raw, "version", "type", "hostId", "containerId",
			"streamGeneration", "reason", "count")
	})

	t.Run("an_unspecified_reason_is_never_published", func(t *testing.T) {
		if _, ok := StreamWarningEnvelope(protoWarning(&messagingv1.StreamWarning{DroppedEntries: 3})); ok {
			t.Error("StreamWarningEnvelope published an unspecified reason")
		}
		if _, ok := StreamWarningEnvelope(protoState(messagingv1.StreamState_STREAM_STATE_ENDED)); ok {
			t.Error("StreamWarningEnvelope published a state as a warning")
		}
	})
}

// hostRecord is a heartbeat record as the agent registry keeps it: received at 11:00:05.123456789
// CEST (09:00:05.123Z), sent 12.9 ms later by the agent's clock.
func hostRecord() agents.Liveness {
	return agents.Liveness{
		HostID: testHostID, ReceivedAt: time.Date(2026, 10, 10, 11, 0, 5, 123_456_789, time.FixedZone("CEST", 2*3600)),
		ClockOffset: -12_900 * time.Microsecond, ClockOffsetKnown: true, AgentID: "agent-host_01", AgentVersion: "1.4.0",
	}
}

// T1 (spec L1-M2-B06 AC3; D5–D8) — host_status is exactly L1_SCOPE.md §3.2.3's nine keys, byte for
// byte: every key present, reasons [] not null, null record fields before a heartbeat, lastSeenAt
// truncated to milliseconds in UTC, clockOffsetMs truncated toward zero, and status and reasons
// confined to agents.Statuses()/Reasons(). The REST renderer is the same conversion.
func TestHostStatusEnvelope(t *testing.T) {
	offsetUnknown := hostRecord()
	offsetUnknown.ClockOffsetKnown, offsetUnknown.AgentVersion = false, ""
	const rec = `"lastSeenAt":"2026-10-10T09:00:05.123Z","agentId":"agent-host_01","agentVersion":"1.4.0","clockOffsetMs":-12}`
	for _, tc := range []struct {
		name, hostID string
		st           agents.State
		rec          agents.Liveness
		seen         bool
		want         string
	}{
		{"online_full_record", "host_01", agents.State{Status: agents.StatusOnline}, hostRecord(), true,
			`{"version":1,"type":"host_status","hostId":"host_01","status":"online","reasons":[],` + rec},
		{"degraded_drops_an_unknown_reason", "host_01", agents.State{Status: agents.StatusDegraded,
			Reasons: []agents.Reason{agents.ReasonHeartbeatLate, "bogus", agents.ReasonClockSkew}}, hostRecord(), true,
			`{"version":1,"type":"host_status","hostId":"host_01","status":"degraded","reasons":["heartbeat_late","clock_skew"],` + rec},
		{"offline_offset_unknown", "host_01", agents.State{Status: agents.StatusOffline, Reasons: []agents.Reason{agents.ReasonHeartbeatExpired}},
			offsetUnknown, true, `{"version":1,"type":"host_status","hostId":"host_01","status":"offline","reasons":["heartbeat_expired"],` +
				`"lastSeenAt":"2026-10-10T09:00:05.123Z","agentId":"agent-host_01","agentVersion":"","clockOffsetMs":null}`},
		{"unknown_no_record", "host_02", agents.State{Status: agents.StatusUnknown}, agents.Liveness{}, false,
			`{"version":1,"type":"host_status","hostId":"host_02","status":"unknown","reasons":[],"lastSeenAt":null,"agentId":null,"agentVersion":null,"clockOffsetMs":null}`},
		{"out_of_domain_status", "host_01", agents.State{Status: "zombie", Reasons: []agents.Reason{agents.ReasonHeartbeatLate}}, hostRecord(), true,
			`{"version":1,"type":"host_status","hostId":"host_01","status":"unknown","reasons":[],` + rec},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := HostStatusEnvelope(tc.hostID, tc.st, tc.rec, tc.seen)
			raw, err := json.Marshal(env)
			if err != nil {
				t.Fatalf("marshalling: %v", err)
			}
			if string(raw) != tc.want {
				t.Errorf("envelope = %s,\n want %s", raw, tc.want)
			}
			wantKeys(t, "host_status", raw, "version", "type", "hostId", "status", "reasons",
				"lastSeenAt", "agentId", "agentVersion", "clockOffsetMs")
			if f := HostStatusFieldsOf(tc.st, tc.rec, tc.seen); !reflect.DeepEqual(f, env.HostStatusFields) {
				t.Errorf("HostStatusFieldsOf = %+v, want the envelope's own fields %+v (one conversion, D5)", f, env.HostStatusFields)
			}
		})
	}
}

// T2 (spec L1-M2-B06 AC3; invariants 2 and 8) — a record with every internal field set reaches the
// browser as the nine keys only: no session id, send time, session history, counter, connectivity
// value, subject, URL or key, and hostId is the tracker's id even when the record names another.
func TestHostStatusEnvelopeCarriesNoInternalState(t *testing.T) {
	rec := hostRecord()
	rec.HostID, rec.SessionID, rec.SentAt = "host_99", "sess-secret-b06", time.Date(2026, 10, 10, 9, 0, 5, 0, time.UTC)
	rec.Docker = messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED
	rec.ActiveLogStreams, rec.ActiveStatsStreams, rec.ActiveStreamLeases = 3, 2, 1
	rec.LogEntriesDroppedTotal, rec.QueueOverflowTotal, rec.JetStreamPublishErrorsTotal = 41, 42, 43
	rec.Sessions = []agents.Session{{ID: "sess-secret-b06", FirstReceivedAt: rec.ReceivedAt, LastReceivedAt: rec.ReceivedAt, Heartbeats: 7}}
	raw, err := json.Marshal(HostStatusEnvelope(testHostID, agents.State{Status: agents.StatusOnline}, rec, true))
	if err != nil {
		t.Fatalf("marshalling: %v", err)
	}
	wire := strings.ToLower(string(raw))
	subjectNamespace, _, _ := strings.Cut(subjects.TelemetryLogsAll, ".")
	for _, forbidden := range []string{"sess-secret-b06", "session", "sentat", "sent_at", "docker", "sessions", "dropped",
		"publisherror", "host_99", subjectNamespace + ".", "nats://", "x-api-key"} {
		if strings.Contains(wire, forbidden) {
			t.Errorf("host_status carries %q: %s", forbidden, raw)
		}
	}
	var got struct {
		HostID string `json:"hostId"`
	}
	if err := json.Unmarshal(raw, &got); err != nil || got.HostID != testHostID {
		t.Errorf("hostId %q (err %v), want the tracker's %q, never the record's host_99", got.HostID, err, testHostID)
	}
}
