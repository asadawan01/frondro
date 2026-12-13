package subjects

import (
	"fmt"
	"slices"
	"strings"
)

// Kind is the root kind of a telemetry subject. Its value is the subject token.
type Kind string

// The five telemetry kinds. Each states its type explicitly (no iota, no implicit
// repetition): the doc drift test tells a Kind constant from an exported pattern by it.
const (
	KindLogs         Kind = "logs"
	KindStats        Kind = "stats"
	KindEvents       Kind = "events"
	KindStreamStatus Kind = "stream_status"
	KindHeartbeat    Kind = "heartbeat"
)

// Telemetry is the identity a telemetry subject carries: what the backend attributes a
// message to (L1_DESIGN.md §2 invariant 8).
type Telemetry struct {
	Kind        Kind
	HostID      string
	ContainerID string // "" for KindEvents and KindHeartbeat, and a ParseMetrics result: their subjects carry no container token
}

// maxTelemetrySubjectLength is the longest subject ParseTelemetry can accept,
// obs.telemetry.stream_status.<host_id>.<container_id> with both ids at maxIDLength. It is
// checked before any split, so hostile input costs bounded work.
const maxTelemetrySubjectLength = len(prefix+".telemetry."+string(KindStreamStatus)+".") + 2*maxIDLength + 1

// shape places one kind in the grammar: the namespace token, where the kind and host tokens
// sit, the token count (5 means a container token at index 4) and the constructor that
// rebuilds it. The grammar itself lives once, in the constructors.
type shape struct {
	kind           Kind
	namespace      string
	kindAt, hostAt int
	tokens         int
	build          func(hostID, containerID string) (string, error)
}

var shapes = []shape{
	{KindLogs, "telemetry", 2, 3, 5, TelemetryLogs},
	{KindStats, "telemetry", 2, 3, 5, TelemetryStats},
	{KindStreamStatus, "telemetry", 2, 3, 5, TelemetryStreamStatus},
	{KindEvents, "telemetry", 2, 3, 4, ignoreContainer(TelemetryEvents)},
	{KindHeartbeat, "agent", 3, 2, 4, ignoreContainer(AgentHeartbeat)},
}

func ignoreContainer(f func(string) (string, error)) func(string, string) (string, error) {
	return func(hostID, _ string) (string, error) { return f(hostID) }
}

// ParseTelemetry is the only reader of a subject (L1_DESIGN.md §2 invariant 4): it returns
// the kind, host_id and, for logs, stats and stream status, the container_id of a subject
// built by one of the five telemetry constructors, and nothing else. It is their exact
// inverse: the shape picks the kind, and the subject is accepted only if that kind's own
// constructor rebuilds it byte for byte.
//
// Any other input — an RPC subject, a pattern, a wildcard token, a foreign or wrong-case
// root, a wrong token count, an over-length subject — returns Telemetry{} and an error
// wrapping ErrInvalidSubject. An invalid id also wraps ErrInvalidHostID or
// ErrInvalidContainerID, the host checked first. It never logs.
func ParseTelemetry(subject string) (Telemetry, error) {
	if len(subject) > maxTelemetrySubjectLength {
		return reject(subject, fmt.Sprintf("longer than %d bytes", maxTelemetrySubjectLength))
	}
	tokens := strings.SplitN(subject, ".", 6) // six parts already means a wrong count
	for _, tok := range tokens {
		if tok == "*" || tok == ">" {
			return reject(subject, "wildcard")
		}
	}
	if tokens[0] != prefix {
		return reject(subject, "foreign root")
	}
	i := slices.IndexFunc(shapes, func(s shape) bool {
		return len(tokens) == s.tokens && tokens[1] == s.namespace && tokens[s.kindAt] == string(s.kind)
	})
	if i < 0 {
		return reject(subject, "not a telemetry subject")
	}
	s := shapes[i]
	t := Telemetry{Kind: s.kind, HostID: tokens[s.hostAt]}
	if s.tokens == 5 {
		t.ContainerID = tokens[4]
	}
	rebuilt, err := s.build(t.HostID, t.ContainerID)
	if err != nil {
		return Telemetry{}, fmt.Errorf("%w %.160q: %w", ErrInvalidSubject, subject, err)
	}
	if rebuilt != subject { // unreachable while shapes and the constructors agree
		return reject(subject, "does not rebuild byte for byte")
	}
	return t, nil
}

// maxArchiveSubjectLength is the longest subject ParseArchive can accept,
// obs.archive.logs.<host_id>.<container_id> with both ids at maxIDLength, checked before any split.
const maxArchiveSubjectLength = len(prefix+".archive.logs.") + 2*maxIDLength + 1

// ParseArchive is the archive's counterpart of ParseTelemetry and ArchiveLogs' exact inverse
// (L1-M8-I11; the archiver's admission, L1-M8-B25): it returns Telemetry{Kind: KindLogs} with
// the host_id and container_id of a subject ArchiveLogs built, and accepts nothing else — not
// a TelemetryLogs subject, not a state key or direct get.
//
// Any other input returns Telemetry{} and an error wrapping ErrInvalidSubject; an invalid id
// also wraps ErrInvalidHostID or ErrInvalidContainerID, the host checked first. It never logs.
func ParseArchive(subject string) (Telemetry, error) {
	if len(subject) > maxArchiveSubjectLength {
		return reject(subject, fmt.Sprintf("longer than %d bytes", maxArchiveSubjectLength))
	}
	tokens := strings.SplitN(subject, ".", 6) // six parts already means a wrong count
	for _, tok := range tokens {
		if tok == "*" || tok == ">" {
			return reject(subject, "wildcard")
		}
	}
	if len(tokens) != 5 || tokens[0] != prefix || tokens[1] != "archive" || tokens[2] != "logs" {
		return reject(subject, "not an archive subject")
	}
	t := Telemetry{Kind: KindLogs, HostID: tokens[3], ContainerID: tokens[4]}
	rebuilt, err := ArchiveLogs(t.HostID, t.ContainerID)
	if err != nil {
		return Telemetry{}, fmt.Errorf("%w %.160q: %w", ErrInvalidSubject, subject, err)
	}
	if rebuilt != subject { // unreachable while this shape and ArchiveLogs agree
		return reject(subject, "does not rebuild byte for byte")
	}
	return t, nil
}

// maxMetricsSubjectLength is the longest subject ParseMetrics can accept,
// obs.metrics.stats.<host_id> with the host at maxIDLength, checked before any split.
const maxMetricsSubjectLength = len(prefix+".metrics.stats.") + maxIDLength

// ParseMetrics is the durable metrics' counterpart of ParseTelemetry and MetricsStats' exact
// inverse (L2-M1-P01; the metrics-writer's admission, L2-M1-B02): it returns
// Telemetry{Kind: KindStats} with the host_id of a subject MetricsStats built, and accepts
// nothing else — not a TelemetryStats subject, not a state key or direct get.
//
// Any other input returns Telemetry{} and an error wrapping ErrInvalidSubject; an invalid host
// also wraps ErrInvalidHostID. It never logs.
func ParseMetrics(subject string) (Telemetry, error) {
	if len(subject) > maxMetricsSubjectLength {
		return reject(subject, fmt.Sprintf("longer than %d bytes", maxMetricsSubjectLength))
	}
	tokens := strings.SplitN(subject, ".", 5) // five parts already means a wrong count
	for _, tok := range tokens {
		if tok == "*" || tok == ">" {
			return reject(subject, "wildcard")
		}
	}
	if len(tokens) != 4 || tokens[0] != prefix || tokens[1] != "metrics" || tokens[2] != string(KindStats) {
		return reject(subject, "not a metrics subject")
	}
	t := Telemetry{Kind: KindStats, HostID: tokens[3]}
	rebuilt, err := MetricsStats(t.HostID)
	if err != nil {
		return Telemetry{}, fmt.Errorf("%w %.160q: %w", ErrInvalidSubject, subject, err)
	}
	if rebuilt != subject { // unreachable while this shape and MetricsStats agree
		return reject(subject, "does not rebuild byte for byte")
	}
	return t, nil
}

func reject(subject, reason string) (Telemetry, error) {
	return Telemetry{}, fmt.Errorf("%w %.160q: %s", ErrInvalidSubject, subject, reason)
}
