// Package subjects is the single NATS subject contract (MVP_DESIGN.md §2 invariant 4,
// ARCHITECTURE.md §6.1). Every subject the agent and backend publish or subscribe to is
// built here, by one constructor per subject; no subject literal may exist outside this
// package, except in Markdown and the deploy/nats/ server declarations. The
// no-subject-literals standing gate (scripts/check-subject-literals, run by `make gates`)
// enforces that.
//
// The prefix is locked to obs (MVP_SCOPE.md §5 Q12) and is not configurable.
//
// A host_id or container_id is interpolated only after validation: 1–64 bytes, each in
// [A-Za-z0-9_-]. Constructors reject, never encode: invalid input returns "" and an error
// wrapping ErrInvalidHostID or ErrInvalidContainerID (the host is checked first), so the
// token in a subject is always byte-identical to the proto field it names.
//
// core.go holds the Core NATS subjects (request/reply RPCs, stats, heartbeat, the agent's
// archive state direct get, and the bucket-wide archive and metrics state reads) and
// jetstream.go the JetStream ones (logs, events, stream status, the log archive and its state
// bucket's key, the durable metrics and its state bucket's key). The split is invariant 6: no
// JetStream filter constant matches a Core subject. The agent's reply-inbox prefix is built here
// too (InboxPrefix, core.go).
//
// parse.go holds ParseTelemetry, ParseArchive and ParseMetrics, the only readers of a subject
// (L1_DESIGN.md §2 invariant 4, amended): production code outside this package learns a
// subject's kind, host and container from them alone, never by splitting the string itself.
// Each accepts only its own constructors' output: ParseTelemetry the five live telemetry kinds,
// ParseArchive ArchiveLogs, ParseMetrics MetricsStats.
package subjects

import (
	"errors"
	"fmt"
)

// prefix is the locked first token of every subject (spec MVP-M1-P04 D4).
const prefix = "obs"

// maxIDLength bounds host_id and container_id in bytes; 64 admits Docker's full hex ID.
const maxIDLength = 64

// Sentinel errors wrapped by the validators, every constructor and both parsers.
var (
	ErrInvalidHostID      = errors.New("subjects: invalid host_id")
	ErrInvalidContainerID = errors.New("subjects: invalid container_id")
	ErrInvalidSubject     = errors.New("subjects: not a telemetry subject")
)

// ValidateHostID reports whether hostID is subject-safe; the error wraps ErrInvalidHostID.
func ValidateHostID(hostID string) error {
	return validateID(hostID, ErrInvalidHostID)
}

// ValidateContainerID reports whether containerID is subject-safe; the error wraps
// ErrInvalidContainerID.
func ValidateContainerID(containerID string) error {
	return validateID(containerID, ErrInvalidContainerID)
}

// validateID enforces the one alphabet and bound shared by both identities. The length is
// checked before any byte is scanned, so hostile input costs bounded work.
func validateID(id string, sentinel error) error {
	switch {
	case len(id) == 0:
		return fmt.Errorf("%w %.64q: %s", sentinel, id, "empty")
	case len(id) > maxIDLength:
		return fmt.Errorf("%w %.64q: longer than %d bytes", sentinel, id, maxIDLength)
	}
	for i := 0; i < len(id); i++ {
		if !idByte(id[i]) {
			return fmt.Errorf("%w %.64q: byte 0x%02x at offset %d is outside [A-Za-z0-9_-]", sentinel, id, id[i], i)
		}
	}
	return nil
}

func idByte(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '_' || b == '-'
}

// agent builds <prefix>.agent.<hostID>.<suffix> after validating hostID.
func agent(hostID, suffix string) (string, error) {
	if err := ValidateHostID(hostID); err != nil {
		return "", err
	}
	return prefix + ".agent." + hostID + "." + suffix, nil
}

// telemetryHost builds <prefix>.telemetry.<kind>.<hostID> after validating hostID.
func telemetryHost(kind, hostID string) (string, error) {
	if err := ValidateHostID(hostID); err != nil {
		return "", err
	}
	return prefix + ".telemetry." + kind + "." + hostID, nil
}

// telemetry builds <prefix>.telemetry.<kind>.<hostID>.<containerID>, validating the host
// first and then the container.
func telemetry(kind, hostID, containerID string) (string, error) {
	subject, err := telemetryHost(kind, hostID)
	if err != nil {
		return "", err
	}
	if err := ValidateContainerID(containerID); err != nil {
		return "", err
	}
	return subject + "." + containerID, nil
}
