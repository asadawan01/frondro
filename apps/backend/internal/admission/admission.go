// Package admission decides whether a telemetry message may enter the backend: the subject is
// the authority (L1_DESIGN.md §2 invariant 8). It reads subjects only through
// subjects.ParseTelemetry (invariant 4).
//
// Every consumer (logs, events and stream status, stats) runs Parse, decodes, Match, then
// CheckRegistered before any handler, dedupe guard or Centrifugo publish (spec L1-M1-B02 D1;
// L1-M1-B03 D2). A rejection is counted and logged by Rejections, and nothing else ever sees it.
// The consumer settles an identity rejection (invalid_subject, host_mismatch,
// container_mismatch) with Term on JetStream (B02 D2), and an unregistered_host with one Ack:
// an unregistered host is a configuration state, not a forgery (scope §3.4.6; B03 D1). Core
// NATS drops both. The handlers then build browser channels from the verified identity Parse
// returned, never from payload ids (B02 D3).
//
// This package imports only the standard library, packages/subjects, packages/logging,
// packages/metrics (stdlib-only, transport-free; spec L1-M2-X06 D8) and the generated protos:
// the Core NATS stats path uses it, so it may not reach internal/jetstream (invariant 6, D8).
package admission

import (
	"context"
	"errors"
	"fmt"
	"slices"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Reason is the closed enum of the `reason` label of telemetry_rejected_total (D7): the admission
// rejections, since L1-M2-B09 D9 the two post-admission terminations a durable counts, and since
// L1-M2-B10 D6 the one post-admission shed the stats subscription counts.
type Reason string

// The three B02 identity reasons, then L1-M1-B03's unregistered_host (B03 D9).
const (
	ReasonInvalidSubject    Reason = "invalid_subject"
	ReasonHostMismatch      Reason = "host_mismatch"
	ReasonContainerMismatch Reason = "container_mismatch"
	ReasonUnregisteredHost  Reason = "unregistered_host"
)

// Two settle reasons appended after unregistered_host (spec L1-M2-B09 D9). They count a message
// the backend terminated after admission, under the subject's host, never an identity rejection:
// a publish Centrifugo refused, and a retryable failure or a full host lane on the delivery that
// reached BACKEND_JETSTREAM_MAX_DELIVER.
const (
	ReasonPublishRejected   Reason = "publish_rejected"
	ReasonDeliveryExhausted Reason = "delivery_exhausted"
)

// One shed reason appended after delivery_exhausted (spec L1-M2-B10 D6): an admitted stats
// sample dropped because its host's stats lane was full.
const ReasonStatsShed Reason = "stats_shed"

// Reasons returns the closed set in declaration order.
func Reasons() []Reason {
	return []Reason{ReasonInvalidSubject, ReasonHostMismatch, ReasonContainerMismatch, ReasonUnregisteredHost,
		ReasonPublishRejected, ReasonDeliveryExhausted, ReasonStatsShed}
}

// Unattributed is the host key of a rejection whose subject the parser refused (D4), and of
// one beyond the host bound (D9). It is never a valid host_id.
const Unattributed = ""

// ErrSubjectMismatch marks a payload whose host_id or container_id disagrees with its
// subject (L1_DESIGN.md §6.1).
var ErrSubjectMismatch = errors.New("admission: payload identity disagrees with its subject")

// ErrHostUnregistered marks verified telemetry from a host the registry does not hold
// (L1_DESIGN.md §6.1).
var ErrHostUnregistered = errors.New("admission: host is not registered")

// Membership is the registry seam every consume-path check goes through (L1-M1-B03 D3).
// *hosts.Registry satisfies it and main.go passes it in; L1-M3-B14's reload changes what it
// answers, never its callers. (false, nil) means not registered; an error is a registry
// failure, never "unregistered" (D4).
type Membership interface {
	Registered(ctx context.Context, hostID string) (bool, error)
}

// Parse reads subject through subjects.ParseTelemetry and accepts only the kinds in want.
// On a parser reject it returns Telemetry{} (HostID == Unattributed) and the parser's error.
// On a kind not in want it returns the parsed identity, so the rejection is still counted
// under its host, and an error wrapping subjects.ErrInvalidSubject. Both errors are
// ReasonInvalidSubject.
func Parse(subject string, want ...subjects.Kind) (subjects.Telemetry, error) {
	src, err := subjects.ParseTelemetry(subject)
	if err != nil {
		return subjects.Telemetry{}, err
	}
	if !slices.Contains(want, src.Kind) {
		return src, fmt.Errorf("%w: a %s subject on a consumer that takes %v", subjects.ErrInvalidSubject, src.Kind, want)
	}
	return src, nil
}

// Match compares a payload's ids with its verified subject: the host always, the container
// whenever src carries one (logs, stats, stream status; never events, P01 D10). Returns
// ("", nil) on agreement. A zero src never matches: it returns ReasonInvalidSubject.
//
// An empty payload id is a mismatch like any other (D5). Payload ids are attacker-controlled,
// so they reach the error only inside %.64q (R8).
func Match(src subjects.Telemetry, hostID, containerID string) (Reason, error) {
	switch {
	case src.HostID == Unattributed:
		return ReasonInvalidSubject, fmt.Errorf("%w: no verified subject identity", subjects.ErrInvalidSubject)
	case hostID != src.HostID:
		return ReasonHostMismatch, fmt.Errorf("%w: %s payload host_id %.64q, subject host_id %q",
			ErrSubjectMismatch, src.Kind, hostID, src.HostID)
	case src.ContainerID != "" && containerID != src.ContainerID:
		return ReasonContainerMismatch, fmt.Errorf("%w: %s payload container_id %.64q, subject container_id %q",
			ErrSubjectMismatch, src.Kind, containerID, src.ContainerID)
	}
	return "", nil
}

// MatchLogBatch is Match on the batch's ids, then every entry's container_id (D6): one
// disagreeing entry rejects the whole batch. It never logs (no-log-content-in-logs).
func MatchLogBatch(src subjects.Telemetry, b *messagingv1.LogBatch) (Reason, error) {
	if reason, err := Match(src, b.GetHostId(), b.GetContainerId()); err != nil {
		return reason, err
	}
	for i, e := range b.GetEntries() {
		if id := e.GetContainerId(); id != src.ContainerID {
			return ReasonContainerMismatch, fmt.Errorf("%w: log entry %d container_id %.64q, subject container_id %q",
				ErrSubjectMismatch, i, id, src.ContainerID)
		}
	}
	return "", nil
}

// CheckRegistered is the registry step. It runs after Match, on the verified identity only
// (L1-M1-B03 D2), so a forgery keeps its B02 reason:
//
//	("", nil)                     registered: carry on
//	(ReasonUnregisteredHost, err) not registered: err wraps ErrHostUnregistered; count, then Ack or drop (D1)
//	("", err)                     registry failure: transient; neither counted nor settled (D4)
func CheckRegistered(ctx context.Context, m Membership, src subjects.Telemetry) (Reason, error) {
	ok, err := m.Registered(ctx, src.HostID)
	switch {
	case err != nil:
		return "", fmt.Errorf("admission: host registry: %w", err)
	case !ok:
		// src.HostID is parser-validated, so it needs no %.64q clamp.
		return ReasonUnregisteredHost, fmt.Errorf("%w: %s subject host_id %q", ErrHostUnregistered, src.Kind, src.HostID)
	}
	return "", nil
}
