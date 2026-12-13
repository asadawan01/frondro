// Package containers holds the backend's normalized container models: the REST JSON shapes the
// API renders from the agent's messagingv1 payloads, never a Docker SDK type (MVP_DESIGN.md §5;
// ARCHITECTURE.md §5.1; spec MVP-M1-B04 D4, D11).
package containers

import (
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// StateUnknown is the state of CONTAINER_STATE_UNSPECIFIED and of any number this build does not
// name, since enums are open (D-17).
const StateUnknown = "unknown"

// Summary is one container in a listing. ContainerID is the full 64-hex id, so it round-trips
// into the detail route; CreatedAt is RFC 3339 UTC at second precision, or null when unknown.
type Summary struct {
	ContainerID string  `json:"containerId"`
	Name        string  `json:"name"`
	Image       string  `json:"image"`
	State       string  `json:"state"`
	Status      string  `json:"status"`
	CreatedAt   *string `json:"createdAt"`
}

// Detail is one container; Summary's fields are promoted into the same JSON object. ExitCode is
// non-nil only for an exited or dead container.
type Detail struct {
	Summary
	StartedAt  *string `json:"startedAt"`
	FinishedAt *string `json:"finishedAt"`
	ExitCode   *int32  `json:"exitCode"`
}

// FromSummary maps a proto summary; a nil s maps to the zero model with state unknown.
func FromSummary(s *messagingv1.ContainerSummary) Summary {
	return Summary{
		ContainerID: s.GetContainerId(),
		Name:        s.GetName(),
		Image:       s.GetImage(),
		State:       stateName(s.GetState()),
		Status:      s.GetStatus(),
		CreatedAt:   timestamp(s.GetCreatedAtUnixNano()),
	}
}

// FromDetail maps a proto detail; ok is false when d or its container is nil. error_message is
// never read (spec MVP-M1-B04 D7).
func FromDetail(d *messagingv1.ContainerDetail) (Detail, bool) {
	c := d.GetContainer()
	if c == nil {
		return Detail{}, false
	}
	out := Detail{
		Summary:    FromSummary(c),
		StartedAt:  timestamp(d.GetStartedAtUnixNano()),
		FinishedAt: timestamp(d.GetFinishedAtUnixNano()),
	}
	if s := c.GetState(); s == messagingv1.ContainerState_CONTAINER_STATE_EXITED || s == messagingv1.ContainerState_CONTAINER_STATE_DEAD {
		code := d.GetExitCode()
		out.ExitCode = &code
	}
	return out, true
}

// stateName is the lower-cased suffix of the seven named states; anything else is StateUnknown.
func stateName(s messagingv1.ContainerState) string {
	switch s {
	case messagingv1.ContainerState_CONTAINER_STATE_CREATED:
		return "created"
	case messagingv1.ContainerState_CONTAINER_STATE_RUNNING:
		return "running"
	case messagingv1.ContainerState_CONTAINER_STATE_PAUSED:
		return "paused"
	case messagingv1.ContainerState_CONTAINER_STATE_RESTARTING:
		return "restarting"
	case messagingv1.ContainerState_CONTAINER_STATE_REMOVING:
		return "removing"
	case messagingv1.ContainerState_CONTAINER_STATE_EXITED:
		return "exited"
	case messagingv1.ContainerState_CONTAINER_STATE_DEAD:
		return "dead"
	default:
		return StateUnknown
	}
}

// timestamp renders a wire *_unix_nano as RFC 3339 UTC at second precision; 0 (absent) or a
// negative value is nil. A unix-nano number would lose precision in JSON.parse (spec §7 F3, F4).
func timestamp(unixNano int64) *string {
	if unixNano <= 0 {
		return nil
	}
	s := time.Unix(0, unixNano).UTC().Format(time.RFC3339)
	return &s
}
