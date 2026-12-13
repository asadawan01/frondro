package docker

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const containerIDLen = 64

// The compose labels an archive read records (archive.proto ArchiveContainer; spec L1-M8-A06 §6.4).
const (
	labelComposeProject = "com.docker.compose.project"
	labelComposeService = "com.docker.compose.service"
	labelComposeNumber  = "com.docker.compose.container-number"
	labelComposeOneoff  = "com.docker.compose.oneoff"
)

// ListContainers returns every container, running and stopped, in daemon order
// (ARCHITECTURE.md §4.6; spec D9).
func (c *Client) ListContainers(ctx context.Context) (*messagingv1.ListContainersResponse, error) {
	res, err := c.sdk.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return nil, fmt.Errorf("%w: list containers: %v", ErrUnavailable, err)
	}
	out := &messagingv1.ListContainersResponse{
		Containers: make([]*messagingv1.ContainerSummary, 0, len(res.Items)),
	}
	for i := range res.Items {
		out.Containers = append(out.Containers, summaryFromSDK(&res.Items[i]))
	}
	return out, nil
}

// GetContainer inspects one container by its full 64-hex id (D-18). Any other id fails with
// ErrInvalidContainerID before the daemon is asked (spec D14).
func (c *Client) GetContainer(ctx context.Context, id string) (*messagingv1.ContainerDetail, error) {
	if err := validateContainerID(id); err != nil {
		return nil, err
	}
	res, err := c.sdk.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		if cerrdefs.IsNotFound(err) {
			return nil, fmt.Errorf("%w: get container %s: %v", ErrContainerNotFound, id, err)
		}
		return nil, fmt.Errorf("%w: get container %s: %v", ErrUnavailable, id, err)
	}
	return detailFromSDK(&res.Container), nil
}

// ContainerIdentity is GetContainer's inspect, mapped onto the metrics history's identity (spec
// L2-M1-A01 D3): the same id rule, the same call and the same two sentinels.
func (c *Client) ContainerIdentity(ctx context.Context, id string) (*messagingv1.ContainerMetrics_Identity, error) {
	if err := validateContainerID(id); err != nil {
		return nil, err
	}
	res, err := c.sdk.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		if cerrdefs.IsNotFound(err) {
			return nil, fmt.Errorf("%w: container identity %s: %v", ErrContainerNotFound, id, err)
		}
		return nil, fmt.Errorf("%w: container identity %s: %v", ErrUnavailable, id, err)
	}
	return identityFromSDK(&res.Container), nil
}

// ValidateContainerID is validateContainerID for a caller that reads no Docker API, such as the
// rpc.stats.window handler, so it agrees with the Engine on what an id is (spec L1-M5-A05 D8).
// The error wraps ErrInvalidContainerID and never echoes the id.
func ValidateContainerID(id string) error { return validateContainerID(id) }

// validateContainerID admits exactly ^[0-9a-f]{64}$. The id is not echoed: it is caller input.
func validateContainerID(id string) error {
	if len(id) != containerIDLen {
		return fmt.Errorf("%w: want the full 64-character lower-case hex id, got %d characters", ErrInvalidContainerID, len(id))
	}
	for i := 0; i < len(id); i++ {
		if b := id[i]; (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return fmt.Errorf("%w: want the full 64-character lower-case hex id", ErrInvalidContainerID)
		}
	}
	return nil
}

func summaryFromSDK(s *container.Summary) *messagingv1.ContainerSummary {
	return &messagingv1.ContainerSummary{
		ContainerId:       s.ID,
		Name:              summaryName(s.Names),
		Image:             s.Image,
		State:             stateFromSDK(s.State),
		Status:            s.Status,
		CreatedAtUnixNano: unixSecondsToNano(s.Created),
	}
}

// detailFromSDK leaves status empty: the list's "Up 3 hours" text is clock-dependent and is
// not synthesised (spec D13).
func detailFromSDK(r *container.InspectResponse) *messagingv1.ContainerDetail {
	image := r.Image
	if r.Config != nil && r.Config.Image != "" {
		image = r.Config.Image
	}
	d := &messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{
		ContainerId:       r.ID,
		Name:              strings.TrimPrefix(r.Name, "/"),
		Image:             image,
		CreatedAtUnixNano: parseTime(r.Created),
	}}
	if r.State == nil {
		return d
	}
	d.Container.State = stateFromSDK(r.State.Status)
	d.StartedAtUnixNano = parseTime(r.State.StartedAt)
	d.FinishedAtUnixNano = parseTime(r.State.FinishedAt)
	switch d.Container.State {
	case messagingv1.ContainerState_CONTAINER_STATE_EXITED, messagingv1.ContainerState_CONTAINER_STATE_DEAD:
		d.ExitCode = clampInt32(r.State.ExitCode)
	default:
	}
	return d
}

// archiveContainerFromSDK maps the inspect an archive read already does onto ArchiveContainer
// (archive.proto :41-50; spec L1-M8-A06 D12): the name without its slash, Config.Image over the
// image id, the four compose labels (none when Config is nil), and the created and started
// times, 0 for Docker's "never".
func archiveContainerFromSDK(r *container.InspectResponse) *messagingv1.ArchiveContainer {
	out := &messagingv1.ArchiveContainer{
		Name:            strings.TrimPrefix(r.Name, "/"),
		Image:           r.Image,
		CreatedUnixNano: parseTime(r.Created),
	}
	if r.Config != nil {
		if r.Config.Image != "" {
			out.Image = r.Config.Image
		}
		labels := r.Config.Labels
		out.ComposeProject = labels[labelComposeProject]
		out.ComposeService = labels[labelComposeService]
		out.ComposeNumber = composeNumber(labels[labelComposeNumber])
		out.ComposeOneoff = labels[labelComposeOneoff] == "True" // compose writes "True"/"False" (spec §7 F8)
	}
	if r.State != nil {
		out.StartedUnixNano = parseTime(r.State.StartedAt)
	}
	return out
}

// identityFromSDK maps an inspect onto ContainerMetrics.Identity (metrics.proto :31-35) with the
// labels archiveContainerFromSDK reads: the name without its slash, and the compose project and
// service, "" when absent or when Config is nil (spec L2-M1-A01 D3).
func identityFromSDK(r *container.InspectResponse) *messagingv1.ContainerMetrics_Identity {
	out := &messagingv1.ContainerMetrics_Identity{Name: strings.TrimPrefix(r.Name, "/")}
	if r.Config != nil {
		out.ComposeProject = r.Config.Labels[labelComposeProject]
		out.ComposeService = r.Config.Labels[labelComposeService]
	}
	return out
}

// composeNumber parses the container-number label; absent, invalid or out of range is 0.
func composeNumber(v string) uint32 {
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(n) //nolint:gosec // G115: bitSize 32 bounds n
}

// summaryName picks the first name that is not a legacy link alias ("/other/alias").
func summaryName(names []string) string {
	for _, n := range names {
		if n = strings.TrimPrefix(n, "/"); n != "" && !strings.Contains(n, "/") {
			return n
		}
	}
	if len(names) > 0 {
		return strings.TrimPrefix(names[0], "/")
	}
	return ""
}

func stateFromSDK(s container.ContainerState) messagingv1.ContainerState {
	switch s {
	case container.StateCreated:
		return messagingv1.ContainerState_CONTAINER_STATE_CREATED
	case container.StateRunning:
		return messagingv1.ContainerState_CONTAINER_STATE_RUNNING
	case container.StatePaused:
		return messagingv1.ContainerState_CONTAINER_STATE_PAUSED
	case container.StateRestarting:
		return messagingv1.ContainerState_CONTAINER_STATE_RESTARTING
	case container.StateRemoving:
		return messagingv1.ContainerState_CONTAINER_STATE_REMOVING
	case container.StateExited:
		return messagingv1.ContainerState_CONTAINER_STATE_EXITED
	case container.StateDead:
		return messagingv1.ContainerState_CONTAINER_STATE_DEAD
	default:
		return messagingv1.ContainerState_CONTAINER_STATE_UNSPECIFIED
	}
}

// unixSecondsToNano maps Docker's list-time Created seconds; unknown or unrepresentable → 0.
func unixSecondsToNano(sec int64) int64 {
	if sec <= 0 || sec > math.MaxInt64/int64(time.Second) {
		return 0
	}
	return sec * int64(time.Second)
}

// parseTime maps an RFC 3339 timestamp to UTC nanoseconds. Docker's 0001-01-01T00:00:00Z
// "never" sentinel, any pre-epoch time and any unparsable text are 0 (G4: time.Time{} is not 0).
func parseTime(s string) int64 {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.IsZero() || t.Before(time.Unix(0, 0)) {
		return 0
	}
	return t.UTC().UnixNano()
}
