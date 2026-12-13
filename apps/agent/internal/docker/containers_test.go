package docker

import (
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/system"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T1 — the normalizers fill every control.proto field per spec §6.2: alias-free names, unknown
// state → UNSPECIFIED, Docker's zero-time sentinel and pre-epoch times → 0, exit_code only
// when exited or dead, the operator's image name, an empty detail status, clamped counts (AC2).
func TestNormalizers(t *testing.T) {
	const (
		id    = "4f1c2e9a0b7d3c5e6f8a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60"
		ts    = "2026-09-13T10:00:00.123456789Z"
		never = "0001-01-01T00:00:00Z"
	)
	tsNano := time.Date(2026, 9, 13, 10, 0, 0, 123456789, time.UTC).UnixNano()
	const (
		running = messagingv1.ContainerState_CONTAINER_STATE_RUNNING
		exited  = messagingv1.ContainerState_CONTAINER_STATE_EXITED
		dead    = messagingv1.ContainerState_CONTAINER_STATE_DEAD
	)
	rows := []struct {
		name      string
		got, want proto.Message
	}{
		{"summary_leading_slash_trimmed",
			summaryFromSDK(&container.Summary{ID: id, Names: []string{"/web"}, Image: "nginx:1.27",
				Created: 1700000000, State: container.StateRunning, Status: "Up 3 hours"}),
			&messagingv1.ContainerSummary{ContainerId: id, Name: "web", Image: "nginx:1.27",
				State: running, Status: "Up 3 hours", CreatedAtUnixNano: 1700000000e9}},
		{"summary_link_alias_skipped_unknown_state_zero_created",
			summaryFromSDK(&container.Summary{Names: []string{"/other/alias", "/db"}, State: "weird"}),
			&messagingv1.ContainerSummary{Name: "db"}},
		{"inspect_running_drops_exit_code_prefers_config_image",
			detailFromSDK(&container.InspectResponse{ID: id, Name: "/web", Created: ts, Image: "sha256:0abc",
				Config: &container.Config{Image: "nginx:1.27"},
				State:  &container.State{Status: container.StateRunning, ExitCode: 137, StartedAt: ts, FinishedAt: never}}),
			&messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{ContainerId: id, Name: "web",
				Image: "nginx:1.27", State: running, CreatedAtUnixNano: tsNano}, StartedAtUnixNano: tsNano}},
		{"inspect_exited_keeps_exit_code_config_nil_pre_epoch",
			detailFromSDK(&container.InspectResponse{Name: "/job", Created: "1969-12-31T23:59:59Z", Image: "sha256:0abc",
				State: &container.State{Status: container.StateExited, ExitCode: 137, StartedAt: never, FinishedAt: ts}}),
			&messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{Name: "job", Image: "sha256:0abc",
				State: exited}, FinishedAtUnixNano: tsNano, ExitCode: 137}},
		{"inspect_dead_keeps_exit_code",
			detailFromSDK(&container.InspectResponse{State: &container.State{Status: container.StateDead, ExitCode: 137}}),
			&messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{State: dead}, ExitCode: 137}},
		{"inspect_state_nil",
			detailFromSDK(&container.InspectResponse{ID: id, Created: never}),
			&messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{ContainerId: id}}},
		{"host_info_negative_count_clamped",
			hostInfoFromSDK(&system.Info{ServerVersion: "29.4.0", OperatingSystem: "Docker Desktop", Architecture: "x86_64",
				Containers: 3, ContainersRunning: 2, ContainersPaused: -1, ContainersStopped: 1}),
			&messagingv1.HostInfo{DockerVersion: "29.4.0", Os: "Docker Desktop", Architecture: "x86_64",
				ContainersTotal: 3, ContainersRunning: 2, ContainersStopped: 1}},
		// The metrics identity (spec L2-M1-A01 D3, T2): the series labels are the name and the two
		// compose labels only; the number and oneoff labels an archive records are never mapped.
		{"identity_from_inspect_compose_labels",
			identityFromSDK(&container.InspectResponse{ID: id, Name: "/web", Config: &container.Config{Labels: map[string]string{
				labelComposeProject: "proj", labelComposeService: "svc", labelComposeNumber: "2", labelComposeOneoff: "True"}}}),
			&messagingv1.ContainerMetrics_Identity{Name: "web", ComposeProject: "proj", ComposeService: "svc"}},
		{"identity_from_inspect_labels_absent",
			identityFromSDK(&container.InspectResponse{Name: "/db", Config: &container.Config{Labels: map[string]string{"a": "b"}}}),
			&messagingv1.ContainerMetrics_Identity{Name: "db"}},
		{"identity_from_inspect_config_nil",
			identityFromSDK(&container.InspectResponse{Name: "/job"}),
			&messagingv1.ContainerMetrics_Identity{Name: "job"}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if !proto.Equal(r.got, r.want) {
				t.Errorf("got  %v\nwant %v", r.got, r.want)
			}
		})
	}
}
