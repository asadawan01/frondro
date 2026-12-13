package containers

import (
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T6 — the REST container model: D4 state strings, RFC 3339-or-null timestamps, exitCode only for
// exited/dead, a nil container refused, and the exact camelCase key set (spec MVP-M1-B04 AC2, D4).
func TestModels(t *testing.T) {
	var states []string
	for _, n := range []int32{0, 1, 2, 3, 4, 5, 6, 7, 99} {
		states = append(states, stateName(messagingv1.ContainerState(n)))
	}
	if want := []string{"unknown", "created", "running", "paused", "restarting", "removing", "exited", "dead", "unknown"}; !slices.Equal(states, want) {
		t.Errorf("state names %v, want %v", states, want)
	}

	for _, n := range []int64{0, -1} {
		if got := timestamp(n); got != nil {
			t.Errorf("timestamp(%d) = %q, want nil", n, *got)
		}
	}
	if got := timestamp(time.Date(2026, 9, 7, 3, 10, 0, 999, time.UTC).UnixNano()); got == nil || *got != "2026-09-07T03:10:00Z" {
		t.Errorf("timestamp = %v, want 2026-09-07T03:10:00Z", got)
	}

	zero := int32(0)
	for _, r := range []struct {
		state messagingv1.ContainerState
		exit  int32
		want  *int32
	}{
		{messagingv1.ContainerState_CONTAINER_STATE_EXITED, 0, &zero},
		{messagingv1.ContainerState_CONTAINER_STATE_DEAD, 0, &zero},
		{messagingv1.ContainerState_CONTAINER_STATE_RUNNING, 137, nil},
	} {
		d, ok := FromDetail(&messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{State: r.state}, ExitCode: r.exit})
		if !ok || (d.ExitCode == nil) != (r.want == nil) || (d.ExitCode != nil && *d.ExitCode != *r.want) {
			t.Errorf("%v exit %d: ok=%v ExitCode=%v, want %v", r.state, r.exit, ok, d.ExitCode, r.want)
		}
	}
	for _, d := range []*messagingv1.ContainerDetail{nil, {ErrorMessage: "leak-me"}} {
		if _, ok := FromDetail(d); ok {
			t.Errorf("FromDetail(%v) ok, want false for a missing container", d)
		}
	}

	running, _ := FromDetail(&messagingv1.ContainerDetail{ErrorMessage: "leak-me", ExitCode: 137,
		Container: &messagingv1.ContainerSummary{ContainerId: "c", State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING}})
	b, err := json.Marshal(running)
	var m map[string]any
	if err != nil || json.Unmarshal(b, &m) != nil {
		t.Fatalf("marshal %+v: %v", running, err)
	}
	want := []string{"containerId", "createdAt", "exitCode", "finishedAt", "image", "name", "startedAt", "state", "status"}
	if got := slices.Sorted(maps.Keys(m)); !slices.Equal(got, want) || m["exitCode"] != nil {
		t.Errorf("Detail JSON %s: keys %v, want exactly %v with exitCode null", b, got, want)
	}
}
