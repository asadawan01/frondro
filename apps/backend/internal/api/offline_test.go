package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

var t0 = time.Date(2026, 10, 10, 9, 0, 0, 0, time.UTC)

// fakeClock is a settable OfflineGateConfig.Now.
type fakeClock struct{ ns atomic.Int64 }

func (c *fakeClock) Now() time.Time   { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) set(at time.Time) { c.ns.Store(at.UnixNano()) }

// newGate builds a gate over agent and status with its clock at t0; Stop runs at cleanup too.
func newGate(t *testing.T, agent *fakeAgent, status *fakeStatus, interval time.Duration) (*OfflineGate, *fakeClock) {
	t.Helper()
	clock := &fakeClock{}
	clock.set(t0)
	g, err := NewOfflineGate(context.Background(), OfflineGateConfig{Requests: agent, Status: status, Interval: interval, Now: clock.Now})
	if err != nil {
		t.Fatalf("NewOfflineGate: %v", err)
	}
	t.Cleanup(g.Stop)
	return g, clock
}

// callers are the five methods on hostID, each returning only its error.
func callers(ctx context.Context, g AgentRequests, hostID string) []func() error {
	return []func() error{
		func() error { _, err := g.GetHostInfo(ctx, hostID); return err },
		func() error { _, err := g.ListContainers(ctx, hostID); return err },
		func() error { _, err := g.GetContainer(ctx, hostID, containerID); return err },
		func() error { _, err := g.TailLogs(ctx, hostID, containerID, 7, t0); return err },
		func() error { _, err := g.StatsWindow(ctx, hostID, containerID); return err }, // L1-M5-B15 T5
	}
}

func methods(calls []agentCall) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.method+" "+c.hostID)
	}
	return out
}

// eventually polls cond for up to 5 s.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not true within 5s", what)
		}
	}
}

// T1 (spec L1-M2-B07 AC2; D5) — unknown and degraded hosts are asked: each method reaches the
// agent once with its arguments, its result and error come back unchanged (an unanswered degraded
// host keeps its degraded error), and no probe is sent.
func TestOfflineGateAsks(t *testing.T) {
	ctx := context.Background()
	until := t0.Add(-time.Minute)
	ok := agentScript{info: &messagingv1.HostInfo{DockerVersion: "27.3.1"}, list: []*messagingv1.ContainerSummary{{ContainerId: containerID}},
		detail: &messagingv1.ContainerDetail{ExitCode: 3}, tail: &messagingv1.TailLogsResponse{Truncated: true},
		window: &messagingv1.GetStatsWindowResponse{Truncated: true}}
	timeout := agentScript{err: fmt.Errorf("natsclient: x host_01: %w: %w", natsclient.ErrHostUnavailable, context.DeadlineExceeded)}

	for _, r := range []struct {
		status agents.Status
		script agentScript
	}{{agents.StatusUnknown, ok}, {agents.StatusDegraded, timeout}} {
		agent, status := &fakeAgent{}, &fakeStatus{}
		agent.script(r.script)
		status.script(map[string]agents.State{"host_01": {Status: r.status}}, nil)
		g, _ := newGate(t, agent, status, 0)
		info, err1 := g.GetHostInfo(ctx, "host_01")
		list, err2 := g.ListContainers(ctx, "host_01")
		detail, err3 := g.GetContainer(ctx, "host_01", containerID)
		tail, err4 := g.TailLogs(ctx, "host_01", containerID, 7, until)
		window, err5 := g.StatsWindow(ctx, "host_01", containerID)
		g.Stop()

		if info != r.script.info || fmt.Sprintf("%p", list) != fmt.Sprintf("%p", r.script.list) || detail != r.script.detail || tail != r.script.tail ||
			window != r.script.window {
			t.Errorf("%s: results %v %v %v %v %v, want the agent's own", r.status, info, list, detail, tail, window)
		}
		for i, err := range []error{err1, err2, err3, err4, err5} {
			if err != r.script.err { // identity: the gate must not wrap an asked host's error
				t.Errorf("%s: method %d error %v, want the agent's %v unchanged", r.status, i, err, r.script.err)
			}
		}
		want := []agentCall{{method: "host_info", hostID: "host_01"}, {method: "containers.list", hostID: "host_01"},
			{method: "container.get", hostID: "host_01", containerID: containerID},
			{method: "logs.tail", hostID: "host_01", containerID: containerID, lines: 7, until: until},
			{method: "stats.window", hostID: "host_01", containerID: containerID}}
		if calls := agent.take(); !slices.Equal(calls, want) {
			t.Errorf("%s: agent calls %+v\nwant exactly %+v and no probe", r.status, calls, want)
		}
	}
}

// T2 (AC1; D3, D4, D6; invariant 5) — an offline host is refused at once on every method, by
// concurrent callers who would otherwise wait out 5 s, and exactly one rpc.host_info probe is
// claimed per interval: one at t0, none at t0+interval-1ns, one at t0+interval.
func TestOfflineGateRefusesAndProbesOncePerInterval(t *testing.T) {
	agent, status := &fakeAgent{}, &fakeStatus{}
	agent.hold = func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() }
	status.script(map[string]agents.State{"host_02": {Status: agents.StatusOffline, Reasons: []agents.Reason{agents.ReasonHeartbeatExpired}}}, nil)
	g, clock := newGate(t, agent, status, 0) // 0 → natsclient.DefaultRequestTimeout
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	burst := func(at time.Time, n int) {
		clock.set(at)
		fns := callers(ctx, g, "host_02")
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				start := time.Now()
				err := fns[i%len(fns)]()
				if elapsed := time.Since(start); !errors.Is(err, ErrHostOffline) || !errors.Is(err, natsclient.ErrHostUnavailable) || elapsed >= 250*time.Millisecond {
					t.Errorf("call %d at %v: %v after %v, want ErrHostOffline (an ErrHostUnavailable) within 250ms", i, at, err, elapsed)
				}
			})
		}
		wg.Wait()
	}
	burst(t0, 8)
	burst(t0.Add(natsclient.DefaultRequestTimeout-1), 4)
	burst(t0.Add(natsclient.DefaultRequestTimeout), 4)
	g.Stop()
	if got := methods(agent.take()); !slices.Equal(got, []string{"host_info host_02", "host_info host_02"}) {
		t.Errorf("agent calls %v, want exactly two host_info probes of host_02", got)
	}
}

// T3 (AC2; D5) — an answered probe re-opens an offline host. A departed caller and Docker-down are
// answers that keep it open; an unanswered request returns ErrHostOffline wrapping its cause and
// closes it again without a new probe. Leaving offline ends the episode, so the next offline
// refusal claims a fresh probe even with the clock frozen.
func TestOfflineGateRecovery(t *testing.T) {
	ctx := context.Background()
	agent, status := &fakeAgent{}, &fakeStatus{}
	agent.script(agentScript{info: &messagingv1.HostInfo{}})
	offline := map[string]agents.State{"host_02": {Status: agents.StatusOffline}}
	status.script(offline, nil)
	g, _ := newGate(t, agent, status, time.Second) // the clock stays at t0
	list := func() error { _, err := g.ListContainers(ctx, "host_02"); return err }

	if err := list(); !errors.Is(err, ErrHostOffline) {
		t.Fatalf("first call: %v, want ErrHostOffline", err)
	}
	eventually(t, "the answered probe re-opens host_02", func() bool { return list() == nil })

	timeout := fmt.Errorf("natsclient: x host_02: %w: %w", natsclient.ErrHostUnavailable, context.DeadlineExceeded)
	for _, r := range []struct {
		err     error
		offline bool
	}{{context.Canceled, false}, {fmt.Errorf("natsclient: x host_02: %w", natsclient.ErrDockerUnavailable), false}, {timeout, true}} {
		agent.script(agentScript{err: r.err})
		if err := list(); !errors.Is(err, r.err) || errors.Is(err, ErrHostOffline) != r.offline {
			t.Errorf("asked with %v: got %v, want it (wrapped in ErrHostOffline: %t)", r.err, err, r.offline)
		}
	}
	if err := list(); !errors.Is(err, ErrHostOffline) {
		t.Errorf("after the unanswered request: %v, want ErrHostOffline", err)
	}
	want := []string{"host_info host_02", "containers.list host_02", "containers.list host_02", "containers.list host_02", "containers.list host_02"}
	if got := methods(agent.take()); !slices.Equal(got, want) {
		t.Errorf("agent calls %v, want %v: one probe, then four asked and one refused", got, want)
	}

	status.script(map[string]agents.State{"host_02": {Status: agents.StatusOnline}}, nil)
	if err := list(); err != timeout { // identity: an online host's error is unchanged
		t.Errorf("online: %v, want the agent's error unchanged", err)
	}
	status.script(offline, nil)
	if err := list(); !errors.Is(err, ErrHostOffline) {
		t.Errorf("offline again: %v, want ErrHostOffline", err)
	}
	g.Stop()
	if got := methods(agent.take()); !slices.Equal(got, []string{"containers.list host_02", "host_info host_02"}) {
		t.Errorf("agent calls %v, want the online request then a fresh probe", got)
	}
}

// T4 (AC2; invariant 9) — host_02's probe hangs in the agent; meanwhile host_01 is answered and a
// second host_02 call is refused, each within 250 ms, with no second probe.
func TestOfflineGateHostsIndependent(t *testing.T) {
	ctx := context.Background()
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	agent, status := &fakeAgent{}, &fakeStatus{}
	want := []*messagingv1.ContainerSummary{{ContainerId: containerID}}
	agent.script(agentScript{info: &messagingv1.HostInfo{}, list: want})
	agent.hold = func(ctx context.Context, hostID string) error {
		if hostID != "host_02" {
			return nil
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	status.script(map[string]agents.State{"host_01": {Status: agents.StatusOnline}, "host_02": {Status: agents.StatusOffline}}, nil)
	g, _ := newGate(t, agent, status, time.Minute)
	within := func(what string, call func() bool) {
		start := time.Now()
		if ok := call(); !ok || time.Since(start) >= 250*time.Millisecond {
			t.Errorf("%s: ok %t after %v, want ok within 250ms", what, ok, time.Since(start))
		}
	}
	refused := func() bool { _, err := g.ListContainers(ctx, "host_02"); return errors.Is(err, ErrHostOffline) }

	within("host_02 refused", refused)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("host_02's probe never reached the agent")
	}
	within("host_01 answered while host_02's probe hangs", func() bool {
		got, err := g.ListContainers(ctx, "host_01")
		return err == nil && len(got) == 1 && got[0] == want[0]
	})
	within("host_02 refused again", refused)
	close(release)
	g.Stop()
	if got := methods(agent.take()); !slices.Equal(got, []string{"host_info host_02", "containers.list host_01"}) {
		t.Errorf("agent calls %v, want one host_02 probe and host_01's request", got)
	}
}

// L1-M3-B14 T9 — the host reload's release: RetainHosts drops a removed host's episode, so its
// next offline refusal claims a fresh probe, while the kept host's claimed probe still holds for
// the interval (spec L1-M3-B14 AC4, D11; spec L1-M2-B07 R5).
func TestOfflineGateRetainHosts(t *testing.T) {
	ctx := context.Background()
	agent, status := &fakeAgent{}, &fakeStatus{}
	agent.script(agentScript{err: fmt.Errorf("natsclient: x: %w: %w", natsclient.ErrHostUnavailable, context.DeadlineExceeded)})
	status.script(map[string]agents.State{"host_01": {Status: agents.StatusOffline}, "host_02": {Status: agents.StatusOffline}}, nil)
	g, _ := newGate(t, agent, status, time.Minute) // the clock stays at t0
	var calls []string
	refuseBoth := func(probes int) {
		t.Helper()
		for _, h := range []string{"host_01", "host_02"} {
			if _, err := g.ListContainers(ctx, h); !errors.Is(err, ErrHostOffline) {
				t.Fatalf("%s: %v, want ErrHostOffline", h, err)
			}
		}
		eventually(t, "the claimed probes sent", func() bool { calls = append(calls, methods(agent.take())...); return len(calls) >= probes })
	}
	refuseBoth(2)
	if n := g.RetainHosts(func(id string) bool { return id != "host_02" }); n != 1 {
		t.Errorf("RetainHosts = %d, want host_02's one episode dropped", n)
	}
	refuseBoth(3)
	g.Stop()
	slices.Sort(calls[:2])
	if want := []string{"host_info host_01", "host_info host_02", "host_info host_02"}; !slices.Equal(append(calls, methods(agent.take())...), want) {
		t.Errorf("probes %v, want %v: a fresh one for the dropped host only", calls, want)
	}
}
