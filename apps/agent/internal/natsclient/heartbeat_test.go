package natsclient

import (
	"context"
	"math"
	"regexp"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
)

// T3 — the heartbeat carries the proto fill table: identity echoed, a per-process session,
// UNSPECIFIED until A02's probe, and the counters mirrored and clamped (AC3; P03 H1).
func TestHeartbeatMessage(t *testing.T) {
	now := time.Unix(1_700_000_000, 123)
	connected := func() messagingv1.DockerConnectivity {
		return messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED
	}
	// statsStreams is MVP-M3-A12's seam: active_stats_streams comes from a registry accessor,
	// not from a metric, and a stack with no stats pipeline leaves it nil and reports 0 (D5).
	// wantLeases/wantPubErrs are MVP-M3-X06 D1's fields 12 and 13: the two §3.7 metrics
	// that had no observation path outside the agent process now ride this message.
	// collector is L1-M9-W21 D1's field 14: carried when wired, unset (an older agent) when not.
	// publisher is L2-M1-A01 D8's field 15 (T7): carried as given, set even when all zeros (the
	// off host), unset only when nothing is wired (an older agent).
	arc := &messagingv1.AgentHeartbeat_ArchiveCollector{MaxContainers: 64, Following: 3, Backfilling: 1, Drained: 2, OverCap: 5}
	mp := &messagingv1.AgentHeartbeat_MetricsPublisher{ResolutionMs: 1000, BatchesPublishedTotal: 3, BatchesDroppedTotal: 1, BufferedBytes: 4096}
	rows := []struct {
		name               string
		setup              func(*metrics.Agent)
		probe              func() messagingv1.DockerConnectivity
		statsStreams       func() uint32
		collector          func() *messagingv1.AgentHeartbeat_ArchiveCollector
		publisher          func() *messagingv1.AgentHeartbeat_MetricsPublisher
		wantPublisher      *messagingv1.AgentHeartbeat_MetricsPublisher // nil = unset
		wantActive         uint32
		wantStats          uint32
		wantLeases         uint32
		wantDropped, wantQ uint64
		wantPubErrs        uint64
		wantConnectivity   messagingv1.DockerConnectivity
	}{
		{name: "fresh_metrics_nil_probe_and_no_stats_seam",
			setup:            func(*metrics.Agent) {},
			wantConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED},
		{name: "metrics_probe_and_stats_accessor_mirrored", setup: func(m *metrics.Agent) {
			m.ActiveDockerLogStreams.Set(3)
			m.ActiveStreamLeases.Set(4)
			m.LogEntriesDroppedTotal.Add(5)
			m.QueueOverflowTotal.Add(7)
			m.JetStreamPublishErrorsTotal.Add(11)
		}, probe: connected, statsStreams: func() uint32 { return 2 },
			wantActive: 3, wantStats: 2, wantLeases: 4, wantDropped: 5, wantQ: 7, wantPubErrs: 11,
			wantConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED},
		{name: "negative_gauge_clamps_to_zero", setup: func(m *metrics.Agent) {
			m.ActiveDockerLogStreams.Set(-1)
			m.ActiveStreamLeases.Set(-1)
		}, wantConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED},
		{name: "huge_gauge_clamps_to_max_uint32", setup: func(m *metrics.Agent) {
			m.ActiveDockerLogStreams.Set(math.MaxUint32 + 1)
			m.ActiveStreamLeases.Set(math.MaxUint32 + 1)
		}, wantActive: math.MaxUint32, wantLeases: math.MaxUint32,
			wantConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED},
		{name: "archive_collector_carried", setup: func(*metrics.Agent) {},
			collector:        func() *messagingv1.AgentHeartbeat_ArchiveCollector { return arc },
			wantConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED},
		{name: "metrics_publisher_carried", setup: func(*metrics.Agent) {},
			publisher:        func() *messagingv1.AgentHeartbeat_MetricsPublisher { return mp },
			wantPublisher:    mp,
			wantConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED},
		{name: "metrics_publisher_off_is_set_with_zeros", setup: func(*metrics.Agent) {},
			publisher: func() *messagingv1.AgentHeartbeat_MetricsPublisher {
				return &messagingv1.AgentHeartbeat_MetricsPublisher{}
			},
			wantPublisher:    &messagingv1.AgentHeartbeat_MetricsPublisher{},
			wantConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED},
	}
	session := regexp.MustCompile(`^[0-9a-f]{32}$`)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			m := metrics.NewAgent()
			r.setup(m)
			h, err := NewHeartbeat(&Client{}, HeartbeatConfig{
				HostID: testHost, AgentID: "agent-01", AgentVersion: "v1.2.3", Interval: time.Second,
				Metrics: m, Connectivity: r.probe, Now: func() time.Time { return now },
				ActiveStatsStreams: r.statsStreams, ArchiveCollector: r.collector, MetricsPublisher: r.publisher,
			})
			if err != nil {
				t.Fatalf("NewHeartbeat: %v", err)
			}
			msg := h.Message()
			if msg.GetSchemaVersion() != 1 || msg.GetHostId() != testHost || msg.GetAgentId() != "agent-01" ||
				msg.GetAgentVersion() != "v1.2.3" || msg.GetSessionId() != h.SessionID() ||
				msg.GetSentAtUnixNano() != now.UnixNano() {
				t.Errorf("identity fields wrong: %v", msg)
			}
			if !session.MatchString(msg.GetSessionId()) {
				t.Errorf("session_id %q, want 32 lower-case hex characters", msg.GetSessionId())
			}
			if msg.GetDockerConnectivity() != r.wantConnectivity || msg.GetActiveLogStreams() != r.wantActive ||
				msg.GetActiveStatsStreams() != r.wantStats || msg.GetLogEntriesDroppedTotal() != r.wantDropped ||
				msg.GetQueueOverflowTotal() != r.wantQ || msg.GetActiveStreamLeases() != r.wantLeases ||
				msg.GetJetstreamPublishErrorsTotal() != r.wantPubErrs {
				t.Errorf("state fields wrong: %v", msg)
			}
			if got := msg.GetArchiveCollector(); (r.collector == nil && got != nil) || (r.collector != nil && !proto.Equal(got, arc)) {
				t.Errorf("archive_collector = %v, want %v when wired, unset otherwise", got, r.collector != nil)
			}
			if got := msg.GetMetricsPublisher(); (got == nil) != (r.wantPublisher == nil) || !proto.Equal(got, r.wantPublisher) {
				t.Errorf("metrics_publisher = %v (set %v), want %v (set %v)", got, got != nil, r.wantPublisher, r.wantPublisher != nil)
			}
			wire, err := proto.Marshal(msg)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			var back messagingv1.AgentHeartbeat
			if err := proto.Unmarshal(wire, &back); err != nil || !proto.Equal(msg, &back) {
				t.Errorf("round trip failed (%v): %v != %v", err, msg, &back)
			}
		})
	}

	a := newTestHeartbeat(t, &Client{}, testHost, time.Second, nil)
	b := newTestHeartbeat(t, &Client{}, testHost, time.Second, nil)
	if a.SessionID() == b.SessionID() {
		t.Errorf("two heartbeats share session_id %q; it must be fresh per process start", a.SessionID())
	}
}

// T4 — the first heartbeat goes out when Run starts, then one per interval on the
// constructor's subject with one session; after cancel nothing more is produced (AC1, AC3).
func TestHeartbeatRunCadenceAndStop(t *testing.T) {
	s := startServer(t, agentIDs(t), -1)
	subject := heartbeatSubject(t, testHost)
	c := connectAgent(t, s.ClientURL(), testHost, s.creds(agentUser), nil)
	eventually(t, 2*time.Second, "Connected()", c.Connected)
	_, ch := observe(t, s, subject)
	h := newTestHeartbeat(t, c, testHost, 300*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- h.Run(ctx) }()

	var prev int64
	for i, within := range []time.Duration{200 * time.Millisecond, time.Second, time.Second, time.Second} {
		select {
		case m := <-ch:
			if m.Subject != subject {
				t.Errorf("heartbeat on %q, want %q", m.Subject, subject)
			}
			var hb messagingv1.AgentHeartbeat
			if err := proto.Unmarshal(m.Data, &hb); err != nil {
				t.Fatalf("heartbeat %d does not decode: %v", i, err)
			}
			if hb.GetSessionId() != h.SessionID() {
				t.Errorf("heartbeat %d session_id %q, want %q", i, hb.GetSessionId(), h.SessionID())
			}
			if i > 0 {
				if gap := time.Duration(hb.GetSentAtUnixNano() - prev); gap < 150*time.Millisecond || gap > 600*time.Millisecond {
					t.Errorf("heartbeat %d came %v after the previous one, want ~300ms", i, gap)
				}
			}
			prev = hb.GetSentAtUnixNano()
		case <-time.After(within):
			t.Fatalf("heartbeat %d not received within %v (started %v ago)", i, within, time.Since(start))
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return within 1s of cancel")
	}
	stoppedAt := time.Now().UnixNano()
	deadline := time.After(900 * time.Millisecond)
	for {
		select {
		case m := <-ch:
			var hb messagingv1.AgentHeartbeat
			if proto.Unmarshal(m.Data, &hb) == nil && hb.GetSentAtUnixNano() > stoppedAt {
				t.Errorf("heartbeat sent %v after Run returned", time.Duration(hb.GetSentAtUnixNano()-stoppedAt))
			}
		case <-deadline:
			return
		}
	}
}
