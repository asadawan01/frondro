package natsclient

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Both cases run against an in-process nats-server with the agent's real grants. They test
// the two halves of invariant 6 for this path: a stats sample *does* arrive over Core NATS on
// the subject packages/subjects builds, and it *never* lands in a JetStream stream.

// sample is one already-derived ContainerStats, with cpu_percent absent and the rx rate
// present and zero — the two directions of presence the wire has to preserve.
func sample(ts int64) *messagingv1.ContainerStats {
	zero := 0.0
	return &messagingv1.ContainerStats{
		SchemaVersion: 1, HostId: testHost, ContainerId: testContainer,
		TimestampUnixNano: ts, MemoryUsedBytes: 512, MemoryLimitBytes: 2048,
		MemoryPercent: 25, OnlineCpus: 2, NetworkRxBytesPerSecond: &zero,
	}
}

func statsPublisher(t *testing.T, s *authServer, log *slog.Logger) (*StatsPublisher, *Client) {
	t.Helper()
	c := connectAgent(t, s.ClientURL(), testHost, s.creds(agentUser), nil)
	eventually(t, 2*time.Second, "Connected()", c.Connected)
	p, err := NewStatsPublisher(c, StatsPublisherConfig{HostID: testHost, ContainerID: testContainer, Logger: log})
	if err != nil {
		t.Fatalf("NewStatsPublisher: %v", err)
	}
	return p, c
}

// T22 — the sample goes out on Core NATS, on exactly the subject the constructor builds, and
// the proto's presence bits survive the round trip: an unset cpu_percent comes back nil
// rather than 0, and a rate that really is 0 comes back present (AC1, AC4). A16 T4: under a
// root-like logger its line carries host_id and container_id once each (MVP-M6-A16 AC2).
func TestStatsPublisherPublishesOnCoreNATS(t *testing.T) {
	s := startServer(t, agentIDs(t), -1)
	_, ch := observe(t, s, subjects.TelemetryStatsAll)
	logs := &syncBuffer{}
	p, c := statsPublisher(t, s, logging.New(logs, slog.LevelDebug).With(logging.HostID(testHost)))

	if err := p.Publish(context.Background(), sample(1758024000000000000)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var published string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `"msg":"container stats published"`) {
			published = line
		}
	}
	if strings.Count(published, `"host_id":`) != 1 || !strings.Contains(published, `"host_id":"`+testHost+`"`) ||
		strings.Count(published, `"container_id":`) != 1 {
		t.Errorf("the published line must carry host_id %s and container_id once each\n%s", testHost, logs)
	}
	wantSubject, err := subjects.TelemetryStats(testHost, testContainer)
	if err != nil {
		t.Fatalf("building the expected subject: %v", err)
	}

	select {
	case m := <-ch:
		if m.Subject != wantSubject {
			t.Errorf("published on %q, want %q", m.Subject, wantSubject)
		}
		var got messagingv1.ContainerStats
		if err := proto.Unmarshal(m.Data, &got); err != nil {
			t.Fatalf("the payload does not decode as ContainerStats: %v", err)
		}
		if got.CpuPercent != nil {
			t.Errorf("cpu_percent came back %v, want nil — an underivable rate is unset, never 0", *got.CpuPercent)
		}
		if got.NetworkRxBytesPerSecond == nil || *got.NetworkRxBytesPerSecond != 0 {
			t.Errorf("network_rx_bytes_per_second = %v, want a present 0", got.NetworkRxBytesPerSecond)
		}
		if !proto.Equal(&got, sample(1758024000000000000)) {
			t.Errorf("received %v, want the sample as published", &got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no stats sample within 2 s")
	}
	assertNoFatal(t, c)
}

// T23 — the other half of the Done when clause: no stats message is ever published to a
// JetStream subject. The server here holds both OBS_LOGS and OBS_EVENTS, the agent may
// publish stats, and after several samples both streams still hold nothing — the stats
// subject matches no JetStream filter and the publisher never touches a JetStream context
// (AC1, AC3; invariant 6).
func TestStatsNeverReachesJetStream(t *testing.T) {
	s := startAgentJetStream(t, nil, -1, t.TempDir())
	logs := createLogsStream(t, s)
	events := createEventsStream(t, s)
	p, c := statsPublisher(t, s, nil)

	for i := 0; i < 5; i++ {
		if err := p.Publish(context.Background(), sample(int64(i+1))); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	if err := c.nc.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if n := streamMsgs(t, logs); n != 0 {
		t.Errorf("%s holds %d messages after 5 stats samples, want 0", streamLogs, n)
	}
	if n := streamMsgs(t, events); n != 0 {
		t.Errorf("%s holds %d messages after 5 stats samples, want 0", streamEvents, n)
	}
	assertNoFatal(t, c)
}
