package centrifugo

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// T-G (guard half) — what the Core NATS handler does with a sample. A complete one publishes
// the §40 envelope to stats:<host>:<container>; one whose identity is missing is dropped with
// no publish and no error, because a malformed id would land the payload in an unintended
// Centrifugo namespace and nothing downstream can repair it (spec AC1, AC2, D10). The identity
// is src's, the subject's, since L1-M1-B02 D3/D5.
func TestStatsHandler(t *testing.T) {
	for _, tc := range []struct {
		name                string
		hostID, containerID string
		wantPublish         bool
	}{
		{"publishes_a_complete_sample", testHostID, testContainerID, true},
		{"empty_host_id_is_dropped", "", testContainerID, false},
		{"empty_container_id_is_dropped", testHostID, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPublishServer(t)
			src := subjects.Telemetry{Kind: subjects.KindStats, HostID: tc.hostID, ContainerID: tc.containerID}
			sample := &messagingv1.ContainerStats{
				SchemaVersion: 1, HostId: testHostID, ContainerId: testContainerID,
				TimestampUnixNano: time.Date(2026, 9, 7, 6, 50, 19, 250_000_000, time.UTC).UnixNano(),
				CpuPercent:        rate(0.33), MemoryUsedBytes: 59653365, MemoryLimitBytes: 4080218931,
				NetworkRxBytesTotal: 81_920_000, MemoryPercent: 1.46, OnlineCpus: 8,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := NewStatsHandler(srv.client("ok", testKey), nil)(ctx, src, sample); err != nil {
				t.Fatalf("handler: %v", err)
			}
			if !tc.wantPublish {
				if srv.count() != 0 {
					t.Fatalf("%d publishes for a sample with no identity, want none", srv.count())
				}
				return
			}
			call := srv.last(t)
			if want := StatsChannel(tc.hostID, tc.containerID); call.channel != want {
				t.Errorf("channel %q, want %q", call.channel, want)
			}
			want, err := json.Marshal(StatsEnvelope(sample))
			if err != nil {
				t.Fatalf("marshalling the envelope: %v", err)
			}
			if string(call.data) != string(want) {
				t.Errorf("data = %s, want the §40 envelope verbatim %s", call.data, want)
			}
		})
	}
}
