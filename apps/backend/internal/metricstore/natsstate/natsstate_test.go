package natsstate

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T7 (L2-M2-B05 AC7, AC3; D27, invariant 8) — on an embedded JetStream holding OBS_METRICS_STATE
// (KV direct gets on, as committed): a stored document decodes, an absent one is empty and names
// the host, a document naming another host is refused, and a closed connection is
// ErrStateUnavailable within readTimeout.
func TestNATSMetricsState(t *testing.T) {
	srv := natstest.Start(t, natstest.Options(t))
	nc, err := nats.Connect(natstest.URL(srv, "nats"))
	if err != nil {
		t.Fatal(err)
	}
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := js.CreateKeyValue(t.Context(), natsjs.KeyValueConfig{Bucket: "OBS_METRICS_STATE", History: 1})
	if err != nil {
		t.Fatal(err)
	}
	put := func(key string, st *messagingv1.MetricsState) {
		data, err := proto.Marshal(st)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := kv.Put(t.Context(), key, data); err != nil {
			t.Fatal(err)
		}
	}
	put("host_a", &messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_a", ResolutionMs: 1000, RollupWatermarkUnixNano: 7,
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: "c1", LastSeenUnixNano: 5}}})
	put("host_b", &messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_a"})

	src := New(nc)
	st, err := src.MetricsState(t.Context(), "host_a")
	if err != nil || st.GetHostId() != "host_a" || st.GetRollupWatermarkUnixNano() != 7 || len(st.GetContainers()) != 1 {
		t.Errorf("present: %v, %v; want host_a's document", st, err)
	}
	if st, err := src.MetricsState(t.Context(), "host_c"); err != nil || st.GetHostId() != "host_c" || st.GetUpdatedUnixNano() != 0 {
		t.Errorf("absent: %v, %v; want an empty document naming host_c", st, err)
	}
	if _, err := src.MetricsState(t.Context(), "host_b"); !errors.Is(err, metricstore.ErrStateUnavailable) {
		t.Errorf("host_id ≠ key: %v, want ErrStateUnavailable", err)
	}
	nc.Close()
	start := time.Now()
	if _, err := src.MetricsState(t.Context(), "host_a"); !errors.Is(err, metricstore.ErrStateUnavailable) || time.Since(start) > readTimeout {
		t.Errorf("closed connection: %v after %v, want ErrStateUnavailable within %v", err, time.Since(start), readTimeout)
	}
}
