package history

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T10 (D-146, invariant 8; AC5) — the state source on an embedded JetStream holding the
// OBS_ARCHIVE_STATE bucket (KV direct gets on, as committed): a stored document decodes, an absent
// one is empty, a document naming another host is refused, and a closed connection is
// ErrStateUnavailable within stateReadTimeout.
func TestNATSState(t *testing.T) {
	srv := natstest.Start(t, natstest.Options(t))
	nc, err := nats.Connect(natstest.URL(srv, "nats"))
	if err != nil {
		t.Fatal(err)
	}
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := js.CreateKeyValue(t.Context(), natsjs.KeyValueConfig{Bucket: "OBS_ARCHIVE_STATE", History: 1})
	if err != nil {
		t.Fatal(err)
	}
	put := func(key string, st *messagingv1.ArchiveState) {
		data, err := proto.Marshal(st)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := kv.Put(t.Context(), key, data); err != nil {
			t.Fatal(err)
		}
	}
	put("host_a", &messagingv1.ArchiveState{SchemaVersion: 1, HostId: "host_a", Containers: []*messagingv1.ArchiveState_ContainerRecord{{ContainerId: cid(1), LastArchivedUnixNano: 7}}})
	put("host_b", &messagingv1.ArchiveState{SchemaVersion: 1, HostId: "host_a"})

	src := NewNATSState(nc)
	st, err := src.State(t.Context(), "host_a")
	if err != nil || st.GetHostId() != "host_a" || len(st.GetContainers()) != 1 || st.GetContainers()[0].GetLastArchivedUnixNano() != 7 {
		t.Errorf("present: %v, %v; want host_a's one record", st, err)
	}
	if st, err := src.State(t.Context(), "host_c"); err != nil || len(st.GetContainers()) != 0 {
		t.Errorf("absent: %v, %v; want an empty document", st, err)
	}
	if _, err := src.State(t.Context(), "host_b"); !errors.Is(err, ErrStateUnavailable) {
		t.Errorf("host_id ≠ key: %v, want ErrStateUnavailable", err)
	}
	nc.Close()
	start := time.Now()
	if _, err := src.State(t.Context(), "host_a"); !errors.Is(err, ErrStateUnavailable) || time.Since(start) > stateReadTimeout {
		t.Errorf("closed connection: %v after %v, want ErrStateUnavailable within %v", err, time.Since(start), stateReadTimeout)
	}
}
