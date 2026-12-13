package natsclient

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/packages/subjects"
)

// L2-M1-A01 T6 — the metrics transport over the committed agent grants (archive_test.go's TLS
// operator fixture): a batch is stored once on this host's own subject with its Nats-Msg-Id, an
// identical re-publish is a duplicate PubAck that still counts as success, a msg id for another
// host or not "<host>.<digits>" and empty data are refused before anything is sent, a missing
// stream is an error, and a done ctx returns its own error (AC6, D12; invariants 6, 7, 8).
func TestMetricsPublisherPublishesOwnHostOnly(t *testing.T) {
	n := newArchiveNATS(t)
	_, js := n.admin(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	st, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "OBS_METRICS", Subjects: []string{subjects.MetricsStatsAll}, Storage: jetstream.FileStorage,
		Discard: jetstream.DiscardOld, Duplicates: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("creating OBS_METRICS: %v", err)
	}
	pub, err := NewMetricsPublisher(n.agent(t, &syncBuffer{}), testHost)
	if err != nil {
		t.Fatalf("NewMetricsPublisher: %v", err)
	}
	stored := func() uint64 {
		t.Helper()
		info, err := st.Info(ctx)
		if err != nil {
			t.Fatalf("stream info: %v", err)
		}
		return info.State.Msgs
	}
	data, id := []byte{0x08, 0x01}, testHost+".5"

	for i := range 2 { // the second is the duplicate
		if err := pub.Publish(ctx, data, id); err != nil {
			t.Fatalf("publish %d: %v", i+1, err)
		}
	}
	if n := stored(); n != 1 {
		t.Fatalf("OBS_METRICS holds %d messages after a publish and its duplicate, want 1", n)
	}
	own, _ := subjects.MetricsStats(testHost)
	msg, err := st.GetLastMsgForSubject(ctx, own)
	if err != nil || msg.Header.Get(jetstream.MsgIDHeader) != id {
		t.Fatalf("last message on %s: %v, Nats-Msg-Id %q; want %q", own, err, msg.Header.Get(jetstream.MsgIDHeader), id)
	}

	for _, bad := range []struct {
		data []byte
		id   string
	}{{data, "host_02.5"}, {data, testHost + "."}, {data, testHost + ".x"}, {data, ""}, {nil, id}} {
		if err := pub.Publish(ctx, bad.data, bad.id); !errors.Is(err, ErrBatchMismatch) {
			t.Errorf("Publish(%d bytes, %q) = %v, want ErrBatchMismatch", len(bad.data), bad.id, err)
		}
	}
	if n := stored(); n != 1 {
		t.Errorf("a refused publish stored something: %d messages", n)
	}

	done, stop := context.WithCancel(ctx)
	stop()
	if err := pub.Publish(done, data, testHost+".6"); !errors.Is(err, context.Canceled) {
		t.Errorf("Publish on a done ctx = %v, want context.Canceled", err)
	}
	if err := js.DeleteStream(ctx, "OBS_METRICS"); err != nil {
		t.Fatalf("deleting OBS_METRICS: %v", err)
	}
	if err := pub.Publish(ctx, data, testHost+".7"); err == nil || errors.Is(err, ErrBatchMismatch) {
		t.Errorf("Publish with no stream = %v, want a transport error", err)
	}
}
