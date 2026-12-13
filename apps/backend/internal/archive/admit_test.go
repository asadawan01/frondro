package archive

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// U1 (AC3; invariant 8; card test 1) — every terminal admission case is terminated (it never
// redelivers), counted once under the subject's host and its reason, and never reaches a lane or
// the store. Only the one valid batch is written.
func TestAdmissionTerminatesAndCounts(t *testing.T) {
	h, store := newHarness(t, nil), newFakeStore()
	cfg := testConfig()
	cfg.AckWait = time.Second
	r := h.start(cfg, store, func(a *Archiver) { a.maxHosts = 1 })
	valid := entries(100, 3, stdout)
	h.send(batch("host_a", cid(9), valid))
	await(t, 5*time.Second, "the valid batch", func() bool { return r.settled("host_a") == 3 })

	subj := func(host, container string) string {
		s, err := subjects.ArchiveLogs(host, container)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	enc := func(b *messagingv1.ArchiveLogBatch) []byte {
		data, err := proto.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	good := func() *messagingv1.ArchiveLogBatch { return batch("host_a", cid(1), entries(500, 2, stdout)) }
	spoofHost, spoofContainer := good(), good()
	spoofHost.HostId, spoofContainer.ContainerId = "host_b", cid(2)
	both, noContainer, unspecified := good(), good(), good()
	both.RemovedUnixNano = 7
	noContainer.Container = nil
	unspecified.Entries[1].Stream = messagingv1.LogEntry_STREAM_UNSPECIFIED
	for _, c := range []struct {
		name, subject, host, reason string
		data                        []byte
	}{
		{"spoofed host", subj("host_a", cid(1)), "host_a", "host_mismatch", enc(spoofHost)},
		{"spoofed container", subj("host_a", cid(1)), "host_a", "container_mismatch", enc(spoofContainer)},
		{"not an archive subject", strings.TrimSuffix(subjects.ArchiveLogsAll, ">") + "host_a", "", "invalid_subject", enc(good())},
		{"undecodable", subj("host_a", cid(1)), "host_a", ReasonUndecodable, []byte{0xff, 0xff, 0xff}},
		{"entries and removed", subj("host_a", cid(1)), "host_a", ReasonMalformedBatch, enc(both)},
		{"neither", subj("host_a", cid(1)), "host_a", ReasonMalformedBatch, enc(marker("host_a", cid(1), 0))},
		{"entries without container", subj("host_a", cid(1)), "host_a", ReasonMalformedBatch, enc(noContainer)},
		{"unspecified stream", subj("host_a", cid(1)), "host_a", ReasonMalformedBatch, enc(unspecified)},
		{"beyond the host cap", subj("host_b", cid(1)), "host_b", ReasonHostLimit, enc(batch("host_b", cid(1), entries(500, 2, stdout)))},
	} {
		counter := r.m.RejectedTotal.With(c.host, c.reason)
		before := counter.Value()
		h.publishRaw(c.subject, c.data)
		await(t, 5*time.Second, c.name+" counted", func() bool { return counter.Value() == before+1 })
	}
	time.Sleep(cfg.AckWait + 500*time.Millisecond)
	if info := h.consumerInfo(); info.NumAckPending != 0 || info.NumRedelivered != 0 {
		t.Errorf("consumer: %d pending, %d redelivered; want every rejection terminated", info.NumAckPending, info.NumRedelivered)
	}
	if n := store.postedCount(); n != 3 {
		t.Errorf("%d lines posted; want only the valid batch's 3", n)
	}
	if n := r.m.RejectedTotal.With("host_a", ReasonMalformedBatch).Value(); n != 4 {
		t.Errorf("malformed_batch counted %d times; want 4", n)
	}
}

// U11 (AC7; D5) — five batches expire from OBS_ARCHIVE while the archiver is down: on start they
// are counted exactly, and each stream with stored rows gets one gap row at (mark.T, stream,
// MaxUint32) before its next line; a stream with no stored row gets none.
func TestExpiredBatchesAreCountedAndMarked(t *testing.T) {
	h, store := newHarness(t, nil), newFakeStore()
	stored := map[int]int64{1: 1000, 2: 2000}
	for c, ts := range stored {
		_ = store.Write(context.Background(), []logstore.Row{entryRow("host_a", cid(c), &messagingv1.ArchiveContainer{},
			&messagingv1.ArchiveLogEntry{TimestampUnixNano: ts, Stream: stdout, Data: []byte("stored")})})
	}
	first := h.start(testConfig(), store, nil) // creates the durable at Delivered.Stream 0
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := first.a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	setMaxAge := func(d time.Duration) {
		cfg := committedStream(t, StreamArchive)
		cfg.MaxAge, cfg.Duplicates = d, min(cfg.Duplicates, d)
		if _, err := h.js.UpdateStream(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	setMaxAge(time.Second)
	for i := range 5 {
		h.send(batch("host_a", cid(1+i%2), entries(int64(5000+i*10), 2, stdout)))
	}
	await(t, 10*time.Second, "the five to expire", func() bool {
		s, err := h.js.Stream(ctx, StreamArchive)
		return err == nil && s.CachedInfo().State.Msgs == 0 && s.CachedInfo().State.FirstSeq == 6
	})
	setMaxAge(168 * time.Hour)
	next := map[int][]*messagingv1.ArchiveLogEntry{}
	for c := 1; c <= 3; c++ {
		next[c] = entries(int64(9000+c*100), 2, stdout)
		h.send(batch("host_a", cid(c), next[c]))
	}
	r := h.start(testConfig(), store, nil)
	await(t, 10*time.Second, "the new batches", func() bool { return r.settled("host_a") == 6 })
	if n := r.m.ExpiredUnarchivedTotal.Value(); n != 5 {
		t.Errorf("archive_expired_unarchived_total = %d; want 5", n)
	}
	for c := 1; c <= 3; c++ {
		got := store.postedKeys("host_a", markKey{cid(c), "stdout"})
		want := keysOf(next[c])
		if ts, ok := stored[c]; ok {
			gap := logstore.Key{TimeUnixNano: ts, Stream: "stdout", Ord: logstore.OrdOf(math.MaxUint32, 0)}
			want = append([]logstore.Key{{TimeUnixNano: ts, Stream: "stdout"}, gap}, want...)
			if store.kinds[gap] != "gap" {
				t.Errorf("container %d: the row at %+v is not a gap row", c, gap)
			}
		}
		exactlyOnceInOrder(t, "container "+cid(c)[63:], got, want)
	}
}
