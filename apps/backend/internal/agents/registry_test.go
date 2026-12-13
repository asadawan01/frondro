package agents

import (
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// base is the fake receive clock's origin for the unit cases.
var base = time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)

// T2 — the clock offset is recv − sent_at only when sent_at > 0, so an unset agent clock is
// never an epoch-sized skew (D9); identity strings are cut to 64 bytes of valid UTF-8 even when
// the cut lands inside a rune (D6).
func TestObserveClockOffsetAndClamp(t *testing.T) {
	for _, r := range []struct {
		name   string
		sent   int64
		offset time.Duration
		known  bool
	}{
		{"agent_behind_1.5s", base.Add(-1500 * time.Millisecond).UnixNano(), 1500 * time.Millisecond, true},
		{"agent_ahead_2s", base.Add(2 * time.Second).UnixNano(), -2 * time.Second, true},
		{"sent_at_unset", 0, 0, false},
		{"sent_at_negative", -1, 0, false},
	} {
		t.Run(r.name, func(t *testing.T) {
			obs := NewRegistry().observe("host_01", &messagingv1.AgentHeartbeat{HostId: "host_01", SentAtUnixNano: r.sent}, base)
			got := obs.rec
			if got.ClockOffset != r.offset || got.ClockOffsetKnown != r.known {
				t.Errorf("offset %v known %t, want %v %t", got.ClockOffset, got.ClockOffsetKnown, r.offset, r.known)
			}
			if r.known != !got.SentAt.IsZero() || (r.known && got.SentAt.UnixNano() != r.sent) {
				t.Errorf("SentAt %v for sent_at %d, want it set exactly when the offset is known", got.SentAt, r.sent)
			}
		})
	}

	// "é" is two bytes; 63 ASCII bytes put it across the 64-byte cut.
	straddle := strings.Repeat("s", 63) + "é" + "tail"
	rec := NewRegistry().observe("host_01", &messagingv1.AgentHeartbeat{
		HostId: "host_01", AgentId: strings.Repeat("a", 65), AgentVersion: strings.Repeat("v", 200), SessionId: straddle,
	}, base).rec
	for field, v := range map[string]string{"agent_id": rec.AgentID, "agent_version": rec.AgentVersion, "session_id": rec.SessionID} {
		if len(v) > maxIdentityBytes || !utf8.ValidString(v) {
			t.Errorf("%s stored as %d bytes (valid UTF-8 %t), want ≤ %d valid", field, len(v), utf8.ValidString(v), maxIdentityBytes)
		}
	}
	if rec.SessionID != strings.Repeat("s", 63) {
		t.Errorf("session_id %q, want the 63 bytes before the split rune", rec.SessionID)
	}
}

// T7 (L1-M9-W21 D1) — archive_collector is kept with Reported set; a heartbeat without it (an
// agent older than field 14) reads Reported false, never as zero gauges reported.
func TestObserveArchiveCollector(t *testing.T) {
	arc := &messagingv1.AgentHeartbeat_ArchiveCollector{MaxContainers: 64, Following: 3, Backfilling: 1, Drained: 2, OverCap: 5}
	got := NewRegistry().observe("host_01", &messagingv1.AgentHeartbeat{HostId: "host_01", ArchiveCollector: arc}, base).rec.Archive
	if want := (ArchiveCollector{Reported: true, MaxContainers: 64, Following: 3, Backfilling: 1, Drained: 2, OverCap: 5}); got != want {
		t.Errorf("Archive = %+v, want %+v", got, want)
	}
	if old := NewRegistry().observe("host_01", &messagingv1.AgentHeartbeat{HostId: "host_01"}, base).rec.Archive; old != (ArchiveCollector{}) {
		t.Errorf("Archive without the field = %+v, want the zero value (Reported false)", old)
	}
}

// T15 (L2-M2-B05 AC5; D7e) — metrics_publisher is kept with Reported set; a heartbeat without it
// (an agent older than field 15) reads Reported false, never as an off publisher.
func TestObserveMetricsPublisher(t *testing.T) {
	mp := &messagingv1.AgentHeartbeat_MetricsPublisher{ResolutionMs: 1000, BatchesPublishedTotal: 10, BatchesDroppedTotal: 2, BufferedBytes: 4096}
	got := NewRegistry().observe("host_01", &messagingv1.AgentHeartbeat{HostId: "host_01", MetricsPublisher: mp}, base).rec.Metrics
	if want := (MetricsPublisher{Reported: true, ResolutionMs: 1000, BatchesPublishedTotal: 10, BatchesDroppedTotal: 2, BufferedBytes: 4096}); got != want {
		t.Errorf("Metrics = %+v, want %+v", got, want)
	}
	if old := NewRegistry().observe("host_01", &messagingv1.AgentHeartbeat{HostId: "host_01"}, base).rec.Metrics; old != (MetricsPublisher{}) {
		t.Errorf("Metrics without the field = %+v, want the zero value (Reported false)", old)
	}
}

// T3 — "newest" is receive order, never sent_at (D7), and the session history keeps first/last
// receive and a count per session, newest LastReceivedAt first, evicting the oldest
// LastReceivedAt — not the oldest FirstReceivedAt — at the cap (D8). A is first seen earliest
// but touched again after B, so the fifth distinct session evicts B.
func TestObserveNewestByReceiveOrderAndSessionHistory(t *testing.T) {
	r := NewRegistry()
	steps := []struct {
		session      string
		sentAt       time.Duration // relative to base
		first        bool
		changed      bool
		prevSession  string
		wantSessions []string
	}{
		{"A", 10 * time.Second, true, false, "", []string{"A"}},
		{"A", 5 * time.Second, false, false, "A", []string{"A"}}, // older sent_at, later receive: still wins
		{"B", 20 * time.Second, false, true, "A", []string{"B", "A"}},
		{"A", 30 * time.Second, false, true, "B", []string{"A", "B"}},
		{"C", 40 * time.Second, false, true, "A", []string{"C", "A", "B"}},
		{"D", 50 * time.Second, false, true, "C", []string{"D", "C", "A", "B"}},
		{"E", 60 * time.Second, false, true, "D", []string{"E", "D", "C", "A"}},
	}
	recvAt := func(i int) time.Time { return base.Add(time.Duration(i+1) * time.Minute) }
	for i, s := range steps {
		obs := r.observe("host_01", &messagingv1.AgentHeartbeat{
			HostId: "host_01", SessionId: s.session, SentAtUnixNano: base.Add(s.sentAt).UnixNano(), ActiveLogStreams: uint32(i),
		}, recvAt(i))
		if obs.first != s.first || obs.sessionChanged != s.changed || (!s.first && obs.prevSession != s.prevSession) {
			t.Errorf("step %d (%s): first %t changed %t prev %q, want %t %t %q",
				i+1, s.session, obs.first, obs.sessionChanged, obs.prevSession, s.first, s.changed, s.prevSession)
		}
		got, _ := r.Get("host_01")
		var ids []string
		for _, sess := range got.Sessions {
			ids = append(ids, sess.ID)
		}
		if strings.Join(ids, ",") != strings.Join(s.wantSessions, ",") {
			t.Errorf("step %d (%s): sessions %v, want %v", i+1, s.session, ids, s.wantSessions)
		}
		if got.SessionID != s.session || !got.ReceivedAt.Equal(recvAt(i)) || got.ActiveLogStreams != uint32(i) ||
			got.SentAt.UnixNano() != base.Add(s.sentAt).UnixNano() {
			t.Errorf("step %d: latest is session %q received %v streams %d sent %v, want this step's heartbeat",
				i+1, got.SessionID, got.ReceivedAt, got.ActiveLogStreams, got.SentAt)
		}
	}

	got, _ := r.Get("host_01")
	a := got.Sessions[3]
	if a.ID != "A" || !a.FirstReceivedAt.Equal(recvAt(0)) || !a.LastReceivedAt.Equal(recvAt(3)) || a.Heartbeats != 3 {
		t.Errorf("session A = %+v, want first %v, last %v, 3 heartbeats", a, recvAt(0), recvAt(3))
	}
	if _, ok := r.Get("host_02"); ok {
		t.Error("Get(host_02) found a record for a host that sent nothing")
	}
}

// L1-M2-B05 T4 — "rising" is per session (D5): a session's first total is its baseline, a
// higher total on the same session is a rise at its receive time, an equal or lower one is not.
// Under a duplicate (host_02) the latest field flips 7/0/7/1, yet only B's own 0→1 rises (B04 R4).
func TestSessionPublishErrorsRise(t *testing.T) {
	r := NewRegistry()
	for i, s := range []struct {
		host, session string
		total         uint64
		wantRoseAt    int // step whose receive time RoseAt must hold; -1 = zero
	}{
		{host1, "A", 5, -1}, // baseline
		{host1, "A", 7, 1},  // 5→7 rises
		{host1, "A", 7, 1},  // unchanged
		{host1, "A", 2, 1},  // lower: a new baseline, not a rise
		{host2, "A", 7, -1},
		{host2, "B", 0, -1},
		{host2, "A", 7, -1}, // the latest field went 0→7, but A's own total did not move
		{host2, "B", 1, 7},  // B's own 0→1
	} {
		recv := base.Add(time.Duration(i) * time.Second)
		r.observe(s.host, &messagingv1.AgentHeartbeat{HostId: s.host, SessionId: s.session, JetstreamPublishErrorsTotal: s.total}, recv)
		rec, _ := r.Get(s.host)
		got := rec.Sessions[0]
		want := time.Time{}
		if s.wantRoseAt >= 0 {
			want = base.Add(time.Duration(s.wantRoseAt) * time.Second)
		}
		if got.ID != s.session || got.PublishErrorsTotal != s.total || !got.PublishErrorsRoseAt.Equal(want) {
			t.Errorf("step %d (%s/%s total %d): session %s total %d rose at %v, want total %d rose at %v",
				i, s.host, s.session, s.total, got.ID, got.PublishErrorsTotal, got.PublishErrorsRoseAt, s.total, want)
		}
	}
	if rec, _ := r.Get(host2); !rec.Sessions[1].PublishErrorsRoseAt.IsZero() {
		t.Errorf("host_02 session %s rose at %v, want never", rec.Sessions[1].ID, rec.Sessions[1].PublishErrorsRoseAt)
	}
}

// T10 — reads are deep copies (D20): mutating what Get and Snapshot return leaves the registry
// unchanged. Readers racing the one writer always see a record whose latest fields and newest
// session agree; run under -race this also proves the lock covers every shared field.
func TestRegistryReadsAreCopies(t *testing.T) {
	r := NewRegistry()
	for _, h := range []string{"host_02", "host_01"} {
		r.observe(h, &messagingv1.AgentHeartbeat{HostId: h, SessionId: "s-" + h}, base)
	}
	got, _ := r.Get("host_01")
	got.Sessions[0].ID, got.Sessions[0].Heartbeats = "mutated", 99
	snap := r.Snapshot()
	if len(snap) != 2 || snap[0].HostID != "host_01" || snap[1].HostID != "host_02" {
		t.Fatalf("Snapshot hosts %v, want host_01 then host_02", snap)
	}
	snap[1].Sessions[0].ID = "mutated"
	if again, _ := r.Get("host_01"); again.Sessions[0].ID != "s-host_01" || again.Sessions[0].Heartbeats != 1 {
		t.Errorf("host_01 sessions %+v after mutating a Get copy, want the registry's own", again.Sessions)
	}
	if again, _ := r.Get("host_02"); again.Sessions[0].ID != "s-host_02" {
		t.Errorf("host_02 sessions %+v after mutating a Snapshot copy, want the registry's own", again.Sessions)
	}

	const writes = 2000
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range writes {
			session := []string{"x", "y", "z", "w", "v"}[i%5]
			r.observe("host_01", &messagingv1.AgentHeartbeat{HostId: "host_01", SessionId: session}, base.Add(time.Duration(i)*time.Millisecond))
		}
	}()
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range writes / 4 {
				for _, rec := range append(r.Snapshot(), func() Liveness { l, _ := r.Get("host_01"); return l }()) {
					if s := rec.Sessions; len(s) == 0 || len(s) > maxSessionsPerHost || s[0].ID != rec.SessionID ||
						!s[0].LastReceivedAt.Equal(rec.ReceivedAt) {
						t.Errorf("torn read of %s: latest %q at %v, sessions %+v", rec.HostID, rec.SessionID, rec.ReceivedAt, s)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}

// L1-M3-B14 T7 — the host reload's release: RetainHosts drops the record of a host keep refuses
// and leaves the other's, so a re-added host starts from no record (spec L1-M3-B14 AC3, D9).
func TestRegistryRetainHosts(t *testing.T) {
	r := NewRegistry()
	for _, h := range []string{"host_01", "host_02"} {
		r.observe(h, &messagingv1.AgentHeartbeat{HostId: h, SessionId: "s-" + h}, base)
	}
	n := r.RetainHosts(func(id string) bool { return id != "host_02" })
	_, gone := r.Get("host_02")
	if kept, ok := r.Get("host_01"); n != 1 || gone || !ok || kept.SessionID != "s-host_01" {
		t.Errorf("RetainHosts = %d, host_02 present %t, host_01 %+v (present %t); want 1, false and host_01 intact", n, gone, kept, ok)
	}
}
