package metrics

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// Every case runs in a testing/synctest bubble and drives the publisher through its Observer
// methods, so the flusher, the sender and every retry run on the bubble's fake clock and nothing
// sleeps. The bubble's clock starts in 2000 while daemon times are dT0 (2026): a window closes on
// clock differences only (spec D4, §7 F5).

const host = "host_01"

var dT0 = time.Date(2026, 10, 18, 10, 0, 0, 0, time.UTC) // the daemon's clock; a whole hour, so 2 s-aligned

func cid(n int) string { return fmt.Sprintf("%064x", n) }

func at(i int) int64 { return dT0.Add(time.Duration(i) * time.Second).UnixNano() }

// st is one admitted sample at daemon second i, every recorded field distinct per i.
func st(id string, i int) *messagingv1.ContainerStats {
	n := uint64(max(i, 0))
	return &messagingv1.ContainerStats{
		SchemaVersion: 1, HostId: host, ContainerId: id, TimestampUnixNano: at(i),
		CpuUsageNanosecondsTotal: 1e9 + n, NetworkRxBytesTotal: 1000 + n, NetworkTxBytesTotal: 500 + n,
		MemoryUsedBytes: 100 + n, MemoryLimitBytes: 1 << 30, OnlineCpus: 2,
	}
}

func elapse(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

type fakeEngine struct {
	mu     sync.Mutex
	calls  map[string]int
	fail   map[string]int // the next n inspects of an id fail; -1 = every one
	idents map[string]*messagingv1.ContainerMetrics_Identity
}

func (e *fakeEngine) ContainerIdentity(_ context.Context, id string) (*messagingv1.ContainerMetrics_Identity, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls[id]++
	if n := e.fail[id]; n != 0 {
		if n > 0 {
			e.fail[id]--
		}
		return nil, errors.New("inspect failed")
	}
	if v, ok := e.idents[id]; ok {
		return v, nil
	}
	return &messagingv1.ContainerMetrics_Identity{Name: "n" + id[60:], ComposeProject: "proj", ComposeService: "svc"}, nil
}

func (e *fakeEngine) inspects(id string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls[id]
}

type attempt struct {
	id   string
	data []byte
	at   time.Time
}

// fakeTransport records every attempt and acks unless down, failing its next fail attempts, or
// blocked; a blocked Publish waits for release or its ctx (G10).
type fakeTransport struct {
	mu       sync.Mutex
	attempts []attempt
	acked    []attempt
	fail     int
	down     bool
	block    chan struct{}
}

func (f *fakeTransport) Publish(ctx context.Context, data []byte, id string) error {
	f.mu.Lock()
	f.attempts = append(f.attempts, attempt{id, bytes.Clone(data), time.Now()})
	block := f.block
	f.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down || f.fail > 0 {
		if f.fail > 0 {
			f.fail--
		}
		return errors.New("nats: unreachable")
	}
	f.acked = append(f.acked, attempt{id, bytes.Clone(data), time.Now()})
	return nil
}

func (f *fakeTransport) set(fn func(*fakeTransport)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

// published decodes every acked batch, in ack order.
func (f *fakeTransport) published(t *testing.T) ([]string, []*messagingv1.ContainerMetricsBatch) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	var out []*messagingv1.ContainerMetricsBatch
	for _, a := range f.acked {
		var b messagingv1.ContainerMetricsBatch
		if err := proto.Unmarshal(a.data, &b); err != nil {
			t.Fatalf("batch %s does not decode: %v", a.id, err)
		}
		ids, out = append(ids, a.id), append(out, &b)
	}
	return ids, out
}

// partsOf is every part for id across the published batches, in order.
func partsOf(bs []*messagingv1.ContainerMetricsBatch, id string) []*messagingv1.ContainerMetrics {
	var out []*messagingv1.ContainerMetrics
	for _, b := range bs {
		for _, c := range b.GetContainers() {
			if c.GetContainerId() == id {
				out = append(out, c)
			}
		}
	}
	return out
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type rig struct {
	p    *Publisher
	eng  *fakeEngine
	tr   *fakeTransport
	logs *syncBuffer
}

// newRig starts a publisher at 1 s resolution and sampling, a 10 s flush and a 4 MiB buffer,
// with mutate applied first. Close is a cleanup; a case may call it earlier.
func newRig(t *testing.T, mutate func(*Config)) *rig {
	t.Helper()
	r := &rig{
		eng: &fakeEngine{calls: map[string]int{}, fail: map[string]int{}, idents: map[string]*messagingv1.ContainerMetrics_Identity{}},
		tr:  &fakeTransport{}, logs: &syncBuffer{},
	}
	cfg := Config{
		HostID: host, Engine: r.eng, Transport: r.tr, Resolution: time.Second, SampleInterval: time.Second,
		FlushInterval: 10 * time.Second, BufferBytes: 4 << 20, Logger: slog.New(slog.NewJSONHandler(r.logs, nil)),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	r.p = p
	return r
}

// L2-M1-A01 T8 — New refuses every config §6.3 rules out, each wrapping ErrInvalidConfig, and a
// valid one starts nothing: the bubble ends clean with no Close (AC7).
func TestNewRejectsInvalidConfig(t *testing.T) {
	valid := func() Config {
		return Config{HostID: host, Engine: &fakeEngine{}, Transport: &fakeTransport{}, Resolution: time.Second,
			SampleInterval: time.Second, FlushInterval: 10 * time.Second, BufferBytes: 1 << 20}
	}
	rows := []struct {
		name   string
		mutate func(*Config)
	}{
		{"blank_host", func(c *Config) { c.HostID = " " }},
		{"no_engine", func(c *Config) { c.Engine = nil }},
		{"no_transport", func(c *Config) { c.Transport = nil }},
		{"no_sample_interval", func(c *Config) { c.SampleInterval = 0 }},
		{"resolution_under_the_wire_floor", func(c *Config) { c.Resolution, c.SampleInterval = 500*time.Millisecond, 500*time.Millisecond }},
		{"resolution_over_60s", func(c *Config) { c.Resolution, c.FlushInterval = 61*time.Second, 61*time.Second }},
		{"resolution_not_a_multiple", func(c *Config) { c.Resolution = 1500 * time.Millisecond }},
		{"resolution_not_whole_ms", func(c *Config) { c.Resolution, c.SampleInterval = 1000500*time.Microsecond, 500*time.Microsecond }},
		{"flush_under_resolution", func(c *Config) { c.Resolution, c.FlushInterval = 2*time.Second, time.Second }},
		{"negative_max_batch", func(c *Config) { c.MaxBatchBytes = -1 }},
		{"buffer_under_two_batches", func(c *Config) { c.BufferBytes = 2*DefaultMaxBatchBytes - 1 }},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			c := valid()
			r.mutate(&c)
			if _, err := New(c); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("New = %v, want ErrInvalidConfig", err)
			}
		})
	}
	synctest.Test(t, func(t *testing.T) {
		if _, err := New(valid()); err != nil {
			t.Fatalf("New(valid) = %v", err)
		}
	})
}

// L2-M1-A01 T10 — coarser than the sampling (R=2s, S=1s), each epoch-aligned window yields one
// point: its last sample's values with both peaks, the CPU peak unset when no sample carried a
// rate; a window open at a flush is sent once, at the next; a sample after its window closed
// starts a second point (AC4, D4; R8). Daemon times run 26 years ahead of the bubble (F5).
func TestCoarseResolutionKeepsLastValuesAndPeaks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, func(c *Config) { c.Resolution = 2 * time.Second })
		a := cid(1)
		cpu := func(v float64) *float64 { return &v }
		feed := func(i int, c *float64, mem uint64) *messagingv1.ContainerStats {
			m := st(a, i)
			m.CpuPercent, m.MemoryUsedBytes = c, mem
			r.p.Sampled(a, m)
			return m
		}
		feed(0, cpu(10), 100)
		elapse(time.Second)
		last0 := feed(1, cpu(30), 300) // window [0,2): last = 1, peaks 30 and 300
		elapse(time.Second)
		feed(2, cpu(20), 200)
		elapse(time.Second)
		last1 := feed(3, nil, 50) // window [2,4): last = 3, peaks 20 and 200
		elapse(time.Second)
		last2 := feed(4, nil, 70) // window [4,6): no rate in it
		elapse(5 * time.Second)
		last4 := feed(9, cpu(5), 90) // window [8,10), open at the flush at 10 s
		elapse(time.Second)

		want := func(m *messagingv1.ContainerStats, cpuPeak *float64, memPeak uint64) *messagingv1.ContainerMetrics_Sample {
			pt := point(m)
			pt.CpuPercentPeak, pt.MemoryUsedBytesPeak = cpuPeak, proto.Uint64(memPeak)
			return pt
		}
		check := func(stage string, wantPts ...*messagingv1.ContainerMetrics_Sample) {
			t.Helper()
			_, bs := r.tr.published(t)
			var got []*messagingv1.ContainerMetrics_Sample
			for _, c := range partsOf(bs, a) {
				got = append(got, c.GetSamples()...)
			}
			if len(got) != len(wantPts) {
				t.Fatalf("%s: %d points published, want %d", stage, len(got), len(wantPts))
			}
			for i := range got {
				if !proto.Equal(got[i], wantPts[i]) {
					t.Errorf("%s: point %d\ngot  %v\nwant %v", stage, i, got[i], wantPts[i])
				}
			}
		}
		w0, w1, w2 := want(last0, cpu(30), 300), want(last1, cpu(20), 200), want(last2, nil, 70)
		check("flush at 10 s", w0, w1, w2)

		elapse(10 * time.Second)
		w4 := want(last4, cpu(5), 90)
		check("flush at 20 s: the window open at 10 s, once", w0, w1, w2, w4)

		late := st(a, 9)
		late.TimestampUnixNano += int64(500 * time.Millisecond) // same window [8,10), after it closed
		r.p.Sampled(a, late)
		elapse(10 * time.Second)
		check("flush at 30 s: a late sample is a second point", w0, w1, w2, w4, want(late, nil, late.GetMemoryUsedBytes()))
	})
}

// L2-M1-A01 T11 — removal markers (AC5, D2): with the samples, at Docker's time raised past the
// newest sample, the agent clock for an unknown time, once per id, marker-only for a container
// never sampled (the event's name, no inspect) or whose points already left (its cached identity).
func TestRemovalMarkers(t *testing.T) {
	a, u := cid(1), cid(2)
	x := at(30)
	rows := []struct {
		name  string
		run   func(r *rig) (wantRemoved int64)
		id    string
		parts int // parts for id; the marker rides the last
		check func(t *testing.T, r *rig, last *messagingv1.ContainerMetrics, ids []string)
	}{
		{name: "with_its_samples", id: a, parts: 1, run: func(r *rig) int64 {
			r.p.Sampled(a, st(a, 0))
			r.p.Sampled(a, st(a, 1))
			r.p.Destroyed(a, "web", x)
			return x
		}, check: func(t *testing.T, _ *rig, last *messagingv1.ContainerMetrics, _ []string) {
			if len(last.GetSamples()) != 2 {
				t.Errorf("%d samples beside the marker, want 2", len(last.GetSamples()))
			}
		}},
		{name: "raised_past_the_newest_sample", id: a, parts: 1, run: func(r *rig) int64 {
			r.p.Sampled(a, st(a, 3))
			r.p.Destroyed(a, "web", at(2))
			return at(3) + 1
		}},
		{name: "unknown_time_is_the_agent_clock", id: u, parts: 1, run: func(r *rig) int64 {
			now := time.Now().UnixNano()
			r.p.Destroyed(u, "db", 0)
			return now
		}},
		{name: "repeat_is_ignored", id: a, parts: 1, run: func(r *rig) int64 {
			r.p.Sampled(a, st(a, 0))
			r.p.Destroyed(a, "web", x)
			r.p.Destroyed(a, "web", x+5)
			return x
		}},
		{name: "never_sampled_is_marker_only_with_the_event_name", id: u, parts: 1, run: func(r *rig) int64 {
			r.p.Destroyed(u, "gone", x)
			return x
		}, check: func(t *testing.T, r *rig, last *messagingv1.ContainerMetrics, ids []string) {
			want := &messagingv1.ContainerMetrics_Identity{Name: "gone"}
			if len(last.GetSamples()) != 0 || !proto.Equal(last.GetIdentity(), want) || r.eng.inspects(u) != 0 {
				t.Errorf("part %v, %d inspects; want marker-only, identity %v, no inspect", last, r.eng.inspects(u), want)
			}
			if len(ids) != 1 || ids[0] != host+"."+strconv.FormatInt(x, 10) {
				t.Errorf("batch ids %v, want [%s.%d]", ids, host, x)
			}
		}},
		{name: "after_the_points_left_carries_the_cached_identity", id: a, parts: 2, run: func(r *rig) int64 {
			r.p.Sampled(a, st(a, 0))
			elapse(10 * time.Second)
			r.p.Destroyed(a, "web", x)
			return x
		}, check: func(t *testing.T, r *rig, last *messagingv1.ContainerMetrics, _ []string) {
			want := &messagingv1.ContainerMetrics_Identity{Name: "n" + a[60:], ComposeProject: "proj", ComposeService: "svc"}
			if len(last.GetSamples()) != 0 || !proto.Equal(last.GetIdentity(), want) || r.eng.inspects(a) != 1 {
				t.Errorf("marker part %v, %d inspects; want marker-only with %v from one inspect", last, r.eng.inspects(a), want)
			}
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, nil)
				wantRemoved := row.run(r)
				elapse(10 * time.Second)
				elapse(10 * time.Second)
				ids, bs := r.tr.published(t)
				parts := partsOf(bs, row.id)
				if len(parts) != row.parts {
					t.Fatalf("%d parts for the container, want %d", len(parts), row.parts)
				}
				last := parts[len(parts)-1]
				for _, p := range parts[:len(parts)-1] {
					if p.GetRemovedUnixNano() != 0 {
						t.Errorf("a marker before the container's last part: %v", p)
					}
				}
				if last.GetRemovedUnixNano() != wantRemoved {
					t.Errorf("removed_unix_nano = %d, want %d", last.GetRemovedUnixNano(), wantRemoved)
				}
				if row.check != nil {
					row.check(t, r, last, ids)
				}
			})
		})
	}
}

// L2-M1-A01 T12 — one inspect per container per session; a failed inspect withholds the
// container's points, in order and not lost, until it resolves; the 600-point and 4096-container
// bounds drop and count, evicting a track whose marker left first (AC5, D3, D17).
func TestIdentityResolvedOncePerContainer(t *testing.T) {
	t.Run("one_inspect_across_three_flushes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, nil)
			a, b := cid(1), cid(2)
			for f := range 3 {
				r.p.Sampled(a, st(a, f))
				r.p.Sampled(b, st(b, f))
				elapse(10 * time.Second)
			}
			if r.eng.inspects(a) != 1 || r.eng.inspects(b) != 1 {
				t.Errorf("inspects a=%d b=%d, want 1 each", r.eng.inspects(a), r.eng.inspects(b))
			}
		})
	})
	t.Run("a_failed_inspect_withholds_then_sends_in_order", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, nil)
			a, b := cid(1), cid(2)
			r.eng.fail[b] = 1
			r.p.Sampled(a, st(a, 0))
			r.p.Sampled(b, st(b, 0))
			r.p.Sampled(b, st(b, 1))
			elapse(10 * time.Second)
			_, bs := r.tr.published(t)
			if len(bs) != 1 || len(partsOf(bs, a)) != 1 || len(partsOf(bs, b)) != 0 {
				t.Fatalf("flush 1: %d batches; want one with a and without b", len(bs))
			}
			r.p.Sampled(b, st(b, 2))
			elapse(10 * time.Second)
			_, bs = r.tr.published(t)
			got := partsOf(bs, b)
			if len(got) != 1 || len(got[0].GetSamples()) != 3 || got[0].GetSamples()[0].GetTimestampUnixNano() != at(0) ||
				got[0].GetSamples()[2].GetTimestampUnixNano() != at(2) {
				t.Fatalf("flush 2: b's parts %v, want one holding its three points in order", got)
			}
			if c := r.p.Counters(); c.IdentityFailures != 1 || c.PointsDropped != 0 {
				t.Errorf("IdentityFailures %d, PointsDropped %d; want 1 and 0", c.IdentityFailures, c.PointsDropped)
			}
		})
	})
	t.Run("withheld_past_600_points_drops_the_oldest", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, nil)
			a := cid(1)
			r.eng.fail[a] = 1
			for i := range 300 {
				r.p.Sampled(a, st(a, i))
			}
			elapse(10 * time.Second)
			for i := 300; i < 650; i++ {
				r.p.Sampled(a, st(a, i))
			}
			elapse(10 * time.Second)
			_, bs := r.tr.published(t)
			got := partsOf(bs, a)
			if len(got) != 1 || len(got[0].GetSamples()) != maxPendingPoints || got[0].GetSamples()[0].GetTimestampUnixNano() != at(50) {
				t.Fatalf("a's parts: %d; want one holding the newest %d from second 50", len(got), maxPendingPoints)
			}
			if d := r.p.Counters().PointsDropped; d != 50 {
				t.Errorf("PointsDropped = %d, want 50", d)
			}
		})
	})
	t.Run("4096_tracks_evict_a_sent_marker_then_drop", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, nil)
			gone := cid(1 << 20)
			r.p.Destroyed(gone, "gone", at(0))
			elapse(10 * time.Second) // its marker leaves
			for i := 1; i < maxTracks; i++ {
				r.p.Sampled(cid(i), st(cid(i), 0))
			}
			r.p.Sampled(cid(maxTracks), st(cid(maxTracks), 0)) // evicts the sent marker's track
			if c := r.p.Counters(); c.PointsDropped != 0 || c.Containers != maxTracks {
				t.Fatalf("after the 4096th: PointsDropped %d, Containers %d; want 0 and %d", c.PointsDropped, c.Containers, maxTracks)
			}
			r.p.Sampled(cid(maxTracks+1), st(cid(maxTracks+1), 0))
			r.p.Destroyed(cid(maxTracks+2), "x", at(1))
			if c := r.p.Counters(); c.PointsDropped != 1 || c.MarkersDropped != 1 || c.Containers != maxTracks {
				t.Errorf("with every track pending: PointsDropped %d, MarkersDropped %d, Containers %d; want 1, 1, %d",
					c.PointsDropped, c.MarkersDropped, c.Containers, maxTracks)
			}
		})
	})
}

// L2-M1-A01 T13 — packing (AC5, D10, D11): past MaxBatchBytes a flush splits into batches each
// within the bound, containers sorted and once per batch; an oversize container splits by samples
// with its marker on the last chunk only; ids are <host>.<oldest sample>, raised past the previous
// batch's; a part whose identity alone cannot fit is dropped and counted.
func TestBatchSplittingAndMsgIDs(t *testing.T) {
	const limit = 4 << 10
	small := func(c *Config) { c.MaxBatchBytes, c.BufferBytes = limit, 1<<20 }
	checkBatches := func(t *testing.T, ids []string, bs []*messagingv1.ContainerMetricsBatch) {
		t.Helper()
		prev := int64(0)
		for i, b := range bs {
			if n := proto.Size(b); n > limit || b.GetHostId() != host || b.GetResolutionMs() != 1000 || b.GetSchemaVersion() != 1 {
				t.Errorf("batch %d: %d bytes, host %q, resolution %d, schema %d", i, n, b.GetHostId(), b.GetResolutionMs(), b.GetSchemaVersion())
			}
			for j := 1; j < len(b.GetContainers()); j++ {
				if b.GetContainers()[j-1].GetContainerId() >= b.GetContainers()[j].GetContainerId() {
					t.Errorf("batch %d: containers not strictly sorted at %d", i, j)
				}
			}
			tail, ok := strings.CutPrefix(ids[i], host+".")
			n, err := strconv.ParseInt(tail, 10, 64)
			if !ok || err != nil || n <= prev {
				t.Errorf("batch %d id %q: want %s.<T> strictly above %d", i, ids[i], host, prev)
			}
			prev = n
		}
	}
	t.Run("a_flush_past_the_bound_splits_by_container", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, small)
			for c := 1; c <= 12; c++ {
				for i := range 10 {
					r.p.Sampled(cid(c), st(cid(c), i))
				}
			}
			elapse(10 * time.Second)
			ids, bs := r.tr.published(t)
			if len(bs) < 2 {
				t.Fatalf("%d batches, want the flush split", len(bs))
			}
			checkBatches(t, ids, bs)
			for c := 1; c <= 12; c++ {
				if p := partsOf(bs, cid(c)); len(p) != 1 || len(p[0].GetSamples()) != 10 {
					t.Errorf("container %d: %d parts, want one with its 10 points", c, len(p))
				}
			}
		})
	})
	t.Run("an_oversize_container_splits_by_samples", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, small)
			a := cid(1)
			for i := range 150 {
				r.p.Sampled(a, st(a, i))
			}
			r.p.Destroyed(a, "web", at(200))
			elapse(10 * time.Second)
			ids, bs := r.tr.published(t)
			checkBatches(t, ids, bs)
			parts := partsOf(bs, a)
			if len(parts) < 2 || len(parts) != len(bs) {
				t.Fatalf("%d parts in %d batches, want one chunk per batch, at least two", len(parts), len(bs))
			}
			next := 0
			for i, p := range parts {
				for _, s := range p.GetSamples() {
					if s.GetTimestampUnixNano() != at(next) {
						t.Fatalf("chunk %d: sample %d out of order", i, next)
					}
					next++
				}
				if marked := p.GetRemovedUnixNano() != 0; marked != (i == len(parts)-1) {
					t.Errorf("chunk %d of %d carries a marker: %v", i, len(parts), marked)
				}
			}
			if next != 150 {
				t.Errorf("%d samples across the chunks, want 150", next)
			}
		})
	})
	t.Run("a_withheld_container_raises_the_id", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, small)
			a, b := cid(1), cid(2)
			r.eng.fail[b] = 1
			r.p.Sampled(a, st(a, 0))
			r.p.Sampled(b, st(b, 0))
			elapse(10 * time.Second)
			r.p.Sampled(a, st(a, 10))
			elapse(10 * time.Second)
			ids, bs := r.tr.published(t)
			if len(ids) != 2 || ids[0] != host+"."+strconv.FormatInt(at(0), 10) || ids[1] != host+"."+strconv.FormatInt(at(0)+1, 10) {
				t.Fatalf("ids %v, want %s.%d then the previous + 1", ids, host, at(0))
			}
			checkBatches(t, ids, bs)
		})
	})
	t.Run("an_identity_too_large_for_any_batch_is_dropped", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, small)
			x := cid(9)
			for i := range 3 {
				r.p.Sampled(x, st(x, i))
			}
			r.p.Destroyed(x, strings.Repeat("n", limit+1), at(5))
			elapse(10 * time.Second)
			if ids, _ := r.tr.published(t); len(ids) != 0 {
				t.Errorf("%d batches published, want none", len(ids))
			}
			if c := r.p.Counters(); c.PointsDropped != 3 || c.MarkersDropped != 1 {
				t.Errorf("PointsDropped %d, MarkersDropped %d; want 3 and 1", c.PointsDropped, c.MarkersDropped)
			}
		})
	})
}

// L2-M1-A01 T14 — invariant 5 on the buffer (AC1, AC6, D13): it never holds more than its bytes,
// a full buffer evicts its oldest batch not in flight and counts it, the survivors leave oldest
// first with their original bytes and ids, and every cut batch is accounted for.
func TestBufferDropsOldestAndCounts(t *testing.T) {
	const limit, buffer = 4 << 10, 8 << 10
	cfg := func(c *Config) { c.MaxBatchBytes, c.BufferBytes = limit, buffer }
	a := cid(1)
	flush := func(r *rig, f int) string { // ~3.6 KiB, one batch per flush: two fit the buffer
		for i := f * 100; i < (f+1)*100; i++ {
			r.p.Sampled(a, st(a, i))
		}
		elapse(10 * time.Second)
		return host + "." + strconv.FormatInt(at(f*100), 10)
	}
	t.Run("outage_evicts_the_oldest", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, cfg)
			r.tr.set(func(f *fakeTransport) { f.down = true })
			var ids []string
			for f := range 5 {
				ids = append(ids, flush(r, f))
				if b := r.p.Counters().BufferedBytes; b > buffer {
					t.Fatalf("after flush %d the buffer holds %d bytes, over %d", f+1, b, buffer)
				}
			}
			if c := r.p.Counters(); c.BatchesDropped != 3 || c.BufferedBatches != 2 {
				t.Fatalf("BatchesDropped %d, BufferedBatches %d; want the 3 oldest evicted, 2 kept", c.BatchesDropped, c.BufferedBatches)
			}
			r.tr.set(func(f *fakeTransport) { f.down = false })
			elapse(retryMax)
			got, _ := r.tr.published(t)
			if strings.Join(got, " ") != strings.Join(ids[3:], " ") {
				t.Fatalf("published %v, want the survivors %v oldest first", got, ids[3:])
			}
			r.tr.mu.Lock()
			for _, a := range r.tr.attempts {
				for _, k := range r.tr.acked {
					if a.id == k.id && !bytes.Equal(a.data, k.data) {
						t.Errorf("batch %s was retried with different bytes", a.id)
					}
				}
			}
			r.tr.mu.Unlock()
			c := r.p.Counters()
			if c.BatchesCut != c.BatchesPublished+c.BatchesDropped+c.BatchesAbandoned || c.BufferedBatches != 0 || c.BufferedBytes != 0 {
				t.Errorf("counters %+v: want cut = published + dropped + abandoned + buffered, and nothing buffered", c)
			}
		})
	})
	t.Run("the_batch_in_flight_is_never_evicted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, cfg)
			release := make(chan struct{})
			r.tr.set(func(f *fakeTransport) { f.block = release })
			var ids []string
			for f := range 4 {
				ids = append(ids, flush(r, f))
			}
			r.tr.set(func(f *fakeTransport) { f.block = nil })
			close(release)
			synctest.Wait()
			got, _ := r.tr.published(t)
			if strings.Join(got, " ") != ids[0]+" "+ids[3] {
				t.Errorf("published %v, want the held head %s then the newest %s", got, ids[0], ids[3])
			}
			if d := r.p.Counters().BatchesDropped; d != 2 {
				t.Errorf("BatchesDropped = %d, want the 2 next-oldest", d)
			}
		})
	})
}

// L2-M1-A01 T15 — a failed publish is retried with the same bytes and id, 1 s then 2 s later;
// success resets the backoff, a failure is not a drop (AC6, D15).
func TestPublishRetriesSameBytesAndID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, nil)
		a := cid(1)
		r.tr.set(func(f *fakeTransport) { f.fail = 2 })
		r.p.Sampled(a, st(a, 0))
		elapse(10 * time.Second)
		elapse(3 * time.Second)
		r.tr.mu.Lock()
		at3 := append([]attempt(nil), r.tr.attempts...)
		r.tr.mu.Unlock()
		if len(at3) != 3 || at3[1].at.Sub(at3[0].at) != time.Second || at3[2].at.Sub(at3[1].at) != 2*time.Second {
			t.Fatalf("%d attempts; want three, 1 s then 2 s apart", len(at3))
		}
		for _, x := range at3[1:] {
			if x.id != at3[0].id || !bytes.Equal(x.data, at3[0].data) {
				t.Errorf("a retry changed the id or the bytes: %s vs %s", x.id, at3[0].id)
			}
		}
		if c := r.p.Counters(); c.PublishFailures != 2 || c.BatchesPublished != 1 || c.BatchesDropped != 0 {
			t.Errorf("PublishFailures %d, BatchesPublished %d, BatchesDropped %d; want 2, 1, 0", c.PublishFailures, c.BatchesPublished, c.BatchesDropped)
		}
		r.tr.set(func(f *fakeTransport) { f.fail = 1 })
		r.p.Sampled(a, st(a, 1))
		elapse(7 * time.Second) // the next flush, at 20 s
		elapse(time.Second)
		r.tr.mu.Lock()
		n := len(r.tr.attempts)
		gap := r.tr.attempts[n-1].at.Sub(r.tr.attempts[n-2].at)
		r.tr.mu.Unlock()
		if n != 5 || gap != time.Second {
			t.Errorf("%d attempts, the last retry %v after its failure; want 5 and 1 s", n, gap)
		}
	})
}

// L2-M1-A01 T16 — Close (AC6, D16): it cuts once more, open windows included, and publishes
// within 2 s; what cannot leave is abandoned and counted, unresolved points are dropped and
// counted, the counters line is logged, and Close is idempotent.
func TestCloseFlushesThenAbandons(t *testing.T) {
	a := cid(1)
	t.Run("transport_up_publishes_the_final_cut", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, func(c *Config) { c.Resolution = 2 * time.Second })
			for i := range 3 { // window [0,2) closed by second 2; [2,4) still open
				r.p.Sampled(a, st(a, i))
			}
			_ = r.p.Close()
			_, bs := r.tr.published(t)
			if p := partsOf(bs, a); len(p) != 1 || len(p[0].GetSamples()) != 2 {
				t.Fatalf("final parts %v, want one holding both windows", p)
			}
			c := r.p.Counters()
			if c.BatchesAbandoned != 0 || c.BufferedBytes != 0 || !strings.Contains(r.logs.String(), `"msg":"metrics publisher"`) {
				t.Errorf("BatchesAbandoned %d, BufferedBytes %d, logs %q", c.BatchesAbandoned, c.BufferedBytes, r.logs.String())
			}
		})
	})
	t.Run("transport_down_abandons_within_2s", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, nil)
			r.tr.set(func(f *fakeTransport) { f.down = true })
			for f := range 2 {
				r.p.Sampled(a, st(a, f))
				elapse(10 * time.Second)
			}
			r.p.Sampled(a, st(a, 2))
			start := time.Now()
			_ = r.p.Close()
			c := r.p.Counters()
			if d := time.Since(start); d > closeFlushTimeout {
				t.Errorf("Close took %v, want at most %v", d, closeFlushTimeout)
			}
			if c.BatchesAbandoned != 3 || c.BufferedBytes != 0 || c.BufferedBatches != 0 ||
				!strings.Contains(r.logs.String(), `"batches_abandoned_total":3`) {
				t.Errorf("counters %+v; want 3 abandoned, nothing buffered, and the line logged", c)
			}
		})
	})
	t.Run("unresolved_points_are_dropped_and_counted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, nil)
			r.eng.fail[a] = -1
			for i := range 4 {
				r.p.Sampled(a, st(a, i))
			}
			_ = r.p.Close()
			if c := r.p.Counters(); c.PointsDropped != 4 || c.BatchesCut != 0 {
				t.Errorf("PointsDropped %d, BatchesCut %d; want 4 and 0", c.PointsDropped, c.BatchesCut)
			}
		})
	})
	t.Run("lifecycle_errors_and_idempotence", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, nil)
			if err := r.p.Start(t.Context()); err == nil {
				t.Error("a second Start succeeded")
			}
			if err1, err2 := r.p.Close(), r.p.Close(); err1 != nil || err2 != nil {
				t.Errorf("Close twice = %v, %v; want nil, nil", err1, err2)
			}
			r.p.Sampled(a, st(a, 0))
			if d := r.p.Counters().PointsDropped; d != 1 {
				t.Errorf("Sampled after Close: PointsDropped = %d, want 1", d)
			}
			p, _ := New(Config{HostID: host, Engine: r.eng, Transport: r.tr, Resolution: time.Second,
				SampleInterval: time.Second, FlushInterval: time.Second, BufferBytes: 1 << 20})
			_ = p.Close()
			if err := p.Start(t.Context()); err == nil {
				t.Error("Start after Close succeeded")
			}
		})
	})
}
