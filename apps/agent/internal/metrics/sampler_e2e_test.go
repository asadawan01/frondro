package metrics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/sampler"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The end-to-end rig: a real sampler (cap 2, 1 s) observed by a real publisher (1 s, 10 s flush),
// both over one docker.Fake whose stats bodies are pipes the test writes hand-written Docker
// records into (docker-sdk-only bars the moby types here; §7 F6, G7). The Fake is wrapped to
// count stats opens, bodies open at once (§54 #17's witness) and identity inspects (G8).

type e2e struct {
	t      *testing.T
	smp    *sampler.Sampler
	pub    *Publisher
	events *io.PipeWriter

	mu       sync.Mutex
	writers  map[string]*io.PipeWriter
	opens    map[string]int
	open     map[string]int
	peak     map[string]int
	inspects map[string]int
}

type e2eBody struct {
	*io.PipeReader
	r    *e2e
	id   string
	once sync.Once
}

func (b *e2eBody) Close() error {
	b.once.Do(func() {
		b.r.mu.Lock()
		b.r.open[b.id]--
		b.r.mu.Unlock()
	})
	return b.PipeReader.Close()
}

type countingEngine struct {
	*docker.Fake
	r *e2e
}

func (c countingEngine) ContainerIdentity(ctx context.Context, id string) (*messagingv1.ContainerMetrics_Identity, error) {
	c.r.mu.Lock()
	c.r.inspects[id]++
	c.r.mu.Unlock()
	return c.Fake.ContainerIdentity(ctx, id)
}

const nA, nB, nC = 1, 2, 3

var idA, idB, idC = cid(nA), cid(nB), cid(nC)

func newE2E(t *testing.T, tr Transport) *e2e {
	t.Helper()
	evR, evW := io.Pipe()
	r := &e2e{t: t, events: evW, writers: map[string]*io.PipeWriter{}, opens: map[string]int{}, open: map[string]int{},
		peak: map[string]int{}, inspects: map[string]int{}}
	running := func(id, name string) *messagingv1.ContainerDetail {
		return &messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{
			ContainerId: id, Name: name, State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING}}
	}
	fake := &docker.Fake{
		Containers:     []*messagingv1.ContainerDetail{running(idA, "a"), running(idB, "b"), running(idC, "c")},
		Identities:     map[string]*messagingv1.ContainerMetrics_Identity{idA: {Name: "a", ComposeProject: "proj", ComposeService: "web"}},
		EventSource:    func() io.ReadCloser { return evR },
		StatsSourceFor: r.openBody,
	}
	pub, err := New(Config{HostID: host, Engine: countingEngine{fake, r}, Transport: tr, Resolution: time.Second,
		SampleInterval: time.Second, FlushInterval: 10 * time.Second, BufferBytes: 4 << 20})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := pub.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	smp, err := sampler.New(sampler.Config{HostID: host, Engine: fake, MaxContainers: 2, Interval: time.Second,
		Observer: pub, Fallback: func(context.Context, stream.LogicalKey, stream.OpenOptions) (stream.StatsSource, error) {
			return nil, errors.New("no fallback in this rig")
		}})
	if err != nil {
		t.Fatalf("sampler.New: %v", err)
	}
	if err := smp.Start(t.Context()); err != nil {
		t.Fatalf("sampler.Start: %v", err)
	}
	t.Cleanup(func() { _ = smp.Close(); _ = pub.Close(); _ = evW.Close() }) // the sampler first, as in main
	r.smp, r.pub = smp, pub
	synctest.Wait()
	return r
}

func (r *e2e) openBody(id string) io.ReadCloser {
	pr, pw := io.Pipe()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writers[id] = pw
	r.opens[id]++
	r.open[id]++
	r.peak[id] = max(r.peak[id], r.open[id])
	return &e2eBody{PipeReader: pr, r: r, id: id}
}

func (r *e2e) count(m map[string]int, id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return m[id]
}

// record is Docker's stats record n for container k at daemon second i; want is the sample the
// publisher must record from it. Every value is distinct per container and per second.
func record(k, i int) string {
	return fmt.Sprintf(`{"read":%q,"cpu_stats":{"cpu_usage":{"total_usage":%d},"system_cpu_usage":%d,"online_cpus":2},`+
		`"memory_stats":{"usage":%d,"limit":%d},"networks":{"eth0":{"rx_bytes":%d,"tx_bytes":%d}}}`+"\n",
		dT0.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano), k*1e12+i*1e7, (i+1)*1e9,
		k*1e6+i*1000, 1<<30, k*1e6+i*100, k*1e6+i*50)
}

func want(k, i int) *messagingv1.ContainerMetrics_Sample {
	uk, ui := uint64(max(k, 0)), uint64(max(i, 0))
	return &messagingv1.ContainerMetrics_Sample{
		TimestampUnixNano: at(i), CpuUsageNanosecondsTotal: uk*1e12 + ui*1e7,
		NetworkRxBytesTotal: uk*1e6 + ui*100, NetworkTxBytesTotal: uk*1e6 + ui*50,
		MemoryUsedBytes: uk*1e6 + ui*1000, MemoryLimitBytes: 1 << 30, OnlineCpus: 2,
	}
}

func (r *e2e) feed(id string, k, i int) {
	r.t.Helper()
	r.mu.Lock()
	w := r.writers[id]
	r.mu.Unlock()
	if _, err := io.WriteString(w, record(k, i)); err != nil {
		r.t.Fatalf("writing record %d for container %d: %v", i, k, err)
	}
	synctest.Wait()
}

// L2-M1-A01 T9 — the Done when, against fakes: every sampled container's every sample reaches a
// batch, field for field and in order, with its identity; the destroyed container's marker is its
// last appearance; the over-cap container is never opened while over the cap; every batch is this
// host's at the configured resolution with D11 ids; and no Docker stream is added (AC1, AC3-AC5).
func TestBatchesCarryEverySampledSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fakeTransport{}
		r := newE2E(t, tr)
		const n = 25
		for i := range n {
			if i > 0 {
				elapse(time.Second)
			}
			r.feed(idA, nA, i)
			r.feed(idB, nB, i)
			for _, id := range []string{idA, idB} {
				if r.count(r.opens, id) != 1 || r.count(r.peak, id) != 1 {
					t.Fatalf("second %d: container %s has %d stats opens, %d open at once; want 1 and 1",
						i, id[60:], r.count(r.opens, id), r.count(r.peak, id))
				}
			}
			if r.count(r.opens, idC) != 0 {
				t.Fatalf("second %d: the over-cap container's stats were opened", i)
			}
		}
		removed := at(30)
		if _, err := fmt.Fprintf(r.events, `{"Type":"container","Action":"destroy","Actor":{"ID":%q,"Attributes":{"name":"b"}},"time":%d,"timeNano":%d}`+"\n",
			idB, removed/int64(time.Second), removed); err != nil {
			t.Fatalf("writing the destroy event: %v", err)
		}
		synctest.Wait()
		elapse(10 * time.Second) // the flush at 30 s

		ids, bs := tr.published(t)
		idents := map[string]*messagingv1.ContainerMetrics_Identity{
			idA: {Name: "a", ComposeProject: "proj", ComposeService: "web"}, idB: {Name: "b"},
		}
		prev := int64(0)
		for i, b := range bs {
			if b.GetHostId() != host || b.GetResolutionMs() != 1000 || b.GetSchemaVersion() != 1 {
				t.Errorf("batch %d: host %q, resolution %d, schema %d", i, b.GetHostId(), b.GetResolutionMs(), b.GetSchemaVersion())
			}
			oldest := int64(0)
			for j, c := range b.GetContainers() {
				if j > 0 && b.GetContainers()[j-1].GetContainerId() >= c.GetContainerId() {
					t.Errorf("batch %d: containers not sorted or repeated", i)
				}
				if !proto.Equal(c.GetIdentity(), idents[c.GetContainerId()]) {
					t.Errorf("batch %d: identity %v for %s", i, c.GetIdentity(), c.GetContainerId()[60:])
				}
				for _, s := range c.GetSamples() {
					if s.CpuPercentPeak != nil || s.MemoryUsedBytesPeak != nil {
						t.Errorf("batch %d: a peak at the sampling resolution", i)
					}
				}
				if s := c.GetSamples(); len(s) > 0 && (oldest == 0 || s[0].GetTimestampUnixNano() < oldest) {
					oldest = s[0].GetTimestampUnixNano()
				}
			}
			if ids[i] != host+"."+strconv.FormatInt(oldest, 10) || oldest <= prev {
				t.Errorf("batch %d id %q, want %s.%d strictly increasing", i, ids[i], host, oldest)
			}
			prev = oldest
		}
		for k, id := range map[int]string{nA: idA, nB: idB} {
			var got []*messagingv1.ContainerMetrics_Sample
			parts := partsOf(bs, id)
			for _, p := range parts {
				got = append(got, p.GetSamples()...)
			}
			if len(got) != n {
				t.Fatalf("container %d: %d samples published, want all %d", k, len(got), n)
			}
			for i := range got {
				if !proto.Equal(got[i], want(k, i)) {
					t.Errorf("container %d sample %d\ngot  %v\nwant %v", k, i, got[i], want(k, i))
				}
			}
			if r.count(r.inspects, id) != 1 {
				t.Errorf("container %d: %d identity inspects, want 1", k, r.count(r.inspects, id))
			}
			if id == idB {
				for j, p := range parts {
					if last := j == len(parts)-1; (p.GetRemovedUnixNano() == removed) != last || (!last && p.GetRemovedUnixNano() != 0) {
						t.Errorf("b's part %d of %d: removed_unix_nano %d, want %d on the last part only", j, len(parts), p.GetRemovedUnixNano(), removed)
					}
				}
			}
		}
		if len(partsOf(bs, idC)) != 0 || r.count(r.inspects, idC) != 0 {
			t.Errorf("the over-cap container reached a batch or was inspected")
		}
	})
}

// L2-M1-A01 T17 — a publisher whose transport never answers does not slow the sampler: every
// record still reaches the window and the live tap at once, and Close returns within 2 s with the
// stuck batches abandoned and counted (AC3, AC6; invariants 5, 6).
func TestStuckTransportNeverStallsTheSampler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fakeTransport{block: make(chan struct{})} // never released: Publish returns only on its ctx
		r := newE2E(t, tr)
		tap, err := r.smp.OpenStats(t.Context(), stream.LogicalKey{HostID: host, ContainerID: idA, StreamType: stream.StreamTypeStats}, stream.OpenOptions{})
		if err != nil {
			t.Fatalf("OpenStats: %v", err)
		}
		for i := range 30 {
			if i > 0 {
				elapse(time.Second)
			}
			r.feed(idA, nA, i)
			if w := r.smp.Window(idA); len(w) != i+1 {
				t.Fatalf("second %d: the window holds %d samples, want %d", i, len(w), i+1)
			}
			select {
			case m := <-tap.Samples():
				if m.GetTimestampUnixNano() != at(i) {
					t.Fatalf("second %d: the tap got sample %d, want the newest", i, m.GetTimestampUnixNano())
				}
			default:
				t.Fatalf("second %d: the live tap got nothing", i)
			}
		}
		start := time.Now()
		_ = r.pub.Close()
		c := r.pub.Counters()
		if d := time.Since(start); d > closeFlushTimeout {
			t.Errorf("Close took %v with a stuck transport, want at most %v", d, closeFlushTimeout)
		}
		if c.BatchesPublished != 0 || c.BatchesAbandoned == 0 || c.BatchesCut != c.BatchesAbandoned+c.BatchesDropped || c.BufferedBytes != 0 {
			t.Errorf("counters %+v; want every cut batch abandoned or dropped, none published, none buffered", c)
		}
	})
}
