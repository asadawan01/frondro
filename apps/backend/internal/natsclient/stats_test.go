package natsclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/lanes"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// These cases run the stats subscription against the in-process nats-server from
// client_test.go, whose backend user carries exactly the committed subscribe grant. The
// publisher stands in for the agent (MVP-M3-A12). Waiting is always a bounded eventually poll
// or a channel — never a sleep on the thing under test.

const statsHostID = "host_01"

// statsContainerID is a distinct, subject-safe 64-hex id per sample, so a handler double can
// tell exactly-once from twice without counting.
func statsContainerID(n int) string { return fmt.Sprintf("%064x", n) }

// statsFixture returns a connected backend client and an unrestricted publisher connection.
func statsFixture(t *testing.T) (*Client, *nats.Conn) {
	t.Helper()
	s := startServer(t, nil, -1)
	pub, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds(responderUser)))
	if err != nil {
		t.Fatalf("publisher connect: %v", err)
	}
	t.Cleanup(pub.Close)
	return statsClient(t, s), pub
}

func statsClient(t *testing.T, s *authServer) *Client {
	t.Helper()
	id, err := NewRequesterID()
	if err != nil {
		t.Fatalf("NewRequesterID: %v", err)
	}
	c, err := Connect(context.Background(), Options{
		URLs: []string{s.ClientURL()}, CredsFile: s.creds(backendUser), RequesterID: id,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	eventually(t, 3*time.Second, "backend connected", c.Connected)
	return c
}

// publishSample publishes one host_01 ContainerStats on the container's own telemetry subject.
func publishSample(t *testing.T, pub *nats.Conn, containerID string, cpu *float64) {
	t.Helper()
	publishHostSample(t, pub, statsHostID, containerID, cpu)
}

// publishHostSample publishes one ContainerStats from hostID on the container's own subject.
func publishHostSample(t *testing.T, pub *nats.Conn, hostID, containerID string, cpu *float64) {
	t.Helper()
	subject, err := subjects.TelemetryStats(hostID, containerID)
	if err != nil {
		t.Fatalf("stats subject: %v", err)
	}
	body, err := proto.Marshal(&messagingv1.ContainerStats{
		SchemaVersion: 1, HostId: hostID, ContainerId: containerID,
		TimestampUnixNano: time.Date(2026, 9, 7, 6, 50, 19, 250_000_000, time.UTC).UnixNano(),
		CpuPercent:        cpu, MemoryUsedBytes: 59653365, MemoryLimitBytes: 4080218931,
	})
	if err != nil {
		t.Fatalf("marshalling the sample: %v", err)
	}
	if err := pub.Publish(subject, body); err != nil {
		t.Fatalf("publish: %v", err)
	}
}

// recorder is a SampleHandler double. Each call records the sample's container id, then waits
// on gate — nil for a handler that returns at once.
type recorder struct {
	mu      sync.Mutex
	seen    []string
	repeats int
	gate    chan struct{}
}

func (r *recorder) handler() SampleHandler {
	return func(_ context.Context, _ subjects.Telemetry, s *messagingv1.ContainerStats) error {
		r.mu.Lock()
		for _, id := range r.seen {
			if id == s.GetContainerId() {
				r.repeats++
			}
		}
		r.seen = append(r.seen, s.GetContainerId())
		gate := r.gate
		r.mu.Unlock()
		if gate != nil {
			<-gate
		}
		return nil
	}
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.seen)
}

func (r *recorder) has(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, seen := range r.seen {
		if seen == id {
			return true
		}
	}
	return false
}

// membership is a map-backed admission.Membership: this package may not import internal/hosts
// (spec L1-M1-B03 §7 gotcha 6). Every subscriber defaults to host_01 alone (D8).
type membership map[string]bool

func (m membership) Registered(_ context.Context, hostID string) (bool, error) { return m[hostID], nil }

// startStats builds a subscriber on c with its own rejection counter, starts it and stops it at
// cleanup.
func startStats(t *testing.T, c *Client, h SampleHandler) *StatsSubscriber {
	t.Helper()
	return startStatsWith(t, c, StatsConfig{Handler: h, Rejections: admission.NewRejections(admission.RejectionsConfig{})})
}

// startStatsWith defaults the registry to host_01 alone and HostLanes to BACKEND_HOST_LANES's 8.
func startStatsWith(t *testing.T, c *Client, cfg StatsConfig) *StatsSubscriber {
	t.Helper()
	if cfg.Membership == nil {
		cfg.Membership = membership{statsHostID: true}
	}
	if cfg.HostLanes == 0 {
		cfg.HostLanes = 8
	}
	sub, err := NewStatsSubscriber(c, cfg)
	if err != nil {
		t.Fatalf("NewStatsSubscriber: %v", err)
	}
	if err := sub.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Core NATS retains nothing, so the interest has to reach the server before the publisher
	// does: flush the subscribe rather than racing it.
	if err := c.Conn().FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("flushing the subscribe: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = sub.Stop(ctx)
	})
	return sub
}

// T-D — the subscription is live end to end in process: a ContainerStats published on the
// container's own subject is decoded and handed to the handler with its identity, its instant
// and — the D-52 point — its optional rate still distinguishable from zero. A nil handler, a nil
// client and fewer than one host lane are refused at construction, before any I/O (spec AC1, D9;
// T3 of spec L1-M2-B10, AC4, D10: the lane count is required, never defaulted here).
func TestStatsSubscriberDeliversSamples(t *testing.T) {
	if _, err := NewStatsSubscriber(nil, StatsConfig{}); err == nil {
		t.Error("NewStatsSubscriber(nil, …) returned no error")
	}
	c, pub := statsFixture(t)
	if _, err := NewStatsSubscriber(c, StatsConfig{}); err == nil {
		t.Error("NewStatsSubscriber with no handler returned no error")
	}
	for _, n := range []int{0, -1} {
		cfg := StatsConfig{
			Handler:    func(context.Context, subjects.Telemetry, *messagingv1.ContainerStats) error { return nil },
			Rejections: admission.NewRejections(admission.RejectionsConfig{}), Membership: membership{}, HostLanes: n,
		}
		if _, err := NewStatsSubscriber(c, cfg); err == nil {
			t.Errorf("NewStatsSubscriber with HostLanes %d returned no error, want a refusal before Start", n)
		}
	}

	var mu sync.Mutex
	var got []*messagingv1.ContainerStats
	startStats(t, c, func(_ context.Context, _ subjects.Telemetry, s *messagingv1.ContainerStats) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, s)
		return nil
	})

	cpu := 0.33
	publishSample(t, pub, statsContainerID(1), &cpu)
	publishSample(t, pub, statsContainerID(2), nil)
	if err := pub.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("publisher flush: %v", err)
	}
	eventually(t, 5*time.Second, "both samples handled", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 2
	})

	mu.Lock()
	defer mu.Unlock()
	first, second := got[0], got[1]
	switch {
	case first.GetHostId() != statsHostID || first.GetContainerId() != statsContainerID(1):
		t.Errorf("identity %q/%q, want %q/%q", first.GetHostId(), first.GetContainerId(),
			statsHostID, statsContainerID(1))
	case first.GetTimestampUnixNano() != time.Date(2026, 9, 7, 6, 50, 19, 250_000_000, time.UTC).UnixNano():
		t.Errorf("timestamp_unix_nano %d, want the sample's own", first.GetTimestampUnixNano())
	case first.CpuPercent == nil || *first.CpuPercent != cpu:
		t.Errorf("cpu_percent %v, want the set value %v", first.CpuPercent, cpu)
	case second.CpuPercent != nil:
		t.Errorf("cpu_percent %v for an unset sample, want nil: a missing rate is never 0 (D-52)", *second.CpuPercent)
	}
}

// T-E — the queue group (spec AC3, D3). Two subscribers joined to QueueGroupStats handle N
// samples N times in total, not 2N: every sample reaches exactly one of them, and a repeat
// would be recorded by container id rather than inferred from a count. The live subscription is
// pinned against the subject and group constants, so a drifted subscribe call fails here.
func TestStatsQueueGroupHandlesEachSampleOnce(t *testing.T) {
	const samples = 12
	s := startServer(t, nil, -1)
	pub, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds(responderUser)))
	if err != nil {
		t.Fatalf("publisher connect: %v", err)
	}
	t.Cleanup(pub.Close)

	shared := &recorder{}
	subs := []*StatsSubscriber{
		startStats(t, statsClient(t, s), shared.handler()),
		startStats(t, statsClient(t, s), shared.handler()),
	}
	if subs[0].sub.Subject != subjects.TelemetryStatsAll || subs[0].sub.Queue != QueueGroupStats {
		t.Errorf("subscription %q queue %q, want %q and %q",
			subs[0].sub.Subject, subs[0].sub.Queue, subjects.TelemetryStatsAll, QueueGroupStats)
	}

	// One sample at a time, each awaited before the next: the host lane's bound (statsLaneDepth)
	// would otherwise shed part of a burst and make the count meaningless. What is under test
	// here is the group, not the queue depth.
	for i := range samples {
		id := statsContainerID(i)
		publishSample(t, pub, id, nil)
		if err := pub.FlushTimeout(3 * time.Second); err != nil {
			t.Fatalf("publisher flush: %v", err)
		}
		eventually(t, 5*time.Second, "sample "+id[60:]+" handled", func() bool { return shared.has(id) })
	}
	// Both subscriber connections round-trip, so a duplicate the server had already routed has
	// been read by the client before the count is read.
	for _, sub := range subs {
		if err := sub.c.Conn().FlushTimeout(3 * time.Second); err != nil {
			t.Fatalf("subscriber flush: %v", err)
		}
	}

	shared.mu.Lock()
	defer shared.mu.Unlock()
	if len(shared.seen) != samples || shared.repeats != 0 {
		t.Errorf("%d handler calls with %d repeated ids across two subscribers, want %d and 0: "+
			"a second queue group would deliver every sample twice", len(shared.seen), shared.repeats, samples)
	}
}

// floodHostID is the second registered host of the two-host cases (spec L1-M2-B10 §10).
const floodHostID = "host_02"

// T1 (spec L1-M2-B10 AC1, AC2; invariants 5, 6, 9) — a host whose publish is stuck sheds only
// its own samples. host_02's handler is held with one sample in flight, so its lane accepts
// exactly statsLaneDepth of a 20-sample flood and refuses the rest as stats_shed under host_02,
// while host_01's interleaved samples are all published. An admission failure takes no lane
// slot, the shared nats.go buffer sheds nothing, and release replays no backlog.
func TestStatsLanesIsolateAFloodingHost(t *testing.T) {
	const hostLanes, flood = 8, 20
	if lanes.Index(statsHostID, hostLanes) == lanes.Index(floodHostID, hostLanes) {
		t.Fatalf("%s and %s share a lane among %d: the isolation below would be untested", statsHostID, floodHostID, hostLanes)
	}
	c, pub := statsFixture(t)
	logs := &syncBuffer{}
	rej := admission.NewRejections(admission.RejectionsConfig{Logger: logging.New(logs, slog.LevelDebug)})
	quiet, flooded := &recorder{}, &recorder{gate: make(chan struct{})}
	quietH, floodedH := quiet.handler(), flooded.handler()
	sub := startStatsWith(t, c, StatsConfig{HostLanes: hostLanes, Rejections: rej,
		Membership: membership{statsHostID: true, floodHostID: true},
		Handler: func(ctx context.Context, src subjects.Telemetry, s *messagingv1.ContainerStats) error {
			if src.HostID == floodHostID {
				return floodedH(ctx, src, s)
			}
			return quietH(ctx, src, s)
		}})
	release := sync.OnceFunc(func() { close(flooded.gate) })
	t.Cleanup(release) // before Stop's cleanup, which would otherwise wait on the held handler

	// D14's barrier: host_02's first sample is inside the handler, so its lane is empty and holds
	// exactly statsLaneDepth of what follows.
	publishHostSample(t, pub, floodHostID, statsContainerID(0), nil)
	flushPub(t, pub)
	eventually(t, 5*time.Second, "host_02's first sample in the handler", func() bool { return flooded.count() == 1 })
	for i := 1; i <= flood; i++ {
		publishHostSample(t, pub, floodHostID, statsContainerID(i), nil)
		if i%5 == 0 {
			publishSample(t, pub, statsContainerID(100+i), nil)
		}
	}
	// Last on the connection, so every sample above has been admitted once it is counted: host_02's
	// subject, a payload naming host_01.
	spoof, err := proto.Marshal(&messagingv1.ContainerStats{SchemaVersion: 1, HostId: statsHostID, ContainerId: statsContainerID(0)})
	if err != nil {
		t.Fatalf("marshalling the spoof: %v", err)
	}
	subject, err := subjects.TelemetryStats(floodHostID, statsContainerID(0))
	if err != nil {
		t.Fatalf("stats subject: %v", err)
	}
	if err := pub.Publish(subject, spoof); err != nil {
		t.Fatalf("publishing the spoof: %v", err)
	}
	flushPub(t, pub)

	eventually(t, 5*time.Second, "the spoof counted as host_mismatch", func() bool {
		return rej.Count(floodHostID, admission.ReasonHostMismatch) == 1
	})
	eventually(t, 5*time.Second, "all four host_01 samples published while host_02 is held", func() bool { return quiet.count() == 4 })
	if n := rej.Count(floodHostID, admission.ReasonStatsShed); n != flood-statsLaneDepth {
		t.Errorf("Count(%s, stats_shed) = %d, want %d: the lane holds %d of a %d flood, and the spoof takes no slot",
			floodHostID, n, flood-statsLaneDepth, statsLaneDepth, flood)
	}
	if n := rej.Count(statsHostID, admission.ReasonStatsShed); n != 0 {
		t.Errorf("Count(%s, stats_shed) = %d, want 0: another host's flood shed this host", statsHostID, n)
	}
	if n := sub.Dropped(); n != 0 {
		t.Errorf("Dropped() = %d, want 0: the shared buffer ahead of the lanes shed, unattributed", n)
	}
	if n := flooded.count(); n != 1 {
		t.Errorf("%d host_02 handler calls while it is held, want 1: a host's lane is serial", n)
	}
	var named []map[string]any
	for _, l := range rejectedLines(logs) {
		if l["host_id"] == statsHostID || l["host_id"] == floodHostID {
			named = append(named, l)
		}
	}
	if len(named) != 1 || named[0]["host_id"] != floodHostID || named[0]["reason"] != string(admission.ReasonStatsShed) ||
		named[0]["kind"] != string(subjects.KindStats) {
		t.Errorf("telemetry rejected lines %v, want one for %s with reason stats_shed and kind stats, none for %s",
			named, floodHostID, statsHostID)
	}

	release()
	eventually(t, 5*time.Second, "host_02's queued samples after release", func() bool { return flooded.count() == 1+statsLaneDepth })
	fresh := statsContainerID(flood + 1)
	publishHostSample(t, pub, floodHostID, fresh, nil)
	flushPub(t, pub)
	eventually(t, 5*time.Second, "a fresh host_02 sample", func() bool { return flooded.has(fresh) })
	if n, shed := flooded.count(), rej.Count(floodHostID, admission.ReasonStatsShed); n != 2+statsLaneDepth || shed != flood-statsLaneDepth {
		t.Errorf("%d host_02 handler calls and %d shed after release, want %d and %d: a shed sample is never replayed",
			n, shed, 2+statsLaneDepth, flood-statsLaneDepth)
	}
}

// T2 (spec L1-M2-B10 AC3, D9; design §6.1) — Stop discards and joins. With host_02 in flight and
// three samples queued behind it, Stop cancels the in-flight handler's ctx, runs none of the
// queued three, counts nothing and joins the lanes; a handler that ignores ctx makes Stop return
// a ctx error at its deadline rather than hang.
func TestStatsStopDiscardsAndJoinsTheLanes(t *testing.T) {
	for _, row := range []struct {
		name    string
		honours bool
		within  time.Duration
	}{
		{"handler_honours_ctx", true, 3 * time.Second},
		{"handler_ignores_ctx", false, 300 * time.Millisecond},
	} {
		t.Run(row.name, func(t *testing.T) {
			c, pub := statsFixture(t)
			rej := admission.NewRejections(admission.RejectionsConfig{})
			marker := &recorder{}
			markerH := marker.handler()
			gate := make(chan struct{})
			var calls atomic.Int32
			var sawCancel atomic.Bool
			sub := startStatsWith(t, c, StatsConfig{Rejections: rej,
				Membership: membership{statsHostID: true, floodHostID: true},
				Handler: func(ctx context.Context, src subjects.Telemetry, s *messagingv1.ContainerStats) error {
					if src.HostID != floodHostID {
						return markerH(ctx, src, s)
					}
					calls.Add(1)
					if row.honours {
						<-ctx.Done()
						sawCancel.Store(true)
						return ctx.Err()
					}
					<-gate
					return nil
				}})
			release := sync.OnceFunc(func() { close(gate) })
			t.Cleanup(release)

			publishHostSample(t, pub, floodHostID, statsContainerID(0), nil)
			flushPub(t, pub)
			eventually(t, 5*time.Second, "host_02's first sample in the handler", func() bool { return calls.Load() == 1 })
			for i := 1; i <= 3; i++ {
				publishHostSample(t, pub, floodHostID, statsContainerID(i), nil)
			}
			publishSample(t, pub, statsContainerID(9), nil) // host_01, admitted after the three are queued
			flushPub(t, pub)
			eventually(t, 5*time.Second, "the host_01 marker handled", func() bool { return marker.count() == 1 })
			sub.mu.Lock()
			set := sub.set
			sub.mu.Unlock()

			ctx, cancel := context.WithTimeout(context.Background(), row.within)
			defer cancel()
			start := time.Now()
			err := sub.Stop(ctx)
			elapsed := time.Since(start)
			if row.honours {
				if err != nil {
					t.Fatalf("Stop: %v", err)
				}
				if !sawCancel.Load() || !isClosed(set.Done()) {
					t.Errorf("after Stop the handler saw cancellation %t and the lanes joined %t; want both",
						sawCancel.Load(), isClosed(set.Done()))
				}
			} else {
				if !errors.Is(err, context.DeadlineExceeded) || elapsed > time.Second {
					t.Errorf("Stop returned %v after %v, want a deadline error within about 1s", err, elapsed)
				}
				release()
				eventually(t, 3*time.Second, "the lanes joined once the handler returns", func() bool { return isClosed(set.Done()) })
			}
			if n := calls.Load(); n != 1 {
				t.Errorf("%d host_02 handler calls, want 1: the three queued samples are discarded at Stop", n)
			}
			if n := rej.Count(floodHostID, admission.ReasonStatsShed); n != 0 {
				t.Errorf("Count(%s, stats_shed) = %d, want 0: a sample discarded at Stop is never counted", floodHostID, n)
			}
		})
	}
}

func flushPub(t *testing.T, pub *nats.Conn) {
	t.Helper()
	if err := pub.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("publisher flush: %v", err)
	}
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// rejectedLines returns the "telemetry rejected" lines in logs, decoded.
func rejectedLines(logs *syncBuffer) []map[string]any {
	var lines []map[string]any
	for _, line := range strings.Split(logs.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && m["msg"] == "telemetry rejected" {
			lines = append(lines, m)
		}
	}
	return lines
}

// T-G — an undecodable payload is dropped with no handler call and does not kill the
// subscription: the very next good sample still arrives. There is no ack to withhold and no
// redelivery that could repair it (spec AC1, D10).
func TestStatsSubscriberDropsUndecodableSamples(t *testing.T) {
	c, pub := statsFixture(t)
	rec := &recorder{}
	startStats(t, c, rec.handler())

	subject, err := subjects.TelemetryStats(statsHostID, statsContainerID(1))
	if err != nil {
		t.Fatalf("stats subject: %v", err)
	}
	if err := pub.Publish(subject, []byte{0xff, 0xff, 0xff, 0xff}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	good := statsContainerID(2)
	publishSample(t, pub, good, nil)
	if err := pub.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("publisher flush: %v", err)
	}

	eventually(t, 5*time.Second, "the good sample after an undecodable one", func() bool { return rec.has(good) })
	if n := rec.count(); n != 1 {
		t.Errorf("%d handler calls, want 1: an undecodable payload reaches no handler", n)
	}
}

// T-H — Stop drains and is idempotent: it returns inside its deadline, a sample published
// afterwards reaches no handler, and a second call is a no-op (spec AC1, D9).
func TestStatsSubscriberStopDrains(t *testing.T) {
	c, pub := statsFixture(t)
	rec := &recorder{}
	sub := startStats(t, c, rec.handler())

	publishSample(t, pub, statsContainerID(1), nil)
	if err := pub.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("publisher flush: %v", err)
	}
	eventually(t, 5*time.Second, "the first sample handled", func() bool { return rec.count() == 1 })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Stop took %v, past its deadline", elapsed)
	}
	if err := sub.Stop(ctx); err != nil {
		t.Errorf("a second Stop returned %v, want nil: Stop is idempotent", err)
	}
	if sub.Dropped() != 0 {
		t.Errorf("Dropped() = %d after Stop, want 0", sub.Dropped())
	}

	publishSample(t, pub, statsContainerID(2), nil)
	if err := pub.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("publisher flush: %v", err)
	}
	if err := c.Conn().FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("subscriber flush: %v", err)
	}
	if n := rec.count(); n != 1 {
		t.Errorf("%d handler calls after Stop, want the 1 from before it", n)
	}
}

// T-I — invariant 6, the negative control for the one guard this task builds. The stats path is
// ephemeral by construction, and the structural proof is that this package cannot reach the
// durable one: no file names a jetstream or dedupe identifier and none imports either package.
// An import added to "reuse the consumer" or a dedupe cache added to "stop duplicate samples"
// fails here rather than at review (MVP_DESIGN.md:79-84; spec AC1, D12).
func TestStatsPathNamesNoJetStreamOrDedupe(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading the package directory: %v", err)
	}
	forbidden := []string{"jetstream", "dedupe"}
	var scanned int
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		// Comments are deliberately not parsed: the guard is about code, and client.go:73
		// legitimately explains in prose which package may reach Conn().
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		scanned++
		for _, imp := range file.Imports {
			for _, word := range forbidden {
				if strings.Contains(strings.ToLower(imp.Path.Value), word) {
					t.Errorf("%s imports %s: the stats path may not reach %s", name, imp.Path.Value, word)
				}
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			for _, word := range forbidden {
				if strings.Contains(strings.ToLower(id.Name), word) {
					t.Errorf("%s names the identifier %q: the stats path is ephemeral, with no durable consumer and no dedupe cache", name, id.Name)
				}
			}
			return true
		})
	}
	if scanned == 0 {
		t.Fatal("no non-test Go file scanned: the guard would pass vacuously")
	}
}

// T4 (spec L1-M1-B02) — invariant 8 on the Core NATS path, under invariant 6: a sample naming
// another host, or on a subject the parser refuses, is counted and dropped (there is no settle
// to observe; that absence is the drop), and the next legitimate sample still reaches the
// handler (AC1, AC2, AC4; D2, D4). T7 (spec L1-M1-B03) is the unregistered_host row: a
// consistent sample from host_02, which the default registry does not hold (AC1, AC2; D1, D5).
func TestRejectedSampleIsDropped(t *testing.T) {
	const spoofHost = "host_02"
	spoofContainer := strings.Repeat("2", 64)
	for _, row := range []struct {
		name       string
		refused    bool // a sixth token: the subscription admits it, the parser refuses it
		consistent bool // the sample names its own subject's host and container
		host       string
		reason     admission.Reason
	}{
		{"sample_names_another_host", false, false, spoofHost, admission.ReasonHostMismatch},
		{"subject_the_parser_refuses", true, false, admission.Unattributed, admission.ReasonInvalidSubject},
		{"unregistered_host", false, true, spoofHost, admission.ReasonUnregisteredHost},
	} {
		t.Run(row.name, func(t *testing.T) {
			c, pub := statsFixture(t)
			logs := &syncBuffer{}
			rej := admission.NewRejections(admission.RejectionsConfig{Logger: logging.New(logs, slog.LevelDebug)})
			var mu sync.Mutex
			var got []subjects.Telemetry
			startStatsWith(t, c, StatsConfig{Rejections: rej,
				Handler: func(_ context.Context, src subjects.Telemetry, _ *messagingv1.ContainerStats) error {
					mu.Lock()
					defer mu.Unlock()
					got = append(got, src)
					return nil
				}})

			subject, err := subjects.TelemetryStats(spoofHost, spoofContainer)
			if err != nil {
				t.Fatalf("stats subject: %v", err)
			}
			if row.refused {
				subject += ".x"
			}
			sample := &messagingv1.ContainerStats{
				SchemaVersion: 1, HostId: statsHostID, ContainerId: statsContainerID(1), MemoryUsedBytes: 666,
			}
			if row.consistent {
				sample.HostId, sample.ContainerId = spoofHost, spoofContainer
			}
			body, err := proto.Marshal(sample)
			if err != nil {
				t.Fatalf("marshalling the spoof: %v", err)
			}
			if err := pub.Publish(subject, body); err != nil {
				t.Fatalf("publishing the spoof: %v", err)
			}
			publishSample(t, pub, statsContainerID(1), nil) // after the spoof on one connection, so handled after it
			if err := pub.FlushTimeout(3 * time.Second); err != nil {
				t.Fatalf("publisher flush: %v", err)
			}
			eventually(t, 5*time.Second, "the legitimate sample", func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(got) > 0
			})

			mu.Lock()
			defer mu.Unlock()
			want := subjects.Telemetry{Kind: subjects.KindStats, HostID: statsHostID, ContainerID: statsContainerID(1)}
			if len(got) != 1 || got[0] != want {
				t.Errorf("handler calls %+v, want only the legitimate %+v", got, want)
			}
			if n := rej.Count(row.host, row.reason); n != 1 {
				t.Errorf("Count(%q, %s) = %d, want 1", row.host, row.reason, n)
			}
			for _, r := range admission.Reasons() {
				if n := rej.Count(statsHostID, r); n != 0 {
					t.Errorf("Count(%s, %s) = %d, want 0: the spoof is never counted under the host it names", statsHostID, r, n)
				}
			}
			lines := rejectedLines(logs)
			if len(lines) != 1 || lines[0]["host_id"] != row.host || lines[0]["reason"] != string(row.reason) {
				t.Errorf("telemetry rejected lines %v, want exactly one with host_id %q and reason %s", lines, row.host, row.reason)
			}
		})
	}
}
