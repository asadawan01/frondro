package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The unit harness (spec §10): an embedded operator-mode nats-server holding OBS_METRICS and
// KV_OBS_METRICS_STATE as committed, the writer connected under the committed
// users.metrics-writer grants, an admin publisher, and metricstorefake wrapped to record each
// import's 2xx by tier and to block or fail per host, per op and per tier. Every harness case ends
// asserting zero permission violations.

const repoRoot = "../../../../"

func cid(n int) string { return fmt.Sprintf("%064x", n) }

// ---- the metric store

type imported struct {
	host   string
	tier   metricstore.Tier
	at     time.Time // the 2xx
	points int
	series []metricstore.Series
}

type exported struct {
	scope        metricstore.Scope
	from, to, at time.Time // at: when the call began
}

// fakeStore is metricstorefake with each import's 2xx time recorded by tier, per-host raw-import
// gates, a hook run before every Export (to block or refuse it) with the exports in flight
// counted, hooks run before each tier's Usage with the probe's start time, and failures by op —
// for every tier, or for the rollup tier only.
type fakeStore struct {
	*metricstorefake.Store
	mu            sync.Mutex
	imports       []imported
	exports       []exported
	gates         map[string]chan struct{}
	usageHook     func(ctx context.Context, started time.Time) error // the raw tier's probes
	rollUsageHook func(ctx context.Context, started time.Time) error // the rollup tier's probes
	rollBytes     func() uint64                                      // when set, the rollup tier's Usage.DataBytes (L2-M1-B04)
	exportHook    func(ctx context.Context, scope metricstore.Scope, from, to time.Time) error
	failErr       error
	failOn        []string
	rollFailErr   error
	rollFailOn    []string
	inFlight      int
	maxInFlight   int
}

func newFakeStore(epoch int64) *fakeStore {
	f := &fakeStore{Store: metricstorefake.New(), gates: map[string]chan struct{}{}}
	f.SetUsage(metricstore.Raw, metricstore.Usage{StartUnix: epoch})
	f.SetUsage(metricstore.Rollup, metricstore.Usage{StartUnix: epoch})
	f.Fail = func(op string, tier metricstore.Tier) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case slices.Contains(f.failOn, op):
			return f.failErr
		case tier == metricstore.Rollup && slices.Contains(f.rollFailOn, op):
			return f.rollFailErr
		}
		return nil
	}
	return f
}

func (f *fakeStore) Import(ctx context.Context, tier metricstore.Tier, series []metricstore.Series) error {
	host := series[0].Scope.HostID
	f.mu.Lock()
	gate := f.gates[host]
	f.mu.Unlock()
	if gate != nil && tier == metricstore.Raw {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := f.Store.Import(ctx, tier, series); err != nil {
		return err
	}
	n := 0
	for _, s := range series {
		n += len(s.Samples)
	}
	f.mu.Lock()
	f.imports = append(f.imports, imported{host: host, tier: tier, at: time.Now(), points: n, series: series})
	f.mu.Unlock()
	return nil
}

func (f *fakeStore) Export(ctx context.Context, tier metricstore.Tier, scope metricstore.Scope, from, to time.Time) ([]metricstore.Series, error) {
	f.mu.Lock()
	f.exports = append(f.exports, exported{scope: scope, from: from, to: to, at: time.Now()})
	f.inFlight++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	hook := f.exportHook
	f.mu.Unlock()
	defer f.set(func(f *fakeStore) { f.inFlight-- })
	if hook != nil {
		if err := hook(ctx, scope, from, to); err != nil {
			return nil, err
		}
	}
	return f.Store.Export(ctx, tier, scope, from, to)
}

func (f *fakeStore) Usage(ctx context.Context, tier metricstore.Tier) (metricstore.Usage, error) {
	f.mu.Lock()
	hook, bytes := f.usageHook, f.rollBytes
	if tier == metricstore.Rollup {
		hook = f.rollUsageHook
	}
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, time.Now()); err != nil {
			return metricstore.Usage{}, err
		}
	}
	u, err := f.Store.Usage(ctx, tier)
	if err == nil && tier == metricstore.Rollup && bytes != nil {
		u.DataBytes = bytes()
	}
	return u, err
}

// fakeDeleter is the fake's Delete and ForceMerge — recorded in Calls, failed by failOps "delete" and
// "merge" — with its own auth-retry count, and each successful delete's time (L2-M1-B04 §6.11).
type fakeDeleter struct {
	*fakeStore
	retries atomic.Uint64
	mu      sync.Mutex
	deletes []deleted
}

type deleted struct {
	tier  metricstore.Tier
	scope metricstore.Scope
	at    time.Time
}

func (d *fakeDeleter) Delete(ctx context.Context, tier metricstore.Tier, scope metricstore.Scope) error {
	if err := d.Store.Delete(ctx, tier, scope); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deletes = append(d.deletes, deleted{tier: tier, scope: scope, at: time.Now()})
	return nil
}

func (d *fakeDeleter) AuthRetries() uint64 { return d.retries.Load() }

// deletesIn is the successful deletes on tier, in order.
func (d *fakeDeleter) deletesIn(tier metricstore.Tier) []deleted {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []deleted
	for _, x := range d.deletes {
		if x.tier == tier {
			out = append(out, x)
		}
	}
	return out
}

func (f *fakeStore) set(fn func(f *fakeStore)) { f.mu.Lock(); defer f.mu.Unlock(); fn(f) }

func (f *fakeStore) shut(host string) {
	f.set(func(f *fakeStore) { f.gates[host] = make(chan struct{}) })
}

func (f *fakeStore) open(host string) {
	f.set(func(f *fakeStore) {
		if g := f.gates[host]; g != nil {
			close(g)
			delete(f.gates, host)
		}
	})
}

// importsOf is host's successful raw-tier imports, in order.
func (f *fakeStore) importsOf(host string) []imported { return f.importsIn(metricstore.Raw, host) }

// importsIn is host's successful imports into tier, in order.
func (f *fakeStore) importsIn(tier metricstore.Tier, host string) []imported {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []imported
	for _, i := range f.imports {
		if i.host == host && i.tier == tier {
			out = append(out, i)
		}
	}
	return out
}

// exportsOf is host's exports, in order.
func (f *fakeStore) exportsOf(host string) []exported {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []exported
	for _, e := range f.exports {
		if e.scope.HostID == host {
			out = append(out, e)
		}
	}
	return out
}

// failOps makes the listed fake ops fail with err on every tier (nil clears it). The fake's Fail
// hook is set once, in newFakeStore, and reads this under f.mu, so a running writer never races
// the change.
func (f *fakeStore) failOps(err error, ops ...string) {
	f.set(func(f *fakeStore) { f.failErr, f.failOn = err, ops })
}

// failRollup makes the listed ops fail with err on the rollup tier only (nil clears it).
func (f *fakeStore) failRollup(err error, ops ...string) {
	f.set(func(f *fakeStore) { f.rollFailErr, f.rollFailOn = err, ops })
}

// ---- NATS

type harness struct {
	t      *testing.T
	srv    *server.Server
	op     *natstest.Operator
	admin  *nats.Conn
	js     natsjs.JetStream
	grants natsgrants.Grants

	mu         sync.Mutex
	violations int
}

// newHarness starts the server and provisions the two committed streams; tweak edits a stream
// definition, by name, before it is created.
func newHarness(t *testing.T, tweak func(name string, c *natsjs.StreamConfig)) *harness {
	t.Helper()
	h := &harness{t: t, op: natstest.NewOperator(t)}
	opts := natstest.Options(t)
	h.op.Configure(opts)
	h.srv = natstest.Start(t, opts)
	file, err := natsgrants.Load(repoRoot + natsgrants.Path)
	if err != nil {
		t.Fatal(err)
	}
	h.grants = file.Users[ConsumerWriter]
	h.admin = h.connect("admin", nil, "")
	if h.js, err = natsjs.New(h.admin); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{StreamMetrics, "KV_OBS_METRICS_STATE"} {
		cfg := committedStream(t, name)
		if tweak != nil {
			tweak(name, &cfg)
		}
		if _, err := h.js.CreateStream(t.Context(), cfg); err != nil {
			t.Fatalf("creating %s: %v", name, err)
		}
	}
	t.Cleanup(func() {
		if n := h.violationCount(); n != 0 {
			t.Errorf("%d permission violations under the committed grants; want 0", n)
		}
	})
	return h
}

func (h *harness) violationCount() int { h.mu.Lock(); defer h.mu.Unlock(); return h.violations }

func (h *harness) connect(name string, g *natsgrants.Grants, inbox string) *nats.Conn {
	h.t.Helper()
	opts := []nats.Option{nats.UserCredentials(h.op.Creds(h.t, name, g)), nats.MaxReconnects(-1),
		nats.ReconnectWait(50 * time.Millisecond), nats.ReconnectBufSize(-1),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				h.mu.Lock()
				h.violations++
				h.mu.Unlock()
			}
		})}
	if inbox != "" {
		opts = append(opts, nats.CustomInboxPrefix(inbox))
	}
	nc, err := nats.Connect(h.srv.ClientURL(), opts...)
	if err != nil {
		h.t.Fatalf("connecting %s: %v", name, err)
	}
	h.t.Cleanup(nc.Close)
	return nc
}

func committedStream(t *testing.T, name string) natsjs.StreamConfig {
	t.Helper()
	raw, err := os.ReadFile(repoRoot + "deploy/nats/streams/" + name + ".json") //nolint:gosec // G304: a committed stream file
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Name              string   `json:"name"`
		Subjects          []string `json:"subjects"`
		Discard           string   `json:"discard"`
		AllowDirect       bool     `json:"allow_direct"`
		AllowRollup       bool     `json:"allow_rollup_hdrs"`
		DenyDelete        bool     `json:"deny_delete"`
		MaxAge            string   `json:"max_age"`
		MaxBytes          string   `json:"max_bytes"`
		MaxMsgsPerSubject int64    `json:"max_msgs_per_subject"`
		DuplicateWindow   string   `json:"duplicate_window"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	maxAge, err1 := time.ParseDuration(d.MaxAge)
	dup, err2 := time.ParseDuration(d.DuplicateWindow)
	maxBytes, err3 := logstore.ParseBytes(d.MaxBytes)
	if err := errors.Join(err1, err2, err3); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	discard := natsjs.DiscardOld
	if d.Discard == "new" {
		discard = natsjs.DiscardNew
	}
	return natsjs.StreamConfig{Name: d.Name, Subjects: d.Subjects, Storage: natsjs.FileStorage, Retention: natsjs.LimitsPolicy,
		Discard: discard, AllowDirect: d.AllowDirect, AllowRollup: d.AllowRollup, DenyDelete: d.DenyDelete, MaxAge: maxAge,
		MaxBytes: maxBytes, MaxMsgsPerSubject: d.MaxMsgsPerSubject, Duplicates: dup, Replicas: 1}
}

// ---- batches

// sampleRun is n samples one second apart from t0, every gauge and counter set.
func sampleRun(t0 time.Time, n int) []*messagingv1.ContainerMetrics_Sample {
	out := make([]*messagingv1.ContainerMetrics_Sample, n)
	for i := range n {
		out[i] = &messagingv1.ContainerMetrics_Sample{TimestampUnixNano: t0.Add(time.Duration(i) * time.Second).UnixNano(),
			CpuUsageNanosecondsTotal: uint64(i+1) * 250_000_000, NetworkRxBytesTotal: uint64(i+1) * 1000, NetworkTxBytesTotal: uint64(i+1) * 500,
			MemoryUsedBytes: 64 << 20, MemoryLimitBytes: 1 << 30, OnlineCpus: 2}
	}
	return out
}

// pointsPer is a sampleRun part's points: six series, no peaks.
const pointsPer = 6

func partOf(n int, t0 time.Time, samples int) *messagingv1.ContainerMetrics {
	return &messagingv1.ContainerMetrics{ContainerId: cid(n),
		Identity: &messagingv1.ContainerMetrics_Identity{Name: fmt.Sprintf("c%d", n), ComposeProject: "p", ComposeService: "s"},
		Samples:  sampleRun(t0, samples)}
}

func batchOf(host string, parts ...*messagingv1.ContainerMetrics) *messagingv1.ContainerMetricsBatch {
	return &messagingv1.ContainerMetricsBatch{SchemaVersion: 1, HostId: host, ResolutionMs: 1000, Containers: parts}
}

func (h *harness) publishRaw(subject string, data []byte) {
	h.t.Helper()
	if _, err := h.js.Publish(context.Background(), subject, data); err != nil {
		h.t.Fatalf("publishing: %v", err)
	}
}

// publishOn sends b on host's subject, whatever b's host_id says.
func (h *harness) publishOn(host string, b proto.Message) {
	h.t.Helper()
	subj, err := subjects.MetricsStats(host)
	if err != nil {
		h.t.Fatal(err)
	}
	data, err := proto.Marshal(b)
	if err != nil {
		h.t.Fatal(err)
	}
	h.publishRaw(subj, data)
}

func (h *harness) send(b *messagingv1.ContainerMetricsBatch) {
	h.t.Helper()
	h.publishOn(b.GetHostId(), b)
}

func (h *harness) consumerInfo() *natsjs.ConsumerInfo {
	h.t.Helper()
	c, err := h.js.Consumer(context.Background(), StreamMetrics, ConsumerWriter)
	if err != nil {
		h.t.Fatal(err)
	}
	info, err := c.Info(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	return info
}

// stateOf is host's stored document, nil when there is none.
func (h *harness) stateOf(host string) *messagingv1.MetricsState {
	h.t.Helper()
	st, err := loadDocument(context.Background(), h.admin, host, 2*time.Second)
	if err != nil {
		h.t.Fatal(err)
	}
	if st.GetHostId() == "" {
		return nil
	}
	return st
}

// ---- the writer

func testTuning() tuning {
	return tuning{DurableWait: 300 * time.Millisecond, AckWait: 2 * time.Second, ProgressEvery: 600 * time.Millisecond,
		MaxAckPending: 1024, PullMaxMessages: 256, MaxHosts: 1024, MaxRecords: 4096, StateInterval: 50 * time.Millisecond,
		ProbeInterval: 50 * time.Millisecond, IOTimeout: 2 * time.Second, SetupTimeout: 5 * time.Second, InfoInterval: 100 * time.Millisecond,
		ReadyInfoMaxAge: 15 * time.Second, ReadyProbeMaxAge: 3 * time.Second, RetryBase: 20 * time.Millisecond, RetryCap: 200 * time.Millisecond,
		LossMargin: time.Second, MaxUnresolvedRanges: 4096, StopGrace: 300 * time.Millisecond, LogEvery: time.Minute,
		RollupChunk: 2 * time.Minute, RollupJobContainers: 2, RollupJobBudget: 200 * time.Millisecond, RollupSearchSlots: 4,
		RollupVisibleWait: 100 * time.Millisecond, RollupRetentionGuard: time.Hour, RollupImportBytes: 4 << 20,
		CleanupEvery: 50 * time.Millisecond, CleanupBatch: 2, CleanupSlots: 4, BudgetSettle: 100 * time.Millisecond, BudgetLease: 2 * time.Second}
}

// idleRollup is the harness's default rollup (L2-M1-B03 D26): under a 100-year delay nothing is
// ever due, and under a 100-year raw retention no loaded watermark is behind the horizon, so B02's
// cases see no rollup activity.
func idleRollup() rollupConfig {
	return rollupConfig{Resolution: time.Minute, Delay: 876000 * time.Hour, RawRetention: 876000 * time.Hour}
}

// testRollup is the rollup cases' configuration: 1-minute windows, final an hour after their end.
func testRollup() rollupConfig {
	return rollupConfig{Resolution: time.Minute, Delay: time.Hour, RawRetention: DefaultRawRetention}
}

type running struct {
	w  *writer
	m  *metrics.MetricsWriter
	nc *nats.Conn
}

// start builds and starts a writer with the idle rollup on its own connection under the committed
// grants; cleanup stops it.
func (h *harness) start(t tuning, st store, edit func(w *writer)) *running {
	h.t.Helper()
	return h.startRollup(t, idleRollup(), st, edit)
}

// startRollup is start with the rollup configuration rc.
func (h *harness) startRollup(t tuning, rc rollupConfig, st store, edit func(w *writer)) *running {
	h.t.Helper()
	return h.startClean(t, rc, cleanupConfig{}, st, nil, edit)
}

// startClean is startRollup with cleanup's configuration cc and its deleter del (L2-M1-B04 §6.11).
func (h *harness) startClean(t tuning, rc rollupConfig, cc cleanupConfig, st store, del metricstore.Deleter, edit func(w *writer)) *running {
	h.t.Helper()
	r := &running{m: metrics.NewMetricsWriter(), nc: h.connect(ConsumerWriter, &h.grants, "_INBOX_metrics-writer")}
	w, err := newWriter(t, rc, cc, deps{Conn: r.nc, Store: st, Deleter: del, Metrics: r.m,
		Logger: slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))})
	if err != nil {
		h.t.Fatal(err)
	}
	if edit != nil {
		edit(w)
	}
	if err := w.Start(h.t.Context()); err != nil {
		h.t.Fatal(err)
	}
	r.w = w
	h.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = w.Stop(ctx)
	})
	return r
}

// crash abandons the writer and closes its connection: no drain, no settle.
func (r *running) crash() {
	r.w.abandon()
	r.nc.Close()
}

func (r *running) written(host string) uint64 { return r.m.BatchesWrittenTotal.With(host).Value() }

func await(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// awaitProbe waits for the writer's probers to hold a successful result.
func (r *running) awaitProbe(t *testing.T) {
	t.Helper()
	await(t, 5*time.Second, "successful probes of both tiers", func() bool { return r.w.prober.latest().ok() && r.w.rprober.latest().ok() })
}

// seed stores st as host's document, as an earlier writer would have.
func (h *harness) seed(host string, st *messagingv1.MetricsState) {
	h.t.Helper()
	data, err := proto.Marshal(st)
	if err != nil {
		h.t.Fatal(err)
	}
	key, err := subjects.MetricsStateSubject(host)
	if err != nil {
		h.t.Fatal(err)
	}
	h.publishRaw(key, data)
}

// watermark is host's published rollup watermark, 0 without a document.
func (h *harness) watermark(host string) int64 { return h.stateOf(host).GetRollupWatermarkUnixNano() }
