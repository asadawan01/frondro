package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/metrics"
)

// store is what the writer needs of metricstore.Client: import into either tier, export of the raw
// tier for the rollup, a range query of the rollup tier for cleanup's month discovery, each tier's
// Usage, and the client's own count of 401s retried (B01 H1; L2-M1-B03 D28; L2-M1-B04 D26).
type store interface {
	metricstore.Importer
	metricstore.Exporter
	metricstore.Querier
	metricstore.UsageReader
	AuthRetries() uint64
}

// deps are the writer's collaborators.
type deps struct {
	Conn    *nats.Conn
	Store   store
	Deleter metricstore.Deleter // required when cleanup is enabled (L2-M1-B04 D26)
	Metrics *metrics.MetricsWriter
	Logger  *slog.Logger     // nil → discard
	Now     func() time.Time // nil → time.Now
}

// writer owns the metrics-writer durable, its per-host lanes, one prober per tier and the info
// loop (spec §6). Every goroutine it starts is joined by Stop.
type writer struct {
	t        tuning
	rc       rollupConfig
	cleanCfg cleanupConfig
	d        deps
	js       natsjs.JetStream
	log      *slog.Logger
	now      func() time.Time
	m        *metrics.MetricsWriter
	rej      *admission.Rejections
	prober   *prober       // the raw tier's
	rprober  *prober       // the rollup tier's (L2-M1-B03 D12)
	slots    chan struct{} // rollup exports in flight, process-wide: a lane takes one without blocking (D10)

	cleanSlots chan struct{} // cleanup store calls in flight, process-wide, taken the same way (L2-M1-B04 D11)
	budget     *budget       // the rollup tier's budget across hosts (L2-M1-B04 D4)

	consuming  atomic.Bool
	lastInfo   atomic.Int64 // unix nanos of the last CONSUMER.INFO
	abandoned  atomic.Bool  // a crash (tests): no settle, no publish
	noProgress atomic.Bool  // tests only: suppress InProgress so AckWait lapses
	fatal      chan error

	lossMu sync.Mutex
	loss   lossAccountant

	heldMu sync.Mutex
	held   map[uint64]struct{} // stream sequences a lane holds unsettled (D26)

	mu               sync.Mutex
	lanes            map[string]*lane
	cons             natsjs.Consumer
	cc               natsjs.ConsumeContext
	runCtx           context.Context
	cancel           context.CancelFunc
	started, stopped bool
	wg, laneWG       sync.WaitGroup
}

// newWriter validates the tuning, the rollup's and cleanup's configuration (sanity only, D26) and
// the dependencies. It performs no I/O.
func newWriter(t tuning, rc rollupConfig, cc cleanupConfig, d deps) (*writer, error) {
	if err := errors.Join(t.check(), rc.check(), cc.check()); err != nil {
		return nil, err
	}
	switch {
	case d.Conn == nil:
		return nil, errors.New("metrics-writer: a NATS connection is required")
	case d.Store == nil:
		return nil, errors.New("metrics-writer: a metric store client is required")
	case d.Metrics == nil:
		return nil, errors.New("metrics-writer: metrics are required")
	case cc.enabled() && d.Deleter == nil:
		return nil, errors.New("metrics-writer: cleanup is enabled, so a metric store deleter is required")
	}
	js, err := natsjs.New(d.Conn)
	if err != nil {
		return nil, fmt.Errorf("metrics-writer: %w", err)
	}
	log := d.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	now := d.Now
	if now == nil {
		now = time.Now
	}
	w := &writer{t: t, rc: rc, cleanCfg: cc, d: d, js: js, log: log, now: now, m: d.Metrics, fatal: make(chan error, 1),
		held: map[uint64]struct{}{}, lanes: map[string]*lane{}, slots: make(chan struct{}, t.RollupSearchSlots),
		cleanSlots: make(chan struct{}, t.CleanupSlots), budget: newBudget(cc.RollupMaxDisk, t, d.Metrics, log)}
	w.rej = admission.NewRejections(admission.RejectionsConfig{Logger: log, Now: now, Total: d.Metrics.BatchesRejectedTotal})
	w.prober = newProber(d.Store, metricstore.Raw, t, now, d.Metrics, log)
	w.rprober = newProber(d.Store, metricstore.Rollup, t, now, d.Metrics, log)
	if del := d.Deleter; del != nil { // the deleter's 401 retries reach the same counter (L2-M1-B04 D12)
		w.prober.retries = func() uint64 { return d.Store.AuthRetries() + del.AuthRetries() }
	}
	return w, nil
}

// Start creates the durable and reads CONSUMER.INFO under the setup timeout (never STREAM.INFO,
// AccountInfo or js.KeyValue: all denied), starts both probers and the info loop, and consumes at
// once — no start fence (D24). Everything after setup runs on a context detached from ctx.
func (w *writer) Start(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return errors.New("metrics-writer: already started")
	}
	sctx, cancel := context.WithTimeout(ctx, w.t.SetupTimeout)
	defer cancel()
	cons, err := w.js.CreateOrUpdateConsumer(sctx, StreamMetrics, natsjs.ConsumerConfig{
		Durable:       ConsumerWriter,
		AckPolicy:     natsjs.AckExplicitPolicy,
		DeliverPolicy: natsjs.DeliverAllPolicy,
		AckWait:       w.t.AckWait,
		MaxAckPending: w.t.MaxAckPending,
		MaxDeliver:    -1, // a server-side drop at MaxDeliver would be an uncounted loss
		// FilterSubject: deliberately empty — the grant admits only the six-token CREATE (P01 F2).
	})
	if err != nil {
		return fmt.Errorf("metrics-writer: consumer %s on stream %s: %w", ConsumerWriter, StreamMetrics, err)
	}
	info, err := cons.Info(sctx) // after the create: a fresh durable reports FirstSeq-1 (gotcha 3)
	if err != nil {
		return fmt.Errorf("metrics-writer: consumer info %s: %w", ConsumerWriter, err)
	}
	now := w.now()
	w.loss = newLossAccountant(info.Delivered.Stream, info.NumAckPending, now, w.t)
	w.m.ConsumerPending.Set(int64(info.NumPending)) //nolint:gosec // G115: a server-reported count
	w.lastInfo.Store(now.UnixNano())
	w.cons = cons

	w.runCtx, w.cancel = context.WithCancel(context.WithoutCancel(ctx))
	cc, err := cons.Consume(func(msg natsjs.Msg) { w.handle(w.runCtx, msg) },
		natsjs.PullMaxMessages(w.t.PullMaxMessages),
		natsjs.ConsumeErrHandler(func(_ natsjs.ConsumeContext, err error) {
			if errors.Is(err, natsjs.ErrConsumerDeleted) {
				w.sendFatal(fmt.Errorf("metrics-writer: consumer %s: %w", ConsumerWriter, err))
				return
			}
			w.log.Debug("metrics consume", slog.Any("error", err))
		}))
	if err != nil {
		w.cancel()
		return fmt.Errorf("metrics-writer: consume %s: %w", ConsumerWriter, err)
	}
	w.cc, w.started = cc, true
	w.consuming.Store(true)
	w.wg.Add(3)
	go func() { defer w.wg.Done(); w.prober.run(w.runCtx) }()
	go func() { defer w.wg.Done(); w.rprober.run(w.runCtx) }()
	go w.infoLoop(w.runCtx)
	w.log.Info("metrics-writer consuming", slog.String("stream", StreamMetrics), slog.String("consumer", ConsumerWriter),
		slog.String("durable_wait", w.t.DurableWait.String()), slog.String("ack_wait", w.t.AckWait.String()),
		slog.Int("max_ack_pending", w.t.MaxAckPending), slog.Int("pending_at_start", info.NumAckPending))
	return nil
}

// infoLoop refreshes metrics_writer_consumer_pending and the readiness view, and resolves the
// loss accountant's ranges whose horizon has passed (D4).
func (w *writer) infoLoop(ctx context.Context) {
	defer w.wg.Done()
	tick := time.NewTicker(w.t.InfoInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		ictx, cancel := context.WithTimeout(ctx, w.t.IOTimeout)
		info, err := w.cons.Info(ictx)
		cancel()
		if err != nil {
			w.log.Debug("metrics consumer info failed", slog.Any("error", err))
		} else {
			w.m.ConsumerPending.Set(int64(info.NumPending)) //nolint:gosec // G115: a server-reported count
			w.lastInfo.Store(w.now().UnixNano())
		}
		w.lossTick()
	}
}

// Stop drains the subscription (never ConsumeContext.Stop, which discards buffered messages),
// gives the lanes StopGrace to settle what is already durable and publish their documents, then
// abandons the rest unsettled — they redeliver to the next run — and joins every goroutine (D27).
func (w *writer) Stop(ctx context.Context) error {
	w.mu.Lock()
	if !w.started || w.stopped {
		w.mu.Unlock()
		return nil
	}
	w.stopped = true
	cc := w.cc
	w.mu.Unlock()

	var err error
	cc.Drain()
	select {
	case <-cc.Closed():
	case <-ctx.Done():
		err = fmt.Errorf("metrics-writer: consumer %s did not drain: %w", ConsumerWriter, ctx.Err())
	}
	w.consuming.Store(false)
	lanes := w.snapshotLanes()
	for _, l := range lanes {
		close(l.stop)
	}
	grace := time.NewTimer(w.t.StopGrace)
	defer grace.Stop()
wait:
	for _, l := range lanes {
		select {
		case <-l.done:
		case <-grace.C:
			w.log.Warn("metrics lanes not settled in time; the rest redelivers")
			break wait
		case <-ctx.Done():
			break wait
		}
	}
	w.lossTick()
	w.cancel()
	w.laneWG.Wait()
	w.wg.Wait()
	w.log.Info("metrics-writer stopped")
	return err
}

// abandon is a crash (tests): no drain, no settle, no publish.
func (w *writer) abandon() {
	w.abandoned.Store(true)
	w.mu.Lock()
	cc, cancel := w.cc, w.cancel
	w.stopped = true
	w.mu.Unlock()
	if cc != nil {
		cc.Stop()
	}
	if cancel != nil {
		cancel()
	}
	w.laneWG.Wait()
	w.wg.Wait()
	w.consuming.Store(false)
}

func (w *writer) sendFatal(err error) {
	select {
	case w.fatal <- err:
	default:
	}
}

// Fatal delivers the first unrecoverable error: the durable deleted under a running consume.
func (w *writer) Fatal() <-chan error { return w.fatal }

func (w *writer) snapshotLanes() []*lane {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]*lane, 0, len(w.lanes))
	for _, l := range w.lanes {
		out = append(out, l)
	}
	return out
}

// hold records a stream sequence a lane now holds; false when one already does (D26).
func (w *writer) hold(seq uint64) bool {
	w.heldMu.Lock()
	defer w.heldMu.Unlock()
	if _, ok := w.held[seq]; ok {
		return false
	}
	w.held[seq] = struct{}{}
	return true
}

func (w *writer) release(seq uint64) {
	w.heldMu.Lock()
	delete(w.held, seq)
	w.heldMu.Unlock()
}

// Readiness check values (D19).
const (
	checkOK          = "ok"
	checkStarting    = "starting"
	checkStale       = "stale"
	checkUnavailable = "unavailable"
	checkAuth        = "auth"
	checkReadOnly    = "read_only"
	checkDown        = "disconnected"
)

// Ready reports NATS, the consumer, the raw tier (store) and the rollup tier (rollup) (D19;
// L2-M1-B03 D12): not ready while connecting, before the consume starts, when the last
// CONSUMER.INFO is over ReadyInfoMaxAge old, or when a tier's last probe failed, is over
// ReadyProbeMaxAge old, or reports it read-only. A rollup tier outage makes the writer not ready
// while ingest goes on. It makes no request of its own.
func (w *writer) Ready() (bool, map[string]string) {
	now := w.now()
	checks := map[string]string{"nats": checkOK, "consumer": checkOK, "store": checkOK, "rollup": checkOK}
	if !w.d.Conn.IsConnected() {
		checks["nats"] = checkDown
	}
	switch last := w.lastInfo.Load(); {
	case !w.consuming.Load():
		checks["consumer"] = checkStarting
	case last == 0 || now.Sub(time.Unix(0, last)) > w.t.ReadyInfoMaxAge:
		checks["consumer"] = checkStale
	}
	checks["store"] = w.prober.latest().readiness(now, w.t.ReadyProbeMaxAge)
	checks["rollup"] = w.rprober.latest().readiness(now, w.t.ReadyProbeMaxAge)
	for _, v := range checks {
		if v != checkOK {
			return false, checks
		}
	}
	return true, checks
}
