package archive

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
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/packages/metrics"
)

// Deps are the archiver's collaborators. Reader is used for Newest only.
type Deps struct {
	Conn    *nats.Conn
	Writer  logstore.Writer
	Reader  logstore.Reader
	Store   logstore.Prober
	Metrics *metrics.Archiver
	Logger  *slog.Logger     // nil → discard
	Now     func() time.Time // nil → time.Now
}

// Archiver owns the log-archiver durable, its per-host lanes, the store prober and the info
// ticker. Every goroutine it starts is joined by Stop.
type Archiver struct {
	cfg      Config
	d        Deps
	js       natsjs.JetStream
	log      *slog.Logger
	now      func() time.Time
	m        *metrics.Archiver
	rej      *admission.Rejections
	prober   *prober
	maxHosts int // maxHosts; tests lower it
	docBytes int // maxStateBytes; tests lower it

	gen        atomic.Uint64 // the gap generation (§6.6)
	abandoned  atomic.Bool   // a crash (test) or a fail-stop: no ack, no publish
	noProgress atomic.Bool   // test only: suppress InProgress so AckWait lapses
	consuming  atomic.Bool
	lastInfo   atomic.Int64 // unix nanos of the last CONSUMER.INFO
	fatal      chan error

	expMu  sync.Mutex
	exp    expiry
	stream natsjs.Stream

	mu         sync.Mutex
	lanes      map[string]*lane
	cons       natsjs.Consumer
	cc         natsjs.ConsumeContext
	runCtx     context.Context
	cancel     context.CancelFunc
	fenceStop  chan struct{}
	started    bool
	wg, laneWG sync.WaitGroup
}

// New validates the configuration and dependencies. It performs no I/O.
func New(cfg Config, d Deps) (*Archiver, error) {
	if err := cfg.check(); err != nil {
		return nil, err
	}
	switch {
	case d.Conn == nil:
		return nil, errors.New("archive: a NATS connection is required")
	case d.Writer == nil || d.Reader == nil || d.Store == nil:
		return nil, errors.New("archive: a store writer, reader and prober are required")
	case d.Metrics == nil:
		return nil, errors.New("archive: metrics are required")
	}
	js, err := natsjs.New(d.Conn)
	if err != nil {
		return nil, fmt.Errorf("archive: %w", err)
	}
	log := d.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	now := d.Now
	if now == nil {
		now = time.Now
	}
	a := &Archiver{cfg: cfg, d: d, js: js, log: log, now: now, m: d.Metrics, maxHosts: maxHosts, docBytes: maxStateBytes,
		lanes: map[string]*lane{}, fatal: make(chan error, 1), fenceStop: make(chan struct{})}
	a.rej = admission.NewRejections(admission.RejectionsConfig{Logger: log, Now: now, Total: d.Metrics.RejectedTotal})
	a.prober = newProber(d.Store, now, d.Metrics, log)
	return a, nil
}

// Start creates the durable under the setup timeout, reads STREAM.INFO and CONSUMER.INFO, starts
// the prober and the info ticker, and consumes — after the start fence when the previous run left
// messages pending (D2(b)). Everything after setup runs on a context detached from ctx.
func (a *Archiver) Start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.started {
		return errors.New("archive: already started")
	}
	sctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	cons, err := a.js.CreateOrUpdateConsumer(sctx, StreamArchive, natsjs.ConsumerConfig{
		Durable:       ConsumerArchiver,
		AckPolicy:     natsjs.AckExplicitPolicy,
		DeliverPolicy: natsjs.DeliverAllPolicy,
		AckWait:       a.cfg.AckWait,
		MaxAckPending: a.cfg.MaxAckPending,
		MaxDeliver:    -1, // a server-side drop at MaxDeliver would be an uncounted loss (D1)
		// FilterSubject: deliberately empty — the committed grant names the six-token CREATE only.
	})
	if err != nil {
		return fmt.Errorf("archive: consumer %s on stream %s: %w", ConsumerArchiver, StreamArchive, err)
	}
	stream, err := a.js.Stream(sctx, StreamArchive)
	if err != nil {
		return fmt.Errorf("archive: stream info %s: %w", StreamArchive, err)
	}
	info, err := cons.Info(sctx) // after the create: a fresh durable reports FirstSeq-1 (gotcha 1)
	if err != nil {
		return fmt.Errorf("archive: consumer info %s: %w", ConsumerArchiver, err)
	}
	a.cons, a.stream, a.started = cons, stream, true
	a.exp = expiry{next: info.Delivered.Stream + 1, fence: info.NumAckPending > 0, p0: info.NumAckPending,
		startDelivered: info.Delivered.Stream, startAckFloor: info.AckFloor.Stream, seen: map[uint64]struct{}{}}
	a.m.ConsumerPending.Set(int64(info.NumPending)) //nolint:gosec // G115: a server-reported count
	a.lastInfo.Store(a.now().UnixNano())

	a.runCtx, a.cancel = context.WithCancel(context.WithoutCancel(ctx))
	a.wg.Add(3)
	go func() { defer a.wg.Done(); a.prober.run(a.runCtx) }()
	go a.infoLoop(a.runCtx)
	fence := time.Duration(0)
	if a.exp.fence {
		fence = a.cfg.AckWait + fenceMargin
	}
	go a.consumeAfter(a.runCtx, fence)
	a.log.Info("archiver started", slog.String("stream", StreamArchive), slog.String("consumer", ConsumerArchiver),
		slog.Int("max_ack_pending", a.cfg.MaxAckPending), slog.Int("pull_max_messages", a.cfg.PullMaxMessages),
		slog.String("ack_wait", a.cfg.AckWait.String()), slog.String("durable_wait", a.cfg.DurableWait.String()),
		slog.Int("pending_at_start", info.NumAckPending), slog.String("fence", fence.String()))
	return nil
}

// consumeAfter holds the first pull for the fence, so every message the previous run left
// pending is redelivered, sorted, before any new one (F3, F4).
func (a *Archiver) consumeAfter(ctx context.Context, fence time.Duration) {
	defer a.wg.Done()
	if fence > 0 {
		t := time.NewTimer(fence)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return
		case <-a.fenceStop:
			return
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	select {
	case <-a.fenceStop:
		return
	default:
	}
	cc, err := a.cons.Consume(func(msg natsjs.Msg) { a.handle(ctx, msg) },
		natsjs.PullMaxMessages(a.cfg.PullMaxMessages),
		natsjs.ConsumeErrHandler(func(_ natsjs.ConsumeContext, err error) {
			a.log.Debug("archive consume", slog.Any("error", err))
		}))
	if err != nil {
		a.sendFatal(fmt.Errorf("archive: consume %s: %w", ConsumerArchiver, err))
		return
	}
	a.cc = cc
	a.consuming.Store(true)
}

// infoLoop refreshes archive_consumer_pending and the readiness view, and settles skipped
// sequences the dispatch path could not.
func (a *Archiver) infoLoop(ctx context.Context) {
	defer a.wg.Done()
	tick := time.NewTicker(infoInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		ictx, cancel := context.WithTimeout(ctx, ioTimeout)
		info, err := a.cons.Info(ictx)
		cancel()
		if err != nil {
			a.log.Debug("archive consumer info failed", slog.Any("error", err))
		} else {
			a.m.ConsumerPending.Set(int64(info.NumPending)) //nolint:gosec // G115: a server-reported count
			a.lastInfo.Store(a.now().UnixNano())
		}
		a.expMu.Lock()
		a.resolveLocked(ctx)
		a.expMu.Unlock()
	}
}

// Stop drains the subscription (never ConsumeContext.Stop, which discards buffered messages),
// gives every lane DurableWait + 7 s to write, ack what comes due and publish its document, then
// abandons the rest unacked and joins every goroutine.
func (a *Archiver) Stop(ctx context.Context) error {
	a.mu.Lock()
	if !a.started {
		a.mu.Unlock()
		return nil
	}
	select {
	case <-a.fenceStop:
	default:
		close(a.fenceStop)
	}
	cc := a.cc
	a.mu.Unlock()

	var err error
	if cc != nil {
		cc.Drain()
		select {
		case <-cc.Closed():
		case <-ctx.Done():
			err = fmt.Errorf("archive: consumer %s did not drain: %w", ConsumerArchiver, ctx.Err())
		}
	}
	a.consuming.Store(false)
	deadline := time.NewTimer(a.cfg.DurableWait + stopGrace)
	defer deadline.Stop()
	for _, l := range a.snapshotLanes() {
		close(l.stop)
	}
	for _, l := range a.snapshotLanes() {
		select {
		case <-l.done:
		case <-deadline.C:
			a.log.Warn("archive lanes not drained in time; the rest redelivers")
		case <-ctx.Done():
		}
	}
	a.cancel()
	a.laneWG.Wait()
	a.wg.Wait()
	a.log.Info("archiver stopped")
	return err
}

// abandon is a crash: no drain, no ack, no publish (the tests' kill; a fail-stop's first half).
func (a *Archiver) abandon() {
	a.abandoned.Store(true)
	a.mu.Lock()
	if a.started {
		select {
		case <-a.fenceStop:
		default:
			close(a.fenceStop)
		}
	}
	cc, cancel := a.cc, a.cancel
	a.mu.Unlock()
	if cc != nil {
		cc.Stop()
	}
	if cancel != nil {
		cancel()
	}
	a.laneWG.Wait()
	a.wg.Wait()
	a.consuming.Store(false)
}

// failStop is the hand-off guard's exit (spec §6.2): ack nothing, and let main exit 1 so the
// restart fence restores order.
func (a *Archiver) failStop(err error) {
	a.abandoned.Store(true)
	a.log.Error("archiver fail-stop", slog.Any("error", err))
	a.sendFatal(err)
}

func (a *Archiver) sendFatal(err error) {
	select {
	case a.fatal <- err:
	default:
	}
}

// Fatal delivers the first unrecoverable error: a consume that would not start, or a fail-stop.
func (a *Archiver) Fatal() <-chan error { return a.fatal }

func (a *Archiver) snapshotLanes() []*lane {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]*lane, 0, len(a.lanes))
	for _, l := range a.lanes {
		out = append(out, l)
	}
	return out
}

// Readiness check values.
const (
	checkOK          = "ok"
	checkStarting    = "starting"
	checkStale       = "stale"
	checkUnavailable = "unavailable"
	checkReadOnly    = "read_only"
	checkDown        = "disconnected"
)

// Ready reports NATS, the consumer and the store (spec §6.12). It is not ready while connecting,
// during the fence, when the last CONSUMER.INFO is over 15 s old, or when the last probe is over
// 3 s old, failed, or reports the store read-only. It makes no request of its own.
func (a *Archiver) Ready() (bool, map[string]string) {
	now := a.now()
	checks := map[string]string{"nats": checkOK, "consumer": checkOK, "store": checkOK}
	if !a.d.Conn.IsConnected() {
		checks["nats"] = checkDown
	}
	switch last := a.lastInfo.Load(); {
	case !a.consuming.Load():
		checks["consumer"] = checkStarting
	case last == 0 || now.Sub(time.Unix(0, last)) > readyInfoMaxAge:
		checks["consumer"] = checkStale
	}
	switch p := a.prober.latest(); {
	case p.started.IsZero():
		checks["store"] = checkStarting
	case p.err != nil:
		checks["store"] = checkUnavailable
	case now.Sub(p.started) > readyProbeMaxAge:
		checks["store"] = checkStale
	case p.readOnly:
		checks["store"] = checkReadOnly
	}
	for _, v := range checks {
		if v != checkOK {
			return false, checks
		}
	}
	return true, checks
}
