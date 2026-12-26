// Command agent is the per-host Docker observability agent (ARCHITECTURE.md §4.5). With no argument
// it loads pre-provisioned configuration, validates Docker availability before connecting
// (ARCHITECTURE.md §36), opens one outbound NATS connection and publishes its heartbeat. It
// answers exactly eleven Core NATS RPCs: three read-only metadata queries — host info,
// container list and container detail (spec MVP-M1-A03) — the six stream-control subjects
// that drive the log and stats paths (spec MVP-M3-A10, MVP-M3-A12), the log tail (spec
// MVP-M5-A14) and the stats window (spec L1-M5-A05). It opens no inbound listener
// (MVP_SCOPE.md §6.1). Live publishing is demand-driven: a log or stats source is
// published because, and only because, a rpc.logs.start or a rpc.stats.start asked for one.
// Two things run without a lease: the Docker lifecycle-event subscription, for the process
// lifetime (spec MVP-M3-A13), and, when STATS_WINDOW_MAX_CONTAINERS is above 0, the stats
// sampler, which keeps a 5-minute in-memory window per running container that a stats lease
// taps (L1_SCOPE.md §3.3.5, 🔶19; spec L1-M5-A04), and, when LOG_ARCHIVE_MAX_CONTAINERS is above
// 0, the archive collector, which reads every container's whole log into OBS_ARCHIVE and reads
// its own OBS_ARCHIVE_STATE key once at start (L1_SCOPE.md §3.3.6, 🔶22; spec L1-M8-A07), and,
// when METRICS_RESOLUTION and STATS_WINDOW_MAX_CONTAINERS are both above 0, the metrics
// publisher, which records the sampler's samples and publishes one batch per host per flush to
// OBS_METRICS (L2_SCOPE.md §3.3.3; spec L2-M1-A01). Log batches, archive batches, metrics
// batches and Docker events reach OBS_LOGS, OBS_ARCHIVE, OBS_METRICS and OBS_EVENTS on
// JetStream; stats samples reach
// obs.telemetry.stats.* on Core NATS, and the two transports are never merged
// (MVP_DESIGN.md §2 invariant 6).
//
// Exit codes: 0 after SIGINT/SIGTERM, 1 for a runtime fatal (Docker unreachable at startup,
// permissions violation, permanent close, connect error, a NATS server refused over TLS for
// failing verification or offering no TLS), 2 for a bootstrap or configuration error
// (including a malformed DOCKER_HOST, and an unreadable NATS_TLS_CA or NATS_CREDS_FILE; spec
// L1-M1-A01 D5, D6). Losing Docker after startup never exits: the heartbeat reports it (spec
// MVP-M1-A02 D4). Nor does a reply the server refuses because its 2m responses grant expired
// while the agent was frozen: it is dropped and counted (spec L1-M2-A03 D1). Every other
// permissions violation, a second reply to one request included, still exits 1.
//
// `agent enroll` is a one-shot command beside all that (L2_SCOPE.md §3.3.1; spec L2-M5-A02): it
// exchanges a one-time token for this host's identity, writes the files that the agent then starts
// with, and exits. It touches neither Docker nor NATS. Its exit codes: 0 done, 1 failed, 2 for a wrong
// command line or a text that is no token. Any other argument exits 2 and starts nothing.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/asadawan01/frondro/apps/agent/internal/archive"
	"github.com/asadawan01/frondro/apps/agent/internal/config"
	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	agentmetrics "github.com/asadawan01/frondro/apps/agent/internal/metrics"
	"github.com/asadawan01/frondro/apps/agent/internal/natsclient"
	"github.com/asadawan01/frondro/apps/agent/internal/observability"
	"github.com/asadawan01/frondro/apps/agent/internal/sampler"
	"github.com/asadawan01/frondro/apps/agent/internal/security"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

var version = "dev" // -ldflags "-X main.version=…"

// dockerOpener opens the agent's Docker engine; tests inject one returning a *docker.Fake.
type dockerOpener func(context.Context, func(string) string) (docker.Engine, error)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := command(ctx, os.Args[1:], os.Stdin, os.Getenv, os.Stderr, openDocker)
	stop()
	os.Exit(code)
}

// openDocker is the production opener. It returns a literal nil on failure, never a nil
// *docker.Client inside the interface (spec G8).
func openDocker(ctx context.Context, getenv func(string) string) (docker.Engine, error) {
	c, err := docker.Open(ctx, getenv)
	if err != nil {
		return nil, err
	}
	return c, nil
}

// command picks what the binary does: with no argument it is the agent, exactly as before there were
// subcommands; "enroll" is the one-shot enrollment; anything else is refused and never repeated, because it may
// be a token.
func command(ctx context.Context, args []string, stdin io.Reader, getenv func(string) string, stderr io.Writer, open dockerOpener) int {
	if len(args) == 0 {
		return run(ctx, getenv, stderr, open)
	}
	if args[0] == "enroll" {
		return security.Enroll(ctx, args[1:], stdin, stderr)
	}
	_, _ = fmt.Fprintln(stderr, "agent: unknown argument. Usage: agent (no argument: run the agent) or agent enroll -h")
	return 2
}

// run is the testable body of the agent: it returns the process exit code.
func run(ctx context.Context, getenv func(string) string, stderr io.Writer, open dockerOpener) int {
	obs, err := observability.New(getenv, stderr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "agent: %v\n", err)
		return 2
	}
	log := obs.Logger

	cfg, err := config.Load(getenv)
	if err != nil {
		log.Error("invalid configuration", slog.Any("error", err))
		return 2
	}
	log = log.With(logging.HostID(cfg.HostID), logging.AgentID(cfg.AgentID))
	log.Info("agent starting", slog.Any("config", cfg), slog.String("version", version))

	eng, err := open(ctx, getenv)
	if err != nil {
		if errors.Is(err, docker.ErrInvalidHost) {
			log.Error("invalid docker host", slog.Any("error", err))
			return 2
		}
		log.Error("docker unavailable", slog.Any("error", err))
		return 1
	}
	defer func() { _ = eng.Close() }()
	log.Info("docker connected", slog.String("docker_host", eng.DaemonHost()))

	client, err := natsclient.Connect(ctx, natsOptions(cfg, log))
	if err != nil {
		log.Error("nats connect failed", slog.Any("error", err))
		return 1
	}
	// Close runs after a cancelled signal context, so it gets its own bounded deadline.
	closeCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.WithoutCancel(ctx), natsclient.DefaultDrainTimeout+time.Second)
	}

	// The metrics seam (L2_SCOPE.md §3.3.3; spec L2-M1-A01 D7, D8). The publisher records only what
	// the sampler samples, so it is built only when METRICS_RESOLUTION and STATS_WINDOW_MAX_CONTAINERS
	// are both above 0. Otherwise nothing is built — no observer, no inspect, no OBS_METRICS publish —
	// and the heartbeat reports resolution_ms 0. pub is assigned before `go hb.Run`.
	var pub *agentmetrics.Publisher
	switch {
	case cfg.MetricsResolution > 0 && cfg.StatsWindowMaxContainers > 0:
		pub, err = newMetricsPublisher(ctx, cfg, eng, client, log)
		if err != nil {
			log.Error("metrics publisher setup failed", slog.Any("error", err))
			cctx, cancel := closeCtx()
			defer cancel()
			_ = client.Close(cctx)
			return 1
		}
		defer func() { _ = pub.Close() }() // registered before the sampler's, so it runs after it (LIFO)
	case cfg.MetricsResolution > 0:
		log.Info("metrics publisher off", slog.String("reason", "stats sampler off"))
	}

	// The stats seam. With STATS_WINDOW_MAX_CONTAINERS at 0 the registry receives today's opener
	// itself, so "exactly as today" is the same code on the same call. Above 0 it receives the
	// sampler's OpenStats, which taps a sampled container and hands every other one to that same
	// opener (spec L1-M5-A04 D18). The sampler is started once the registry exists.
	openStats := dockerStatsOpener(cfg, eng)
	statsSeam := openStats
	var smp *sampler.Sampler
	if cfg.StatsWindowMaxContainers > 0 {
		scfg := sampler.Config{
			HostID: cfg.HostID, Engine: eng, MaxContainers: cfg.StatsWindowMaxContainers,
			Interval: cfg.StatsSampleInterval, Fallback: openStats, Logger: log,
		}
		// Never a typed nil: a nil *Publisher in the interface would not be nil (spec L2-M1-A01 D21).
		if pub != nil {
			scfg.Observer = pub
		}
		smp, err = sampler.New(scfg)
		if err != nil {
			log.Error("stats sampler setup failed", slog.Any("error", err))
			cctx, cancel := closeCtx()
			defer cancel()
			_ = client.Close(cctx)
			return 1
		}
		statsSeam = smp.OpenStats
	}

	// Live publishing is demand-driven: the registry publishes a source only when a
	// rpc.logs.start or a rpc.stats.start asks for one, exactly one per logical key however many
	// ask (spec MVP-M3-A08). Only the events subscription and, when the key is above 0, the
	// stats sampler run without a lease (🔶19). It is built before the handlers because the six
	// stream-control rows take it (spec MVP-M3-A10 D6, D13), and before the heartbeat because
	// active_stats_streams closes over it (MVP-M3-A12 D16).
	reg, err := newStreamRegistry(ctx, cfg, eng, client, obs.Metrics, log, statsSeam)
	if err != nil {
		log.Error("stream registry setup failed", slog.Any("error", err))
		cctx, cancel := closeCtx()
		defer cancel()
		_ = client.Close(cctx)
		return 1
	}
	if smp != nil {
		if err := smp.Start(ctx); err != nil {
			log.Error("stats sampler start failed", slog.Any("error", err))
			_ = reg.Close()
			cctx, cancel := closeCtx()
			defer cancel()
			_ = client.Close(cctx)
			return 1
		}
		// Every later exit path; Close is idempotent, and the shutdown block calls it in order.
		defer func() { _ = smp.Close() }()
	}

	// The probe shares the heartbeat's context, so shutdown aborts an in-flight ping.
	hbCtx, cancelHB := context.WithCancel(ctx)
	defer cancelHB()
	// arc is assigned at most once, below, before `go hb.Run`, so the go statement orders that
	// write before every read the heartbeat's closure makes (spec L1-M9-W21 D21).
	var arc *archive.Collector
	hb, err := natsclient.NewHeartbeat(client, natsclient.HeartbeatConfig{
		HostID: cfg.HostID, AgentID: cfg.AgentID, AgentVersion: version,
		Interval: cfg.HeartbeatInterval, Metrics: obs.Metrics, Logger: log,
		Connectivity: func() messagingv1.DockerConnectivity { return eng.Probe(hbCtx) },
		// active_stats_streams comes from the registry, not from a metric: L1_SCOPE.md §3.7 is
		// a closed list (spec MVP-M3-A12 D4, D5). It counts the stats sources the registry holds
		// open for leases — taps plus fallbacks, the containers being live-published; the
		// sampler's own Docker streams are in its log line, not here (spec L1-M5-A04 D6).
		ActiveStatsStreams: func() uint32 { return clampUint32(reg.ActiveStatsStreams()) },
		// archive_collector (field 14): the cap and the four archive_containers gauges for the
		// Archive status card's backfill progress; always set, zeros when the collector is off
		// (spec L1-M9-W21 D1, D21). internal/archive never imports natsclient (D-148).
		ArchiveCollector: func() *messagingv1.AgentHeartbeat_ArchiveCollector {
			out := &messagingv1.AgentHeartbeat_ArchiveCollector{MaxContainers: clampUint32(cfg.LogArchiveMaxContainers)}
			if arc != nil {
				c := arc.Counters()
				out.Following, out.Backfilling = clampUint32(c.Following), clampUint32(c.Backfilling)
				out.Drained, out.OverCap = clampUint32(c.Drained), clampUint32(c.OverCap)
			}
			return out
		},
		// metrics_publisher (field 15): always set; zeros when the publisher is off, which includes a
		// host whose sampler is off (spec L2-M1-A01 D7, D8). internal/metrics never imports natsclient.
		MetricsPublisher: func() *messagingv1.AgentHeartbeat_MetricsPublisher {
			out := &messagingv1.AgentHeartbeat_MetricsPublisher{}
			if pub != nil {
				c := pub.Counters()
				out.ResolutionMs = clampUint32(int(cfg.MetricsResolution / time.Millisecond))
				out.BatchesPublishedTotal, out.BatchesDroppedTotal = c.BatchesPublished, c.BatchesDropped
				out.BufferedBytes = uint64(max(c.BufferedBytes, 0)) //nolint:gosec // G115: clamped to non-negative
			}
			return out
		},
	})
	if err != nil {
		log.Error("heartbeat setup failed", slog.Any("error", err))
		_ = reg.Close()
		cctx, cancel := closeCtx()
		defer cancel()
		_ = client.Close(cctx)
		return 1
	}

	// Requests outlive the signal: Close drains them, then reqCtx aborts any straggler (D13).
	// reqCtx is the base of each handler's own per-request timeout and never reaches the
	// registry's opener — the source hangs off the registry's context (spec MVP-M3-A10 D11).
	reqCtx, cancelReq := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelReq()
	rcfg := natsclient.RequestsConfig{
		HostID: cfg.HostID, Engine: eng, Logger: log,
		Registry: reg, DefaultTailLines: cfg.DefaultTailLines,
	}
	// rpc.stats.window reads the sampler's windows; at key 0 there is none and every window is
	// empty. Assigned only when non-nil: a nil *sampler.Sampler in the interface would not be
	// nil (spec L1-M5-A05 D6).
	if smp != nil {
		rcfg.StatsWindow = smp
	}
	reqs, err := natsclient.RegisterRequests(reqCtx, client, rcfg)
	if err != nil {
		log.Error("rpc handler registration failed", slog.Any("error", err))
		_ = reg.Close()
		cctx, cancel := closeCtx()
		defer cancel()
		_ = client.Close(cctx)
		return 1
	}
	// Deferred, so it runs on every exit path after client.Close has drained the callbacks: only
	// then is reqCtx cancelled and the rpc.logs.tail and rpc.stats.window workers joined (spec
	// MVP-M5-A14 D2; L1-M5-A05 D4).
	defer func() {
		cancelReq()
		reqs.Wait()
	}()
	log.Info("rpc handlers registered", slog.Int("count", reqs.Count()))

	// The one telemetry path that is not demand-driven: the Docker events subscription opens
	// here, at startup, with no lease and no RPC behind it, and runs for the process lifetime
	// (MVP_SCOPE.md §3.3). internal/docker owns the reopen after a daemon restart, so the
	// forwarder takes a channel and never holds the Engine — which is what makes "no polling
	// loop over ContainerList in the event path" structural (spec MVP-M3-A13 D10).
	evs, err := eng.OpenEvents(ctx, docker.EventOptions{HostID: cfg.HostID})
	if err != nil {
		log.Error("docker events subscription failed", slog.Any("error", err))
		_ = reg.Close()
		cctx, cancel := closeCtx()
		defer cancel()
		_ = client.Close(cctx)
		return 1
	}
	evCtx, cancelEvents := context.WithCancel(ctx)
	defer cancelEvents()
	fwd, err := natsclient.NewEventForwarder(client, natsclient.EventForwarderConfig{
		HostID: cfg.HostID, Source: evs.Events(), Metrics: obs.Metrics, Logger: log,
		// The sixth adapter closure, and the only one that reads the registry rather than
		// feeding it: a die with a live log generation also publishes a CONTAINER_STOPPED
		// StreamStatus, which is what lets the UI tell a stopped container from a lost
		// connection (spec MVP-M3-A13 D3, D11). It resolves the live generation, or else
		// consumes the one-shot record of a source that ended on its own just before — a
		// natural exit's EOF beats its die (spec MVP-M6-A15 D2, D5).
		LogGeneration: func(containerID string) (string, bool) {
			return reg.TakeLastGeneration(stream.LogicalKey{
				HostID: cfg.HostID, ContainerID: containerID, StreamType: stream.StreamTypeLogs,
			})
		},
	})
	if err != nil {
		log.Error("event forwarder setup failed", slog.Any("error", err))
		_ = reg.Close()
		_ = evs.Close()
		cctx, cancel := closeCtx()
		defer cancel()
		_ = client.Close(cctx)
		return 1
	}

	// The archive seam. With LOG_ARCHIVE_MAX_CONTAINERS at 0 nothing is built — no events
	// subscription, no state read, no archive read — so the agent is exactly as before (spec
	// L1-M8-A07 D19). Built here, after every earlier failure path, so none of them holds it.
	// arc is declared above NewHeartbeat (spec L1-M9-W21 D21).
	if cfg.LogArchiveMaxContainers > 0 {
		arc, err = newArchiveCollector(ctx, cfg, eng, client, obs.Metrics, log)
		if err != nil {
			log.Error("archive collector setup failed", slog.Any("error", err))
			_ = reg.Close()
			_ = evs.Close()
			cctx, cancel := closeCtx()
			defer cancel()
			_ = client.Close(cctx)
			return 1
		}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = hb.Run(hbCtx)
	}()
	eventsDone := make(chan struct{})
	go func() {
		defer close(eventsDone)
		_ = fwd.Run(evCtx)
	}()

	code := 0
	select {
	case <-ctx.Done():
	case err := <-client.Fatal():
		log.Error("agent stopping on fatal nats error", slog.Any("error", err))
		code = 1
	}

	// The registry goes first: every drain goroutine must be joined before the connection
	// they publish on is drained and closed (spec MVP-M2-A07 D7, preserved by MVP-M3-A08 D13).
	// The sampler follows it, so its taps were detached by their owners; it publishes nothing
	// (spec L1-M5-A04 §6.5). The metrics publisher follows the sampler, so no observation follows its
	// final cut; it publishes on the connection, so it joins before the collector and client.Close,
	// publishing what it can within 2 s (spec L2-M1-A01 D16). The archive collector follows: it
	// publishes on the connection, so it joins first; an unacknowledged batch is abandoned and re-read
	// from state at the next start (spec L1-M8-A07 D19). The event forwarder joins on the same rule and in the
	// same order — it publishes on that connection too — and only then is its Docker subscription
	// released.
	_ = reg.Close()
	if smp != nil {
		_ = smp.Close()
	}
	if pub != nil {
		_ = pub.Close()
	}
	if arc != nil {
		_ = arc.Close()
	}
	cancelEvents()
	<-eventsDone
	_ = evs.Close()
	cancelHB()
	<-done
	cctx, cancel := closeCtx()
	defer cancel()
	if err := client.Close(cctx); err != nil {
		log.Warn("nats close did not drain cleanly", slog.Any("error", err))
	}
	log.Info("agent stopped", slog.Int("exit_code", code))
	return code
}

// natsOptions maps the loaded configuration onto the NATS client options (spec L1-M3-A02 D10).
// The reconnect and drain fields stay zero, so natsclient's defaults apply (spec D3).
func natsOptions(cfg config.Config, log *slog.Logger) natsclient.Options {
	return natsclient.Options{
		URLs: cfg.NATSURLs, CredsFile: cfg.CredsFile,
		TLSCert: cfg.TLSCert, TLSKey: cfg.TLSKey, TLSCA: cfg.TLSCA,
		TLSRequired: cfg.TLSRequired, TLSServerName: cfg.TLSServerName, HostID: cfg.HostID, Logger: log,
		ConnectTimeout: cfg.NATSConnectTimeout, PingInterval: cfg.NATSPingInterval, MaxPingsOut: cfg.NATSMaxPingsOut,
	}
}

// newStreamRegistry builds the agent's stream registry together with the five adapter
// closures below, which are the *only* place a docker or a natsclient type meets
// internal/stream (spec MVP-M3-A08 D10). internal/docker already imports internal/stream, so
// the registry declares its own Source / OpenFunc / SinkFactory / WarnFactory / StatsSource /
// OpenStatsFunc / StatsSinkFactory seams and these assignments compiling are the proof that
// *docker.LogStream, *docker.StatsStream, LogPublisher.Publish, StatusPublisher.Publish and
// StatsPublisher.Publish satisfy them — the same binding-site proof MVP-M2-A07 D8 used for
// the sink.
//
// active_docker_log_streams and active_stream_leases are Set from registry state inside the
// registry now, never Inc/Dec'd here.
//
// openStats is the stats seam, built by run: dockerStatsOpener's closure, or the sampler's
// OpenStats around it (spec L1-M5-A04 D18).
func newStreamRegistry(ctx context.Context, cfg config.Config, eng docker.Engine, client *natsclient.Client,
	m *metrics.Agent, log *slog.Logger, openStats stream.OpenStatsFunc) (*stream.Registry, error) {
	open := func(octx context.Context, k stream.LogicalKey, opts stream.OpenOptions) (stream.Source, error) {
		// octx is the registry's, never an RPC handler's: it bounds the whole LogStream, so a
		// handler's deferred cancel would end the follow stream the moment its reply went out
		// (spec MVP-M3-A10 D11). opts arrive only on the branch that actually opens (D14).
		// A literal nil on failure, never a nil *docker.LogStream inside the interface (G8).
		st, err := eng.OpenLogs(octx, docker.LogOptions{
			HostID: k.HostID, ContainerID: k.ContainerID,
			TailLines: opts.TailLines, NewGeneration: opts.NewGeneration,
			IncludeStdout: opts.IncludeStdout, IncludeStderr: opts.IncludeStderr,
		})
		if err != nil {
			return nil, err
		}
		return st, nil
	}
	newSink := func(k stream.LogicalKey, generation string) (stream.SinkFunc, error) {
		pub, err := natsclient.NewLogPublisher(client, natsclient.LogPublisherConfig{
			HostID: k.HostID, ContainerID: k.ContainerID, StreamGeneration: generation,
			Metrics: m, Logger: log,
		})
		if err != nil {
			return nil, err
		}
		return pub.Publish, nil
	}
	// The third adapter closure, and the second binding natsclient to internal/stream: the
	// bounded publish queue's drop warnings go out as a StreamStatus on OBS_EVENTS. Unlike the
	// sink it returns its transport error, which is what lets the queue retry the same
	// status_id until NATS is back (spec MVP-M3-A11 D3, D8).
	newWarner := func(k stream.LogicalKey, generation string) (stream.WarnFunc, error) {
		pub, err := natsclient.NewStatusPublisher(client, natsclient.StatusPublisherConfig{
			HostID: k.HostID, ContainerID: k.ContainerID, StreamGeneration: generation,
			Metrics: m, Logger: log,
		})
		if err != nil {
			return nil, err
		}
		return pub.Publish, nil
	}
	// The stats sink, added by MVP-M3-A12 beside the stats opener (dockerStatsOpener). It is
	// deliberately parallel to the log pair rather than folded into it: the log sink is a
	// JetStream LogPublisher and the stats sink is a Core NATS StatsPublisher, and keeping
	// them two assignments is what makes invariant 6 readable at the binding site. No
	// generation reaches the stats sink — an ephemeral root carries none (spec D6, D9).
	newStatsSink := func(k stream.LogicalKey) (stream.StatsSinkFunc, error) {
		pub, err := natsclient.NewStatsPublisher(client, natsclient.StatsPublisherConfig{
			HostID: k.HostID, ContainerID: k.ContainerID, Logger: log,
		})
		if err != nil {
			return nil, err
		}
		return pub.Publish, nil
	}
	return stream.NewRegistry(ctx, stream.RegistryConfig{
		HostID: cfg.HostID, Open: open, NewSink: newSink, NewWarner: newWarner,
		OpenStats: openStats, NewStatsSink: newStatsSink,
		Limits: stream.BatchLimits{
			MaxDelay: cfg.LogBatchMaxDelay, MaxEntries: cfg.LogBatchMaxEntries, MaxBytes: cfg.LogBatchMaxBytes,
		},
		Metrics: m, Logger: log,
		LeaseDefault: cfg.StreamLeaseDefault, IdleGrace: cfg.StreamIdleGrace,
		MaxSources: cfg.StreamMaxActive, PublishQueueMaxBytes: cfg.PublishQueueMaxBytes,
	})
}

// newArchiveCollector builds and starts the archive collector over its own transport, the
// binding site where natsclient.ArchivePublisher meets archive.Transport (spec L1-M8-A07 D16).
// The collector imports no natsclient; this assignment compiling is the proof.
func newArchiveCollector(ctx context.Context, cfg config.Config, eng docker.Engine, client *natsclient.Client,
	m *metrics.Agent, log *slog.Logger) (*archive.Collector, error) {
	pub, err := natsclient.NewArchivePublisher(client, cfg.HostID)
	if err != nil {
		return nil, err
	}
	arc, err := archive.New(archive.Config{
		HostID: cfg.HostID, Engine: eng, Transport: pub, Metrics: m,
		MaxContainers: cfg.LogArchiveMaxContainers, BackfillConcurrency: cfg.LogArchiveBackfillConcurrency,
		BackfillRate: cfg.LogArchiveBackfillRate, BackfillMaxAge: cfg.LogArchiveBackfillMaxAge, Logger: log,
	})
	if err != nil {
		return nil, err
	}
	if err := arc.Start(ctx); err != nil {
		return nil, err
	}
	return arc, nil
}

// newMetricsPublisher builds and starts the metrics publisher over its own transport, the binding
// site where natsclient.MetricsPublisher meets agentmetrics.Transport (spec L2-M1-A01 D12, D21).
// internal/metrics imports no natsclient; this assignment compiling is the proof.
func newMetricsPublisher(ctx context.Context, cfg config.Config, eng docker.Engine, client *natsclient.Client,
	log *slog.Logger) (*agentmetrics.Publisher, error) {
	tp, err := natsclient.NewMetricsPublisher(client, cfg.HostID)
	if err != nil {
		return nil, err
	}
	pub, err := agentmetrics.New(agentmetrics.Config{
		HostID: cfg.HostID, Engine: eng, Transport: tp, Resolution: cfg.MetricsResolution,
		SampleInterval: cfg.StatsSampleInterval, FlushInterval: cfg.MetricsFlushInterval,
		BufferBytes: cfg.MetricsBufferBytes, Logger: log,
	})
	if err != nil {
		return nil, err
	}
	if err := pub.Start(ctx); err != nil {
		return nil, err
	}
	return pub, nil
}

// dockerStatsOpener is today's on-demand stats opener, the fourth adapter closure, moved here
// verbatim from newStreamRegistry so the registry (key 0) and the sampler's fallback (key > 0)
// share one copy of it (spec L1-M5-A04 D18).
func dockerStatsOpener(cfg config.Config, eng docker.Engine) stream.OpenStatsFunc {
	return func(octx context.Context, k stream.LogicalKey, opts stream.OpenOptions) (stream.StatsSource, error) {
		st, err := eng.OpenStats(octx, docker.StatsOptions{
			HostID: k.HostID, ContainerID: k.ContainerID,
			Interval: cfg.StatsSampleInterval, NewGeneration: opts.NewGeneration,
		})
		if err != nil {
			return nil, err
		}
		return st, nil
	}
}

// The sampler's OpenStats is the registry's stats seam when the key is above 0: this compiling
// is the binding-site proof that it satisfies stream.OpenStatsFunc.
var _ stream.OpenStatsFunc = (*sampler.Sampler)(nil).OpenStats

// The metrics publisher observes the sampler and publishes through natsclient: these compiling are
// the binding-site proofs that neither package imports the other (spec L2-M1-A01 D21).
var (
	_ sampler.Observer       = (*agentmetrics.Publisher)(nil)
	_ agentmetrics.Transport = (*natsclient.MetricsPublisher)(nil)
)

// clampUint32 keeps a registry count inside the wire field's type. A negative or absurd
// value is impossible by construction; the clamp is what makes that true at the boundary.
func clampUint32(v int) uint32 {
	switch {
	case v <= 0:
		return 0
	case int64(v) >= math.MaxUint32:
		return math.MaxUint32
	default:
		return uint32(v)
	}
}
