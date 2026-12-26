// Command backend is the central API process (ARCHITECTURE.md §4.4). B01 loads env-only
// configuration, holds one authenticated Core NATS connection with a per-process requester_id,
// and serves GET /health/live, GET /health/ready and GET /metrics from a timeout-bounded HTTP
// server (MVP_SCOPE.md §3.4, §3.7; spec MVP-M1-B01). `backend healthcheck` is the compose
// liveness probe: it GETs /health/live on loopback (spec D2).
//
// MVP-M1-B03 loads the persistence file (users and host registry) and wires authentication, the
// session and the authz seam into the API (spec MVP-M1-B03 §6.6). MVP-M1-B04 serves the hosts and
// containers REST routes over the registry and the request client (spec MVP-M1-B04).
// MVP-M2-B05 starts the durable OBS_LOGS pull consumer before the listener and drains it
// between the HTTP shutdown and the NATS close (spec MVP-M2-B05 D12, D13, D15). MVP-M3-B09
// builds the demand manager on the request client and stops it first of the three, so renewal
// ends before the consumer drains and the connection closes (spec MVP-M3-B09 D14). MVP-M3-B12
// adds the Core NATS stats queue subscription and its own Centrifugo client beside them, and
// makes the shutdown chain demand → stats → logs → NATS (spec MVP-M3-B12 D4, D9). MVP-M3-B13
// adds the second durable — the OBS_EVENTS consumer, its own duplicate guard and the two
// Centrifugo handlers it publishes through — and the ListContainers inventory reconcile, both
// started before the listener. The chain becomes demand → reconcile → stats → events → logs →
// NATS: the reconciler stops early because it makes Core NATS RPCs, and the two durables drain
// adjacently so in-flight acks reach the server before the connection closes (spec MVP-M3-B13
// D8, D16, §6.7). L1-M2-B04 adds the agent registry's plain heartbeat subscription after stats;
// the chain becomes demand → reconcile → stats → heartbeats → events → logs → NATS. L1-M2-B07
// puts the offline gate in front of the REST routes' request client and stops it first, right
// after the HTTP shutdown. L1-M2-B08 starts the reconciler after the listener binds, so its first
// sweep runs in the background; the shutdown chain is unchanged. L1-M2-B13 builds all three
// Centrifugo clients — logs, events and readiness; stats; host_status — through
// centrifugo.NewPublishClients, each on its own transport capped at its path's lane concurrency,
// so a burst on one path never takes another path's connections (spec L1-M2-B13 D1–D3).
// L1-M3-B14 re-reads the host registry every BACKEND_REGISTRY_RELOAD_INTERVAL with no restart: a
// valid changed file swaps the one registry every membership check reads, and each per-host holder
// (demand, both dedupe guards, liveness, the offline gate) is swept to it every tick. Users stay
// as loaded at startup. The reloader starts after the reconciler and stops first, right after the
// HTTP shutdown, so no swap or sweep races the chain below it (spec L1-M3-B14 D14).
// L1-M9-B26 reads the log store's LOGSTORE_* configuration beside config.Load, password file
// included, and builds the process's one logstore.Reader and one history.Service over it and the
// backend's NATS connection, for the history routes (and L1-M9-B27's MCP tools). Nothing reaches the
// store at start and readiness does not depend on it, so a store outage never stops the backend
// from starting or being ready (spec L1-M9-B26 D13, D14).
// L2-M2-B05 reads the metric stores' METRICSTORE_* configuration the same way, both secret files
// included, plus the four writer keys the two-tier reader and the Metrics status card need
// (metricstore.HistoryFromEnv), and builds the process's one metricstore.Reader over the stores'
// Client and the metrics state on the backend's NATS connection. Nothing reaches a metric store at
// start either (spec L2-M2-B05 §6.14).
//
// Exit codes: 0 after SIGINT/SIGTERM; 1 for a runtime failure (requester id, auth setup,
// persistence read, enrollment listen, NATS connect, request client setup, history service setup, metrics reader setup, demand manager setup or start, logs
// consumer start, stats subscriber setup or start, heartbeat consumer setup or start, events consumer setup or start, reconciler setup, HTTP listen, offline gate setup, registry reload setup, reconciler start, registry reload start, HTTP serve, a permanent NATS close); 2 for a bootstrap, configuration (LOGSTORE_* and METRICSTORE_*, their secret files and the metric writer keys included; with ISSUER_URL set, the issuer's and the enrollment listener's settings), persistence file or usage error. A NATS outage or a permissions violation never exits: readiness reports it (D10).
// L1-M1-B01: an unreadable NATS_TLS_CA or NATS_CREDS_FILE is a configuration error, exit 2; a
// NATS server refused at TLS (wrong server identity, or no TLS offered) exits 1, at startup
// through the logs consumer start and otherwise on Fatal (spec L1-M1-B01 D5).
// healthcheck mode: 0 when live, 1 when not, 2 on a bad BACKEND_HTTP_ADDR.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/api"
	"github.com/asadawan01/frondro/apps/backend/internal/api/realtime"
	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/config"
	"github.com/asadawan01/frondro/apps/backend/internal/demand"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/natsstate"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/apps/backend/internal/observability"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

var version = "dev" // -ldflags "-X main.version=…"

const healthcheckTimeout = 2 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stderr)
	stop()
	os.Exit(code)
}

// run is the testable body of main: it returns the process exit code.
func run(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer) int {
	switch {
	case len(args) == 1 && args[0] == "healthcheck":
		return healthcheck(ctx, getenv, stderr)
	case len(args) != 0:
		_, _ = fmt.Fprintf(stderr, "usage: backend [healthcheck]\n")
		return 2
	}

	obs, err := observability.New(getenv, stderr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "backend: %v\n", err)
		return 2
	}
	cfg, err := config.Load(getenv)
	if err != nil {
		obs.Logger.Error("invalid configuration", slog.Any("error", err))
		return 2
	}
	// The log store's configuration is read at start, its reachability never (spec L1-M9-B26 D14):
	// a bad value or an unreadable password file stops the start as config.Load does. An empty key
	// takes its default. One Reader per process: its read pool is the process's (D13).
	storeEnv := func(k string) (string, bool) { v := getenv(k); return v, v != "" }
	storeCfg, err := logstore.FromEnv(storeEnv)
	if err != nil {
		obs.Logger.Error("invalid log store configuration", slog.Any("error", err))
		return 2
	}
	storeReader, err := logstore.NewReader(storeCfg)
	if err != nil {
		obs.Logger.Error("invalid log store configuration", slog.Any("error", err))
		return 2
	}
	// The admin history delete's store client (spec L1-M9-B28 D5): the backend alone reads the
	// delete key, once, here; a missing, empty or oversized key file stops the start as a bad
	// password file does, and the store is never probed. The error names the key, never its text.
	storeDeleter, err := logstore.NewDeleter(storeCfg, logstore.DeleteKeyFile(storeEnv))
	if err != nil {
		obs.Logger.Error("invalid log store configuration", slog.Any("error", err))
		return 2
	}
	// The admin Archive status card's two store reads (spec L1-M9-W21 D5, D19, D20): the store's
	// /metrics with the same Basic Auth, and the store-wide summary on the one Reader's pool.
	storeUsage, err := logstore.NewUsageReader(storeCfg)
	if err != nil {
		obs.Logger.Error("invalid log store configuration", slog.Any("error", err))
		return 2
	}
	storeSummary, err := logstore.SummarizerOf(storeReader)
	if err != nil {
		obs.Logger.Error("invalid log store configuration", slog.Any("error", err))
		return 2
	}
	// The metric stores, read as the log store is (spec L2-M2-B05 §6.14): the client keys and the
	// password file, the delete key file (the backend and the writer alone hold it, D-193), and the
	// writer's four keys the tier rule and the status card read (D8). Any fault exits 2 naming the
	// key, never its value; reachability is never probed. One Client per process: its per-tier read
	// pools are the process's (D-199).
	metricsCfg, err := metricstore.FromEnv(storeEnv)
	if err != nil {
		obs.Logger.Error("invalid metric store configuration", slog.Any("error", err))
		return 2
	}
	metricsClient, err := metricstore.New(metricsCfg)
	if err != nil {
		obs.Logger.Error("invalid metric store configuration", slog.Any("error", err))
		return 2
	}
	metricsDeleter, err := metricstore.NewDeleter(metricsCfg, metricstore.DeleteKeyFile(storeEnv))
	if err != nil {
		obs.Logger.Error("invalid metric store configuration", slog.Any("error", err))
		return 2
	}
	metricsHistoryCfg, err := metricstore.HistoryFromEnv(storeEnv)
	if err != nil {
		obs.Logger.Error("invalid metric store configuration", slog.Any("error", err))
		return 2
	}
	// Read and parsed separately so the reloader starts from the very bytes this store came from
	// (spec L1-M3-B14 §6.5); together they are LoadFile, and either fault exits 2 as before.
	registryData, err := persistence.ReadFile(cfg.PersistenceFile)
	if err != nil {
		obs.Logger.Error("invalid persistence file", slog.Any("error", err))
		return 2
	}
	store, err := persistence.Parse(cfg.PersistenceFile, registryData)
	if err != nil {
		obs.Logger.Error("invalid persistence file", slog.Any("error", err))
		return 2
	}
	// The MCP token store opens whether or not MCP is enabled, because L1-M7-B22's admin routes
	// read it either way; a corrupt, oversized or unwritable store stops the start as the
	// persistence file does (L1 🔶21; spec L1-M7-B21 D3, D23). No fault quotes a hash or an owner.
	mcpTokens, err := persistence.OpenMCPTokens(cfg.MCPTokenFile, nil)
	if err != nil {
		obs.Logger.Error("invalid mcp token store", slog.Any("error", err))
		return 2
	}
	requesterID, err := natsclient.NewRequesterID()
	if err != nil {
		obs.Logger.Error("requester id generation failed", slog.Any("error", err))
		return 1
	}
	log := obs.Logger.With(logging.RequesterID(requesterID))
	log.Info("backend starting", slog.Any("config", cfg), slog.String("version", version))

	provider, err := auth.NewStaticProvider(store, auth.StaticConfig{})
	if err != nil {
		log.Error("auth setup failed", slog.Any("error", err))
		return 1
	}
	sessions, err := auth.NewSessions(auth.SessionsConfig{SigningKey: []byte(cfg.SessionSigningKey)})
	if err != nil {
		log.Error("auth setup failed", slog.Any("error", err))
		return 1
	}
	if cfg.MCPEnabled {
		log.Info("mcp endpoint enabled")
	}
	// Host management is on when ISSUER_URL is set; the issuer itself is never contacted at start (spec
	// L2-M5-B11 D14). The enrollment listener is bound here, before anything that has to be stopped again, and
	// served beside the API below; connections made in between wait (spec L2-M5-B12 D28).
	var issuerClient *issuer.Client
	var enrollLn net.Listener
	if cfg.Enrollment == nil {
		log.Info("host management", slog.Bool("configured", false))
	} else {
		log.Info("host management", slog.Bool("configured", true), slog.Any("enrollment", *cfg.Enrollment))
		if time.Now().After(cfg.Enrollment.NotAfter) { // hosts know the listener by its pin alone (D25)
			log.Warn("the enrollment certificate has expired; the next make up renews it", slog.Time("not_after", cfg.Enrollment.NotAfter))
		}
		if issuerClient, err = issuer.New(cfg.IssuerURL, cfg.IssuerSecret); err != nil {
			log.Error("issuer client setup failed", slog.Any("error", err))
			return 1
		}
		if enrollLn, err = (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.EnrollmentAddr); err != nil {
			log.Error("enrollment listen failed", slog.Any("error", err))
			return 1
		}
		defer func() { _ = enrollLn.Close() }()
		log.Info("enrollment listening", slog.String("addr", enrollLn.Addr().String()))
	}
	realtimeTokens, err := realtime.New(realtime.Config{Secret: []byte(cfg.CentrifugoTokenSecret)})
	if err != nil {
		log.Error("realtime token minter setup failed", slog.Any("error", err))
		return 1
	}
	registry := hosts.NewRegistry(store)
	registered, err := store.ListHosts(ctx)
	if err != nil {
		log.Error("persistence read failed", slog.Any("error", err))
		return 1
	}
	log.Info("persistence loaded", slog.String("path", cfg.PersistenceFile), slog.Int("hosts", len(registered)))
	hostIDs := make([]string, 0, len(registered))
	for _, h := range registered {
		hostIDs = append(hostIDs, h.HostID)
	}
	initHostSeries(obs.Metrics, hostIDs)

	// The client tags its own lines with requester_id, so it gets the untagged logger.
	client, err := natsclient.Connect(ctx, natsclient.Options{
		URLs: cfg.NATSURLs, CredsFile: cfg.CredsFile,
		TLSCert: cfg.TLSCert, TLSKey: cfg.TLSKey, TLSCA: cfg.TLSCA, TLSRequired: cfg.TLSRequired,
		TLSServerName: cfg.TLSServerName, RequesterID: requesterID, Logger: obs.Logger,
	})
	if err != nil {
		log.Error("nats connect failed", slog.Any("error", err))
		return 1
	}
	// Close runs after a cancelled signal context, so it gets its own bounded deadline.
	closeNATS := func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), natsclient.DefaultDrainTimeout+time.Second)
		defer cancel()
		if err := client.Close(cctx); err != nil {
			log.Warn("nats close did not drain cleanly", slog.Any("error", err))
		}
	}

	// The process's one rejection counter is built before the request client, which checks every
	// stats-window sample against the requested host and counts a disagreement here (spec
	// L1-M5-B15 D2); the consumers below share it (see the invariant 8 note there).
	rejections := admission.NewRejections(admission.RejectionsConfig{Logger: log, Total: obs.Metrics.TelemetryRejectedTotal})

	// Building it here proves the timeout key, the no-responder counter and the request_id source
	// are wired in the binary (spec MVP-M1-B02 D8).
	requests, err := natsclient.NewRequests(client, natsclient.RequestsConfig{
		Timeout: cfg.NATSRequestTimeout, NoResponderTotal: obs.Metrics.NATSNoResponderTotal,
		Rejections: rejections, RequestID: api.RequestIDFromContext, Logger: log,
	})
	if err != nil {
		log.Error("nats requests setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}
	// The history read model: the archive state by the backend's exact direct get (D-146) on this
	// connection, the store through the one Reader above (spec L1-M9-B26 D13, D17).
	historySvc, err := history.New(history.Config{Reader: storeReader, State: history.NewNATSState(client.Conn()),
		Authorizer: authz.AllowAuthenticated(), QueryTimeout: storeCfg.QueryTimeout, ExportMaxLines: storeCfg.ExportMaxLines})
	if err != nil {
		log.Error("history service setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}
	log.Info("log store configured", slog.Any("logstore", storeCfg))
	// The two-tier metrics reader: the metrics state by the backend's exact direct get (D-184) on
	// this connection, the stores through the one Client above (spec L2-M2-B05 D1, §6.14).
	metricsState := natsstate.New(client.Conn())
	metricsReader, err := metricstore.NewReader(metricsClient, metricsState, metricstore.ReaderConfig{
		RawRetention: metricsHistoryCfg.RawRetention, RollupResolution: metricsHistoryCfg.RollupResolution})
	if err != nil {
		log.Error("metrics reader setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}
	log.Info("metric stores configured", slog.Any("metricstore", metricsCfg))

	// Built here for the same reason the request client is: it proves the three lease keys, the
	// per-process requester_id and the request client are wired in the binary (the MVP-M1-B02 D8
	// precedent). MVP-M3-B10 gave it its first HTTP caller — POST /centrifugo/subscribe, wired
	// into api.Deps below; the sub_refresh proxy is MVP-M3-B11 — and its renewal loop is live
	// from here. Each pass fans out to at most BACKEND_FANOUT_CONCURRENCY per-host workers, each
	// under its own deadline, so a hung host never spends another host's renewals; demand reads
	// no host status and keeps the raw *Requests (spec L1-M2-B08 D1-D4, D-100). The map is bounded
	// by BACKEND_DEMAND_MAX_ENTRIES across hosts and by BACKEND_DEMAND_MAX_ENTRIES_PER_HOST per host,
	// so one host's viewers cannot take every slot (spec L1-M2-B11 D1, D10-D12).
	demandManager, err := demand.New(demand.Config{
		Control: requests, RenewInterval: cfg.StreamRenewInterval, LeaseDuration: cfg.StreamLeaseDefault,
		EntryTTL: cfg.DemandEntryTTL, MaxEntries: cfg.DemandMaxEntries, MaxEntriesPerHost: cfg.DemandMaxEntriesPerHost,
		FanoutConcurrency: cfg.FanoutConcurrency, Logger: log,
		StartOptions: natsclient.StreamOptions{IncludeStdout: true, IncludeStderr: true, IncludeTimestamps: true},
	})
	if err != nil {
		log.Error("demand manager setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}
	if err := demandManager.Start(ctx); err != nil {
		log.Error("demand manager start failed", slog.Any("error", err))
		closeNATS()
		return 1
	}
	// Renewal stops before the consumer drains and before the connection closes. No Stop* is sent
	// for surviving entries: lease expiry at the agent is the guarantee, and fanning out bounded
	// RPCs into a draining connection would fight this very order (spec MVP-M3-B09 D14).
	stopDemand := func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := demandManager.Close(dctx); err != nil {
			log.Warn("demand manager did not close cleanly", slog.Any("error", err))
		}
	}

	prober, err := jetstream.NewProber(client.Conn(), jetstream.DefaultTargets(), log)
	if err != nil {
		log.Error("jetstream probe setup failed", slog.Any("error", err))
		stopDemand()
		closeNATS()
		return 1
	}
	// Every Centrifugo client comes from one constructor: one client per publish path, each on its
	// own transport capped at that path's lane concurrency (spec L1-M2-B13 D1–D3). The catalogue is
	// closed, so every client increments the pre-registered handle and registers nothing (D-23);
	// it is set at construction, before any client is used (spec MVP-M2-B07 D6).
	pubs := centrifugo.NewPublishClients(cfg.CentrifugoAPIURL, cfg.CentrifugoAPIKey, cfg.HostLanes,
		obs.Metrics.CentrifugoPublishErrorsTotal)
	cf := pubs.Logs

	// The logs consumer starts before the listener, so /health/ready is never answered while
	// the durable it now requires is missing, and a denied grant exits before anything is
	// served. The handler is the Centrifugo publish: it returns nil only after the batch
	// reached Centrifugo, so the durable acks only then (MVP_SCOPE.md:263; spec MVP-M2-B05
	// D3, D12, D13, H1 — the ack decision itself stays in logs_consumer.go). B07 swapped what
	// the guard wraps; the guard's own construction and position did not move (B06 H1).
	//
	// The consumer is at-least-once, so every batch passes the duplicate guard before it
	// reaches that handler: a redelivered batch_id and a batch at or below its generation's
	// high-water mark are suppressed and acked (spec MVP-M2-B06 D1, D12). Its stores are
	// partitioned by the verified host, each partition bounded by BACKEND_DEDUPE_MAX_ENTRIES, so
	// a noisy host cannot evict another's state (spec L1-M2-B11 D2, D6-D8).
	//
	// L1 invariant 8 — the subject names the host. The check runs inside each of the three
	// consumers, before the guard and the handler they wrap, so a spoofed payload is Termed (or
	// dropped, on stats) and never recorded by a guard (spec L1-M1-B02 D1). The registry step
	// follows it: telemetry from a host the one registry above does not hold is counted as
	// unregistered_host and Acked (or dropped, on stats), never published (spec L1-M1-B03 D1,
	// D2). All three take registry itself as their admission.Membership, and so does the proxy
	// through Deps.Hosts, so L1-M3-B14's reload reaches every check (D3). rejections, built
	// above the request client, is the process's one rejection counter, shared by all three.
	// Every count it keeps also moves telemetry_rejected_total{host_id, reason} on /metrics, the
	// per-host observable; the per-host, once-a-minute "telemetry rejected" line carries the same
	// counts (spec L1-M2-X06 D8; L1_SCOPE.md §3.7).
	guard, err := jetstream.NewDedupe(jetstream.DedupeConfig{
		Next: centrifugo.NewLogBatchHandler(cf, log), MaxEntries: cfg.DedupeMaxEntries,
		Window: cfg.DedupeWindow, Logger: log,
	})
	if err != nil {
		log.Error("jetstream dedupe setup failed", slog.Any("error", err))
		stopDemand()
		closeNATS()
		return 1
	}
	pending := jetstream.NewPendingTracker(obs.Metrics.JetStreamConsumerPending)
	logs, err := jetstream.NewLogsConsumer(client.Conn(), jetstream.LogsConsumerConfig{
		Handler: guard.Handler(), Rejections: rejections, Membership: registry, Metrics: obs.Metrics, Pending: pending,
		MaxAckPending: cfg.JetStreamMaxAckPending, PullMaxMessages: cfg.JetStreamPullMaxMessages,
		HostLanes: cfg.HostLanes, MaxDeliver: cfg.JetStreamMaxDeliver, NakDelay: cfg.JetStreamNakDelay,
		Logger: log,
	})
	if err != nil {
		log.Error("jetstream logs consumer setup failed", slog.Any("error", err))
		stopDemand()
		closeNATS()
		return 1
	}
	if err := logs.Start(ctx); err != nil {
		log.Error("jetstream logs consumer start failed", slog.Any("error", err))
		stopDemand()
		closeNATS()
		return 1
	}
	// Draining runs after a cancelled signal context and before the connection closes, so
	// in-flight acks reach the server rather than a closing connection (D15).
	stopLogs := func() {
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := logs.Stop(lctx); err != nil {
			log.Warn("jetstream logs consumer did not drain cleanly", slog.Any("error", err))
		}
	}

	// The stats path (spec MVP-M3-B12). It publishes through a second, stats-dedicated
	// Centrifugo client: same URL, key and error handle as the log path, but one attempt of one
	// second instead of the 9.3 s ack-bounded budget, because a stats publish has no ack to sit
	// inside and a retry at the sample cadence would be the backlog the *Done when* forbids
	// (D4). The client has its own transport, capped at the stats lanes, so a stats burst cannot
	// take the log path's connections, nor one host's stats lane wait on another host's
	// connection (spec L1-M2-B13 D1–D3, D6).
	statsCF := pubs.Stats
	// Core NATS, queue-subscribed, unbounded in neither direction: no durable, no ack, no
	// dedupe guard in front of the handler. That contrast with the block above is invariant 6
	// (MVP_DESIGN.md:79), and the join is here because internal/natsclient must not import
	// internal/centrifugo (D12). Admitted samples run on the subscription's own HOST_LANES lanes,
	// never the durables', and a full lane sheds against its host as stats_shed (spec L1-M2-B10
	// D2, D6; invariant 9).
	stats, err := natsclient.NewStatsSubscriber(client, natsclient.StatsConfig{
		Handler: centrifugo.NewStatsHandler(statsCF, log), Rejections: rejections, Membership: registry,
		HostLanes: cfg.HostLanes, Logger: log,
	})
	if err != nil {
		log.Error("stats subscriber setup failed", slog.Any("error", err))
		stopDemand()
		stopLogs()
		closeNATS()
		return 1
	}
	// Started before the listener for the same reason the logs consumer is: a denied grant is a
	// startup failure, not a silent hole in a service already answering /health/ready (D9).
	if err := stats.Start(ctx); err != nil {
		log.Error("stats subscription start failed", slog.Any("error", err))
		stopDemand()
		stopLogs()
		closeNATS()
		return 1
	}
	stopStats := func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := stats.Stop(sctx); err != nil {
			log.Warn("stats subscription did not drain cleanly", slog.Any("error", err))
		}
	}

	// The agent registry and its heartbeat consumer (spec L1-M2-B04). A plain Core NATS
	// subscription, no queue group, so every replica sees every host (L1_SCOPE.md §3.1.4); it
	// shares the one rejection counter and the one host registry with the three telemetry
	// consumers (D-94). It feeds liveness only: readiness names no agent (D19).
	liveness := agents.NewRegistry()
	// Host status (spec L1-M2-B05): the tracker derives every registered host's status from the
	// registry on a 1 s timer and on every accepted heartbeat (OnAccepted below), and sets
	// host_status and active_agent_heartbeats. Start's first pass is synchronous, so every
	// registered host has its four host_status series before the listener opens (D10, D14). It
	// owns the agents package's one goroutine (D12) and re-reads the host registry each tick
	// through the same adapter the reconciler uses.
	thresholds := agents.Thresholds{StaleAfter: cfg.HostStaleAfter, OfflineAfter: cfg.HostOfflineAfter, ClockSkewWarn: cfg.ClockSkewWarn}
	hostStatus, err := agents.NewTracker(agents.TrackerConfig{
		Registry: liveness, Hosts: registryHosts{registry}, Thresholds: thresholds,
		ActiveAgentHeartbeats: obs.Metrics.ActiveAgentHeartbeats, HostStatus: obs.Metrics.HostStatus, Logger: log,
	})
	if err != nil {
		log.Error("host status tracker setup failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopLogs()
		closeNATS()
		return 1
	}
	// The host_status publisher (spec L1-M2-B06 §6.4). It publishes through a third,
	// status-dedicated Centrifugo client: same URL, key and error handle, but one attempt of one
	// second, because host_status has no ack to sit inside and a retry after a timeout could
	// duplicate an envelope Centrifugo already accepted (D2, D3). Its client has its own transport,
	// capped at one connection for the one drain goroutine, so a log or stats burst cannot take
	// the status path's connection (invariant 9, paths as well as hosts; spec L1-M2-B13 D1–D3).
	// The feed is subscribed before the tracker starts and before any heartbeat flows, so no
	// transition is lost (D4); the publisher owns the goroutine that drains it and lives in
	// centrifugo, never in agents (invariant 6).
	statusCF := pubs.Status
	feed, err := hostStatus.Subscribe()
	if err != nil {
		log.Error("host status feed subscribe failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopLogs()
		closeNATS()
		return 1
	}
	statusPub, err := centrifugo.NewHostStatusPublisher(centrifugo.HostStatusPublisherConfig{
		Client: statusCF, Feed: feed, Records: liveness, Logger: log,
	})
	if err != nil {
		log.Error("host status publisher setup failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopLogs()
		closeNATS()
		return 1
	}
	if err := hostStatus.Start(ctx); err != nil {
		log.Error("host status tracker start failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopLogs()
		closeNATS()
		return 1
	}
	stopStatus := func() {
		tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := hostStatus.Stop(tctx); err != nil {
			log.Warn("host status tracker did not stop cleanly", slog.Any("error", err))
		}
	}
	if err := statusPub.Start(ctx); err != nil {
		log.Error("host status publisher start failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopStatus()
		stopLogs()
		closeNATS()
		return 1
	}
	stopStatusPublisher := func() {
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := statusPub.Stop(pctx); err != nil {
			log.Warn("host status publisher did not stop cleanly", slog.Any("error", err))
		}
	}
	heartbeats, err := agents.NewConsumer(agents.Config{
		Conn: client.Conn(), Registry: liveness, Rejections: rejections, Membership: registry, Logger: log,
		OnAccepted: hostStatus.Observe,
	})
	if err != nil {
		log.Error("heartbeat consumer setup failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopStatus()
		stopStatusPublisher()
		stopLogs()
		closeNATS()
		return 1
	}
	if err := heartbeats.Start(ctx); err != nil {
		log.Error("heartbeat subscription start failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopStatus()
		stopStatusPublisher()
		stopLogs()
		closeNATS()
		return 1
	}
	stopHeartbeats := func() {
		hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := heartbeats.Stop(hctx); err != nil {
			log.Warn("heartbeat subscription did not drain cleanly", slog.Any("error", err))
		}
	}

	// The events path (spec MVP-M3-B13). The second durable pull consumer, on OBS_EVENTS: the
	// milestone's proof that B05's pattern generalises. It reuses the log path's Centrifugo
	// client, because this path is ack-bounded and that is exactly the case the 9.3 s default
	// budget was sized for (D13); it reuses the same two JetStream bounds and the same two
	// dedupe bounds, because one backend process has one of each (D12). The dedupe count applies
	// per verified host, per store, as on the log path (spec L1-M2-B11 D2, D6).
	//
	// The guard is keyed on event_id and status_id — the agent's own stable identities — and is
	// required beyond the broker's Nats-Msg-Id window: OBS_EVENTS holds an hour and dedupes two
	// minutes (D10). Both handlers publish to Centrifugo and return nil only once it accepted,
	// so the durable acks only then (MVP_SCOPE.md:263), and the guard records an id only after
	// that nil.
	//
	// FilterSubject is empty by necessity, so this one durable receives both of OBS_EVENTS'
	// subject roots and routes them by the parsed subject's kind (D2, D15; L1-M1-B02 D16) —
	// never by trial decode, which would succeed on the wrong root and publish a garbage event.
	eventGuard, err := jetstream.NewEventDedupe(jetstream.EventDedupeConfig{
		Events: centrifugo.NewDockerEventHandler(cf, log), Status: centrifugo.NewStreamStatusHandler(cf, log),
		MaxEntries: cfg.DedupeMaxEntries, Window: cfg.DedupeWindow, Logger: log,
	})
	if err != nil {
		log.Error("jetstream event dedupe setup failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopLogs()
		closeNATS()
		return 1
	}
	events, err := jetstream.NewEventsConsumer(client.Conn(), jetstream.EventsConsumerConfig{
		Events: eventGuard.EventHandler(), Status: eventGuard.StatusHandler(), Rejections: rejections,
		Membership: registry, Metrics: obs.Metrics, Pending: pending,
		MaxAckPending: cfg.JetStreamMaxAckPending, PullMaxMessages: cfg.JetStreamPullMaxMessages,
		HostLanes: cfg.HostLanes, MaxDeliver: cfg.JetStreamMaxDeliver, NakDelay: cfg.JetStreamNakDelay,
		Logger: log,
	})
	if err != nil {
		log.Error("jetstream events consumer setup failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopLogs()
		closeNATS()
		return 1
	}
	// Started before the listener for the reason the other two are, and now load-bearing for
	// readiness: DefaultTargets requires backend-realtime-events as of this task (D16).
	if err := events.Start(ctx); err != nil {
		log.Error("jetstream events consumer start failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopLogs()
		closeNATS()
		return 1
	}
	stopEvents := func() {
		ectx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := events.Stop(ectx); err != nil {
			log.Warn("jetstream events consumer did not drain cleanly", slog.Any("error", err))
		}
	}

	// Lifecycle events are not the sole source of truth for current Docker state
	// (ARCHITECTURE.md:1615), so the inventory is refreshed through ListContainers on startup and
	// on an interval. It observes and logs; it publishes nothing and caches nothing (D8). Each
	// sweep skips offline hosts and fans out to its own pool of BACKEND_FANOUT_CONCURRENCY slots,
	// each host bounded by BACKEND_NATS_REQUEST_TIMEOUT (spec L1-M2-B08 D5, D7, D8). Both adapters
	// are here because internal/natsclient must import neither internal/hosts nor internal/agents.
	reconciler, err := natsclient.NewReconciler(natsclient.ReconcileConfig{
		Requests: requests, Hosts: registryHosts{registry}, Status: trackerOffline{hostStatus},
		Interval: cfg.EventsReconcileInterval, Concurrency: cfg.FanoutConcurrency, HostTimeout: cfg.NATSRequestTimeout,
		Logger: log,
	})
	if err != nil {
		log.Error("inventory reconciler setup failed", slog.Any("error", err))
		stopDemand()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopEvents()
		stopLogs()
		closeNATS()
		return 1
	}
	// Started below, after the listener binds; Stop on a reconciler never started is a no-op, so
	// every failure branch between here and there may call this (spec L1-M2-B08 §6.6).
	stopReconcile := func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := reconciler.Stop(rctx); err != nil {
			log.Warn("inventory reconciler did not stop cleanly", slog.Any("error", err))
		}
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		log.Error("http listen failed", slog.Any("error", err))
		stopDemand()
		stopReconcile()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopEvents()
		stopLogs()
		closeNATS()
		return 1
	}
	log.Info("http listening", slog.String("addr", ln.Addr().String()))
	// Offline fail-fast (spec L1-M2-B07). The gate decorates only the REST routes' request client:
	// a host the tracker reads offline is refused without a request, and probed with rpc.host_info
	// at most once per request timeout by a goroutine the gate owns. The reconciler above and the
	// demand manager keep the raw *Requests (D1-D4; H3).
	gate, err := api.NewOfflineGate(ctx, api.OfflineGateConfig{
		Requests: requests, Status: hostStatus, Interval: cfg.NATSRequestTimeout,
	})
	if err != nil {
		log.Error("offline gate setup failed", slog.Any("error", err))
		_ = ln.Close()
		stopDemand()
		stopReconcile()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopEvents()
		stopLogs()
		closeNATS()
		return 1
	}
	// The host registry reload (spec L1-M3-B14). It is built after the offline gate, its last
	// holder. Every BACKEND_REGISTRY_RELOAD_INTERVAL it re-reads the file, compares the bytes and,
	// when they changed and parse as a restart would accept them, swaps the one registry above —
	// every membership check, REST lookup, the tracker and the reconciler read it — before anything
	// is released (D2-D5). Then, on every tick, each holder drops the hosts the registry no longer
	// holds, demand first so renewals stop soonest (D6, D20). OnChange creates an added host's
	// counter series at 0 and retires a removed host's (D10). Users are never reloaded: auth keeps
	// the startup store (D3).
	reloader, err := hosts.NewReloader(hosts.ReloadConfig{
		Registry: registry, Path: cfg.PersistenceFile, Loaded: registryData, Interval: cfg.RegistryReloadInterval,
		Read: func() ([]byte, error) { return persistence.ReadFile(cfg.PersistenceFile) },
		Parse: func(data []byte) (persistence.Hosts, error) {
			s, err := persistence.Parse(cfg.PersistenceFile, data)
			if err != nil {
				return nil, err
			}
			return s, nil
		},
		Holders: []hosts.NamedHolder{
			{Name: "demand", Holder: demandManager}, {Name: "logs_dedupe", Holder: guard},
			{Name: "events_dedupe", Holder: eventGuard}, {Name: "liveness", Holder: liveness},
			{Name: "offline_gate", Holder: gate},
		},
		OnChange: func(added, removed []string) {
			initHostSeries(obs.Metrics, added)
			retireHostSeries(obs.Metrics, removed)
		},
		Logger: log,
	})
	if err != nil {
		log.Error("registry reload setup failed", slog.Any("error", err))
		_ = ln.Close()
		gate.Stop()
		stopDemand()
		stopReconcile()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopEvents()
		stopLogs()
		closeNATS()
		return 1
	}
	// It does no NATS I/O, so its stop has nothing worth waiting for.
	stopReload := func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
		defer cancel()
		if err := reloader.Stop(rctx); err != nil {
			log.Warn("host registry reload did not stop cleanly", slog.Any("error", err))
		}
	}
	// The inventory reconciler is started after the listener binds, so the first sweep runs in
	// the background and never delays startup (spec L1-M2-B08 D9). Start never fails on a sweep
	// error — an agent may simply be down — so its only failure mode is a cancelled context.
	if err := reconciler.Start(ctx); err != nil {
		log.Error("inventory reconciler start failed", slog.Any("error", err))
		_ = ln.Close()
		gate.Stop()
		stopDemand()
		stopReconcile()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopEvents()
		stopLogs()
		closeNATS()
		return 1
	}
	// Started right after the reconciler; like it, its only failure mode is a cancelled context.
	if err := reloader.Start(ctx); err != nil {
		log.Error("registry reload start failed", slog.Any("error", err))
		_ = ln.Close()
		gate.Stop()
		stopDemand()
		stopReconcile()
		stopStats()
		stopHeartbeats()
		stopStatus()
		stopStatusPublisher()
		stopEvents()
		stopLogs()
		closeNATS()
		return 1
	}
	srv := api.NewServer(api.NewHandler(api.Deps{
		Logger: log, Metrics: obs.Metrics.Registry.Handler(),
		NATSConnected: client.Connected, JetStream: prober.Probe, Centrifugo: cf.Info,
		Auth: provider, Sessions: sessions, Authorizer: authz.AllowAuthenticated(),
		Hosts: registry, Requests: gate, RealtimeTokens: realtimeTokens,
		// The six status fields of both host routes, read in memory (spec L1-M2-B06 §6.3).
		HostStatus: hostStatus, AgentRecords: liveness,
		// GET /api/v1/users/count reads the startup user records (spec L2-M4-W17 D4, D5).
		Users: store,
		// GET /api/v1/me reports this binary's stamped build version as centralVersion (spec
		// L2-M4-W19 D1, D3).
		CentralVersion: version,
		// The subscribe proxy's two collaborators: the demand manager built above — this is the
		// HTTP caller it was waiting for — and the shared secret Centrifugo attaches to every
		// hook call (spec MVP-M3-B10 D6, D7). Hosts above is also the proxy's membership check
		// (spec L1-M1-B03 D3, D6).
		Demand: demandManager, CentrifugoProxySecret: cfg.CentrifugoProxySecret,
		// POST /mcp, mounted only when enabled, over the same registry, gate, authorizer and
		// status as REST (spec L1-M6-B18 §6.1, D17). The token store is set either way (spec
		// L1-M7-B21 D20).
		MCPEnabled: cfg.MCPEnabled, MCPTokens: mcpTokens,
		// The four history routes over the process's one history.Service (spec L1-M9-B26 D13).
		History: historySvc,
		// The admin Archive status card's sources (spec L1-M9-W21 §6.2): the store's /metrics and
		// summary above, the archive state by the exact direct get (D-146), and OBS_ARCHIVE's stream
		// info under the backend's exact STREAM.INFO grant (D3).
		ArchiveStatus: &api.ArchiveStatusSources{Usage: storeUsage, Summary: storeSummary,
			State: history.NewNATSState(client.Conn()), Stream: prober.ArchiveFill},
		// The admin history delete over the store's /delete/* API (spec L1-M9-B28 D2, D12); its
		// record check reads History above.
		HistoryDelete: storeDeleter,
		// The stats-history route and the admin delete's metrics record check and probe, over the
		// process's one two-tier reader (spec L2-M2-B05 §6.13); L2-M2-B06's MCP tool takes it too.
		MetricsHistory: metricsReader,
		// The admin delete's per-tier series delete (spec L2-M2-B05 D4).
		MetricsDelete: metricsDeleter,
		// The admin Metrics status card's sources (spec L2-M2-B05 D7): both tiers' /metrics, the
		// metrics state, OBS_METRICS' stream info under the exact STREAM.INFO grant (D13), the
		// writer's /metrics (D31), the two clients' 401 retries (D12) and the rollup budget (D8).
		MetricsStatus: &api.MetricsStatusSources{Usage: metricsClient, State: metricsState, Stream: prober.MetricsFill,
			Writer:        metricstore.NewWriterProbe(metricsHistoryCfg.WriterURL).Status,
			AuthRetries:   func() (uint64, uint64) { return metricsClient.AuthRetries(), metricsDeleter.AuthRetries() },
			RollupMaxDisk: metricsHistoryCfg.RollupMaxDisk},
		// The admin host routes over the issuer service; both nil when host management is off (spec
		// L2-M5-B12 §6.1).
		Issuer: issuerClient, Enrollment: cfg.Enrollment,
	}))
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	stopEnrollment := func(context.Context) {}
	if enrollLn != nil {
		stopEnrollment = serveEnrollment(enrollLn, api.EnrollDeps{Logger: log, Issuer: issuerClient, Enrollment: cfg.Enrollment,
			InstallDir: cfg.EnrollmentInstallDir})
	}

	code, served := 0, false
	select {
	case <-ctx.Done():
	case err := <-client.Fatal():
		log.Error("backend stopping on fatal nats error", slog.Any("error", err))
		code = 1
	case err := <-serveErr:
		served = true
		log.Error("http serve failed", slog.Any("error", err))
		code = 1
	}

	// Serve returns as soon as Shutdown starts, so wait for Shutdown itself (spec N10).
	// The enrollment listener stops at the same time, under the same limit (spec L2-M5-B12 §6.6).
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), api.ShutdownTimeout)
	var enrollment sync.WaitGroup
	enrollment.Go(func() { stopEnrollment(sctx) })
	if err := srv.Shutdown(sctx); err != nil {
		log.Warn("http shutdown incomplete", slog.Any("error", err))
		_ = srv.Close()
	}
	enrollment.Wait()
	cancel()
	if !served {
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Warn("http serve returned an error during shutdown", slog.Any("error", err))
		}
	}
	// The registry reload stops first, right after the HTTP shutdown, so no swap or sweep races the
	// stops below it; it does no NATS I/O (spec L1-M3-B14 D14). The offline gate next: no request
	// can reach it any more, and its probes are Core NATS RPCs that must end before the
	// connection closes. Demand
	// stops next so no new samples or batches are requested; the reconciler next, because
	// it makes Core NATS RPCs into a connection that is about to close; stats and heartbeats after
	// that, because a shed path has nothing worth waiting for; the host status tracker right after
	// the heartbeat subscription, so no OnAccepted call outlives it; the host_status publisher right
	// after the tracker, so nothing pushes to a feed nobody drains; then the two durables
	// adjacently, last, because acks are the thing worth waiting for; the connection closes after
	// all ten (spec MVP-M3-B12 D9, MVP-M3-B13 §6.7, L1-M2-B04 §5, L1-M2-B05 §5, L1-M2-B06 §6.4,
	// L1-M2-B07 §5, L1-M2-B08 §6.6, L1-M2-B09 D17, L1-M3-B14 D14). Demand and the reconciler each
	// join their per-host workers; each durable drains and joins its host lanes, so every lane's
	// settle reaches the server before closeNATS.
	stopReload()
	gate.Stop()
	stopDemand()
	stopReconcile()
	stopStats()
	stopHeartbeats()
	stopStatus()
	stopStatusPublisher()
	stopEvents()
	stopLogs()
	closeNATS()
	log.Info("backend stopped", slog.Int("exit_code", code))
	return code
}

// serveEnrollment serves the enrollment listener on ln until the returned function stops it, within ctx. A
// listener that fails earlier is one Error line: the dashboard goes on without it (spec L2-M5-B12 D11).
func serveEnrollment(ln net.Listener, d api.EnrollDeps) (stop func(ctx context.Context)) {
	srv := api.NewEnrollServer(api.NewEnrollHandler(d), d.Enrollment, d.Logger)
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := srv.ServeTLS(api.LimitConnections(ln, api.EnrollMaxConnections), "", "")
		if !errors.Is(err, http.ErrServerClosed) {
			d.Logger.Error("enrollment serve failed", slog.Any("error", err))
		}
	}()
	return func(ctx context.Context) {
		if err := srv.Shutdown(ctx); err != nil {
			d.Logger.Warn("enrollment shutdown incomplete", slog.Any("error", err))
			_ = srv.Close()
		}
		<-done
	}
}

// initHostSeries creates each registered host's per-host counter series at 0, so the first
// rejection or no-responder is a visible increase (spec L1-M2-X06 D4): one no-responder series
// and seven rejection series, one per admission.Reasons() value, including the two post-admission
// terminations publish_rejected and delivery_exhausted (spec L1-M2-B09 D9) and the stats lane
// shed stats_shed (spec L1-M2-B10 D6). host_status's four series per host come from the host
// status tracker's first pass instead (spec L1-M2-B05 D14).
func initHostSeries(m *metrics.Backend, hostIDs []string) {
	for _, h := range hostIDs {
		m.NATSNoResponderTotal.With(h)
		for _, r := range admission.Reasons() {
			m.TelemetryRejectedTotal.With(h, string(r))
		}
	}
}

// retireHostSeries is initHostSeries' inverse, for hosts the reload removed: it deletes each one's
// no-responder series and its seven rejection series, so /metrics stops exporting a host the
// registry no longer holds (spec L1-M3-B14 D10). A rejection counted after the removal recreates
// its series on purpose: unregistered_host for a removed host is invariant 8's evidence (R4).
func retireHostSeries(m *metrics.Backend, hostIDs []string) {
	for _, h := range hostIDs {
		m.NATSNoResponderTotal.Delete(h)
		for _, r := range admission.Reasons() {
			m.TelemetryRejectedTotal.Delete(h, string(r))
		}
	}
}

// The host reload's holders (spec L1-M3-B14 D20): each per-host structure the backend keeps
// converges to the registry through RetainHosts. The holders do not import internal/hosts; these
// assertions keep them conforming.
var (
	_ hosts.Holder = (*demand.Manager)(nil)
	_ hosts.Holder = (*jetstream.Dedupe)(nil)
	_ hosts.Holder = (*jetstream.EventDedupe)(nil)
	_ hosts.Holder = (*agents.Registry)(nil)
	_ hosts.Holder = (*api.OfflineGate)(nil)
)

// registryHosts joins the host registry to natsclient.HostLister, the seam the inventory
// reconcile enumerates hosts through. The adapter lives here, not in either package: natsclient
// declares the interface and must not import internal/hosts (spec MVP-M3-B12 D12, MVP-M3-B13 D8).
// It satisfies agents.HostLister structurally too, for the host status tracker (L1-M2-B05 §5).
type registryHosts struct{ registry *hosts.Registry }

func (h registryHosts) ListHostIDs(ctx context.Context) ([]string, error) {
	registered, err := h.registry.List(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(registered))
	for _, host := range registered {
		ids = append(ids, host.ID)
	}
	return ids, nil
}

// trackerOffline joins the host status tracker to natsclient.OfflineHosts, so the inventory sweep
// skips offline hosts without natsclient importing internal/agents (spec L1-M2-B08 D8).
type trackerOffline struct{ t *agents.Tracker }

func (o trackerOffline) Offline(hostID string) bool {
	return o.t.Status(hostID).Status == agents.StatusOffline
}

// healthcheck GETs /health/live on the configured port over loopback. It reads only
// BACKEND_HTTP_ADDR, so a missing secret never makes the probe noisy (spec G9).
func healthcheck(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	addr, err := config.HTTPAddr(getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "backend healthcheck: %v\n", err)
		return 2
	}
	host, port, _ := net.SplitHostPort(addr) // validated by config.HTTPAddr
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(ctx, healthcheckTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/health/live", nil)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "backend healthcheck: %v\n", err)
		return 2
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "backend healthcheck: %v\n", err)
		return 1
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "backend healthcheck: /health/live returned %d\n", resp.StatusCode)
		return 1
	}
	return 0
}
