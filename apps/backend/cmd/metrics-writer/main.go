// Command metrics-writer is the durable metrics history's writer (L2_SCOPE.md §3.4.8; L1 🔶23 =
// L2 🔶8; spec L2-M1-B02): it binds the durable metrics-writer on OBS_METRICS, admits each
// ContainerMetricsBatch by its subject (invariant 8), converts it to the cAdvisor-style series in
// its host's lane (invariant 9), imports them into the raw VictoriaMetrics tier through
// internal/metricstore, and acks a batch only once the store provably holds it — DurableWait (20 s,
// from the store's flush path, D-214) after the 2xx, confirmed by an unchanged store epoch (D2) —
// and the host's OBS_METRICS_STATE document records it (D3). Every loss it can observe is counted. It serves GET /health/live,
// /health/ready and /metrics on METRICS_WRITER_HTTP_ADDR; `metrics-writer healthcheck` GETs
// /health/live on loopback for compose. Each host's lane also rolls every finished window of the
// raw tier into the rollup tier and moves the host's rollup watermark (spec L2-M1-B03), and cleans
// up (spec L2-M1-B04): a removed container whose last window is rolled is deleted from both tiers
// once METRICS_REMOVED_RETENTION has passed, or — oldest removal first across hosts — while the
// rollup tier is over METRICS_ROLLUP_MAX_DISK, its rollup months force-merged; with none left it
// sets metrics_writer_rollup_budget_exceeded and warns.
//
// The settle rules are this consumer's own: never Nak, InProgress for every unsettled message,
// Term only for a terminal class, MaxDeliver unlimited. No payload reaches a log or an error: ids,
// sequences, counts, sizes and durations only.
//
// It mounts no Docker socket and imports no Docker code (invariant 1); its NATS credentials, the
// store password and the delete key are files (invariant 2); every NATS_URL entry is tls:// with a CA and a
// readable .creds file, validated before anything connects (invariant 10).
//
// Exit codes: 0 after SIGINT/SIGTERM; 1 for a runtime failure (id generation, NATS connect, store
// client setup, HTTP listen, writer start — the durable's create, its info or the consume — a
// permanent NATS close, the durable deleted, HTTP serve); 2 for a configuration or usage error.
// healthcheck: 0 when live, 1 when not, 2 on a bad METRICS_WRITER_HTTP_ADDR.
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
	"syscall"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/config"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

var version = "dev" // -ldflags "-X main.version=…"

const (
	healthcheckTimeout = 2 * time.Second
	shutdownTimeout    = 10 * time.Second
	readHeaderTimeout  = 5 * time.Second
)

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
		_, _ = fmt.Fprintf(stderr, "usage: metrics-writer [healthcheck]\n")
		return 2
	}
	level, err := logging.LevelFromEnv(getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "metrics-writer: %v\n", err)
		return 2
	}
	log := logging.New(stderr, level)
	lookup := func(k string) (string, bool) { v := getenv(k); return v, v != "" }

	cfg, cfgErr := ConfigFromEnv(lookup)
	natsCfg, natsErr := config.LoadNATS(getenv)
	storeCfg, storeErr := metricstore.FromEnv(lookup)
	var del metricstore.Deleter // the delete key is configuration: read only when cleanup is on (L2-M1-B04 D20)
	var delErr error
	if cfgErr == nil && storeErr == nil && cfg.Cleanup.enabled() {
		del, delErr = metricstore.NewDeleter(storeCfg, metricstore.DeleteKeyFile(lookup))
	}
	if err := errors.Join(cfgErr, natsErr, storeErr, delErr); err != nil {
		log.Error("invalid configuration", slog.Any("error", err))
		return 2
	}
	name, err := natsclient.NewMetricsWriterID()
	if err != nil {
		log.Error("metrics-writer id generation failed", slog.Any("error", err))
		return 1
	}
	t := defaultTuning()
	log = log.With(logging.RequesterID(name))
	log.Info("metrics-writer starting", slog.String("version", version), slog.String("http_addr", cfg.HTTPAddr),
		slog.Any("metricstore", storeCfg), slog.String("durable_wait", t.DurableWait.String()),
		slog.String("ack_wait", t.AckWait.String()), slog.Int("max_ack_pending", t.MaxAckPending),
		slog.String("rollup_resolution", cfg.Rollup.Resolution.String()), slog.String("rollup_delay", cfg.Rollup.Delay.String()),
		slog.String("removed_retention", cfg.Cleanup.RemovedRetention.String()), slog.Uint64("rollup_max_disk_bytes", cfg.Cleanup.RollupMaxDisk))

	client, err := natsclient.Connect(ctx, natsclient.Options{
		URLs: natsCfg.URLs, CredsFile: natsCfg.CredsFile, TLSCert: natsCfg.TLSCert, TLSKey: natsCfg.TLSKey,
		TLSCA: natsCfg.TLSCA, TLSRequired: natsCfg.TLSRequired, TLSServerName: natsCfg.TLSServerName,
		RequesterID: name, InboxPrefix: natsclient.MetricsWriterInboxPrefix, Logger: log,
	})
	if err != nil {
		log.Error("nats connect failed", slog.Any("error", err))
		return 1
	}
	closeNATS := func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), natsclient.DefaultDrainTimeout+time.Second)
		defer cancel()
		if err := client.Close(cctx); err != nil {
			log.Warn("nats close did not drain cleanly", slog.Any("error", err))
		}
	}
	store, err := metricstore.New(storeCfg)
	if err != nil {
		log.Error("metric store client setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}
	m := metrics.NewMetricsWriter()
	w, err := newWriter(t, cfg.Rollup, cfg.Cleanup, deps{Conn: client.Conn(), Store: store, Deleter: del, Metrics: m, Logger: log})
	if err != nil {
		log.Error("metrics-writer setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		log.Error("http listen failed", slog.String("addr", cfg.HTTPAddr), slog.Any("error", err))
		closeNATS()
		return 1
	}
	srv := &http.Server{Handler: handler(w, m.Registry), ReadHeaderTimeout: readHeaderTimeout}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	shutdownHTTP := func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(sctx); err != nil {
			_ = srv.Close()
		}
	}

	if err := w.Start(ctx); err != nil {
		log.Error("metrics-writer start failed", slog.Any("error", err))
		shutdownHTTP()
		closeNATS()
		return 1
	}

	code := 0
	select {
	case <-ctx.Done():
	case err := <-client.Fatal():
		log.Error("metrics-writer stopping on fatal nats error", slog.Any("error", err))
		code = 1
	case err := <-w.Fatal():
		log.Error("metrics-writer stopping on a fatal error", slog.Any("error", err))
		code = 1
	case err := <-serveErr:
		log.Error("http serve failed", slog.Any("error", err))
		code = 1
	}
	// Stop gives the lanes StopGrace; this bound only backs it up, inside compose's 10 s (D27).
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), t.StopGrace+5*time.Second)
	if err := w.Stop(sctx); err != nil {
		log.Warn("metrics-writer did not stop cleanly", slog.Any("error", err))
	}
	cancel()
	shutdownHTTP()
	closeNATS()
	return code
}

// healthcheck GETs /health/live on the configured port over loopback. It reads only
// METRICS_WRITER_HTTP_ADDR, so a missing secret never makes the probe noisy.
func healthcheck(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	cfg, err := ConfigFromEnv(func(k string) (string, bool) {
		if k != EnvHTTPAddr {
			return "", false
		}
		v := getenv(k)
		return v, v != ""
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "metrics-writer healthcheck: %v\n", err)
		return 2
	}
	host, port, _ := net.SplitHostPort(cfg.HTTPAddr) // validated by ConfigFromEnv
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(ctx, healthcheckTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/health/live", nil)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "metrics-writer healthcheck: %v\n", err)
		return 2
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "metrics-writer healthcheck: %v\n", err)
		return 1
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "metrics-writer healthcheck: /health/live returned %d\n", resp.StatusCode)
		return 1
	}
	return 0
}
