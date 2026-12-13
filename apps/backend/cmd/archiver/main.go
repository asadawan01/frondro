// Command archiver is the log archive's writer (L1_SCOPE.md §3.4.18; ARCHITECTURE.md §6.9; spec
// L1-M8-B25): it binds the durable log-archiver on OBS_ARCHIVE, writes VictoriaLogs through
// internal/logstore, acks only what the store holds durably, and keeps each host's
// OBS_ARCHIVE_STATE document. It serves GET /health/live, /health/ready and /metrics on
// ARCHIVER_HTTP_ADDR. `archiver healthcheck` GETs /health/live on loopback for compose.
//
// It mounts no Docker socket and imports no Docker code (invariant 1); its NATS credentials and
// the store password are files (invariant 2); every NATS_URL entry is tls:// with a CA and a
// readable .creds file, validated before anything connects (invariant 10).
//
// Exit codes: 0 after SIGINT/SIGTERM; 1 for a runtime failure (id generation, NATS connect, store
// client setup, HTTP listen, archiver start, a permanent NATS close, a consume that will not
// start, a fail-stop, HTTP serve); 2 for a configuration or usage error. healthcheck: 0 when live,
// 1 when not, 2 on a bad ARCHIVER_HTTP_ADDR.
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

	"github.com/asadawan01/frondro/apps/backend/internal/archive"
	"github.com/asadawan01/frondro/apps/backend/internal/config"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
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
		_, _ = fmt.Fprintf(stderr, "usage: archiver [healthcheck]\n")
		return 2
	}
	level, err := logging.LevelFromEnv(getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "archiver: %v\n", err)
		return 2
	}
	log := logging.New(stderr, level)
	lookup := func(k string) (string, bool) { v := getenv(k); return v, v != "" }

	cfg, cfgErr := archive.ConfigFromEnv(lookup)
	natsCfg, natsErr := config.LoadNATS(getenv)
	storeCfg, storeErr := logstore.FromEnv(lookup)
	if err := errors.Join(cfgErr, natsErr, storeErr); err != nil {
		log.Error("invalid configuration", slog.Any("error", err))
		return 2
	}
	name, err := natsclient.NewArchiverID()
	if err != nil {
		log.Error("archiver id generation failed", slog.Any("error", err))
		return 1
	}
	log = log.With(logging.RequesterID(name))
	log.Info("archiver starting", slog.String("version", version), slog.Any("logstore", storeCfg),
		slog.String("http_addr", cfg.HTTPAddr), slog.Int("max_ack_pending", cfg.MaxAckPending))

	client, err := natsclient.Connect(ctx, natsclient.Options{
		URLs: natsCfg.URLs, CredsFile: natsCfg.CredsFile, TLSCert: natsCfg.TLSCert, TLSKey: natsCfg.TLSKey,
		TLSCA: natsCfg.TLSCA, TLSRequired: natsCfg.TLSRequired, TLSServerName: natsCfg.TLSServerName,
		RequesterID: name, InboxPrefix: natsclient.ArchiverInboxPrefix, Logger: log,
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
	writer, werr := logstore.NewWriter(storeCfg)
	reader, rerr := logstore.NewReader(storeCfg)
	prober, perr := logstore.NewProber(storeCfg)
	if err := errors.Join(werr, rerr, perr); err != nil {
		log.Error("log store client setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}
	m := metrics.NewArchiver()
	arc, err := archive.New(cfg, archive.Deps{Conn: client.Conn(), Writer: writer, Reader: reader, Store: prober, Metrics: m, Logger: log})
	if err != nil {
		log.Error("archiver setup failed", slog.Any("error", err))
		closeNATS()
		return 1
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		log.Error("http listen failed", slog.String("addr", cfg.HTTPAddr), slog.Any("error", err))
		closeNATS()
		return 1
	}
	srv := &http.Server{Handler: archive.Handler(arc, m.Registry), ReadHeaderTimeout: readHeaderTimeout}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	shutdownHTTP := func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(sctx); err != nil {
			_ = srv.Close()
		}
	}

	if err := arc.Start(ctx); err != nil {
		log.Error("archiver start failed", slog.Any("error", err))
		shutdownHTTP()
		closeNATS()
		return 1
	}

	code := 0
	select {
	case <-ctx.Done():
	case err := <-client.Fatal():
		log.Error("archiver stopping on fatal nats error", slog.Any("error", err))
		code = 1
	case err := <-arc.Fatal():
		log.Error("archiver stopping on a fatal error", slog.Any("error", err))
		code = 1
	case err := <-serveErr:
		log.Error("http serve failed", slog.Any("error", err))
		code = 1
	}
	// The lanes get DurableWait + 7 s inside Stop; this bound only backs it up.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.DurableWait+shutdownTimeout+10*time.Second)
	if err := arc.Stop(sctx); err != nil {
		log.Warn("archiver did not stop cleanly", slog.Any("error", err))
	}
	cancel()
	shutdownHTTP()
	closeNATS()
	return code
}

// healthcheck GETs /health/live on the configured port over loopback. It reads only
// ARCHIVER_HTTP_ADDR, so a missing secret never makes the probe noisy.
func healthcheck(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	cfg, err := archive.ConfigFromEnv(func(k string) (string, bool) {
		if k != archive.EnvHTTPAddr {
			return "", false
		}
		v := getenv(k)
		return v, v != ""
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "archiver healthcheck: %v\n", err)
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
		_, _ = fmt.Fprintf(stderr, "archiver healthcheck: %v\n", err)
		return 2
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "archiver healthcheck: %v\n", err)
		return 1
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "archiver healthcheck: /health/live returned %d\n", resp.StatusCode)
		return 1
	}
	return 0
}
