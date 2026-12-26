// Command issuer is the service that adds, rotates and removes remote hosts and issues their enrollment tokens
// (L2_SCOPE.md §3.4.4; spec L2-M5-B11). It works on the identity state that hostctl owns, under the lock both
// share, and signs with two keys that no other service holds: the agents' scoped key and the operator signing
// key. operator.nk, the CA key and every host's private key stay out of it.
//
// Only the backend may call it: over a network that nats, the backend and the issuer alone join, with a shared
// secret on every request but GET /health/live. Liveness says that the process runs and nothing more: a missing
// file, an unreachable NATS or a held lock is an error of the one operation that needs it, never unhealthy, so
// the issuer can never fail `make up --wait` (D14).
//
// Usage:
//
//	issuer              serve on ISSUER_HTTP_ADDR
//	issuer healthcheck  GET /health/live on loopback, for compose
//	issuer unlock       take the state's lock and free it again, which clears what a crashed issuer left
//	                    (make issuer-unlock); it reads only ISSUER_STATE_DIR and LOG_LEVEL
//
// Exit codes: 0 after SIGINT/SIGTERM; 1 for a runtime failure (HTTP listen or serve); 2 for a configuration or
// usage error. healthcheck: 0 when live, 1 when not, 2 on a bad ISSUER_HTTP_ADDR. unlock: 0 when the lock is
// free, 1 when it is still held or cannot be taken, 2 on a bad ISSUER_STATE_DIR.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer/server"
	"github.com/asadawan01/frondro/packages/logging"
)

var version = "dev" // -ldflags "-X main.version=…"

const (
	healthcheckTimeout = 2 * time.Second
	readTimeout        = 10 * time.Second // a request is at most 16 KiB
	writeTimeout       = server.OperationTime + 10*time.Second
	shutdownTimeout    = server.OperationTime // a running operation ends by itself within it; compose's stop_grace_period is above it
	lockRetry          = 5 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stderr)
	stop()
	os.Exit(code)
}

// run is the testable body of main: it returns the process exit code.
func run(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer) int {
	command := "serve"
	switch {
	case len(args) == 1 && args[0] == "healthcheck":
		return healthcheck(ctx, getenv, stderr)
	case len(args) == 1 && args[0] == "unlock":
		command = "unlock"
	case len(args) != 0:
		_, _ = fmt.Fprintf(stderr, "usage: issuer [healthcheck | unlock]\n")
		return 2
	}
	level, err := logging.LevelFromEnv(getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "issuer: %v\n", err)
		return 2
	}
	log := logging.New(stderr, level)
	if command == "unlock" {
		return unlock(ctx, getenv, log)
	}

	cfg, err := settingsFromEnv(getenv)
	if err != nil {
		log.Error("invalid configuration", slog.Any("error", err))
		return 2
	}
	cfg.server.Log = log
	log.Info("issuer starting", slog.String("version", version), slog.String("http_addr", cfg.httpAddr), slog.String("state_dir", cfg.server.StateDir),
		slog.String("nats_url", cfg.server.Target.URL()), slog.String("token_ttl", cfg.server.TokenTTL.String()), slog.Bool("multihost", cfg.server.Multihost))

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.httpAddr)
	if err != nil {
		log.Error("http listen failed", slog.String("addr", cfg.httpAddr), slog.Any("error", err))
		return 1
	}
	service := server.New(cfg.server)
	srv := &http.Server{Handler: service.Handler(), ReadHeaderTimeout: readTimeout, ReadTimeout: readTimeout, WriteTimeout: writeTimeout,
		IdleTimeout: time.Minute, ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn)}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	cleared := make(chan struct{})
	go func() { defer close(cleared); clearLock(ctx, service, log) }()

	code := 0
	select {
	case <-ctx.Done():
	case err := <-serveErr:
		log.Error("http serve failed", slog.Any("error", err))
		return 1
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		log.Warn("the issuer did not stop cleanly", slog.Any("error", err))
		_ = srv.Close()
	}
	<-cleared // so that a stop never leaves the lock behind
	return code
}

// clearLock takes and frees the lock once, however long that needs: after a crash or a power cut nothing else
// clears the owner file this side left, and hostctl, so make up too, waits for it (D6).
func clearLock(ctx context.Context, service *server.Service, log *slog.Logger) {
	for {
		err := service.ClearLock(ctx)
		if err == nil || ctx.Err() != nil {
			return
		}
		log.Warn("the identity state's lock is not free yet", slog.Any("error", err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(lockRetry):
		}
	}
}

func unlock(ctx context.Context, getenv func(string) string, log *slog.Logger) int {
	state, err := stateDir(getenv)
	if err != nil {
		log.Error("invalid configuration", slog.Any("error", err))
		return 2
	}
	if err := server.ClearLock(ctx, state); err != nil {
		log.Error("the identity state's lock is not free", slog.Any("error", err))
		return 1
	}
	log.Info("the identity state's lock is free")
	return 0
}

// healthcheck GETs /health/live on the configured port over loopback. It reads only ISSUER_HTTP_ADDR, so a
// missing file never makes the probe noisy.
func healthcheck(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "issuer healthcheck: %v\n", err)
		return code
	}
	addr, err := httpAddr(getenv)
	if err != nil {
		return fail(2, err)
	}
	host, port, _ := net.SplitHostPort(addr) // validated by httpAddr
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(ctx, healthcheckTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/health/live", nil)
	if err != nil {
		return fail(2, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fail(1, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fail(1, fmt.Errorf("/health/live returned %d", resp.StatusCode))
	}
	return 0
}
