// Package natsclient owns the backend's single authenticated Core NATS connection
// (ARCHITECTURE.md §4.4, §29.5) and its per-process requester_id (MVP_SCOPE.md §3.4).
//
// It mirrors the agent's client (spec MVP-M1-B01 D10): reconnect is unlimited in attempts but
// bounded in delay (capped exponential backoff), memory (no reconnect buffer) and goroutines.
// The backend serves many users, so only a close not started by Close, or a TLS refusal on the
// initial connect (a server that fails certificate verification or offers no TLS while TLS is
// required; spec L1-M1-B01 D5), reaches Fatal. A NATS outage and a permissions violation are
// logged and never end the process. Readiness exposes both (arch §29.5).
package natsclient

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/packages/logging"
)

// Connection defaults; Options fields override the first three for tests.
const (
	DefaultReconnectBase = 500 * time.Millisecond
	DefaultReconnectCap  = 10 * time.Second
	DefaultDrainTimeout  = 5 * time.Second
	pingInterval         = 20 * time.Second
	maxPingsOut          = 3

	// InboxPrefix is the reply inbox prefix the NATS server grants the backend
	// (deploy/nats/permissions.json users.backend); JetStream API replies use it too (spec N1).
	InboxPrefix = "_INBOX_backend"
	// ArchiverInboxPrefix is the archiver's (users.archiver; spec L1-M8-B25 D20).
	ArchiverInboxPrefix = "_INBOX_archiver"
	// MetricsWriterInboxPrefix is the metrics-writer's (users.metrics-writer; spec L2-M1-B02 D25).
	MetricsWriterInboxPrefix = "_INBOX_metrics-writer"

	requesterIDPrefix     = "backend-"
	archiverIDPrefix      = "archiver-"
	metricsWriterIDPrefix = "metrics-writer-"
)

var (
	// ErrClosed wraps the fatal error sent when the connection closes without Close being
	// called, e.g. after an authorization failure.
	ErrClosed = errors.New("natsclient: connection closed permanently")
	// ErrTLSRefused wraps the fatal sent when the server fails certificate verification or
	// offers no TLS while TLS is required (spec L1-M1-B01 D5). The cause stays matchable:
	// nats.ErrTLS or nats.ErrSecureConnWanted.
	ErrTLSRefused = errors.New("natsclient: TLS refused: server identity not verified or TLS not offered")
	// ErrNoRequesterID is returned by Connect when Options.RequesterID is empty.
	ErrNoRequesterID = errors.New("natsclient: requester id is required")
)

// NewRequesterID returns this process's requester_id: "backend-" plus 32 lower-hex characters
// from crypto/rand. It is generated once per process and never configured or persisted, so a
// restart yields a new id and the old leases expire (spec D11; ARCHITECTURE.md §29.4).
func NewRequesterID() (string, error) { return newID(requesterIDPrefix) }

// NewArchiverID is the archiver's connection name: "archiver-" plus 32 lower-hex characters,
// from the same generator (spec L1-M8-B25 D20).
func NewArchiverID() (string, error) { return newID(archiverIDPrefix) }

// NewMetricsWriterID is the metrics-writer's connection name: "metrics-writer-" plus 32 lower-hex
// characters, from the same generator (spec L2-M1-B02 D25).
func NewMetricsWriterID() (string, error) { return newID(metricsWriterIDPrefix) }

func newID(prefix string) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("natsclient: requester id: %w", err)
	}
	return prefix + hex.EncodeToString(b[:]), nil
}

// Options configures Connect.
type Options struct {
	URLs                                      []string
	CredsFile                                 string // the .creds path; "" sends no credentials (in-process unit tests only; spec L1-M1-X04 D7)
	TLSCert, TLSKey, TLSCA                    string
	TLSRequired                               bool   // engage nats.Secure: TLS >= 1.2, verified against TLSServerName
	TLSServerName                             string // "" = nats.go verifies each server against its own URL host
	RequesterID                               string // required; the client name and log tag
	InboxPrefix                               string // "" = InboxPrefix, the backend's; the archiver passes ArchiverInboxPrefix (D20)
	Logger                                    *slog.Logger
	ReconnectBase, ReconnectCap, DrainTimeout time.Duration // zero → defaults
}

// Client is the backend's NATS connection. MVP-M1-B02 (requests.go) uses nc from within
// this package; internal/jetstream reaches it only through Conn (spec D14), and so does
// internal/agents' heartbeat subscription (spec L1-M2-B04 D1).
type Client struct {
	nc           *nats.Conn
	requesterID  string
	fatal        chan error    // cap 1; non-blocking send, first wins
	closed       chan struct{} // closed by the ClosedHandler
	closing      atomic.Bool   // set by Close before Drain
	drainTimeout time.Duration
}

// Connect opens the connection. With RetryOnFailedConnect a NATS server that is down at
// startup is not an error: the returned client keeps retrying, so an error here means a
// bad option or an unreadable CA or client certificate, which nats.go reads when the option is
// applied. A .creds file is read at connect, and a TLS refusal on the initial connect arrives
// on Fatal instead (spec L1-M1-B01 D5, D9).
func Connect(ctx context.Context, o Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.RequesterID == "" {
		return nil, ErrNoRequesterID
	}
	base, maxDelay, drain := o.ReconnectBase, o.ReconnectCap, o.DrainTimeout
	if base <= 0 {
		base = DefaultReconnectBase
	}
	if maxDelay <= 0 {
		maxDelay = DefaultReconnectCap
	}
	if drain <= 0 {
		drain = DefaultDrainTimeout
	}
	log := o.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	log = log.With(logging.RequesterID(o.RequesterID))
	inbox := o.InboxPrefix
	if inbox == "" {
		inbox = InboxPrefix
	}
	c := &Client{requesterID: o.RequesterID, fatal: make(chan error, 1), closed: make(chan struct{}), drainTimeout: drain}

	// Handlers run on nats.go's async dispatcher: they log and signal, never block or close.
	state := func(nc *nats.Conn) []any {
		return []any{slog.String("url", nc.ConnectedUrlRedacted()), slog.Uint64("reconnects", nc.Stats().Reconnects)}
	}
	opts := []nats.Option{
		nats.Name(o.RequesterID),
		nats.CustomInboxPrefix(inbox),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectBufSize(-1),
		nats.CustomReconnectDelay(func(attempts int) time.Duration {
			return reconnectDelay(attempts, base, maxDelay, mrand.Int64N) //nolint:gosec // G404: reconnect jitter, not security
		}),
		nats.PingInterval(pingInterval),
		nats.MaxPingsOutstanding(maxPingsOut),
		nats.DrainTimeout(drain),
		nats.ConnectHandler(func(nc *nats.Conn) { log.Info("nats connected", state(nc)...) }),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			log.Warn("nats disconnected", append(state(nc), slog.Any("error", err))...)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) { log.Info("nats reconnected", state(nc)...) }),
		nats.ReconnectErrHandler(func(nc *nats.Conn, err error) {
			if tlsRefused(err) {
				err = fmt.Errorf("%w: %w", ErrTLSRefused, err)
				log.Error("nats tls refused", append(state(nc), slog.Any("error", err))...)
				c.sendFatal(err)
				return
			}
			log.Debug("nats reconnect attempt failed", append(state(nc), slog.Any("error", err))...)
		}),
		nats.ErrorHandler(func(nc *nats.Conn, sub *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				// Not fatal (spec D10): one denied request path must not end every session.
				log.Error("nats permissions violation", append(state(nc), slog.Any("error", err))...)
				return
			}
			attrs := append(state(nc), slog.Any("error", err))
			if sub != nil {
				dropped, _ := sub.Dropped()
				attrs = append(attrs, slog.String("subject", sub.Subject), slog.Int("dropped", dropped))
			}
			log.Warn("nats async error", attrs...)
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			close(c.closed)
			if !c.closing.Load() {
				err := fmt.Errorf("%w: %v", ErrClosed, nc.LastError())
				log.Error("nats connection closed", append(state(nc), slog.Any("error", err))...)
				c.sendFatal(err)
			}
		}),
	}
	if o.CredsFile != "" {
		opts = append(opts, nats.UserCredentials(o.CredsFile))
	}
	// Secure first: it replaces TLSConfig, and RootCAs/ClientCert keep their callbacks either
	// way (spec L1-M1-A01 §7 F1, F2). Certificate verification is never skipped.
	if o.TLSRequired {
		opts = append(opts, nats.Secure(&tls.Config{MinVersion: tls.VersionTLS12, ServerName: o.TLSServerName}))
	}
	if o.TLSCA != "" {
		opts = append(opts, nats.RootCAs(o.TLSCA))
	}
	if o.TLSCert != "" || o.TLSKey != "" {
		opts = append(opts, nats.ClientCert(o.TLSCert, o.TLSKey))
	}

	nc, err := nats.Connect(strings.Join(o.URLs, ","), opts...)
	if err != nil {
		return nil, fmt.Errorf("natsclient: connect: %w", err)
	}
	c.nc = nc
	return c, nil
}

func (c *Client) sendFatal(err error) {
	select {
	case c.fatal <- err:
	default:
	}
}

// tlsRefused reports a certificate-verification failure (wrong name, unknown CA, expired) or a
// server offering no TLS. Dial failures and handshake I/O errors (EOF, reset, timeout) are not
// refusals and stay retried: nats.ErrTLS alone is too broad (spec L1-M1-A01 D5, G2).
func tlsRefused(err error) bool {
	var verify *tls.CertificateVerificationError
	return errors.Is(err, nats.ErrSecureConnWanted) || errors.As(err, &verify)
}

// RequesterID is this process's requester_id, stable for the process lifetime.
func (c *Client) RequesterID() string { return c.requesterID }

// Connected reports whether the connection is currently established.
func (c *Client) Connected() bool { return c.nc.IsConnected() }

// Conn exposes the connection to internal/jetstream (spec D14) and to internal/agents' plain
// heartbeat subscription (spec L1-M2-B04 D1); this package's own Core NATS calls stay in this
// package.
func (c *Client) Conn() *nats.Conn { return c.nc }

// Fatal delivers the first unrecoverable error: a close not started by Close (ErrClosed), or a
// TLS refusal on the initial connect (ErrTLSRefused). A permissions violation never reaches it.
func (c *Client) Fatal() <-chan error { return c.fatal }

// Close drains and closes the connection, waiting at most DrainTimeout + 1 s or until ctx
// is done; past that it closes hard and returns the deadline error.
func (c *Client) Close(ctx context.Context) error {
	c.closing.Store(true)
	if err := c.nc.Drain(); err != nil &&
		!errors.Is(err, nats.ErrConnectionReconnecting) && !errors.Is(err, nats.ErrConnectionClosed) {
		c.nc.Close()
		return fmt.Errorf("natsclient: drain: %w", err)
	}
	timer := time.NewTimer(c.drainTimeout + time.Second)
	defer timer.Stop()
	select {
	case <-c.closed:
		return nil
	case <-ctx.Done():
		c.nc.Close()
		return fmt.Errorf("natsclient: close: %w", ctx.Err())
	case <-timer.C:
		c.nc.Close()
		return fmt.Errorf("natsclient: close: %w", context.DeadlineExceeded)
	}
}

// reconnectDelay is capped exponential backoff: base·2^(attempt-1), at most maxDelay, plus
// jitter in [0, d/5). An attempt below 1 counts as 1; large attempts never overflow.
func reconnectDelay(attempt int, base, maxDelay time.Duration, jitter func(n int64) int64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := maxDelay
	if shift := attempt - 1; shift < 30 {
		if v := base << shift; v > 0 && v < maxDelay {
			d = v
		}
	}
	if n := int64(d) / 5; n > 0 {
		d += time.Duration(jitter(n))
	}
	return d
}
