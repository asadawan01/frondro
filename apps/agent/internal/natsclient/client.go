// Package natsclient owns the agent's single outbound, authenticated Core NATS connection
// (ARCHITECTURE.md §4.5, §29.5) and the heartbeat published on it (§6.7, §30).
//
// The agent opens no inbound listener (MVP_SCOPE.md §6.1). Reconnect is unlimited in
// attempts but bounded in delay (capped exponential backoff), memory (no reconnect buffer)
// and goroutines (spec MVP-M1-A01 D4). Permissions are static, so a permissions violation
// or a permanent close is surfaced on Fatal and the process exits (D12). The one exception is
// a reply refused because its responses grant expired while the agent was frozen: it is
// dropped, counted and logged at most once a minute (latereply.go; spec L1-M2-A03 D1). With
// TLS required, a server that fails certificate verification or offers no TLS is likewise
// fatal, never retried quietly (spec L1-M1-A01 D5). The connect timeout, ping interval and
// pings-outstanding limit are configuration, so a WAN host is tuned without a rebuild (spec
// L1-M3-A02).
package natsclient

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/packages/subjects"
)

// Connection defaults; a zero (or negative) Options field takes its default. Production passes
// config's loaded values; the three WAN defaults equal config's (scope §5.1; spec L1-M3-A02 D9).
const (
	DefaultReconnectBase  = 500 * time.Millisecond
	DefaultReconnectCap   = 10 * time.Second
	DefaultDrainTimeout   = 5 * time.Second
	DefaultConnectTimeout = 10 * time.Second // nats.Timeout: the dial, then again connect-init incl. TLS (D2)
	DefaultPingInterval   = 20 * time.Second
	DefaultMaxPingsOut    = 3
)

// ErrClosed wraps the fatal error sent when the connection closes without Close being
// called, e.g. after an authorization failure.
var ErrClosed = errors.New("natsclient: connection closed permanently")

// ErrTLSRefused wraps the fatal sent when the server fails certificate verification or
// offers no TLS while TLS is required (spec L1-M1-A01 D5). The cause stays matchable:
// nats.ErrTLS or nats.ErrSecureConnWanted.
var ErrTLSRefused = errors.New("natsclient: TLS refused: server identity not verified or TLS not offered")

// Options configures Connect.
type Options struct {
	URLs                        []string
	CredsFile                   string // the .creds path; "" sends no credentials (in-process unit tests only; spec L1-M1-X04 D7)
	TLSCert, TLSKey, TLSCA      string
	TLSRequired                 bool   // engage nats.Secure: TLS >= 1.2, verified against TLSServerName (D2)
	TLSServerName               string // "" = nats.go verifies each server against its own URL host (D8)
	HostID                      string // pre-validated; Connect re-checks it through subjects.InboxPrefix
	Logger                      *slog.Logger
	ReconnectBase, ReconnectCap time.Duration // zero → defaults
	DrainTimeout                time.Duration // zero → default
	// ConnectTimeout bounds each connect attempt (nats.Timeout): the TCP dial, split across a
	// hostname's resolved addresses, and again INFO + TLS handshake + CONNECT, so one attempt can
	// take ~2x. A timeout is retried, never fatal (spec L1-M3-A02 D2).
	ConnectTimeout time.Duration // zero → DefaultConnectTimeout
	PingInterval   time.Duration // zero → DefaultPingInterval
	MaxPingsOut    int           // zero → DefaultMaxPingsOut
}

// Client is the agent's NATS connection. MVP-M1-A03 (requests.go) and MVP-M2-A07
// (publishers.go) use nc from within this package.
type Client struct {
	nc           *nats.Conn
	fatal        chan error    // cap 1; non-blocking send, first wins
	closed       chan struct{} // closed by the ClosedHandler
	closing      atomic.Bool   // set by Close before Drain
	drainTimeout time.Duration

	replies     replyLedger   // reply subjects answered, noted by requestHandlers.reply (spec L1-M2-A03 D1)
	lateReplies atomic.Uint64 // late replies dropped; no metric, scope §3.7 is closed (D3)
	lateLog     lateLog       // the drop line, at most once a minute (D4)
}

// Connect opens the connection. With RetryOnFailedConnect a NATS server that is down at
// startup is not an error: the returned client keeps retrying, so an error here means a
// bad option (an invalid HostID fails before dialling) or an unreadable CA or client
// certificate, which nats.go reads when the option is applied. A TLS refusal on the initial
// connect arrives on Fatal instead (spec L1-M1-A01 D5).
func Connect(ctx context.Context, o Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The reply inbox, _INBOX_agent.<host_id>, is the prefix the server grants this agent
	// (deploy/nats/permissions.json agent_template, rendered per host by hostctl add).
	inbox, err := subjects.InboxPrefix(o.HostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: inbox prefix: %w", err)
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
	timeout, ping, maxPings := o.ConnectTimeout, o.PingInterval, o.MaxPingsOut
	if timeout <= 0 {
		timeout = DefaultConnectTimeout
	}
	if ping <= 0 {
		ping = DefaultPingInterval
	}
	if maxPings <= 0 {
		maxPings = DefaultMaxPingsOut
	}
	log := o.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	c := &Client{fatal: make(chan error, 1), closed: make(chan struct{}), drainTimeout: drain}

	// Handlers run on nats.go's async dispatcher: they log and signal, never block or close.
	state := func(nc *nats.Conn) []any {
		return []any{slog.String("url", nc.ConnectedUrlRedacted()), slog.Uint64("reconnects", nc.Stats().Reconnects)}
	}
	opts := []nats.Option{
		nats.Name("agent-" + o.HostID),
		nats.CustomInboxPrefix(inbox),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectBufSize(-1),
		nats.CustomReconnectDelay(func(attempts int) time.Duration {
			return reconnectDelay(attempts, base, maxDelay, rand.Int64N) //nolint:gosec // G404: reconnect jitter, not security
		}),
		nats.Timeout(timeout),
		nats.PingInterval(ping),
		nats.MaxPingsOutstanding(maxPings),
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
				if lateReply(err, &c.replies) { // narrows MVP-M1-A01 D12 via D-25 (spec L1-M2-A03 D1)
					total := c.lateReplies.Add(1)
					if ok, n := c.lateLog.allow(time.Now()); ok { // the error names only the reply subject
						log.Warn("nats late reply dropped", append(state(nc),
							slog.Uint64("dropped", n), slog.Uint64("total", total), slog.Any("error", err))...)
					}
					return
				}
				log.Error("nats permissions violation", append(state(nc), slog.Any("error", err))...)
				c.sendFatal(err)
				return
			}
			attrs := append(state(nc), slog.Any("error", err))
			if sub != nil { // a slow consumer names its subscription and drop count (spec MVP-M1-A03 D10)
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

// Publish is a Core NATS publish: fire and forget, never JetStream (invariant 6).
func (c *Client) Publish(subject string, payload []byte) error {
	return c.nc.Publish(subject, payload)
}

// Connected reports whether the connection is currently established.
func (c *Client) Connected() bool { return c.nc.IsConnected() }

// Reconnects is the number of successful reconnects so far.
func (c *Client) Reconnects() uint64 { return c.nc.Stats().Reconnects }

// Fatal delivers the first unrecoverable error: a permissions violation other than a late reply
// (spec L1-M2-A03 D1), a permanent close, or a TLS refusal on the initial connect (ErrTLSRefused).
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
