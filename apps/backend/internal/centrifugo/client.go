// Package centrifugo is the backend's Centrifugo server API client (ARCHITECTURE.md §4.4).
// B01 adds Info, the readiness probe of API reachability and the key (spec MVP-M1-B01 D4);
// MVP-M2-B07 adds Publish on the same client (H5), together with the §40 browser envelopes
// (envelope.go), the channel helpers (channel.go) and the log handler that joins them
// (handler.go).
package centrifugo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// DefaultHTTPTimeout bounds a call when NewClient is given no http.Client, and every client
// NewPublishClients builds.
const DefaultHTTPTimeout = 5 * time.Second

// The publish retry budget (spec MVP-M2-B07 D6). Three attempts of three seconds with a
// fixed 100 ms then 200 ms backoff is 9.3 s worst case — 20.7 s inside the consumer's
// DefaultAckWait of 30 s (jetstream.DefaultAckWait), so a retrying publish can never
// manufacture the redelivery of a batch that is still in flight. The per-attempt deadline
// stays under DefaultHTTPTimeout, which bounds the whole exchange. They are constants, not
// configuration (D9): no operator has asked to tune them.
const (
	DefaultPublishAttempts = 3
	DefaultPublishTimeout  = 3 * time.Second
	DefaultPublishBackoff  = 100 * time.Millisecond
)

// The stats publish budget (spec MVP-M3-B12 D4). One attempt of one second: the stats path has
// no ack and no AckWait, so the Default* justification above does not apply to it. A retry at
// the 9.3 s budget would outlive the 1 s sample cadence (MVP_SCOPE.md:443-444) and build
// exactly the backlog ARCHITECTURE.md:1193 forbids. A stale sample is discarded, never retried
// (ARCHITECTURE.md:609, :2522). Backoff is irrelevant at one attempt and is not overridden.
const (
	StatsPublishAttempts = 1
	StatsPublishTimeout  = 1 * time.Second
)

const maxResponseBytes = 64 << 10

// ErrAPI wraps a non-200 status, an API error object or an undecodable reply. No error
// carries the API key, the request or the response body (spec G4).
var ErrAPI = errors.New("centrifugo: api error")

// ErrRejected marks a publish Centrifugo refused: a non-200 reply other than 429 and 5xx, or an
// error object with a non-temporary code. Redelivery cannot fix it (spec L1-M2-B09 D7). It wraps
// ErrAPI, so every API-class failure still matches ErrAPI.
var ErrRejected = fmt.Errorf("%w: publish rejected", ErrAPI)

// rejectedCode reports whether a Centrifugo API error code refuses this publish for good. The
// documented codes marked "Temporary: true" are 100 (internal error), 111 (too many requests) and
// 113 (concurrent pagination); transport error mode maps 100 and any unmapped code to HTTP 500.
// So those, and any undocumented code, are retried like a 5xx; 101–110 and 112 refuse the
// publish itself (centrifugal.dev/docs/server/codes, server_api; spec L1-M2-B09 §7).
func rejectedCode(code int) bool {
	switch code {
	case 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 112:
		return true
	}
	return false
}

// Client calls the Centrifugo server API at apiURL with apiKey.
type Client struct {
	apiURL, apiKey string
	hc             *http.Client

	// PublishErrors counts failed publish attempts. It is the pre-registered
	// centrifugo_publish_errors_total handle (packages/metrics/catalogue.go:14) wired at
	// main.go:143; the catalogue is closed, so this client registers nothing (D-23). An
	// interface keeps NewClient's signature, and a nil handle is a no-op.
	PublishErrors interface{ Inc() }

	// PublishAttempts, PublishTimeout and PublishBackoff override the Default* budget above;
	// a zero value uses the constant. Originally exported only so a test could shorten the
	// budget (D9); NewPublishClients now sets them for the stats client (StatsPublish*,
	// MVP-M3-B12 D4) and the host_status client (HostStatusPublish*, L1-M2-B06 D3), because
	// neither path has an ack to sit inside. Set them at construction: a live client never
	// mutates them.
	PublishAttempts int
	PublishTimeout  time.Duration
	PublishBackoff  time.Duration
}

// NewClient returns a client; a nil hc gets DefaultHTTPTimeout and shares the unbounded
// http.DefaultTransport. Production clients come from NewPublishClients, which gives each
// publish path its own capped transport (spec L1-M2-B13 D7).
func NewClient(apiURL, apiKey string, hc *http.Client) *Client {
	if hc == nil {
		hc = &http.Client{Timeout: DefaultHTTPTimeout}
	}
	return &Client{apiURL: strings.TrimRight(apiURL, "/"), apiKey: apiKey, hc: hc}
}

// PublishClients is the backend's Centrifugo clients, one per publish path, each on its own
// connection-capped http.Transport (spec L1-M2-B13 D1–D3).
type PublishClients struct {
	Logs   *Client // logs durable, events durable (events + stream status), readiness Info; Default* budget
	Stats  *Client // stats subscription; StatsPublishAttempts / StatsPublishTimeout
	Status *Client // host_status publisher; HostStatusPublishAttempts / HostStatusPublishTimeout
}

// NewPublishClients builds the three clients for apiURL and apiKey. hostLanes is cfg.HostLanes;
// below 1 it is treated as 1. errs is set as every client's PublishErrors (nil is a no-op).
//
// Each cap is its path's peak concurrent publishes (spec L1-M2-B13 D3), so the cap bounds the
// Backend → Centrifugo boundary (invariant 5) without ever making one host's lane wait for
// another host's connection (invariant 9). The caps derive from BACKEND_HOST_LANES rather than a
// key of their own (D4); at 64 lanes the backend holds at most 194 connections to Centrifugo.
func NewPublishClients(apiURL, apiKey string, hostLanes int, errs interface{ Inc() }) PublishClients {
	lanes := max(hostLanes, 1)
	client := func(maxConns int) *Client {
		c := NewClient(apiURL, apiKey, &http.Client{Timeout: DefaultHTTPTimeout, Transport: newTransport(maxConns)})
		c.PublishErrors = errs
		return c
	}
	pubs := PublishClients{
		Logs:   client(2*lanes + 1), // logs lanes + events lanes + one readiness slot (D5)
		Stats:  client(lanes),       // stats lanes
		Status: client(1),           // one status drain goroutine
	}
	pubs.Stats.PublishAttempts, pubs.Stats.PublishTimeout = StatsPublishAttempts, StatsPublishTimeout
	pubs.Status.PublishAttempts, pubs.Status.PublishTimeout = HostStatusPublishAttempts, HostStatusPublishTimeout
	return pubs
}

// newTransport returns a private transport capped at maxConns (floor 1: zero would mean unlimited).
// MaxConnsPerHost is the hard cap — a request past it waits for a slot within its own ctx — and the
// idle limits equal it, so a returned connection is kept rather than closed and redialled (spec
// L1-M2-B13 D2, §7 F1–F4). Proxy, dialer and IdleConnTimeout mirror http.DefaultTransport's; it is
// built fresh rather than cloned from that mutable global (D12).
func newTransport(maxConns int) *http.Transport {
	n := max(maxConns, 1)
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxConnsPerHost:     n,
		MaxIdleConnsPerHost: n,
		MaxIdleConns:        n,
		IdleConnTimeout:     90 * time.Second,
	}
}

// Info calls POST {apiURL}/info with body {}. It succeeds only on HTTP 200 whose JSON has a
// result and no error: Centrifugo reports API errors with HTTP 200 (spec N9, G5).
func (c *Client) Info(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiURL+"/info", strings.NewReader("{}"))
	if err != nil {
		return fmt.Errorf("centrifugo: info request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)
	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("centrifugo: info: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("centrifugo: info: reading response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: info: http status %d", ErrAPI, resp.StatusCode)
	}
	var reply struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return fmt.Errorf("%w: info: undecodable response", ErrAPI)
	}
	if reply.Error != nil {
		return fmt.Errorf("%w: info: error code %d", ErrAPI, reply.Error.Code)
	}
	if len(reply.Result) == 0 || string(reply.Result) == "null" {
		return fmt.Errorf("%w: info: response has no result", ErrAPI)
	}
	return nil
}

// Publish sends data to a Centrifugo channel as POST {apiURL}/publish with the body
// {"channel":…,"data":…}; data reaches subscribers verbatim.
//
// The call is bounded (invariant 5): at most PublishAttempts attempts of PublishTimeout each,
// with a fixed doubling backoff — 9.3 s worst case on the defaults, inside the consumer's
// AckWait (D6). Every failed attempt increments centrifugo_publish_errors_total, so an outage
// is visible as attempts rather than batches (R1). One attempt's reply is classified so
// (spec L1-M2-B09 D7, §6.4):
//
//	transport, read or per-attempt timeout error   retried; not ErrAPI
//	HTTP 5xx, HTTP 429                             retried; ErrAPI
//	any other non-200 (400, 401, 403, 404, 413 …)  final;   ErrRejected
//	200 + error code 100, 111, 113 or undocumented retried; ErrAPI
//	200 + error code 101–110 or 112                final;   ErrRejected
//	200 + undecodable body, or no or null result   retried; ErrAPI
//
// ErrRejected is the only class a consumer terminates: Centrifugo refused this publish, and
// repeating it cannot help. A cancelled ctx returns at once without a further attempt or a full
// backoff. No error carries the key, the request or the response body.
//
// It is synchronous on the caller's goroutine by design: the consumer acks only after it
// returns nil (MVP_SCOPE.md:263, ARCHITECTURE.md:377), so a queued publish would break
// ack-after-success.
func (c *Client) Publish(ctx context.Context, channel string, data any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("centrifugo: publish: encoding data: %w", err)
	}
	body, err := json.Marshal(struct {
		Channel string          `json:"channel"`
		Data    json.RawMessage `json:"data"`
	}{Channel: channel, Data: payload})
	if err != nil {
		return fmt.Errorf("centrifugo: publish: encoding request: %w", err)
	}

	attempts, timeout, backoff := c.publishBudget()
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("centrifugo: publish: %w", err)
		}
		retryable, err := c.publishOnce(ctx, body, timeout)
		if err == nil {
			return nil
		}
		if c.PublishErrors != nil {
			c.PublishErrors.Inc()
		}
		lastErr = err
		if !retryable || attempt == attempts {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("centrifugo: publish: %w", ctx.Err())
		case <-time.After(backoff):
		}
		backoff *= 2
	}
	return lastErr
}

// publishBudget resolves the effective retry budget: the Default* constants unless a field
// overrides one.
func (c *Client) publishBudget() (attempts int, timeout, backoff time.Duration) {
	attempts, timeout, backoff = DefaultPublishAttempts, DefaultPublishTimeout, DefaultPublishBackoff
	if c.PublishAttempts > 0 {
		attempts = c.PublishAttempts
	}
	if c.PublishTimeout > 0 {
		timeout = c.PublishTimeout
	}
	if c.PublishBackoff > 0 {
		backoff = c.PublishBackoff
	}
	return attempts, timeout, backoff
}

// publishOnce is one bounded attempt. It reports whether the failure class is worth repeating,
// applying the same three-way reply check as Info: Centrifugo reports API errors with HTTP 200.
// Only a refusal is final and wraps ErrRejected (Publish's table, spec L1-M2-B09 D7).
func (c *Client) publishOnce(parent context.Context, body []byte, timeout time.Duration) (retryable bool, err error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiURL+"/publish", bytes.NewReader(body))
	if err != nil {
		return false, fmt.Errorf("centrifugo: publish request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)
	resp, err := c.hc.Do(req)
	if err != nil {
		return true, fmt.Errorf("centrifugo: publish: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	reply, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return true, fmt.Errorf("centrifugo: publish: reading response: %w", err)
	}
	switch {
	case resp.StatusCode == http.StatusTooManyRequests, resp.StatusCode >= http.StatusInternalServerError:
		return true, fmt.Errorf("%w: publish: http status %d", ErrAPI, resp.StatusCode)
	case resp.StatusCode != http.StatusOK:
		return false, fmt.Errorf("%w: publish: http status %d", ErrRejected, resp.StatusCode)
	}
	var decoded struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	// A garbled reply or a missing result says nothing about the message (a proxy, a restart),
	// so both are retried like a 5xx (D7).
	if err := json.Unmarshal(reply, &decoded); err != nil {
		return true, fmt.Errorf("%w: publish: undecodable response", ErrAPI)
	}
	if decoded.Error != nil {
		if rejectedCode(decoded.Error.Code) {
			return false, fmt.Errorf("%w: publish: error code %d", ErrRejected, decoded.Error.Code)
		}
		return true, fmt.Errorf("%w: publish: error code %d", ErrAPI, decoded.Error.Code)
	}
	if len(decoded.Result) == 0 || string(decoded.Result) == "null" {
		return true, fmt.Errorf("%w: publish: response has no result", ErrAPI)
	}
	return false, nil
}
