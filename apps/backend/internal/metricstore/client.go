package metricstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"
)

const (
	formContentType = "application/x-www-form-urlencoded"
	errBodyCap      = 4 << 10 // a non-2xx body is drained this far and discarded: it echoes the query (F1, F2)
	authRetryPause  = 200 * time.Millisecond
	idleConnTimeout = 30 * time.Second // under the store's -http.idleConnTimeout of 1m (D24, F12)
)

// Client imports, queries, exports and reads Usage on both tiers. It is safe for concurrent use: it
// holds no lock across a request and caps no connection, so no caller waits behind another
// (invariant 9). Only QueryRange takes a slot, from its tier's own pool (D8).
type Client struct {
	core
	pools [3]*slots // indexed by Tier
}

// New builds a Client over cfg after check(); a hand-built Config has its password read here.
func New(cfg Config) (*Client, error) {
	cl := &Client{}
	if err := cl.init(cfg, true); err != nil {
		return nil, err
	}
	cl.pools[Raw], cl.pools[Rollup] = newSlots(cfg.MaxConcurrentQueries), newSlots(cfg.MaxConcurrentQueries)
	return cl, nil
}

// core is the request half shared by Client and the deleter: the tier URLs, one fresh transport,
// the status map, the single 401 retry and one deadline per request (§6.7).
type core struct {
	urls       [3]string // indexed by Tier
	user, pass string
	basic      bool // false for the deleter: the key travels alone (D4)
	hc         *http.Client
	timeout    time.Duration
	retries    atomic.Uint64
}

// init runs check() and, for Basic Auth, reads the password if cfg was built by hand.
func (c *core) init(cfg Config, basic bool) error {
	if errs := cfg.check(); len(errs) > 0 {
		return errors.Join(errs...)
	}
	c.user, c.basic, c.timeout, c.hc = cfg.Username, basic, cfg.QueryTimeout, &http.Client{Transport: newTransport()}
	c.urls[Raw], c.urls[Rollup] = cfg.RawURL, cfg.RollupURL
	if !basic {
		return nil
	}
	c.pass = cfg.password
	if c.pass == "" {
		var err error
		if c.pass, err = readSecret(cfg.PasswordFile, EnvPasswordFile); err != nil {
			return err
		}
	}
	return nil
}

// AuthRetries counts the 401s retried once (D2).
func (c *core) AuthRetries() uint64 { return c.retries.Load() }

// newTransport is one fresh transport per constructor, shared by both tiers and uncapped: a cap
// here would be one shared budget across hosts (invariant 9). The idle timeout stays under the
// store's 1m, or a reused keep-alive POST can answer EOF (D24).
func newTransport() *http.Transport {
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxConnsPerHost:     0,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     idleConnTimeout,
	}
}

// request is one immutable call: it is rebuilt from these fields for the 401 retry.
type request struct {
	op          string
	tier        Tier
	search      bool // QueryRange and Export: their own deadline is ErrQueryTimeout (D12)
	method      string
	path        string
	contentType string
	gzip        bool
	body        []byte
}

// send runs r under its own METRICSTORE_QUERY_TIMEOUT deadline and hands a 2xx body to read, which
// must refuse at its cap. Every other status is drained, discarded and mapped by D1.
func (c *core) send(parent context.Context, r request, read func(io.Reader) error) error {
	ctx, cancel := context.WithTimeout(parent, c.timeout)
	defer cancel()
	for attempt := 1; ; attempt++ {
		resp, err := c.roundTrip(ctx, r)
		if err != nil {
			if ctx.Err() != nil {
				return r.deadline(parent)
			}
			var ue *url.Error
			if errors.As(err, &ue) {
				err = ue.Err // the URL is configuration; keep the cause only
			}
			return fmt.Errorf("%w: %s %s: %v", ErrUnavailable, r.op, r.tier, err)
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 1 {
			discard(resp)
			c.retries.Add(1) // a 401 just after a store start is not proof of a wrong password (D2)
			t := time.NewTimer(authRetryPause)
			select {
			case <-ctx.Done():
				t.Stop()
				return r.deadline(parent)
			case <-t.C:
			}
			continue
		}
		if resp.StatusCode/100 != 2 {
			discard(resp)
			return fmt.Errorf("%w: %s %s: status %d", statusError(resp.StatusCode), r.op, r.tier, resp.StatusCode)
		}
		err = read(resp.Body)
		discard(resp)
		if err != nil && ctx.Err() != nil {
			return r.deadline(parent)
		}
		return err
	}
}

func (c *core) roundTrip(ctx context.Context, r request) (*http.Response, error) {
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, c.urls[r.tier]+r.path, body)
	if err != nil {
		return nil, err
	}
	if r.contentType != "" {
		req.Header.Set("Content-Type", r.contentType)
	}
	if r.gzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	if c.basic {
		req.SetBasicAuth(c.user, c.pass)
	}
	return c.hc.Do(req)
}

// deadline is D12: the caller's context ending is its own error, never a sentinel; this request's
// own deadline is ErrQueryTimeout for a search and ErrUnavailable for everything else.
func (r request) deadline(parent context.Context) error {
	switch {
	case parent.Err() != nil:
		return fmt.Errorf("metricstore: %s %s: %w", r.op, r.tier, parent.Err())
	case r.search:
		return fmt.Errorf("%w: %s %s: no reply within the query timeout", ErrQueryTimeout, r.op, r.tier)
	}
	return fmt.Errorf("%w: %s %s: no reply within the query timeout", ErrUnavailable, r.op, r.tier)
}

// statusError is D1's map for every non-2xx but the first 401.
func statusError(code int) error {
	switch code {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return ErrInvalidRequest
	case http.StatusUnauthorized, http.StatusForbidden:
		return ErrAuth
	case http.StatusTooManyRequests:
		return ErrBusy
	}
	return ErrUnavailable
}

// discard drains a body up to errBodyCap, so the connection can be reused, and closes it.
func discard(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, errBodyCap))
	_ = resp.Body.Close()
}

// readCapped reads all of r, refusing with over once it holds more than limit bytes.
func readCapped(r io.Reader, limit int64, over error) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w: reading the reply", ErrUnavailable)
	case int64(len(b)) > limit:
		return nil, over
	}
	return b, nil
}
