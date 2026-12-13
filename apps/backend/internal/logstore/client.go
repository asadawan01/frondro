package logstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	insertPath = "/insert/jsonline?_stream_fields=host_id,container_id&_time_field=_time&_msg_field=_msg"
	queryPath  = "/select/logsql/query"

	maxReplyLine = 2 << 20 // one NDJSON reply line (D18)
	errBodyCap   = 4 << 10 // an error body is drained this far and discarded, never read into an error
)

// client is the HTTP half: Basic Auth, the status map and a bounded NDJSON reader. It holds no
// lock and caps no connection, so no caller waits behind another (D8, invariant 9).
type client struct {
	base, user, pass string
	hc               *http.Client
}

func newClient(cfg Config) (*client, error) {
	if errs := cfg.check(); len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	pass := cfg.password
	if pass == "" {
		var err error
		if pass, err = readSecret(cfg.PasswordFile, EnvPasswordFile); err != nil {
			return nil, err
		}
	}
	return &client{base: cfg.URL, user: cfg.Username, pass: pass, hc: &http.Client{Transport: newTransport()}}, nil
}

// newTransport is built fresh, as centrifugo's is, but uncapped: a cap here would be one shared
// budget across hosts (D8). Proxy, dialer and idle timeout mirror http.DefaultTransport's.
func newTransport() *http.Transport {
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxConnsPerHost:     0,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
	}
}

// post sends one request and returns a 2xx response for the caller to read and close. Any other
// status is drained, closed and mapped: 401/403 → ErrAuth, everything else → ErrUnavailable.
func (c *client) post(ctx context.Context, op, path, contentType string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrUnavailable, op, err)
	}
	req.Header.Set("Content-Type", contentType)
	req.SetBasicAuth(c.user, c.pass)
	resp, err := c.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("logstore: %s: %w", op, ctx.Err())
		}
		return nil, fmt.Errorf("%w: %s: %v", ErrUnavailable, op, err)
	}
	if resp.StatusCode/100 == 2 {
		return resp, nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, errBodyCap)) // the body echoes the query: never kept
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("%w: %s: status %d", ErrAuth, op, resp.StatusCode)
	}
	return nil, fmt.Errorf("%w: %s: status %d", ErrUnavailable, op, resp.StatusCode)
}

// insert posts one NDJSON body.
func (c *client) insert(ctx context.Context, body []byte) error {
	resp, err := c.post(ctx, "insert", insertPath, "application/stream+json", body)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, errBodyCap))
	return resp.Body.Close()
}

// query runs one LogsQL query and hands each reply row to each, as string fields. A line over
// maxReplyLine, or one that is not a JSON object of strings, is ErrUnavailable: nothing is skipped.
func (c *client) query(ctx context.Context, q string, each func(map[string]string) error) error {
	form := url.Values{"query": {q}}.Encode()
	resp, err := c.post(ctx, "query", queryPath, "application/x-www-form-urlencoded", []byte(form))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64<<10), maxReplyLine)
	for sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var row map[string]string
		if json.Unmarshal(line, &row) != nil {
			return fmt.Errorf("%w: query: a reply line is not a row", ErrUnavailable)
		}
		if err := each(row); err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("logstore: query: %w", ctx.Err())
		}
		if errors.Is(err, bufio.ErrTooLong) {
			return fmt.Errorf("%w: query: a reply line exceeds %d bytes", ErrUnavailable, maxReplyLine)
		}
		return fmt.Errorf("%w: query: reading the reply: %v", ErrUnavailable, err)
	}
	return nil
}

// malformed is the error for a reply row that does not hold what the query asked for.
func malformed(what string) error {
	return fmt.Errorf("%w: query: malformed %s in a reply row", ErrUnavailable, strings.TrimSpace(what))
}
