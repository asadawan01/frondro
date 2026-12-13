package metricstore

import (
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	cid    = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	marker = "BODY-MARKER" // every scripted error body carries it; no error may
)

var (
	scopeA = Scope{HostID: "h_a", ContainerID: cid}
	t0     = time.Unix(1795507500, 0) // 2026-11, a multiple of 60 s
)

func cpuSeries() Series {
	return Series{Name: "container_cpu_usage_seconds_total", Scope: scopeA,
		Labels:  map[string]string{"container_name": "web", "compose_project": ""},
		Samples: []Sample{{UnixMilli: t0.UnixMilli(), Value: 0.5}, {UnixMilli: t0.UnixMilli() + 1000, Value: 1e21}}}
}

func rateQuery() RangeQuery {
	return RangeQuery{Func: Rate, Name: "container_cpu_usage_seconds_total", Scope: scopeA, Window: time.Minute,
		Start: t0, End: t0.Add(time.Minute), Step: time.Minute}
}

// op is one call of the six, run on tier through a Client or a Deleter.
type op struct {
	name   string
	search bool
	call   func(ctx context.Context, c *Client, d Deleter, tier Tier) error
}

var ops = []op{
	{"import", false, func(ctx context.Context, c *Client, _ Deleter, tier Tier) error {
		return c.Import(ctx, tier, []Series{cpuSeries()})
	}},
	{"query", true, func(ctx context.Context, c *Client, _ Deleter, tier Tier) error {
		_, err := c.QueryRange(ctx, "caller", tier, rateQuery())
		return err
	}},
	{"query pinned", true, func(ctx context.Context, c *Client, _ Deleter, tier Tier) error { // the history reader's (L2-M2-B08 D9)
		q := rateQuery()
		q.PinLatencyOffset = true
		_, err := c.QueryRange(ctx, "caller", tier, q)
		return err
	}},
	{"export", true, func(ctx context.Context, c *Client, _ Deleter, tier Tier) error {
		_, err := c.Export(ctx, tier, scopeA, t0, t0.Add(1500*time.Millisecond))
		return err
	}},
	{"usage", false, func(ctx context.Context, c *Client, _ Deleter, tier Tier) error {
		_, err := c.Usage(ctx, tier)
		return err
	}},
	{"delete", false, func(ctx context.Context, _ *Client, d Deleter, tier Tier) error { return d.Delete(ctx, tier, scopeA) }},
	{"merge", false, func(ctx context.Context, _ *Client, d Deleter, tier Tier) error { return d.ForceMerge(ctx, tier, t0) }},
}

const (
	okReply = 1  // the op's success reply
	hijack  = 2  // the connection is closed with no reply
	hang    = -1 // no reply until the client gives up
)

// okBody answers a success for path: a valid matrix, export line or /metrics for the reads, an
// empty 204 or 200 for the rest.
func okBody(w http.ResponseWriter, path string) {
	switch path {
	case queryPath:
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	case exportPath:
		_, _ = io.WriteString(w, `{"metric":{"__name__":"x","host_id":"h_a","container_id":"`+cid+`"},"values":[1],"timestamps":[1795507500000]}`+"\n")
	case metricsPath:
		_, _ = io.WriteString(w, usageFixture)
	case mergePath:
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// scripted answers its nth request with codes[n] (the last repeats) and records each arrival.
type scripted struct {
	mu    sync.Mutex
	codes []int
	at    []time.Time
}

func (s *scripted) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	code := s.codes[min(len(s.at), len(s.codes)-1)]
	s.at = append(s.at, time.Now())
	s.mu.Unlock()
	switch code {
	case okReply:
		okBody(w, r.URL.Path)
	case hijack:
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	case hang: // the body is read first, or the server never notices the client leave
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	default:
		w.WriteHeader(code)
		_, _ = io.WriteString(w, marker)
	}
}

func (s *scripted) arrivals() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.at...)
}

// U2 (AC3) — one status map for every op (D1), one counted 401 retry after 200 ms (D2), D12's
// deadlines, and no error carrying the reply body, the password or the key.
func TestStatusMap(t *testing.T) {
	rows := []struct {
		name     string
		codes    []int
		want     error // nil = success; ErrQueryTimeout is per op
		requests int   // 0 = not asserted
		retries  uint64
	}{
		{"ok", []int{okReply}, nil, 1, 0},
		{"400", []int{400}, ErrInvalidRequest, 1, 0},
		{"422", []int{422}, ErrInvalidRequest, 1, 0},
		{"401 then ok", []int{401, okReply}, nil, 2, 1},
		{"401 twice", []int{401, 401}, ErrAuth, 2, 1},
		{"403", []int{403}, ErrAuth, 1, 0},
		{"429", []int{429}, ErrBusy, 1, 0},
		{"503", []int{503}, ErrUnavailable, 1, 0},
		{"500", []int{500}, ErrUnavailable, 1, 0},
		{"404", []int{404}, ErrUnavailable, 1, 0},
		{"405", []int{405}, ErrUnavailable, 1, 0},
		{"closed connection", []int{hijack}, ErrUnavailable, 0, 0},
		{"own deadline", []int{hang}, ErrQueryTimeout, 1, 0},
		{"cancelled parent", []int{okReply}, context.Canceled, 0, 0},
	}
	sentinels := []error{ErrUnavailable, ErrAuth, ErrBusy, ErrQueryTimeout, ErrInvalidRequest, ErrInvalidConfig}
	for _, row := range rows {
		for _, o := range ops {
			t.Run(row.name+"/"+o.name, func(t *testing.T) {
				t.Parallel()
				srv := &scripted{codes: row.codes}
				ts := httptest.NewServer(srv)
				defer ts.Close()
				cfg, pass := testConfig(t, ts.URL, "http://rollup.invalid:8428", time.Second)
				kf, key := keyFile(t)
				c, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				d, err := NewDeleter(cfg, kf)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				if row.want == context.Canceled {
					cancel()
				}
				defer cancel()
				err = o.call(ctx, c, d, Raw)

				want := row.want
				if want == ErrQueryTimeout && !o.search {
					want = ErrUnavailable
				}
				if !errors.Is(err, want) || (want == nil) != (err == nil) {
					t.Fatalf("err = %v; want %v", err, want)
				}
				if want == context.Canceled {
					for _, s := range sentinels {
						if errors.Is(err, s) {
							t.Errorf("a cancelled caller got sentinel %v", s)
						}
					}
				}
				if err != nil && (strings.Contains(err.Error(), marker) || strings.Contains(err.Error(), pass) || strings.Contains(err.Error(), key)) {
					t.Errorf("the error carries a body or a secret: %v", err)
				}
				at := srv.arrivals()
				if row.requests > 0 && len(at) != row.requests {
					t.Errorf("%d requests; want %d", len(at), row.requests)
				}
				if retries := c.AuthRetries() + d.AuthRetries(); retries != row.retries {
					t.Errorf("AuthRetries = %d; want %d", retries, row.retries)
				}
				if len(at) == 2 && row.retries == 1 && at[1].Sub(at[0]) < authRetryPause {
					t.Errorf("the retry came %v after the 401; want ≥ %v", at[1].Sub(at[0]), authRetryPause)
				}
			})
		}
	}
}

// recorded is one request as a server saw it.
type recorded struct {
	method, path, rawQuery, contentType, encoding, auth string
	form                                                url.Values
	body                                                []byte
}

type recorder struct {
	mu   sync.Mutex
	reqs []recorded
}

func (rc *recorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	got := recorded{method: r.Method, path: r.URL.Path, rawQuery: r.URL.RawQuery, contentType: r.Header.Get("Content-Type"),
		encoding: r.Header.Get("Content-Encoding"), auth: r.Header.Get("Authorization"), body: body}
	if got.contentType == formContentType {
		got.form, _ = url.ParseQuery(string(body))
	}
	rc.mu.Lock()
	rc.reqs = append(rc.reqs, got)
	rc.mu.Unlock()
	okBody(w, r.URL.Path)
}

func (rc *recorder) take() []recorded {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	out := rc.reqs
	rc.reqs = nil
	return out
}

// U3 (AC2, AC5; L2-M2-B08 T5, AC4) — each op reaches its own tier's server with the exact method,
// path, empty URL query, auth and form; the key travels only in delete and merge bodies, which carry
// no Basic Auth; the import body is the pinned line; only a pinned query sends latency_offset.
func TestRequestShapes(t *testing.T) {
	raw, rollup := &recorder{}, &recorder{}
	rawSrv, rollupSrv := httptest.NewServer(raw), httptest.NewServer(rollup)
	defer rawSrv.Close()
	defer rollupSrv.Close()
	cfg, pass := testConfig(t, rawSrv.URL, rollupSrv.URL, 5*time.Second)
	kf, key := keyFile(t)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDeleter(cfg, kf)
	if err != nil {
		t.Fatal(err)
	}
	basic := "Basic " + base64.StdEncoding.EncodeToString([]byte("metricstore:"+pass))
	sel := `{host_id="h_a",container_id="` + cid + `"}`
	rate := `container_cpu_usage_seconds_total` + sel + `[60s]`
	query := url.Values{"query": {`rate(` + rate + `) if count_over_time(` + rate + `)`}, "start": {"1795507500.000"},
		"end": {"1795507560.000"}, "step": {"60s"}, "nocache": {"1"}} // exactly five keys: no latency_offset (L2-M2-B08 T5)
	pinned := url.Values{"latency_offset": {"30s"}}
	for k, v := range query {
		pinned[k] = v
	}
	want := map[string]recorded{
		"import": {method: "POST", path: importPath, encoding: "gzip", auth: basic, body: []byte(`{"metric":{"__name__":"container_cpu_usage_seconds_total","container_id":"` + cid +
			`","container_name":"web","host_id":"h_a"},"values":[0.5,1000000000000000000000],"timestamps":[1795507500000,1795507501000]}` + "\n")},
		"query":        {method: "POST", path: queryPath, contentType: formContentType, auth: basic, form: query},
		"query pinned": {method: "POST", path: queryPath, contentType: formContentType, auth: basic, form: pinned},
		"export": {method: "POST", path: exportPath, contentType: formContentType, auth: basic, form: url.Values{
			"match[]": {sel}, "start": {"1795507500.000"}, "end": {"1795507501.500"}, "max_rows_per_line": {"10000"}}},
		"usage":  {method: "GET", path: metricsPath, auth: basic},
		"delete": {method: "POST", path: deletePath, contentType: formContentType, form: url.Values{"match[]": {sel}, "authKey": {key}}},
		"merge":  {method: "POST", path: mergePath, contentType: formContentType, form: url.Values{"partition_prefix": {"2026_11"}, "authKey": {key}}},
	}
	for _, tier := range []Tier{Raw, Rollup} {
		own, other := raw, rollup
		if tier == Rollup {
			own, other = rollup, raw
		}
		for _, o := range ops {
			if err := o.call(t.Context(), c, d, tier); err != nil {
				t.Fatalf("%s %s: %v", o.name, tier, err)
			}
			got, stray := own.take(), other.take()
			if len(got) != 1 || len(stray) != 0 {
				t.Fatalf("%s %s: %d requests on its tier, %d on the other; want 1 and 0", o.name, tier, len(got), len(stray))
			}
			g, w := got[0], want[o.name]
			if g.method != w.method || g.path != w.path || g.rawQuery != "" || g.contentType != w.contentType || g.encoding != w.encoding || g.auth != w.auth {
				t.Errorf("%s %s: %s %s?%s type %q encoding %q auth %q; want %s %s, no query, type %q encoding %q auth %q",
					o.name, tier, g.method, g.path, g.rawQuery, g.contentType, g.encoding, g.auth, w.method, w.path, w.contentType, w.encoding, w.auth)
			}
			if w.form != nil && g.form.Encode() != w.form.Encode() {
				t.Errorf("%s %s: form %v; want exactly %v", o.name, tier, g.form, w.form)
			}
			if o.name == "import" {
				zr, err := gzip.NewReader(strings.NewReader(string(g.body)))
				if err != nil {
					t.Fatalf("import body is not gzip: %v", err)
				}
				lines, _ := io.ReadAll(zr)
				if string(lines) != string(w.body) {
					t.Errorf("import line:\n%s\nwant\n%s", lines, w.body)
				}
			}
		}
	}
}
