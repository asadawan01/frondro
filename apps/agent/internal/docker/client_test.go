package docker

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

var (
	webID     = strings.Repeat("a1", 32)
	dbID      = strings.Repeat("b2", 32)
	unknownID = strings.Repeat("c3", 32)
	brokenID  = strings.Repeat("d4", 32) // the fake daemon answers its inspect with a 500
	logID     = strings.Repeat("e5", 32) // the container whose /logs route serves a script
	statsID   = strings.Repeat("f6", 32) // the container whose /stats route serves a script
)

// logScript drives the fake daemon's log routes: whether the inspect declares a TTY, the
// bytes each flushed write emits, and whether the response stays open after the last write
// the way a real follow stream does (spec MVP-M2-A05 G7).
type logScript struct {
	tty    bool
	writes []func(io.Writer)
	hold   bool
}

// fakeDaemon is a loopback Docker Engine API double for the real SDK client (G2): /_ping is
// unversioned, data routes are versioned and matched by suffix, errors are JSON bodies.
type fakeDaemon struct {
	srv       *httptest.Server
	host      string      // the DOCKER_HOST naming this daemon
	hangPing  atomic.Bool // /_ping blocks until the request is abandoned (G3)
	mu        sync.Mutex
	seen      []string // "path?query", in arrival order
	logs      logScript
	stats     []byte // the /containers/<statsID>/stats body: one JSON record per sample
	statsHold bool   // keep the response open after the last record, as a real stream does
}

// serveLogs installs the script the /containers/<logID>/logs route replays.
func (d *fakeDaemon) serveLogs(s logScript) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.logs = s
}

func (d *fakeDaemon) logScript() logScript {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.logs
}

// serveStats installs the body the /containers/<statsID>/stats route replays.
func (d *fakeDaemon) serveStats(body []byte, hold bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stats, d.statsHold = body, hold
}

func (d *fakeDaemon) statsScript() ([]byte, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stats, d.statsHold
}

func newFakeDaemon(t *testing.T) *fakeDaemon {
	t.Helper()
	d := &fakeDaemon{}
	stop := make(chan struct{})
	d.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		d.seen = append(d.seen, r.URL.Path+"?"+r.URL.RawQuery)
		d.mu.Unlock()
		w.Header().Set("API-Version", "1.54")
		p := r.URL.Path
		switch {
		case p == "/_ping":
			if d.hangPing.Load() {
				select {
				case <-r.Context().Done():
				case <-stop:
				}
				return
			}
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(p, "/containers/json"):
			reply(w, http.StatusOK, `[{"Id":"`+webID+`","Names":["/web"],"Image":"nginx:1.27","Created":1700000000,"State":"running","Status":"Up 3 hours"},`+
				`{"Id":"`+dbID+`","Names":["/other/alias","/db"],"Image":"postgres:17","Created":1700000001,"State":"exited","Status":"Exited (0) 1 hour ago"}]`)
		case strings.HasSuffix(p, "/info"):
			reply(w, http.StatusOK, `{"ServerVersion":"29.4.0","OperatingSystem":"Docker Desktop","Architecture":"x86_64",`+
				`"Containers":5,"ContainersRunning":2,"ContainersPaused":1,"ContainersStopped":2}`)
		case strings.HasSuffix(p, "/containers/"+webID+"/json"):
			reply(w, http.StatusOK, `{"Id":"`+webID+`","Name":"/web","State":{"Status":"running"}}`)
		case strings.HasSuffix(p, "/containers/"+brokenID+"/json"):
			reply(w, http.StatusInternalServerError, `{"message":"engine failure"}`)
		case strings.HasSuffix(p, "/containers/"+logID+"/json"):
			tty := "false"
			if d.logScript().tty {
				tty = "true"
			}
			// Created, Image, Config.Image/Labels and State.StartedAt feed the archive metadata.
			reply(w, http.StatusOK, `{"Id":"`+logID+`","Name":"/logger","Image":"sha256:feed","Created":"2026-09-16T09:00:00.000000005Z",`+
				`"State":{"Status":"running","StartedAt":"2026-09-16T09:00:01Z"},`+
				`"Config":{"Tty":`+tty+`,"Image":"acme/logger:1.4","Labels":{"com.docker.compose.project":"shop",`+
				`"com.docker.compose.service":"logger","com.docker.compose.container-number":"2","com.docker.compose.oneoff":"True"}}}`)
		case strings.HasSuffix(p, "/containers/"+logID+"/logs"):
			script := d.logScript()
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			for _, write := range script.writes {
				write(w)
				if flusher != nil {
					flusher.Flush() // without this the client sees nothing until the handler returns
				}
			}
			if script.hold {
				select {
				case <-r.Context().Done():
				case <-stop:
				}
			}
		case strings.HasSuffix(p, "/containers/"+statsID+"/stats"):
			body, hold := d.statsScript()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			if hold {
				select {
				case <-r.Context().Done():
				case <-stop:
				}
			}
		default:
			reply(w, http.StatusNotFound, `{"message":"No such container"}`)
		}
	}))
	t.Cleanup(d.srv.Close)
	t.Cleanup(func() { close(stop) }) // runs first, releasing any hanging handler
	d.host = "tcp://" + strings.TrimPrefix(d.srv.URL, "http://")
	return d
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func (d *fakeDaemon) requests() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.seen...)
}

func envWith(host string) func(string) string {
	return func(k string) string {
		if k == EnvHost {
			return host
		}
		return ""
	}
}

func openClient(t *testing.T, host string) *Client {
	t.Helper()
	c, err := Open(context.Background(), envWith(host))
	if err != nil {
		t.Fatalf("Open(%s): %v", host, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// T2 — the real SDK client round-trips through a loopback daemon at an explicit DOCKER_HOST:
// it pings before any data route, lists with all=1 in daemon order, and maps host info (AC1, AC2).
func TestClientRoundTripExplicitHost(t *testing.T) {
	d := newFakeDaemon(t)
	c := openClient(t, d.host)
	if got := c.DaemonHost(); got != d.host {
		t.Errorf("DaemonHost() = %q, want %q", got, d.host)
	}
	ctx := context.Background()

	list, err := c.ListContainers(ctx)
	if err != nil {
		t.Fatalf("ListContainers: %v", err)
	}
	wantList := &messagingv1.ListContainersResponse{Containers: []*messagingv1.ContainerSummary{
		{ContainerId: webID, Name: "web", Image: "nginx:1.27", State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING,
			Status: "Up 3 hours", CreatedAtUnixNano: 1700000000e9},
		{ContainerId: dbID, Name: "db", Image: "postgres:17", State: messagingv1.ContainerState_CONTAINER_STATE_EXITED,
			Status: "Exited (0) 1 hour ago", CreatedAtUnixNano: 1700000001e9},
	}}
	if !proto.Equal(list, wantList) {
		t.Errorf("ListContainers\ngot  %v\nwant %v", list, wantList)
	}

	info, err := c.HostInfo(ctx)
	wantInfo := &messagingv1.HostInfo{DockerVersion: "29.4.0", Os: "Docker Desktop", Architecture: "x86_64",
		ContainersTotal: 5, ContainersRunning: 2, ContainersPaused: 1, ContainersStopped: 2}
	if err != nil || !proto.Equal(info, wantInfo) {
		t.Errorf("HostInfo = %v, %v; want %v", info, err, wantInfo)
	}

	reqs := d.requests()
	if len(reqs) == 0 || !strings.HasPrefix(reqs[0], "/_ping?") {
		t.Errorf("the first request is not /_ping: %q", reqs)
	}
	listed := false
	for _, r := range reqs {
		if strings.Contains(r, "/containers/json?") {
			listed = true
			if !strings.Contains(r, "all=1") {
				t.Errorf("the list request %q omits all=1 (stopped containers would be missing)", r)
			}
		}
	}
	if !listed {
		t.Errorf("no /containers/json request reached the daemon: %q", reqs)
	}
}

// T3 — the error contract, identical for the SDK-backed Client and the Fake: an unknown id is
// CONTAINER_NOT_FOUND, a malformed id is INVALID_REQUEST without reaching the daemon, a failing
// daemon is DOCKER_UNAVAILABLE, and each error wraps exactly one sentinel, never an SDK error
// (AC1, AC2; spec D3, D14).
func TestGetContainerErrorContract(t *testing.T) {
	d := newFakeDaemon(t)
	client := openClient(t, d.host)
	web := []*messagingv1.ContainerDetail{{Container: &messagingv1.ContainerSummary{ContainerId: webID, Name: "web"}}}
	inspects := func() int {
		n := 0
		for _, r := range d.requests() {
			if strings.Contains(r, "/containers/") && !strings.Contains(r, "/containers/json") {
				n++
			}
		}
		return n
	}
	engines := []struct {
		name      string
		eng, down Engine
		downID    string
	}{
		{"client", client, client, brokenID},
		{"fake", &Fake{Containers: web}, &Fake{Containers: web, Down: true}, webID},
	}
	for _, e := range engines {
		rows := []struct {
			name string
			eng  Engine
			id   string
			want error
			code messagingv1.ErrorCode
		}{
			{"unknown_id", e.eng, unknownID, ErrContainerNotFound, messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND},
			{"short_id", e.eng, "abc", ErrInvalidContainerID, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST},
			{"upper_case_hex", e.eng, strings.ToUpper(webID), ErrInvalidContainerID, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST},
			{"name_not_id", e.eng, "web", ErrInvalidContainerID, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST},
			{"daemon_failing", e.down, e.downID, ErrUnavailable, messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE},
			{"known_id", e.eng, webID, nil, messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED},
		}
		for _, r := range rows {
			t.Run(e.name+"/"+r.name, func(t *testing.T) {
				before := inspects()
				got, err := r.eng.GetContainer(context.Background(), r.id)
				if code := ErrorCode(err); code != r.code {
					t.Errorf("ErrorCode(%v) = %v, want %v", err, code, r.code)
				}
				if errors.Unwrap(err) != r.want {
					t.Errorf("error %v unwraps to %v, want exactly the sentinel %v", err, errors.Unwrap(err), r.want)
				}
				if (err == nil) != (got != nil) {
					t.Errorf("GetContainer returned detail %v with error %v; want exactly one", got, err)
				}
				if err == nil && got.GetContainer().GetContainerId() != webID {
					t.Errorf("detail container_id %q, want %q", got.GetContainer().GetContainerId(), webID)
				}
				if r.want == ErrInvalidContainerID && inspects() != before {
					t.Errorf("a malformed id %q reached the daemon", r.id)
				}
			})
		}
	}

	t.Run("error_code_nil_and_unrecognised", func(t *testing.T) {
		if got := ErrorCode(nil); got != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			t.Errorf("ErrorCode(nil) = %v, want UNSPECIFIED", got)
		}
		if got := ErrorCode(errors.New("x")); got != messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE {
			t.Errorf("ErrorCode(unrecognised) = %v, want DOCKER_UNAVAILABLE", got)
		}
	})
}

// T4 — DOCKER_HOST resolution: unset or blank selects the platform default without a ping, a
// malformed value is ErrInvalidHost, and an unreachable endpoint fails ErrUnavailable, naming
// the host, inside the startup bound (AC3).
func TestOpenHostResolution(t *testing.T) {
	platformDefault := "unix:///var/run/docker.sock"
	if runtime.GOOS == "windows" {
		platformDefault = "npipe:////./pipe/docker_engine"
	}
	for name, value := range map[string]string{"unset": "", "blank": "  "} {
		t.Run(name, func(t *testing.T) {
			sdk, err := newSDKClient(envWith(value))
			if err != nil {
				t.Fatalf("newSDKClient(%q): %v", value, err)
			}
			defer func() { _ = sdk.Close() }()
			if got := sdk.DaemonHost(); got != platformDefault {
				t.Errorf("DaemonHost() = %q, want the %s default %q", got, runtime.GOOS, platformDefault)
			}
		})
	}

	t.Run("malformed", func(t *testing.T) {
		c, err := Open(context.Background(), envWith("not-a-url"))
		if c != nil || !errors.Is(err, ErrInvalidHost) {
			t.Errorf("Open(not-a-url) = %v, %v; want nil and ErrInvalidHost", c, err)
		}
	})

	t.Run("unreachable", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		host := "tcp://" + ln.Addr().String()
		_ = ln.Close()
		start := time.Now()
		c, err := Open(context.Background(), envWith(host))
		elapsed := time.Since(start)
		if c != nil || !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), host) {
			t.Errorf("Open(%s) = %v, %v; want nil and ErrUnavailable naming the host", host, c, err)
		}
		if elapsed >= DefaultStartupTimeout+time.Second {
			t.Errorf("Open took %v, want under %v (G6)", elapsed, DefaultStartupTimeout+time.Second)
		}
	})
}

// T5 — Probe is bounded and never UNSPECIFIED: CONNECTED while /_ping answers, UNAVAILABLE when
// the daemon is gone, when /_ping hangs past the probe timeout, or when ctx is done (AC4,
// invariant 5).
func TestProbeIsBounded(t *testing.T) {
	rows := []struct {
		name   string
		breakf func(d *fakeDaemon, c *Client) context.Context
		want   messagingv1.DockerConnectivity
		within time.Duration
	}{
		{"live", func(*fakeDaemon, *Client) context.Context { return context.Background() },
			messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED, DefaultProbeTimeout},
		{"daemon_gone", func(d *fakeDaemon, _ *Client) context.Context { d.srv.Close(); return context.Background() },
			messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE, DefaultProbeTimeout + time.Second},
		{"ping_hangs", func(d *fakeDaemon, c *Client) context.Context {
			d.hangPing.Store(true)
			c.probeTimeout = 100 * time.Millisecond
			return context.Background()
		}, messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE, time.Second},
		{"ctx_cancelled", func(*fakeDaemon, *Client) context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx
		}, messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE, time.Second},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			d := newFakeDaemon(t)
			c := openClient(t, d.host)
			ctx := r.breakf(d, c)
			start := time.Now()
			if got := c.Probe(ctx); got != r.want || time.Since(start) >= r.within {
				t.Errorf("Probe = %v after %v, want %v within %v", got, time.Since(start), r.want, r.within)
			}
		})
	}
}
