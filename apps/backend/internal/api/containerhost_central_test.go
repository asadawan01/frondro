//go:build containerhost

package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/internal/identitystate/statetest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The central container of TestContainerHost: central's own code on a state that the real hostctl made, in one
// process (spec L2-M5-X15 section 6.2). containerhost_test.go starts it and drives it.

const (
	centralEnv    = "CONTAINERHOST_CENTRAL" // set in the container that plays central, and nowhere else
	centralAnswer = "central: "
)

// centralListener is the real enrollment handler, with a count of its requests and one planned fault.
type centralListener struct {
	next     http.Handler
	mu       sync.Mutex
	requests int
	fault    string // "", or "cut <path>" or "change <path>"
}

// wholeAnswer keeps an answer to change it. The image's handler sets write deadlines, which a recorder refuses.
type wholeAnswer struct{ *httptest.ResponseRecorder }

func (wholeAnswer) SetWriteDeadline(time.Time) error { return nil }

func (c *centralListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.requests++
	fault, path, _ := strings.Cut(c.fault, " ")
	c.mu.Unlock()
	if fault == "" || r.URL.Path != path {
		c.next.ServeHTTP(w, r)
		return
	}
	rec := wholeAnswer{httptest.NewRecorder()}
	c.next.ServeHTTP(rec, r)
	body := rec.Body.Bytes()
	w.Header().Set("Content-Length", fmt.Sprint(len(body)))
	if fault == "change" {
		body[len(body)/2] ^= 1
		_, _ = w.Write(body)
		return
	}
	_, _ = w.Write(body[:len(body)/2])
	_ = http.NewResponseController(w).Flush()
	time.Sleep(200 * time.Millisecond) // the client has the half before the connection breaks
	panic(http.ErrAbortHandler)
}

// natsPort passes connections on from the published port to the server that statetest started on loopback. A
// recreated server has another target; the port stays.
type natsPort struct {
	addr   string
	mu     sync.Mutex
	target string
	ln     net.Listener
	conns  []net.Conn
}

func (p *natsPort) follow(nc *statetest.Server) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = strings.TrimPrefix(nc.URL, "tls://")
}

func (p *natsPort) open() error {
	ln, err := net.Listen("tcp", p.addr)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			target := p.target
			p.mu.Unlock()
			out, err := net.Dial("tcp", target)
			if err != nil {
				_ = in.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			for _, way := range [][2]net.Conn{{in, out}, {out, in}} {
				go func() {
					_, _ = io.Copy(way[0], way[1])
					_ = way[0].Close()
				}()
			}
		}
	}()
	return nil
}

func (p *natsPort) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = p.ln.Close()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// everyHost admits every host: who may send telemetry is not what the drill tests.
type everyHost struct{}

func (everyHost) Registered(context.Context, string) (bool, error) { return true, nil }

// drillLine is one log line as the backend received it.
type drillLine struct {
	Text     string `json:"text"`
	Sequence uint64 `json:"sequence"`
}

// drillCentral is central: the state, the NATS server, the issuer, the admin routes, the enrollment listener, and
// the backend's own connection with its heartbeat and log consumers.
type drillCentral struct {
	t     *testing.T
	ip    string
	state *centralState
	nc    *statetest.Server
	port  *natsPort
	k     *hostKit
	logs  *hostLogs // the issuer's log and every output of hostctl
	since time.Time // refusals are counted from here

	backend *natsclient.Client
	rpc     *natsclient.Requests
	beats   *agents.Consumer
	reader  *jetstream.LogsConsumer

	stream struct{ host, container, generation string }
	renew  context.CancelFunc

	mu    sync.Mutex
	hosts map[string]bool        // that sent a batch since the stream started
	lines map[string][]drillLine // by generation, since the stream started
}

func (c *drillCentral) natsURL() string { return "tls://" + net.JoinHostPort(c.ip, "4222") }

func (c *drillCentral) must(err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatal(err)
	}
}

// within polls ok, which central needs before it can go on.
func (c *drillCentral) within(limit time.Duration, what string, ok func() bool) {
	c.t.Helper()
	for deadline := time.Now().Add(limit); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s: not within %s", what, limit)
		}
	}
}

// startBackend provisions the streams as make up does, then opens the backend's connection and its consumers.
func (c *drillCentral) startBackend() {
	c.t.Helper()
	provision := exec.Command("/files/provision-streams", "-env-file=", "-dir="+c.state.streams, "-server="+c.natsURL(), //nolint:gosec // G204: the test's own container
		"-tls-ca="+c.state.pki().CAFile, "-creds="+filepath.Join(c.state.dir, "creds", "provisioner.creds"))
	if out, err := provision.CombinedOutput(); err != nil {
		c.t.Fatalf("provision-streams: %v\n%s", err, out)
	}
	requester, err := natsclient.NewRequesterID()
	c.must(err)
	log := logging.New(c.logs, slog.LevelInfo)
	c.backend, err = natsclient.Connect(c.t.Context(), natsclient.Options{URLs: []string{c.natsURL()}, CredsFile: filepath.Join(c.state.dir, "creds", "backend.creds"),
		TLSCA: c.state.pki().CAFile, TLSRequired: true, RequesterID: requester, Logger: log})
	c.must(err)
	c.within(10*time.Second, "the backend's connection", c.backend.Connected)
	m := metrics.NewBackend()
	rejections := admission.NewRejections(admission.RejectionsConfig{Logger: log})
	c.rpc, err = natsclient.NewRequests(c.backend, natsclient.RequestsConfig{NoResponderTotal: m.NATSNoResponderTotal, Rejections: rejections, Logger: log})
	c.must(err)
	records := agents.NewRegistry()
	c.k.fixture.deps.AgentRecords = records
	c.beats, err = agents.NewConsumer(agents.Config{Conn: c.backend.Conn(), Registry: records, Rejections: rejections, Membership: everyHost{}, Logger: log})
	c.must(err)
	c.must(c.beats.Start(c.t.Context()))
	c.reader, err = jetstream.NewLogsConsumer(c.backend.Conn(), jetstream.LogsConsumerConfig{Handler: c.receive, Rejections: rejections, Membership: everyHost{},
		Metrics: m, Pending: jetstream.NewPendingTracker(m.JetStreamConsumerPending), MaxAckPending: 1000, PullMaxMessages: 100, HostLanes: 4, MaxDeliver: 5,
		NakDelay: time.Second, Logger: log})
	c.must(err)
	c.must(c.reader.Start(c.t.Context()))
}

func (c *drillCentral) stopBackend() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if c.renew != nil {
		c.renew()
	}
	_ = c.reader.Stop(ctx)
	_ = c.beats.Stop(ctx)
	_ = c.backend.Close(ctx)
}

func (c *drillCentral) receive(_ context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if src.ContainerID != c.stream.container {
		return nil
	}
	c.hosts[src.HostID] = true
	for _, e := range b.GetEntries() {
		c.lines[b.GetStreamGeneration()] = append(c.lines[b.GetStreamGeneration()], drillLine{string(e.GetData()), e.GetSequence()})
	}
	return nil
}

const drillLease = 30 * time.Second

// startStream asks the host's agent for a container's log, and renews the lease until stopStream.
func (c *drillCentral) startStream(host, container string) map[string]any {
	c.mu.Lock()
	c.stream.host, c.stream.container = host, container
	c.hosts, c.lines = map[string]bool{}, map[string][]drillLine{}
	c.mu.Unlock()
	ctx, cancel := context.WithCancel(c.t.Context())
	generation, err := c.rpc.StartLogStream(ctx, host, container, drillLease, natsclient.StreamOptions{IncludeStdout: true, IncludeStderr: true, IncludeTimestamps: true})
	if err != nil {
		cancel()
		return map[string]any{"accepted": false, "error": err.Error()}
	}
	c.stream.generation, c.renew = generation, cancel
	rpc := c.rpc
	go func() {
		every := time.NewTicker(drillLease / 3)
		defer every.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-every.C:
				_, _ = rpc.RenewLogStream(ctx, host, container, drillLease)
			}
		}
	}()
	return map[string]any{"accepted": true, "generation": generation}
}

func (c *drillCentral) stopStream() map[string]any {
	c.renew()
	err := c.rpc.StopLogStream(c.t.Context(), c.stream.host, c.stream.container)
	return map[string]any{"accepted": err == nil}
}

// received waits for n lines of the stream and says what came.
func (c *drillCentral) received(n int) map[string]any {
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		c.mu.Lock()
		lines := slices.Clone(c.lines[c.stream.generation])
		hosts, generations := len(c.hosts), len(c.lines)
		_, fromHost := c.hosts[c.stream.host]
		c.mu.Unlock()
		if len(lines) < n && time.Now().Before(deadline) {
			continue
		}
		ordered := true
		for i, line := range lines {
			ordered = ordered && line.Sequence == uint64(i) //nolint:gosec // G115: an index
		}
		return map[string]any{"entries": lines, "hosts": hosts, "fromHost": fromHost, "generations": generations, "ordered": ordered}
	}
}

// connections are what the server knows of a host's agent, from its own lists.
func (c *drillCentral) connections(state natsserver.ConnState, host string) []*natsserver.ConnInfo {
	c.t.Helper()
	list, err := c.nc.Connz(&natsserver.ConnzOptions{State: state, Limit: 10000})
	c.must(err)
	return slices.DeleteFunc(list.Conns, func(i *natsserver.ConnInfo) bool { return i.Name != "agent-"+host })
}

func (c *drillCentral) connected(host string) map[string]any {
	open, refused := []uint64{}, 0
	for _, i := range c.connections(natsserver.ConnOpen, host) {
		open = append(open, i.Cid)
	}
	for _, i := range c.connections(natsserver.ConnClosed, host) {
		if i.Reason == natsserver.AuthenticationViolation.String() && i.Start.After(c.since) {
			refused++
		}
	}
	return map[string]any{"open": len(open), "ids": open, "refused": refused}
}

// act is one action of the page on a host.
func (c *drillCentral) act(method, path string) map[string]any {
	c.t.Helper()
	status, text := c.k.admin(method, hostsPath+"/"+path, "")
	got := decodeObject(c.t, text)
	return map[string]any{"status": status, "retiredFile": got["retiredFile"], "error": got["error"]}
}

func (c *drillCentral) remove(host string) map[string]any {
	c.t.Helper()
	open := c.connections(natsserver.ConnOpen, host)
	began := time.Now()
	out := c.act(http.MethodDelete, host)
	if len(open) != 1 {
		out["reason"] = fmt.Sprintf("the host had %d open connections before", len(open))
		return out
	}
	for deadline := began.Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for _, i := range c.connections(natsserver.ConnClosed, host) {
			if i.Cid == open[0].Cid && i.Stop != nil {
				out["reason"], out["closedAfterMs"] = i.Reason, i.Stop.Sub(began).Milliseconds()
				c.since = *i.Stop
				return out
			}
		}
	}
	out["reason"] = "still open after 15 s"
	return out
}

func (c *drillCentral) list(host string) map[string]any {
	c.t.Helper()
	hosts, _ := c.k.mustAdmin(http.MethodGet, hostsPath, "", http.StatusOK)["hosts"].([]any)
	for _, h := range hosts {
		if h, _ := h.(map[string]any); h["hostId"] == host {
			_, seen := c.k.fixture.deps.AgentRecords.Get(host)
			return map[string]any{"state": h["state"], "actions": h["actions"], "rotation": h["rotation"], "heartbeat": seen}
		}
	}
	return map[string]any{"absent": true}
}

// dial is one attempt to connect with an identity. Only an authorization error counts as refused.
func (c *drillCentral) dial(creds []byte) map[string]any {
	conn, err := nats.Connect(c.natsURL(), nats.UserCredentialBytes(creds), nats.RootCAs(c.state.pki().CAFile), nats.NoReconnect())
	switch {
	case err == nil:
		conn.Close()
		return map[string]any{"result": "connected"}
	case errors.Is(err, nats.ErrAuthorization), errors.Is(err, nats.ErrAuthRevoked):
		return map[string]any{"result": "refused"}
	}
	return map[string]any{"result": "other"}
}

// holds searches everything that central has on disk, and everything it logged.
func (c *drillCentral) holds(secret []byte) map[string]any {
	c.t.Helper()
	files, searched, logs := []string{}, 0, 0
	c.must(filepath.WalkDir(c.state.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p) //nolint:gosec // G304: the run's own state
		if err != nil {
			return err
		}
		searched++
		if bytes.Contains(data, secret) {
			rel, _ := filepath.Rel(c.state.dir, p)
			files = append(files, filepath.ToSlash(rel))
		}
		return nil
	}))
	for _, text := range []string{c.logs.String(), c.k.logs.String()} {
		if strings.Contains(text, string(secret)) {
			logs++
		}
	}
	return map[string]any{"files": files, "logs": logs, "searched": searched}
}

// makeUp is what make up does to the state, and a recreated NATS server on the same volume. A real make up
// recreates only when a line says that something changed; always is the stricter case for a revocation.
func (c *drillCentral) makeUp(permissions string) map[string]any {
	c.t.Helper()
	updated := c.state.makeUp(permissions)
	c.stopBackend()
	c.nc = c.nc.Recreate(c.t, c.state.dir, statetest.Options{PKI: c.state.pki(), JetStream: true})
	c.since = time.Time{} // the new server's lists begin with it
	c.port.follow(c.nc)
	c.startBackend()
	_, within := c.state.account(c.nc)
	return map[string]any{"accountUpdated": updated, "responseTTL": within.String()}
}

// TestContainerHostCentral is not a test: it is the program of the central container. It serves until its standard
// input ends, and answers each line on it with one line of JSON. No answer holds a secret but a token.
func TestContainerHostCentral(t *testing.T) {
	if os.Getenv(centralEnv) == "" {
		t.Skip("runs only inside TestContainerHost's central container")
	}
	c := &drillCentral{t: t, logs: &hostLogs{}, hosts: map[string]bool{}, lines: map[string][]drillLine{}}
	addrs, err := net.InterfaceAddrs()
	c.must(err)
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && n.IP.To4() != nil {
			c.ip = n.IP.To4().String()
		}
	}
	work := t.TempDir()
	c.state = &centralState{t: t, bin: "/files/hostctl", work: work, dir: filepath.Join(work, "state"), streams: "/files/streams",
		serverConf: "/files/nats-server.conf", seed: "/files/persistence.json", permissions: "/files/permissions.json",
		otherGrants: "/files/permissions-changed.json", publishAddr: c.ip, out: c.logs}
	c.state.makeUp(c.state.permissions)
	c.state.add("db-02")
	c.nc = statetest.Serve(t, c.state.dir, statetest.Options{PKI: c.state.pki(), JetStream: true})
	c.port = &natsPort{addr: net.JoinHostPort(c.ip, "4222")}
	c.port.follow(c.nc)
	c.must(c.port.open())

	c.k = newHostKit(t, realIssuer(t, c.state.dir, c.natsURL(), c.state.pki().CAFile, false, c.logs))
	c.k.installDir = "/install"
	at := func(name string) string { return filepath.Join(c.state.dir, "pki", name) }
	c.k.central, err = enrollment.Load(enrollment.Options{PublishAddr: c.ip, PublishPort: "8443", CertFile: at("enroll.crt"), KeyFile: at("enroll.key"),
		NATSCertFile: at("server.crt"), CAFile: at("ca.crt"), Heartbeat: 10 * time.Second, LogLevel: slog.LevelInfo})
	if err != nil || c.k.central.Problem != "" {
		t.Fatalf("central is not ready for remote hosts: %v, %q", err, c.k.central.Problem)
	}
	c.k.fixture.deps.Enrollment = c.k.central
	c.startBackend()
	t.Cleanup(c.stopBackend)
	listener := &centralListener{next: NewEnrollHandler(c.k.deps())}
	ln, err := net.Listen("tcp", ":8443") //nolint:gosec // G102: inside a container on an internal network
	c.must(err)
	srv := NewEnrollServer(listener, c.k.central, c.k.fixture.deps.Logger)
	go func() { _ = srv.ServeTLS(LimitConnections(ln, EnrollMaxConnections), "", "") }()

	answer := func(v map[string]any) {
		line, err := json.Marshal(v)
		c.must(err)
		fmt.Println(centralAnswer + string(line))
	}
	decoded := func(text string) []byte {
		data, err := base64.StdEncoding.DecodeString(text)
		c.must(err)
		return data
	}
	answer(map[string]any{"url": c.k.central.URL, "pin": c.k.central.Pin, "ip": c.ip, "state": c.state.dir})
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		word, rest, _ := strings.Cut(in.Text(), " ")
		first, second, _ := strings.Cut(rest, " ")
		out := map[string]any{}
		switch word {
		case "add":
			out["token"] = c.k.mustAdmin(http.MethodPost, hostsPath, `{"hostId":"`+rest+`","name":"New","description":""}`, http.StatusCreated)["secret"]
		case "rotate":
			made := c.k.mustAdmin(http.MethodPost, hostsPath+"/"+rest+"/token", `{"restartRotation":false}`, http.StatusCreated)
			out["token"], out["kind"] = made["secret"], made["kind"]
		case "fault":
			listener.mu.Lock()
			listener.fault, listener.requests = rest, 0
			listener.mu.Unlock()
		case "requests":
			listener.mu.Lock()
			out["requests"] = listener.requests
			listener.mu.Unlock()
		case "nats-off":
			c.port.close()
		case "nats-on":
			c.must(c.port.open())
			c.within(40*time.Second, "the backend's connection", c.backend.Connected)
		case "list":
			out = c.list(rest)
		case "finish":
			out = c.act(http.MethodPost, rest+"/finish")
			c.since = time.Now()
		case "remove":
			out = c.remove(rest)
		case "connections":
			out = c.connected(rest)
		case "dial":
			out = c.dial(decoded(rest))
		case "dial-host_01":
			out = c.dial(c.state.read("creds/agent-host_01.creds"))
		case "stream":
			out = c.startStream(first, second)
		case "lines":
			n := 0
			_, err := fmt.Sscan(rest, &n)
			c.must(err)
			out = c.received(n)
		case "stop-stream":
			out = c.stopStream()
		case "holds":
			out = c.holds(decoded(rest))
		case "bundle":
			c.state.hostctl("bundle", "-env-file=", "-server="+c.natsURL(), "-docker-gid="+second, "-unit=/files/docker-compose.yml",
				"-env-example=/files/agent.env.example", first)
			out["dir"] = filepath.Join(c.state.dir, "bundles", first)
		case "make-up":
			permissions, ok := map[string]string{"same": c.state.permissions, "changed": c.state.otherGrants}[rest]
			if !ok {
				t.Fatalf("make-up %q; want same or changed", rest)
			}
			out = c.makeUp(permissions)
		default:
			t.Fatalf("no command %q", word)
		}
		answer(out)
	}
	_ = srv.Close()
}
