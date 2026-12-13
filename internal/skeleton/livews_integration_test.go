//go:build integration && exclusive

package skeleton

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1" //nolint:gosec // G505: RFC 6455's Sec-WebSocket-Accept is defined over SHA-1
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// L1-M2-X07's live harness (spec §6.3): the multihost stack and its heal step, the REST, /metrics
// and backend-log readers, stdin-fed generators, a stdlib Centrifugo WebSocket viewer (RFC 6455,
// Centrifugo protocol v2 JSON; §7 F4, F6), a heartbeat watch and the record line. Every buffer is
// capped (invariant 5). No token, cookie, .creds, log body or connz body is ever printed (D-78).

const (
	x07Project  = "docker-observability"
	x07Network  = "docker-observability_default"
	x07Backend  = "http://127.0.0.1:8080"
	x07WSURL    = "http://127.0.0.1:8000/connection/websocket" // dialled as HTTP/1.1, then upgraded
	x07Origin   = "http://localhost:3000"                      // deploy/centrifugo/config.json allowed_origins
	x07GenImage = "nats:2.14.6-alpine"                         // already pulled by the stack: --pull never holds
	x07Interval = 5 * time.Minute                              // BACKEND_EVENTS_RECONCILE_INTERVAL; compose forwards no override

	maxSamples   = 20000   // per viewer and per probe clock (MVP measurements.md D13)
	maxStatuses  = 1000    // host_status envelopes and REST polls per viewer or poller
	maxHBPerHost = 1000    // heartbeat samples per host
	maxMessage   = 8 << 20 // one reassembled WebSocket message
	wsGUID       = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

// dockerCLI runs the docker CLI and never fails the test, so heal and Cleanup can use it (§7 F9).
func dockerCLI(args ...string) (string, int) {
	out, err := exec.Command("docker", args...).CombinedOutput() //nolint:gosec // G204: the docker CLI with harness-built args
	if err == nil {
		return string(out), 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return string(out), exitErr.ExitCode()
	}
	return err.Error(), -1
}

// liveStack is the running multihost stack: its container ids, a logged-in session and the
// heartbeat interval every bound in §6.4 scales with.
type liveStack struct {
	backendID, agent01ID, agent02ID, natsID string
	cookies                                 []*http.Cookie
	interval                                time.Duration
	stateDir                                string
	hc                                      *http.Client
}

// composeID is the id of service's one service container, stopped included; a `compose run`
// one-off never matches (D12). "" when there is none or more than one.
func composeID(service string) string {
	out, code := dockerCLI("ps", "-aq", "--no-trunc", "--filter", "label=com.docker.compose.project="+x07Project,
		"--filter", "label=com.docker.compose.service="+service, "--filter", "label=com.docker.compose.oneoff=False")
	id := strings.TrimSpace(out)
	if code != 0 || id == "" || strings.ContainsAny(id, " \n") {
		return ""
	}
	return id
}

// requireMultihost skips blocked: without agent_02 or the backend, heals the stack, logs in and
// waits for both hosts online; its Cleanup heals again (spec §6.3).
func requireMultihost(t *testing.T) *liveStack {
	t.Helper()
	requireTool(t, "docker")
	s := &liveStack{hc: &http.Client{Timeout: 10 * time.Second}, interval: 10 * time.Second}
	if s.agent02ID = composeID("agent_02"); s.agent02ID == "" {
		t.Skip("blocked: no agent_02 container — COMPOSE_PROFILES=multihost make up")
	}
	s.backendID, s.agent01ID, s.natsID = composeID("backend"), composeID("agent"), composeID("nats")
	if s.backendID == "" || s.agent01ID == "" || s.natsID == "" {
		t.Skip("blocked: no single backend, agent and nats container of the docker-observability project — COMPOSE_PROFILES=multihost make up")
	}
	conn, err := net.DialTimeout("tcp", "127.0.0.1:8080", 2*time.Second)
	if err != nil {
		t.Skipf("blocked: backend not reachable on 127.0.0.1:8080 — COMPOSE_PROFILES=multihost make up (%v)", err)
	}
	_ = conn.Close()
	s.stateDir = filepath.Dir(filepath.Dir(natstest.LiveCA(t)))
	if v := natstest.LiveEnv(t, "AGENT_HEARTBEAT_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			t.Fatalf("AGENT_HEARTBEAT_INTERVAL %q is not a positive duration", v)
		}
		s.interval = d
	}
	s.heal(t)
	s.login(t)
	s.waitOnline(t, 60*time.Second, "host_01", "host_02")
	t.Cleanup(func() {
		s.heal(t)
		if !s.awaitOnline(context.Background(), 90*time.Second, "host_01", "host_02") {
			t.Errorf("cleanup: host_01 and host_02 not both online within 90s of heal; run COMPOSE_PROFILES=multihost make up")
		}
	})
	return s
}

// heal is idempotent CLI only: x07- containers removed, agents unpaused, re-attached to the compose
// network when they share none with nats, and started. Errors, never Fatal (§7 gotcha 2).
func (s *liveStack) heal(t *testing.T) {
	t.Helper()
	if out, code := dockerCLI("ps", "-aq", "--filter", "name=^x07-"); code == 0 {
		for _, id := range strings.Fields(out) {
			if _, code := dockerCLI("rm", "-f", id); code != 0 {
				t.Errorf("heal: docker rm -f %s exited %d", id, code)
			}
		}
	}
	natsNets := networksOf(s.natsID)
	for service, id := range map[string]string{"agent": s.agent01ID, "agent_02": s.agent02ID} {
		out, _ := dockerCLI("inspect", "-f", "{{.State.Paused}} {{.State.Running}}", id)
		if strings.HasPrefix(strings.TrimSpace(out), "true") {
			if _, code := dockerCLI("unpause", id); code != 0 {
				t.Errorf("heal: docker unpause %s exited %d", service, code)
			}
		}
		shared := false
		for n := range networksOf(id) {
			shared = shared || natsNets[n] != nil
		}
		if !shared {
			if _, code := dockerCLI("network", "connect", "--alias", service, x07Network, id); code != 0 {
				t.Errorf("heal: docker network connect %s %s exited %d", x07Network, service, code)
			}
		}
		if out, _ := dockerCLI("inspect", "-f", "{{.State.Running}}", id); strings.TrimSpace(out) != "true" {
			if _, code := dockerCLI("start", id); code != 0 {
				t.Errorf("heal: docker start %s exited %d", service, code)
			}
		}
	}
}

// networksOf maps each network id's container is attached to onto its aliases.
func networksOf(id string) map[string][]string {
	out, code := dockerCLI("inspect", "-f", "{{json .NetworkSettings.Networks}}", id)
	var nets map[string]struct {
		Aliases []string `json:"Aliases"`
	}
	if code != 0 || json.Unmarshal([]byte(strings.TrimSpace(out)), &nets) != nil {
		return nil
	}
	m := map[string][]string{}
	for n, v := range nets {
		m[n] = append([]string{}, v.Aliases...)
	}
	return m
}

func (s *liveStack) login(t *testing.T) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"username": "admin", "password": natstest.LiveAdminPassword(t)}) // X08-T9 (L2-M4-X08 D6)
	if err != nil {
		t.Fatal(err)
	}
	code, _, cookies := s.request(t.Context(), http.MethodPost, "/api/v1/auth/login", string(body))
	if code != http.StatusOK || len(cookies) == 0 {
		t.Fatalf("login = %d with %d cookie(s), want 200 and a session cookie", code, len(cookies))
	}
	s.cookies = cookies
}

// request sends method path with the session cookies; a transport error is status 0.
func (s *liveStack) request(ctx context.Context, method, path, body string) (int, []byte, []*http.Cookie) {
	req, err := http.NewRequestWithContext(ctx, method, x07Backend+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, nil
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for _, c := range s.cookies {
		req.AddCookie(c)
	}
	resp, err := s.hc.Do(req)
	if err != nil {
		return 0, nil, nil
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	return resp.StatusCode, b, resp.Cookies()
}

// hostStatus is host's status and reasons from GET /api/v1/hosts, the route that asks no agent
// (the detail route sits behind B07's OfflineGate and answers an offline host with a 503);
// "http_<code>" when it is not 200, "absent" when the host is not listed.
func (s *liveStack) hostStatus(ctx context.Context, host string) (string, []string) {
	code, body, _ := s.request(ctx, http.MethodGet, "/api/v1/hosts", "")
	var v struct {
		Hosts []struct {
			HostID  string   `json:"hostId"`
			Status  string   `json:"status"`
			Reasons []string `json:"reasons"`
		} `json:"hosts"`
	}
	if code != http.StatusOK || json.Unmarshal(body, &v) != nil {
		return "http_" + strconv.Itoa(code), nil
	}
	for _, h := range v.Hosts {
		if h.HostID == host {
			return h.Status, h.Reasons
		}
	}
	return "absent", nil
}

// awaitOnline polls every host once a second until all are online, for at most within.
func (s *liveStack) awaitOnline(ctx context.Context, within time.Duration, hosts ...string) bool {
	for deadline := time.Now().Add(within); ; time.Sleep(time.Second) {
		all := true
		for _, h := range hosts {
			st, _ := s.hostStatus(ctx, h)
			all = all && st == "online"
		}
		if all {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
	}
}

// waitOnline fails the test unless every host is online within within.
func (s *liveStack) waitOnline(t *testing.T, within time.Duration, hosts ...string) {
	t.Helper()
	if !s.awaitOnline(t.Context(), within, hosts...) {
		t.Fatalf("%v not all online within %v — is the stack COMPOSE_PROFILES=multihost make up?", hosts, within)
	}
}

// awaitVisible waits until containerID is in every host's GET /containers (≤ 15 s), so the
// subscribe proxy's inline Start* finds it (§6.3 visibility gate).
func (s *liveStack) awaitVisible(t *testing.T, containerID string, hosts ...string) {
	t.Helper()
	for _, h := range hosts {
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(500 * time.Millisecond) {
			code, body, _ := s.request(t.Context(), http.MethodGet, "/api/v1/hosts/"+h+"/containers", "")
			if code == http.StatusOK && bytes.Contains(body, []byte(`"containerId":"`+containerID+`"`)) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("container %.12s not listed by %s within 15s (last status %d)", containerID, h, code)
			}
		}
	}
}

// metrics scrapes GET /metrics into "name{labels}" → value.
func (s *liveStack) metrics(t *testing.T) map[string]float64 {
	t.Helper()
	m, ok := s.scrape(t.Context())
	if !ok {
		t.Fatal("/metrics is not 200")
	}
	return m
}

// scrape is metrics without failing, for a background goroutine.
func (s *liveStack) scrape(ctx context.Context) (map[string]float64, bool) {
	code, body, _ := s.request(ctx, http.MethodGet, "/metrics", "")
	if code != http.StatusOK {
		return nil, false
	}
	out := map[string]float64{}
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		i := strings.LastIndexByte(line, ' ')
		if strings.HasPrefix(line, "#") || i <= 0 {
			continue
		}
		if v, err := strconv.ParseFloat(line[i+1:], 64); err == nil {
			out[line[:i]] = v
		}
	}
	return out, true
}

// rejectedSum is the sum of host's telemetry_rejected_total series across every reason.
func rejectedSum(m map[string]float64, host string) float64 {
	sum := 0.0
	for k, v := range m {
		if strings.HasPrefix(k, metrics.TelemetryRejectedTotal+`{host_id="`+host+`",`) {
			sum += v
		}
	}
	return sum
}

// clockOffset is the daemon clock minus this process's wall clock, from one bracketed docker info.
func clockOffset(t *testing.T) time.Duration {
	t.Helper()
	before := time.Now()
	d, err := time.Parse(time.RFC3339Nano, daemonNow(t))
	if err != nil {
		t.Fatalf("parsing the daemon time: %v", err)
	}
	after := time.Now()
	return d.Sub(before.Add(after.Sub(before) / 2))
}

// backendLine is one parsed backend log line; only these fields are ever read (D-78).
type backendLine struct {
	Time       time.Time `json:"time"`
	Msg        string    `json:"msg"`
	HostID     string    `json:"host_id"`
	Reason     string    `json:"reason"`
	Interval   string    `json:"interval"`
	Reconciled int       `json:"reconciled"`
	Failed     int       `json:"failed"`
}

// backendLines returns the backend's lines logged since the daemon time sinceDaemon ("" = all)
// whose msg is one of msgs.
func (s *liveStack) backendLines(t *testing.T, sinceDaemon string, msgs ...string) []backendLine {
	t.Helper()
	return containerLines(t, s.backendID, sinceDaemon, msgs...)
}

func containerLines(t *testing.T, id, sinceDaemon string, msgs ...string) []backendLine {
	t.Helper()
	args := []string{"logs"}
	if sinceDaemon != "" {
		args = append(args, "--since", sinceDaemon)
	}
	out, code := runCmd(t, repoRoot(t), nil, "docker", append(args, id)...)
	if code != 0 {
		t.Fatalf("docker logs %.12s exited %d", id, code)
	}
	var lines []backendLine
	for _, raw := range strings.Split(out, "\n") {
		var l backendLine
		if i := strings.Index(raw, "{"); i >= 0 && json.Unmarshal([]byte(raw[i:]), &l) == nil && slices.Contains(msgs, l.Msg) {
			lines = append(lines, l)
		}
	}
	return lines
}

// statusPoll is one REST read of a host's status.
type statusPoll struct {
	At      time.Time
	Host    string
	Status  string
	Reasons []string
}

// poller reads hosts' REST status once a second on its own goroutine until halted.
type poller struct {
	mu     sync.Mutex
	polls  []statusPoll
	cancel context.CancelFunc
	done   chan struct{}
}

func (s *liveStack) pollStatus(t *testing.T, hosts ...string) *poller {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	p := &poller{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			for _, h := range hosts {
				st, reasons := s.hostStatus(ctx, h)
				p.mu.Lock()
				if len(p.polls) < maxStatuses {
					p.polls = append(p.polls, statusPoll{At: time.Now(), Host: h, Status: st, Reasons: reasons})
				}
				p.mu.Unlock()
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	t.Cleanup(p.halt)
	return p
}

func (p *poller) halt() { p.cancel(); <-p.done }

// list returns host's polls taken in [from, to].
func (p *poller) list(host string, from, to time.Time) []statusPoll {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []statusPoll
	for _, q := range p.polls {
		if q.Host == host && !q.At.Before(from) && !q.At.After(to) {
			out = append(out, q)
		}
	}
	return out
}

// generator is a stdin-fed `cat` container: each line written to it is one Docker log line.
type generator struct {
	Name, ID string
	stdin    io.WriteCloser
	written  atomic.Uint64
}

// startGenerator runs x07-<name> (the MVP argv, --network none, §6.2) and resolves its 64-hex id;
// Cleanup closes stdin, then removes the container.
func startGenerator(t *testing.T, name string) *generator {
	t.Helper()
	full := "x07-" + name
	cmd := exec.Command("docker", "run", "-i", "--rm", "--pull", "never", "--network", "none", "--name", full, //nolint:gosec // G204: fixed argv
		"--entrypoint", "sh", x07GenImage, "-c", "cat")
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("generator %s stdin: %v", full, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting generator %s: %v", full, err)
	}
	g := &generator{Name: name, stdin: stdin}
	t.Cleanup(func() {
		_ = stdin.Close()
		_, _ = dockerCLI("rm", "-f", full)
		exited := make(chan struct{})
		go func() { _ = cmd.Wait(); close(exited) }()
		select {
		case <-exited:
		case <-time.After(20 * time.Second):
			_ = cmd.Process.Kill()
		}
	})
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		out, code := dockerCLI("inspect", "-f", "{{.Id}} {{.State.Running}}", full)
		if f := strings.Fields(out); code == 0 && len(f) == 2 && len(f[0]) == 64 && f[1] == "true" {
			g.ID = f[0]
			return g
		}
		if time.Now().After(deadline) {
			t.Fatalf("generator %s not running within 15s", full)
		}
	}
}

// pace writes "x07 <name> <i>\n" at perSec until ctx ends, catching up every 10 ms so timer
// granularity cannot lower the rate (R12). With onLine each line is written alone and h is taken
// after Write returns (back-pressure is charged to the harness); without it, writes are buffered
// and flushed each tick. It returns the lines written.
func (g *generator) pace(ctx context.Context, perSec int, onLine func(i uint64, h time.Time)) uint64 {
	bw := bufio.NewWriterSize(g.stdin, 64<<10)
	prefix := "x07 " + g.Name + " "
	var line []byte
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	start := time.Now()
	for {
		select {
		case <-ctx.Done():
			return g.written.Load()
		case <-tick.C:
		}
		due := uint64(time.Since(start).Seconds() * float64(perSec))
		n := g.written.Load()
		for ; n < due; n++ {
			line = append(strconv.AppendUint(append(line[:0], prefix...), n, 10), '\n')
			if onLine == nil {
				if _, err := bw.Write(line); err != nil {
					return g.written.Load()
				}
				continue
			}
			if _, err := g.stdin.Write(line); err != nil {
				return n
			}
			g.written.Store(n + 1)
			onLine(n, time.Now())
		}
		if onLine == nil {
			if err := bw.Flush(); err != nil {
				return g.written.Load()
			}
			g.written.Store(n)
		}
	}
}

// wsConn is a client WebSocket over the raw connection net/http hands back on a 101 (§7 F4).
type wsConn struct {
	rwc io.ReadWriteCloser
	br  *bufio.Reader
	wmu sync.Mutex
}

func dialWS(ctx context.Context) (*wsConn, error) {
	raw := make([]byte, 16)
	_, _ = rand.Read(raw)
	key := base64.StdEncoding.EncodeToString(raw)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, x07WSURL, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range map[string]string{"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13",
		"Sec-WebSocket-Key": key, "Origin": x07Origin} {
		req.Header.Set(k, v)
	}
	tr := &http.Transport{ResponseHeaderTimeout: 10 * time.Second, DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext}
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return nil, err
	}
	sum := sha1.Sum([]byte(key + wsGUID)) //nolint:gosec // G401: RFC 6455 mandates SHA-1 here
	rwc, ok := resp.Body.(io.ReadWriteCloser)
	if resp.StatusCode != http.StatusSwitchingProtocols || !ok ||
		resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("websocket upgrade: HTTP %d, want 101 with a matching Sec-WebSocket-Accept", resp.StatusCode)
	}
	return &wsConn{rwc: rwc, br: bufio.NewReaderSize(rwc, 64<<10)}, nil
}

// readFrame reads one frame; a server frame is unmasked, but a mask is honoured anyway.
func (c *wsConn) readFrame() (fin bool, op byte, payload []byte, err error) {
	var h [2]byte
	if _, err = io.ReadFull(c.br, h[:]); err != nil {
		return false, 0, nil, err
	}
	fin, op, n := h[0]&0x80 != 0, h[0]&0x0f, uint64(h[1]&0x7f)
	switch n {
	case 126:
		var b [2]byte
		if _, err = io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err = io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = binary.BigEndian.Uint64(b[:])
	}
	if n > maxMessage {
		return false, 0, nil, fmt.Errorf("websocket frame of %d bytes is over the %d cap", n, maxMessage)
	}
	var mask [4]byte
	if h[1]&0x80 != 0 {
		if _, err = io.ReadFull(c.br, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload = make([]byte, n)
	if _, err = io.ReadFull(c.br, payload); err != nil {
		return false, 0, nil, err
	}
	if h[1]&0x80 != 0 {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, op, payload, nil
}

// write sends one masked, final frame (RFC 6455 §5.3: every client frame is masked).
func (c *wsConn) write(op byte, payload []byte) error {
	hdr := []byte{0x80 | op}
	switch n := len(payload); {
	case n < 126:
		hdr = append(hdr, 0x80|byte(n))
	case n <= math.MaxUint16:
		hdr = binary.BigEndian.AppendUint16(append(hdr, 0x80|126), uint16(n))
	default:
		hdr = binary.BigEndian.AppendUint64(append(hdr, 0x80|127), uint64(n))
	}
	var mask [4]byte
	_, _ = rand.Read(mask[:])
	frame := append(hdr, mask[:]...)
	for i, b := range payload {
		frame = append(frame, b^mask[i%4])
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, err := c.rwc.Write(frame)
	return err
}

// batchSample is one received probe line: its (generation, sequence) key, line number and the
// instant the frame carrying it finished reading.
type batchSample struct {
	Gen       string
	Seq, Line uint64
	Recv      time.Time
}

// statusSample is one host_status envelope as received.
type statusSample struct {
	Host, Status string
	Reasons      []string
	Recv         time.Time
}

// genTally is one stream generation as this viewer saw it, in receipt order.
type genTally struct {
	Gen                              string
	First, Last, Entries, Holes, Dup uint64
	FirstRecv                        time.Time
}

type viewerTally struct {
	Gens                           []genTally
	Entries, Holes, Dup            uint64
	Batches, Warnings, Overflowed  int
	FirstEntry, LastEntry          time.Time
	RefreshErrors, StatusOverflows int
}

// viewer is one Centrifugo connection with its channels, read on its own goroutine (§7 gotcha 3).
type viewer struct {
	label   string
	lean    bool
	c       *wsConn
	s       *liveStack
	closing atomic.Bool
	wg      sync.WaitGroup
	cancel  context.CancelFunc
	nextID  atomic.Uint32

	mu       sync.Mutex
	pending  map[uint32]chan centReply
	pong     bool
	samp     []batchSample
	stat     []statusSample
	tal      viewerTally
	genIdx   map[string]int
	closed   bool
	code     int
	reason   string
	tokenTTL time.Duration
}

type centReply struct {
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	Connect *struct {
		Pong    bool  `json:"pong"`
		Expires bool  `json:"expires"`
		TTL     int64 `json:"ttl"`
	} `json:"connect"`
}

// token mints a connection token; its value is never printed.
func (s *liveStack) token(ctx context.Context) (string, time.Duration, error) {
	code, body, _ := s.request(ctx, http.MethodPost, "/api/v1/realtime/token", "")
	var v struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expiresAt"`
	}
	if code != http.StatusOK || json.Unmarshal(body, &v) != nil || v.Token == "" {
		return "", 0, fmt.Errorf("realtime token = HTTP %d", code)
	}
	return v.Token, time.Until(v.ExpiresAt), nil
}

// openViewer connects, subscribes to every channel (a refusal fails the test) and starts the
// reader and the token refresh at max(15 s, ttl/2) (client.mjs:191-219). A lean viewer keeps
// counters only.
func openViewer(t *testing.T, s *liveStack, label string, lean bool, channels ...string) *viewer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	tok, ttl, err := s.token(ctx)
	if err != nil {
		cancel()
		t.Fatalf("viewer %s: %v", label, err)
	}
	c, err := dialWS(ctx)
	if err != nil {
		cancel()
		t.Fatalf("viewer %s: %v", label, err)
	}
	v := &viewer{label: label, lean: lean, c: c, s: s, cancel: cancel, pending: map[uint32]chan centReply{},
		genIdx: map[string]int{}, tokenTTL: ttl}
	t.Cleanup(v.close)
	v.wg.Add(1)
	go v.read()
	r := v.call(t, map[string]any{"connect": map[string]any{"token": tok, "name": "x07"}}, 10*time.Second)
	if r.Error != nil || r.Connect == nil {
		t.Fatalf("viewer %s: connect refused (%+v)", label, r.Error)
	}
	v.mu.Lock()
	v.pong = r.Connect.Pong
	if r.Connect.Expires && r.Connect.TTL > 0 {
		v.tokenTTL = time.Duration(r.Connect.TTL) * time.Second
	}
	v.mu.Unlock()
	for _, ch := range channels {
		if r := v.call(t, map[string]any{"subscribe": map[string]any{"channel": ch}}, 15*time.Second); r.Error != nil {
			t.Fatalf("viewer %s: subscribe to %s refused: %d %s", label, ch, r.Error.Code, r.Error.Message)
		}
	}
	v.wg.Add(1)
	go v.refresh(ctx)
	return v
}

// call sends one command and waits for its reply.
func (v *viewer) call(t *testing.T, cmd map[string]any, within time.Duration) centReply {
	t.Helper()
	id := v.nextID.Add(1)
	cmd["id"] = id
	ch := make(chan centReply, 1)
	v.mu.Lock()
	v.pending[id] = ch
	v.mu.Unlock()
	b, _ := json.Marshal(cmd)
	if err := v.c.write(0x1, b); err != nil {
		t.Fatalf("viewer %s: sending command %d: %v", v.label, id, err)
	}
	select {
	case r := <-ch:
		return r
	case <-time.After(within):
		t.Fatalf("viewer %s: no reply to command %d within %v", v.label, id, within)
		return centReply{}
	}
}

func (v *viewer) refresh(ctx context.Context) {
	defer v.wg.Done()
	for {
		v.mu.Lock()
		every := max(15*time.Second, v.tokenTTL/2)
		v.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		tok, ttl, err := v.s.token(ctx)
		if err != nil {
			v.mu.Lock()
			v.tal.RefreshErrors++
			v.mu.Unlock()
			continue
		}
		id := v.nextID.Add(1)
		v.mu.Lock()
		v.pending[id] = nil // the reader counts a refused refresh
		v.tokenTTL = ttl
		v.mu.Unlock()
		b, _ := json.Marshal(map[string]any{"id": id, "refresh": map[string]any{"token": tok}})
		_ = v.c.write(0x1, b)
	}
}

func (v *viewer) close() {
	v.closing.Store(true)
	_ = v.c.write(0x8, []byte{0x03, 0xe8}) // 1000 normal closure
	_ = v.c.rwc.Close()
	v.cancel()
	v.wg.Wait()
}

func (v *viewer) read() {
	defer v.wg.Done()
	var msg []byte
	for {
		fin, op, p, err := v.c.readFrame()
		recv := time.Now() // stamped when the frame finishes reading, before any parsing (D7)
		if err != nil {
			v.markClosed(1006, "connection lost")
			return
		}
		switch op {
		case 0x9:
			_ = v.c.write(0xA, p)
		case 0x8:
			code, reason := 1005, ""
			if len(p) >= 2 {
				code, reason = int(binary.BigEndian.Uint16(p)), string(p[2:])
			}
			v.markClosed(code, reason)
			return
		case 0x1, 0x2:
			msg = p
		case 0x0:
			if len(msg)+len(p) > maxMessage {
				v.markClosed(1009, "message over the cap")
				return
			}
			msg = append(msg, p...)
		}
		if op <= 0x2 && fin {
			v.handle(msg, recv)
			msg = nil
		}
	}
}

func (v *viewer) markClosed(code int, reason string) {
	if v.closing.Load() {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.closed {
		v.closed, v.code, v.reason = true, code, reason
	}
}

// envelope is the slice of the §40 envelopes this harness reads: local, since internal/skeleton
// cannot import apps/backend/internal (§7 F10).
type envelope struct {
	Type             string   `json:"type"`
	HostID           string   `json:"hostId"`
	StreamGeneration string   `json:"streamGeneration"`
	Status           string   `json:"status"`
	Reasons          []string `json:"reasons"`
	Entries          []struct {
		Sequence uint64 `json:"sequence"`
		Message  string `json:"message"`
	} `json:"entries"`
}

func (v *viewer) handle(frame []byte, recv time.Time) {
	for _, line := range bytes.Split(frame, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if bytes.Equal(line, []byte("{}")) {
			v.mu.Lock()
			pong := v.pong
			v.mu.Unlock()
			if pong {
				_ = v.c.write(0x1, []byte("{}"))
			}
			continue
		}
		var m struct {
			ID uint32 `json:"id"`
			centReply
			Push *struct {
				Pub *struct {
					Data envelope `json:"data"`
				} `json:"pub"`
				Unsubscribe *struct {
					Code   int    `json:"code"`
					Reason string `json:"reason"`
				} `json:"unsubscribe"`
				Disconnect *struct {
					Code   int    `json:"code"`
					Reason string `json:"reason"`
				} `json:"disconnect"`
			} `json:"push"`
		}
		if json.Unmarshal(line, &m) != nil {
			continue
		}
		switch {
		case m.ID > 0:
			v.mu.Lock()
			ch, ok := v.pending[m.ID]
			delete(v.pending, m.ID)
			if ok && ch == nil && m.Error != nil {
				v.tal.RefreshErrors++
			}
			v.mu.Unlock()
			if ch != nil {
				ch <- m.centReply
			}
		case m.Push != nil && m.Push.Unsubscribe != nil:
			v.markClosed(m.Push.Unsubscribe.Code, "unsubscribe: "+m.Push.Unsubscribe.Reason)
		case m.Push != nil && m.Push.Disconnect != nil:
			v.markClosed(m.Push.Disconnect.Code, "disconnect: "+m.Push.Disconnect.Reason)
		case m.Push != nil && m.Push.Pub != nil:
			v.envelope(&m.Push.Pub.Data, recv)
		}
	}
}

// envelope tallies one publication: per generation, sequence must strictly increase in receipt
// order (a repeat or step back is a Dup) and a skipped sequence is a hole (D3 b).
func (v *viewer) envelope(e *envelope, recv time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	switch e.Type {
	case "host_status":
		if len(v.stat) < maxStatuses {
			v.stat = append(v.stat, statusSample{Host: e.HostID, Status: e.Status, Reasons: e.Reasons, Recv: recv})
		} else {
			v.tal.StatusOverflows++
		}
	case "stream_warning":
		v.tal.Warnings++
	case "log_batch":
		v.tal.Batches++
		i, ok := v.genIdx[e.StreamGeneration]
		if !ok && len(v.tal.Gens) >= maxStatuses {
			return
		}
		if !ok {
			i = len(v.tal.Gens)
			v.genIdx[e.StreamGeneration] = i
			v.tal.Gens = append(v.tal.Gens, genTally{Gen: e.StreamGeneration, FirstRecv: recv})
		}
		g := &v.tal.Gens[i]
		for _, en := range e.Entries {
			switch {
			case g.Entries == 0:
				g.First = en.Sequence
			case en.Sequence <= g.Last:
				g.Dup++
				v.tal.Dup++
			case en.Sequence > g.Last+1:
				g.Holes += en.Sequence - g.Last - 1
				v.tal.Holes += en.Sequence - g.Last - 1
			}
			if g.Entries == 0 || en.Sequence > g.Last {
				g.Last = en.Sequence
			}
			g.Entries++
			v.tal.Entries++
			if v.tal.FirstEntry.IsZero() {
				v.tal.FirstEntry = recv
			}
			v.tal.LastEntry = recv
			if v.lean {
				continue
			}
			f := strings.Fields(en.Message)
			if len(f) != 3 || f[0] != "x07" {
				continue
			}
			n, err := strconv.ParseUint(f[2], 10, 64)
			if err != nil {
				continue
			}
			if len(v.samp) >= maxSamples {
				v.tal.Overflowed++
				continue
			}
			v.samp = append(v.samp, batchSample{Gen: e.StreamGeneration, Seq: en.Sequence, Line: n, Recv: recv})
		}
	}
}

func (v *viewer) samples() []batchSample {
	v.mu.Lock()
	defer v.mu.Unlock()
	return slices.Clone(v.samp)
}

func (v *viewer) statuses() []statusSample {
	v.mu.Lock()
	defer v.mu.Unlock()
	return slices.Clone(v.stat)
}

func (v *viewer) tally() viewerTally {
	v.mu.Lock()
	defer v.mu.Unlock()
	t := v.tal
	t.Gens = slices.Clone(v.tal.Gens)
	return t
}

func (v *viewer) serverClose() (code int, reason string, closed bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.code, v.reason, v.closed
}

// hbSample is one received heartbeat: the session and fields 10, 11, 13, stamped on receipt.
type hbSample struct {
	Session                    string
	Dropped, Overflow, PubErrs uint64
	Recv                       time.Time
}

func (h hbSample) lossTotal() uint64 { return h.Dropped + h.Overflow + h.PubErrs }

// hbWatch reads every agent heartbeat as provisioner (tracker S6) into a capped in-memory list;
// nothing is persisted (invariant 6). The host is the subject's, never the payload's (invariant 8).
type hbWatch struct {
	mu     sync.Mutex
	byHost map[string][]hbSample
}

func watchHeartbeats(t *testing.T) *hbWatch {
	t.Helper()
	nc, err := nats.Connect(natstest.LiveURL, nats.Name("x07-heartbeats"), nats.Timeout(5*time.Second),
		nats.UserCredentials(natstest.LiveCreds(t, "provisioner")), nats.RootCAs(natstest.LiveCA(t)))
	if err != nil {
		t.Fatalf("connecting as provisioner: %v", err)
	}
	t.Cleanup(nc.Close)
	hostOf := map[string]string{}
	for _, h := range []string{"host_01", "host_02"} {
		subj, err := subjects.AgentHeartbeat(h)
		if err != nil {
			t.Fatalf("building %s's heartbeat subject: %v", h, err)
		}
		hostOf[subj] = h
	}
	w := &hbWatch{byHost: map[string][]hbSample{}}
	if _, err := nc.Subscribe(subjects.AgentHeartbeatAll, func(m *nats.Msg) {
		recv := time.Now()
		var hb messagingv1.AgentHeartbeat
		host, ok := hostOf[m.Subject]
		if !ok || proto.Unmarshal(m.Data, &hb) != nil {
			return
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		if len(w.byHost[host]) < maxHBPerHost {
			w.byHost[host] = append(w.byHost[host], hbSample{Session: hb.GetSessionId(), Dropped: hb.GetLogEntriesDroppedTotal(),
				Overflow: hb.GetQueueOverflowTotal(), PubErrs: hb.GetJetstreamPublishErrorsTotal(), Recv: recv})
		}
	}); err != nil {
		t.Fatalf("subscribing to every heartbeat: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flushing the heartbeat subscription: %v", err)
	}
	return w
}

// gaps are host's inter-arrival times per session, both arrivals inside [from, to] (D13).
func (w *hbWatch) gaps(host string, from, to time.Time) []time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []time.Duration
	l := w.byHost[host]
	for i := 1; i < len(l); i++ {
		if l[i].Session == l[i-1].Session && !l[i-1].Recv.Before(from) && !l[i].Recv.After(to) {
			out = append(out, l[i].Recv.Sub(l[i-1].Recv))
		}
	}
	return out
}

// latest is host's last heartbeat received before before.
func (w *hbWatch) latest(host string, before time.Time) (hbSample, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	l := w.byHost[host]
	for i := len(l) - 1; i >= 0; i-- {
		if l[i].Recv.Before(before) {
			return l[i], true
		}
	}
	return hbSample{}, false
}

// firstAfter is host's first heartbeat of session received after after.
func (w *hbWatch) firstAfter(host, session string, after time.Time) (hbSample, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range w.byHost[host] {
		if s.Recv.After(after) && s.Session == session {
			return s, true
		}
	}
	return hbSample{}, false
}

// nearestRank is the exact nearest-rank q-quantile of sorted: sorted[ceil(q·n)−1].
func nearestRank(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[max(int(math.Ceil(q*float64(len(sorted))))-1, 0)]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
func secs(d time.Duration) float64 {
	return math.Round(d.Seconds()*1000) / 1000
}

// x07Record is the one `x07 record {json}` line each live test ends with (§6.5).
type x07Record struct {
	Test     string              `json:"test"`
	Started  string              `json:"started"`
	Bounds   map[string]x07Bound `json:"bounds"`
	Observed map[string]float64  `json:"observed"`
	Verdict  string              `json:"verdict"`
}

type x07Bound struct {
	Op    string  `json:"op"`
	Value float64 `json:"value"`
}

func newRecord(t *testing.T) *x07Record {
	t.Helper()
	return &x07Record{Test: t.Name(), Started: daemonNow(t), Bounds: map[string]x07Bound{}, Observed: map[string]float64{}}
}

// bound states a bound before the injection and logs it in the same text the record carries.
func (r *x07Record) bound(t *testing.T, name, op string, v float64) {
	t.Helper()
	r.Bounds[name] = x07Bound{Op: op, Value: v}
	t.Logf("x07 bound %s %s %v", name, op, v)
}

// check records an observed value, and fails the test unless it holds against its bound.
func (r *x07Record) check(t *testing.T, name string, got float64) {
	t.Helper()
	r.Observed[name] = got
	b, ok := r.Bounds[name]
	if !ok {
		t.Fatalf("x07: %s has no stated bound", name)
	}
	hold := map[string]bool{"<": got < b.Value, "<=": got <= b.Value, "==": got == b.Value, ">=": got >= b.Value, ">": got > b.Value}[b.Op]
	if !hold {
		t.Errorf("%s = %v, want %s %v", name, got, b.Op, b.Value)
	}
}

func (r *x07Record) emit(t *testing.T) {
	t.Helper()
	r.Verdict = "PASS"
	if t.Failed() {
		r.Verdict = "FAIL"
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false) // "<" stays "<" in the quoted record
	if err := enc.Encode(r); err != nil {
		t.Errorf("encoding the record: %v", err)
		return
	}
	t.Logf("x07 record %s", bytes.TrimSpace(b.Bytes()))
}
