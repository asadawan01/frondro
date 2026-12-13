//go:build integration

package skeleton

import (
	"bufio"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"

	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/subjects"
)

// undecodable is a one-byte truncated varint: proto.Unmarshal fails for every telemetry root, so
// the consumers Term or drop it uncounted. An empty payload would decode and count as
// host_mismatch (spec L1-M1-X05 D6).
const undecodable = "\xff"

type catalogueEntry struct{ kind, subject string }

// hostCatalogue returns host h's 20 subjects, each from its packages/subjects constructor, never
// from the grants it checks (spec L1-M1-X05 D3, D5): five telemetry kinds, all eleven agent RPCs
// (L1-M5-A05 D13), an agent inbox subject, the archive publish and state-key direct get
// (L1-M8-I11 T11: the only proof of {{tag(host)}} inside the $JS/$KV tokens, through the real key),
// and the durable metrics publish (L2-M1-P01 T8, D12).
func hostCatalogue(t *testing.T, h, cid string) []catalogueEntry {
	t.Helper()
	inbox := func(h string) (string, error) {
		p, err := subjects.InboxPrefix(h)
		return p + ".x05", err
	}
	perContainer := []struct {
		kind string
		f    func(string, string) (string, error)
	}{{"logs", subjects.TelemetryLogs}, {"stats", subjects.TelemetryStats}, {"stream_status", subjects.TelemetryStreamStatus},
		{"archive", subjects.ArchiveLogs}}
	perHost := []struct {
		kind string
		f    func(string) (string, error)
	}{
		{"events", subjects.TelemetryEvents}, {"heartbeat", subjects.AgentHeartbeat},
		{"rpc.host_info", subjects.AgentRPCHostInfo}, {"rpc.containers.list", subjects.AgentRPCContainersList},
		{"rpc.container.get", subjects.AgentRPCContainerGet}, {"rpc.logs.start", subjects.AgentRPCLogsStart},
		{"rpc.logs.renew", subjects.AgentRPCLogsRenew}, {"rpc.logs.stop", subjects.AgentRPCLogsStop},
		{"rpc.logs.tail", subjects.AgentRPCLogsTail}, {"rpc.stats.start", subjects.AgentRPCStatsStart},
		{"rpc.stats.renew", subjects.AgentRPCStatsRenew}, {"rpc.stats.stop", subjects.AgentRPCStatsStop},
		{"rpc.stats.window", subjects.AgentRPCStatsWindow}, {"inbox", inbox},
		{"state_get", subjects.ArchiveStateDirectGet}, {"metrics", subjects.MetricsStats},
	}
	out := make([]catalogueEntry, 0, len(perContainer)+len(perHost))
	add := func(kind, s string, err error) {
		if err != nil {
			t.Fatalf("building %s's %s subject: %v", h, kind, err)
		}
		out = append(out, catalogueEntry{kind, s})
	}
	for _, c := range perContainer {
		s, err := c.f(h, cid)
		add(c.kind, s, err)
	}
	for _, c := range perHost {
		s, err := c.f(h)
		add(c.kind, s, err)
	}
	return out
}

// randomHex returns 2n random lower-case hex digits (n = 32 is a full container id).
func randomHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return hex.EncodeToString(b)
}

// T1 (L1-M1-X05 AC2, AC6; invariant 7) — the live isolation matrix. In one TLS connection signed
// with its own JWT, each agent identity gets the server's exact Permissions Violation for PUB and
// SUB on all 20 of the other host's subjects and for SUB on > and the heartbeat wildcard (42 deny
// cells), while its 10 own control cells get none, so every -ERR is subject-specific (spec D3, D4,
// D6). The cells are data inside the two rows; each failing cell is named.
func TestAgentIsolationMatrixLive(t *testing.T) {
	const h1, h2 = "host_01", "host_02"
	creds := map[string]string{h1: natstest.LiveCreds(t, "agent-"+h1), h2: natstest.LiveCreds(t, "agent-"+h2)}
	requireRunningService(t, "agent_02")
	other := map[string]string{h1: h2, h2: h1}
	type cell struct{ op, kind, subject string }
	violation := func(c cell) string {
		op := map[string]string{"PUB": "Publish", "SUB": "Subscription"}[c.op]
		return fmt.Sprintf("-ERR 'Permissions Violation for %s to %q'", op, c.subject)
	}
	for _, own := range []string{h2, h1} {
		t.Run("agent-"+own+"_denied_"+other[own], func(t *testing.T) {
			cid := randomHex(t, 32)
			var b strings.Builder
			sid := 0
			sub := func(s string) int {
				sid++
				fmt.Fprintf(&b, "SUB %s %d\r\n", s, sid)
				return sid
			}
			pub := func(s string) { fmt.Fprintf(&b, "PUB %s %d\r\n%s\r\n", s, len(undecodable), undecodable) }
			deny, control := map[string]cell{}, map[string]cell{}
			for _, c := range hostCatalogue(t, other[own], cid) {
				sub(c.subject)
				pub(c.subject)
				for _, x := range []cell{{"SUB", c.kind, c.subject}, {"PUB", c.kind, c.subject}} {
					deny[violation(x)] = x
				}
			}
			for _, w := range []catalogueEntry{{"wildcard >", ">"}, {"heartbeat wildcard", subjects.AgentHeartbeatAll}} {
				sub(w.subject)
				deny[violation(cell{"SUB", w.kind, w.subject})] = cell{"SUB", w.kind, w.subject}
			}
			for _, c := range hostCatalogue(t, own, cid) {
				switch c.kind {
				case "logs", "stats", "events", "stream_status", "heartbeat", "archive", "state_get", "metrics":
					pub(c.subject)
					control[violation(cell{"PUB", c.kind, c.subject})] = cell{"PUB", c.kind, c.subject}
				case "rpc.host_info", "inbox":
					fmt.Fprintf(&b, "UNSUB %d\r\n", sub(c.subject))
					control[violation(cell{"SUB", c.kind, c.subject})] = cell{"SUB", c.kind, c.subject}
				}
			}
			if len(deny) != 42 || len(control) != 10 {
				t.Fatalf("built %d deny and %d control cells, want 42 and 10", len(deny), len(control))
			}
			conn, r := natsConnect(t, creds[own])
			errs, err := natsRoundTrip(conn, r, b.String()+"PING\r\n")
			if err != nil {
				t.Fatalf("matrix round trip as agent-%s: %v", own, err)
			}
			seen := map[string]bool{}
			for _, e := range errs {
				seen[e] = true
				if c, ok := control[e]; ok {
					t.Errorf("%s own %s: denied, want accepted", c.op, c.kind)
				} else if _, ok := deny[e]; !ok {
					t.Errorf("unexpected server error: %s", e)
				}
			}
			for e, c := range deny {
				if !seen[e] {
					t.Errorf("%s %s's %s: accepted, want denied", c.op, other[own], c.kind)
				}
			}
			t.Logf("agent-%s: %d server errors for %d deny cells; %d own control cells", own, len(errs), len(deny), len(control))
		})
	}
}

// T9 (L1-M1-X04 AC1, AC2, AC7; invariant 7) — each service connects with its own .creds: the
// server's connz, read inside the nats container (8222 is unpublished), lists agent-host_01's
// user key carrying tag host:host_01 and the backend's user key, and every connection is in APP,
// none in the global account. Only derived names and counts are printed, never the body (G3).
func TestServicesConnectWithOwnCredsLive(t *testing.T) {
	requireTool(t, "docker")
	agent := credsIdentity(t, natstest.LiveCreds(t, "agent-host_01"))
	backend := credsIdentity(t, natstest.LiveCreds(t, "backend"))
	if agent.account != backend.account {
		t.Fatal("agent-host_01.creds and backend.creds name different accounts: is HOSTCTL_STATE_DIR one hostctl state? run make up")
	}
	out, code := runCmd(t, repoRoot(t), nil, "docker", "ps", "-q",
		"--filter", "label=com.docker.compose.project=docker-observability", "--filter", "label=com.docker.compose.service=nats")
	id := strings.TrimSpace(out)
	if code != 0 || id == "" || strings.ContainsAny(id, " \n") {
		t.Skip("blocked: no single running nats container of the docker-observability project — make up first")
	}
	var conns []struct {
		AuthorizedUser string   `json:"authorized_user"`
		Account        string   `json:"account"`
		Tags           []string `json:"tags"`
	}
	var sawAgent, sawBackend, allInApp bool
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		body, code := runCmd(t, repoRoot(t), nil, "docker", "exec", id, "wget", "-q", "-O", "-", "http://127.0.0.1:8222/connz?auth=true&limit=1024")
		var connz struct {
			Connections []struct {
				AuthorizedUser string   `json:"authorized_user"`
				Account        string   `json:"account"`
				Tags           []string `json:"tags"`
			} `json:"connections"`
		}
		start := strings.Index(body, "{")
		if code != 0 || start < 0 || json.Unmarshal([]byte(body[start:]), &connz) != nil {
			t.Fatalf("reading connz in the nats container failed (exit %d); its body is never printed", code)
		}
		conns, sawAgent, sawBackend, allInApp = connz.Connections, false, false, true
		for _, c := range conns {
			sawAgent = sawAgent || (c.AuthorizedUser == agent.user && slices.Contains(c.Tags, "host:host_01"))
			sawBackend = sawBackend || c.AuthorizedUser == backend.user
			allInApp = allInApp && c.Account == backend.account
		}
		if (sawAgent && sawBackend && allInApp) || time.Now().After(deadline) {
			break
		}
	}
	if !sawAgent || !sawBackend || !allInApp {
		t.Fatalf("connz holds %d connections: agent-host_01 on its own key with host:host_01 %v, backend on its own key %v, all in APP %v; want all three",
			len(conns), sawAgent, sawBackend, allInApp)
	}
	t.Logf("connz: %d connections, all in APP; agent-host_01 (host:host_01) and backend connected on their own keys", len(conns))
}

// liveIdentity is what the server sees of a .creds: its user key and its account.
type liveIdentity struct{ user, account string }

// credsIdentity decodes the user JWT in the .creds at path. The account is the JWT's issuer
// account when a signing key issued it (agent-<id>, minted through the scoped key), else its issuer.
func credsIdentity(t *testing.T, path string) liveIdentity {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: make up's own .creds under HOSTCTL_STATE_DIR, read-only
	if err != nil {
		t.Fatalf("reading %s: %v", filepath.Base(path), err)
	}
	userJWT, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		t.Fatalf("%s holds no user JWT: %v", filepath.Base(path), err)
	}
	uc, err := jwt.DecodeUserClaims(userJWT)
	if err != nil {
		t.Fatalf("decoding the user JWT in %s: %v", filepath.Base(path), err)
	}
	account := uc.IssuerAccount
	if account == "" {
		account = uc.Issuer
	}
	return liveIdentity{user: uc.Subject, account: account}
}

// natsDial opens plain TCP to the local stack and reads the INFO line, which the server sends
// before any TLS handshake.
func natsDial(t *testing.T) (net.Conn, *bufio.Reader, string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second)
	if err != nil {
		t.Skipf("blocked: stack not running — make up first (%v)", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting deadline: %v", err)
	}
	r := bufio.NewReader(conn)
	info, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(info, "INFO ") {
		t.Fatalf("reading the server INFO: %q, %v", info, err)
	}
	return conn, r, info
}

// signedConnect returns CONNECT+PING for the .creds identity at credsFile, signing the nonce from
// the server's INFO line: {"jwt","sig","verbose":false,"pedantic":false,"protocol":1,"tls_required":true},
// never "nkey" (spec L1-M1-X04 D10, G2). The line carries a JWT and a signature: never print it (G3).
func signedConnect(t *testing.T, info, credsFile string) string {
	t.Helper()
	var srv struct {
		Nonce string `json:"nonce"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(strings.TrimSpace(info), "INFO ")), &srv); err != nil || srv.Nonce == "" {
		t.Fatalf("the server INFO carries no nonce (%v): is the stack in operator mode? run make up", err)
	}
	data, err := os.ReadFile(credsFile) //nolint:gosec // G304: make up's own .creds under HOSTCTL_STATE_DIR, read-only
	if err != nil {
		t.Fatalf("reading %s: %v", filepath.Base(credsFile), err)
	}
	userJWT, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		t.Fatalf("%s holds no user JWT: %v", filepath.Base(credsFile), err)
	}
	kp, err := jwt.ParseDecoratedUserNKey(data)
	if err != nil {
		t.Fatalf("%s holds no user seed: %v", filepath.Base(credsFile), err)
	}
	defer kp.Wipe()
	sig, err := kp.Sign([]byte(srv.Nonce))
	if err != nil {
		t.Fatalf("signing the nonce: %v", err)
	}
	connect, err := json.Marshal(map[string]any{
		"jwt": userJWT, "sig": base64.RawURLEncoding.EncodeToString(sig),
		"verbose": false, "pedantic": false, "protocol": 1, "tls_required": true,
	})
	if err != nil {
		t.Fatalf("encoding CONNECT: %v", err)
	}
	return "CONNECT " + string(connect) + "\r\nPING\r\n"
}

// natsConnect dials the local stack, upgrades to TLS verified against the dev CA as 127.0.0.1,
// and authenticates as the .creds identity at credsFile with a CONNECT signed for this
// connection's nonce.
func natsConnect(t *testing.T, credsFile string) (net.Conn, *bufio.Reader) {
	t.Helper()
	pemCA, err := os.ReadFile(natstest.LiveCA(t))
	if err != nil {
		t.Fatalf("reading the dev CA: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemCA) {
		t.Fatal("the dev CA holds no PEM certificate")
	}
	conn, r, info := natsDial(t)
	if r.Buffered() > 0 {
		t.Fatalf("the server sent %d bytes after INFO, before the TLS handshake", r.Buffered())
	}
	tc := tls.Client(conn, &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12})
	if err := tc.Handshake(); err != nil {
		t.Fatalf("TLS handshake with the dev CA as 127.0.0.1: %v", err)
	}
	tr := bufio.NewReader(tc)
	errs, err := natsRoundTrip(tc, tr, signedConnect(t, info, credsFile))
	if err != nil || len(errs) > 0 {
		t.Fatalf("CONNECT as %s failed (is .hostctl this stack's state? run make up): %v %q",
			strings.TrimSuffix(filepath.Base(credsFile), ".creds"), err, errs)
	}
	return tc, tr
}

// natsRoundTrip writes msg (which must end in PING) and collects every -ERR the server
// sends before the matching PONG. INFO lines and MSG frames (an own SUB may receive a request,
// spec L1-M1-X05 §6.2) are skipped and server PINGs answered.
func natsRoundTrip(conn net.Conn, r *bufio.Reader, msg string) ([]string, error) {
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, fmt.Errorf("setting deadline: %w", err)
	}
	if _, err := conn.Write([]byte(msg)); err != nil {
		return nil, fmt.Errorf("writing: %w", err)
	}
	var errs []string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return errs, fmt.Errorf("reading before PONG (errors so far %q): %w", errs, err)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "PONG":
			return errs, nil
		case line == "PING":
			if _, err := conn.Write([]byte("PONG\r\n")); err != nil {
				return errs, fmt.Errorf("answering PING: %w", err)
			}
		case strings.HasPrefix(line, "-ERR"):
			errs = append(errs, line)
		case strings.HasPrefix(line, "MSG "): // MSG <subject> <sid> [reply-to] <#bytes>, then the payload and CRLF
			f := strings.Fields(line)
			n, err := strconv.Atoi(f[len(f)-1])
			if len(f) < 4 || len(f) > 5 || err != nil || n < 0 {
				return errs, errors.New("malformed MSG line from the server")
			}
			if _, err := r.Discard(n + 2); err != nil {
				return errs, fmt.Errorf("skipping a MSG payload: %w", err)
			}
		case strings.HasPrefix(line, "INFO "), line == "+OK":
		default:
			return errs, errors.New("unexpected protocol line: " + line)
		}
	}
}
