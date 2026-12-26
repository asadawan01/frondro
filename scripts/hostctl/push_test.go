package main

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/identitystate/statetest"
	"github.com/asadawan01/frondro/internal/natstest"
)

// operatorServer is spec L1-M3-I09 D13's server: TLS on the state's own `hostctl pki` pair, operator
// mode from the rendered include, and a full dir resolver (production's type), the only kind that
// answers $SYS.REQ.CLAIMS.UPDATE (§7 F1). It returns the tls:// URL and the server.
func operatorServer(t *testing.T, state string) (string, *server.Server) {
	t.Helper()
	mustRun(t, "pki", "-env-file=")
	pki := filepath.Join(state, "pki")
	s := statetest.Serve(t, state, statetest.Options{PKI: natstest.PKI{CAFile: filepath.Join(pki, "ca.crt"),
		CertFile: filepath.Join(pki, "server.crt"), KeyFile: filepath.Join(pki, "server.key")}})
	return s.URL, s.Server
}

// agentConn is a live agent that never reconnects, so a close is seen (gotcha 1): closed fires on
// close and revoked once the server reports ErrAuthRevoked.
type agentConn struct {
	*nats.Conn
	closed, revoked chan struct{}
}

func dialAgent(t *testing.T, url, state string, creds []byte) (*agentConn, error) {
	t.Helper()
	c := &agentConn{closed: make(chan struct{}), revoked: make(chan struct{})}
	var closeOnce, revokeOnce sync.Once
	nc, err := nats.Connect(url, nats.UserCredentialBytes(creds), nats.RootCAs(filepath.Join(state, "pki", "ca.crt")),
		nats.NoReconnect(), nats.Timeout(5*time.Second),
		nats.ClosedHandler(func(*nats.Conn) { closeOnce.Do(func() { close(c.closed) }) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrAuthRevoked) {
				revokeOnce.Do(func() { close(c.revoked) })
			}
		}))
	if err != nil {
		return nil, err
	}
	t.Cleanup(nc.Close)
	c.Conn = nc
	return c, nil
}

func mustDialAgent(t *testing.T, url, state string, creds []byte) *agentConn {
	t.Helper()
	c, err := dialAgent(t, url, state, creds)
	if err != nil {
		t.Fatalf("the agent does not connect: %v", err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	return c
}

// expectRevokedClose requires c closed with ErrAuthRevoked within 5 s of start (AC1) and returns
// the measured close time.
func expectRevokedClose(t *testing.T, c *agentConn, start time.Time, who string) time.Duration {
	t.Helper()
	select {
	case <-c.closed:
	case <-time.After(time.Until(start.Add(5 * time.Second))):
		t.Fatalf("%s is still open 5 s after the command started", who)
	}
	elapsed := time.Since(start)
	select {
	case <-c.revoked:
	case <-time.After(time.Second):
		t.Errorf("%s closed without nats.ErrAuthRevoked", who)
	}
	return elapsed
}

// expectRefused requires a fresh connect with creds to be refused as an auth failure.
func expectRefused(t *testing.T, url, state string, creds []byte, who string) {
	t.Helper()
	c, err := dialAgent(t, url, state, creds)
	if err == nil {
		c.Close()
		t.Fatalf("%s reconnected; want it refused", who)
	}
	if !errors.Is(err, nats.ErrAuthorization) && !errors.Is(err, nats.ErrAuthRevoked) {
		t.Errorf("%s reconnect: %v; want an authorization violation", who, err)
	}
}

// closedURL is a tls:// loopback address nothing listens on, so a refusal test never reaches the
// developer's stack (D15).
func closedURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return "tls://" + addr
}

// twoHosts is init, add host_01, add host_02 in the state HOSTCTL_STATE_DIR names (gotcha 7).
func twoHosts(t *testing.T) {
	t.Helper()
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("host_01")...)
	mustRun(t, addArgs("host_02")...)
}

// mintedAgent mints a fresh agent-<hostID> with the state's own operator, written nowhere.
func mintedAgent(t *testing.T, state, hostID string) (creds []byte, token string) {
	t.Helper()
	st, _, err := identitystate.Load(state)
	if err != nil {
		t.Fatal(err)
	}
	if creds, err = st.MintAgent(hostID); err != nil {
		t.Fatal(err)
	}
	if token, err = jwt.ParseDecoratedJWT(creds); err != nil {
		t.Fatal(err)
	}
	return creds, token
}

func writeRecord(t *testing.T, state, hostID, token string) {
	t.Helper()
	dir := filepath.Join(state, "shared", "rotating")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "agent-"+hostID+".jwt"), []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// checkKinds runs check and returns its exit code and the FAIL kinds it named.
func checkKinds(t *testing.T) (int, []string) {
	t.Helper()
	code, out, _ := runTool(t, "check", "-env-file=")
	return code, failKinds(out)
}

func failKinds(out string) []string {
	var kinds []string
	for _, line := range strings.Split(out, "\n") {
		if _, rest, ok := strings.Cut(line, " FAIL "); ok {
			kind, _, _ := strings.Cut(rest, ":")
			kinds = append(kinds, kind)
		}
	}
	return kinds
}
