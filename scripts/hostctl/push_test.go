package main

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/natstest"
)

// operatorServer is spec L1-M3-I09 D13's server: TLS on the state's own `hostctl pki` pair, operator
// mode from the rendered include, and a full dir resolver (production's type), the only kind that
// answers $SYS.REQ.CLAIMS.UPDATE (§7 F1). It returns the tls:// URL and the server.
func operatorServer(t *testing.T, state string) (string, *server.Server) {
	t.Helper()
	mustRun(t, "pki", "-env-file=")
	inc := parseInclude(t, state)
	op, err := jwt.DecodeOperatorClaims(inc["operator"].(string))
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := server.NewDirAccResolver(t.TempDir(), 0, 2*time.Minute, server.NoDelete)
	if err != nil {
		t.Fatal(err)
	}
	for pub, token := range inc["resolver_preload"].(map[string]any) {
		if err := resolver.Store(pub, token.(string)); err != nil {
			t.Fatal(err)
		}
	}
	o := natstest.Options(t)
	o.JetStream = false // gotcha 6
	pki := filepath.Join(state, "pki")
	natstest.RequireTLS(t, o, natstest.PKI{CAFile: filepath.Join(pki, "ca.crt"), CertFile: filepath.Join(pki, "server.crt"),
		KeyFile: filepath.Join(pki, "server.key")})
	o.TrustedOperators, o.SystemAccount, o.AccountResolver = []*jwt.OperatorClaims{op}, inc["system_account"].(string), resolver
	s := natstest.Start(t, o)
	return natstest.URL(s, "tls"), s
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
	st, _, err := loadOperatorState(filepath.Join(state, "operator"))
	if err != nil {
		t.Fatal(err)
	}
	if creds, err = mintAgent(st, hostID); err != nil {
		t.Fatal(err)
	}
	if token, err = jwt.ParseDecoratedJWT(creds); err != nil {
		t.Fatal(err)
	}
	return creds, token
}

func writeRecord(t *testing.T, state, hostID, token string) {
	t.Helper()
	dir := filepath.Join(state, "operator", "rotating")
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

// TestPusher (T8): the pusher is a SYS-issued user with exactly the update subject and its inbox,
// expiring within 2 min; only data.code 200 for APP is a successful push (AC5; D9, D10).
func TestPusher(t *testing.T) {
	sysKP, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	sysPub, _ := sysKP.PublicKey()
	token, seed, err := mintPusher(sysKP)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	kp, err := nkeys.FromSeed(seed)
	if err != nil {
		t.Fatalf("the pusher seed is unusable: %v", err)
	}
	if pub, _ := kp.PublicKey(); pub != uc.Subject {
		t.Error("the pusher seed does not match its JWT")
	}
	ttl := time.Until(time.Unix(uc.Expires, 0))
	if uc.Issuer != sysPub || uc.IssuerAccount != "" || !slices.Equal(uc.Pub.Allow, jwt.StringList{"$SYS.REQ.CLAIMS.UPDATE"}) ||
		!slices.Equal(uc.Sub.Allow, jwt.StringList{"_INBOX.>"}) || len(uc.Pub.Deny)+len(uc.Sub.Deny) > 0 || ttl <= 0 || ttl > 2*time.Minute {
		t.Errorf("pusher issuer %s issuer_account %q pub %v sub %v ttl %v; want SYS, none, exactly the update subject and _INBOX.>, 0 < ttl <= 2m",
			uc.Issuer, uc.IssuerAccount, uc.Pub, uc.Sub, ttl)
	}

	const app = "AAPP"
	for _, row := range []struct {
		reply, inErr string
	}{
		{`{"server":{},"data":{"account":"AAPP","code":200,"message":"jwt updated"}}`, ""},
		{`{"error":{"account":"AAPP","code":500,"description":"jwt validation failed - bad"}}`, "jwt validation failed - bad"},
		{`{}`, "no data"},
		{`{"data":{"account":"AOTHER","code":200}}`, "want code 200 for APP"},
		{`not json`, "not JSON"},
	} {
		err := parsePushReply([]byte(row.reply), app)
		if (row.inErr == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), row.inErr)) {
			t.Errorf("parsePushReply(%s): %v; want error containing %q", row.reply, err, row.inErr)
		}
	}
}
