package server

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/identitystate/statetest"
	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/logging"
)

const testSecret = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff" //nolint:gosec // G101: made up for the tests

// syncBuffer collects the log lines of every service of a test.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// fixture is one install: its state directory, and its NATS server when serve was called.
type fixture struct {
	t         *testing.T
	state     string
	agentSeed string // the one file of operator/ that the issuer mounts, outside the state root
	pki       natstest.PKI
	nats      *statetest.Server
	url       string
	backend   *nats.Conn
	logs      *syncBuffer
}

func newFixture(t *testing.T, hosts ...string) *fixture {
	t.Helper()
	f := &fixture{t: t, state: statetest.New(t, hosts...), agentSeed: filepath.Join(t.TempDir(), "agent-signer.nk"), logs: &syncBuffer{},
		url: "tls://127.0.0.1:1"}
	f.write(f.agentSeed, f.read("operator/agent-signer.nk"))
	return f
}

func (f *fixture) at(rel string) string { return filepath.Join(f.state, filepath.FromSlash(rel)) }

func (f *fixture) read(rel string) []byte {
	f.t.Helper()
	b, err := os.ReadFile(f.at(rel))
	if err != nil {
		f.t.Fatal(err)
	}
	return b
}

func (f *fixture) write(path string, content []byte) {
	f.t.Helper()
	if err := os.WriteFile(path, content, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

// serve starts the NATS server from the include, and the backend's connection, which loads APP there.
func (f *fixture) serve(opts statetest.Options) *fixture {
	f.t.Helper()
	f.pki = natstest.NewPKI(f.t)
	opts.PKI = f.pki
	f.use(statetest.Serve(f.t, f.state, opts))
	f.connectBackend()
	return f
}

func (f *fixture) use(s *statetest.Server) { f.nats, f.url = s, s.URL }

func (f *fixture) connectBackend() {
	f.t.Helper()
	nc, err := nats.Connect(f.url, nats.UserCredentialBytes(f.read("creds/backend.creds")), nats.RootCAs(f.pki.CAFile))
	if err != nil {
		f.t.Fatalf("the backend does not connect: %v", err)
	}
	f.t.Cleanup(nc.Close)
	f.backend = nc
}

// recreate starts the server from the include as it is now, as make down and make up do.
func (f *fixture) recreate() {
	f.t.Helper()
	f.use(f.nats.Recreate(f.t, f.state, statetest.Options{PKI: f.pki}))
	f.connectBackend()
}

// service is a fresh issuer process on the state.
func (f *fixture) service() *Service {
	f.t.Helper()
	target, err := identitystate.NewPushTarget(f.url, f.pki.CAFile)
	if err != nil {
		f.t.Fatal(err)
	}
	secret, err := issuer.NewSecret(testSecret)
	if err != nil {
		f.t.Fatal(err)
	}
	return New(Config{StateDir: f.state, OperatorSigningKeyFile: f.at("issuer/operator-signing.nk"), AgentSigningKeyFile: f.agentSeed,
		SystemCredsFile: f.at("issuer/system.creds"), Target: target, TokenTTL: time.Hour, Secret: secret, Log: logging.New(f.logs, slog.LevelDebug)})
}

// client is the backend's client of s, through its real handler.
func (f *fixture) client(s *Service) *issuer.Client {
	f.t.Helper()
	srv := httptest.NewServer(s.Handler())
	f.t.Cleanup(srv.Close)
	c, err := issuer.New(srv.URL, s.cfg.Secret)
	if err != nil {
		f.t.Fatal(err)
	}
	return c
}

// withState runs change under the lock, on hostctl's side, with all its keys.
func (f *fixture) withState(change func(s *identitystate.Session, o *identitystate.Operator) error) {
	f.t.Helper()
	s, err := identitystate.Begin(context.Background(), f.state, identitystate.Host, 10*time.Second)
	if err != nil {
		f.t.Fatal(err)
	}
	o, _, err := identitystate.Load(f.state)
	if err == nil {
		err = change(s, o)
	}
	if err := errors.Join(err, s.End()); err != nil {
		f.t.Fatal(err)
	}
}

// identity is one key pair and, once central signed for it, its .creds.
type identity struct {
	kp    nkeys.KeyPair
	pub   string
	creds []byte
}

func newIdentity(t *testing.T) *identity {
	t.Helper()
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	return &identity{kp: kp, pub: pub}
}

func (i *identity) seed(t *testing.T) string {
	t.Helper()
	seed, err := i.kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	return string(seed)
}

// bundled is the identity in a host's .creds.
func (f *fixture) bundled(hostID string) *identity {
	f.t.Helper()
	creds := f.read("creds/agent-" + hostID + ".creds")
	kp, err := jwt.ParseDecoratedUserNKey(creds)
	if err != nil {
		f.t.Fatal(err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		f.t.Fatal(err)
	}
	return &identity{kp: kp, pub: pub, creds: creds}
}

// redeem exchanges token for an identity with a key made here.
func (f *fixture) redeem(c *issuer.Client, token issuer.Token) (*identity, error) {
	f.t.Helper()
	i := newIdentity(f.t)
	out, err := c.Redeem(context.Background(), token.Reveal(), i.pub)
	if err != nil {
		return i, err
	}
	i.creds, err = jwt.FormatUserConfig(out.JWT, []byte(i.seed(f.t)))
	return i, err
}

func (f *fixture) mustRedeem(c *issuer.Client, token issuer.Token) *identity {
	f.t.Helper()
	i, err := f.redeem(c, token)
	if err != nil {
		f.t.Fatalf("redeem: %v", err)
	}
	return i
}

// rotateToOwnKey takes hostID to a waiting rotation and returns the new identity.
func (f *fixture) rotateToOwnKey(c *issuer.Client, hostID string) *identity {
	f.t.Helper()
	issued, err := c.IssueToken(context.Background(), hostID, false)
	if err != nil {
		f.t.Fatal(err)
	}
	return f.mustRedeem(c, issued.Token)
}

// agent is a live connection that never reconnects: closed fires when it ends, revoked when the server said why.
type agent struct {
	*nats.Conn
	closed, revoked chan struct{}
}

func (f *fixture) dial(i *identity) (*agent, error) {
	a := &agent{closed: make(chan struct{}), revoked: make(chan struct{})}
	var once sync.Once
	nc, err := nats.Connect(f.url, nats.UserCredentialBytes(i.creds), nats.RootCAs(f.pki.CAFile), nats.NoReconnect(),
		nats.ClosedHandler(func(*nats.Conn) { close(a.closed) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrAuthRevoked) {
				once.Do(func() { close(a.revoked) })
			}
		}))
	if err != nil {
		return nil, err
	}
	f.t.Cleanup(nc.Close)
	a.Conn = nc
	return a, nil
}

func (f *fixture) mustDial(who string, i *identity) *agent {
	f.t.Helper()
	a, err := f.dial(i)
	if err != nil {
		f.t.Fatalf("%s does not connect: %v", who, err)
	}
	return a
}

// connects says whether the server accepts i now.
func (f *fixture) connects(i *identity) bool {
	f.t.Helper()
	a, err := f.dial(i)
	if err == nil {
		a.Close()
		return true
	}
	if !errors.Is(err, nats.ErrAuthorization) && !errors.Is(err, nats.ErrAuthRevoked) {
		f.t.Errorf("connecting: %v; want it accepted or an authorization violation", err)
	}
	return false
}

func (f *fixture) expectConnects(who string, i *identity, want bool) {
	f.t.Helper()
	if got := f.connects(i); got != want {
		f.t.Errorf("%s: accepted %v; want %v", who, got, want)
	}
}

// expectRevoked requires a closed for its revocation within 5 s of start.
func expectRevoked(t *testing.T, who string, a *agent, start time.Time) {
	t.Helper()
	select {
	case <-a.closed:
	case <-time.After(time.Until(start.Add(5 * time.Second))):
		t.Fatalf("%s is still connected 5 s after the call", who)
	}
	select {
	case <-a.revoked:
	case <-time.After(time.Second):
		t.Errorf("%s closed, but not as revoked", who)
	}
}

// expectCode requires err to be the issuer's refusal code, and returns it.
func expectCode(t *testing.T, what string, err error, code issuer.Code) *issuer.Error {
	t.Helper()
	var got *issuer.Error
	if !errors.As(err, &got) || got.Code != code {
		t.Fatalf("%s: %v; want the code %s", what, err, code)
	}
	return got
}

// hostNow is hostID as List describes it, or nil.
func hostNow(t *testing.T, c *issuer.Client, hostID string) *issuer.Host {
	t.Helper()
	list, err := c.List(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if i := slices.IndexFunc(list.Hosts, func(h issuer.Host) bool { return h.HostID == hostID }); i >= 0 {
		return &list.Hosts[i]
	}
	return nil
}

func expectHost(t *testing.T, c *issuer.Client, hostID string, state issuer.State, actions ...issuer.Action) *issuer.Host {
	t.Helper()
	h := hostNow(t, c, hostID)
	if h == nil || h.State != state || len(actions) > 0 && !slices.Equal(h.Actions, actions) {
		t.Fatalf("host %s: %+v; want %s with the actions %v", hostID, h, state, actions)
	}
	return h
}

// files maps every file of the state to its bytes, without the lock's own two.
func (f *fixture) files() map[string]string {
	f.t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(f.state, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".lock") {
			return err
		}
		rel, err := filepath.Rel(f.state, p)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = string(f.read(filepath.ToSlash(rel)))
		return nil
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return out
}

// expectUnchanged runs do and requires that no file of the state changed.
func (f *fixture) expectUnchanged(what string, do func()) {
	f.t.Helper()
	before := f.files()
	do()
	if after := f.files(); !maps.Equal(before, after) {
		f.t.Errorf("%s changed the state: files %q, before %q", what, slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
	}
}

// recordKeys are the public keys that shared/ holds a record of.
func (f *fixture) recordKeys() map[string]string {
	f.t.Helper()
	out := map[string]string{}
	for rel, content := range f.files() {
		if strings.HasPrefix(rel, "shared/") && strings.Count(rel, "/") == 2 {
			uc, err := jwt.DecodeUserClaims(strings.TrimSpace(content))
			if err != nil {
				f.t.Fatalf("%s: %v", rel, err)
			}
			out[uc.Subject] = rel
		}
	}
	return out
}
