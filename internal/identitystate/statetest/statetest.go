// Package statetest makes an install's identity state from throwaway keys at run time and starts a real NATS
// server from it, as the nats service starts from the server include (spec L2-M5-B11 D35). Import it only
// from *_test.go files. It carries no tests of its own: the tests that import it exercise it.
package statetest

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/conf"
	"github.com/nats-io/nats-server/v2/server"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
)

// Grants are built in code, so a compiled test binary needs no repository file. AgentSubject is what an
// agent of the host may publish on.
func Grants() natsgrants.File {
	return natsgrants.File{
		AgentTemplate: natsgrants.Grants{Publish: []string{"test.up." + natsgrants.HostTag}, Subscribe: []string{"test.down." + natsgrants.HostTag}},
		Users:         map[string]natsgrants.Grants{"backend": {Publish: []string{"test.down.*"}, Subscribe: []string{"test.up.*"}}},
	}
}

// New is a state directory as hostctl init and one hostctl add per host leave it: the operator, the issuer's
// files, the user backend, the include, and a .creds and a registry entry for each host. The files that only
// other services read are left out.
func New(t testing.TB, hosts ...string) (state string) {
	t.Helper()
	return NewWith(t, Grants(), hosts...)
}

// NewWith is New with other grants, such as those of deploy/nats/permissions.json.
func NewWith(t testing.TB, grants natsgrants.File, hosts ...string) (state string) {
	t.Helper()
	fatal := func(what string, err error) {
		if err != nil {
			t.Helper()
			t.Fatalf("statetest: %s: %v", what, err)
		}
	}
	state = t.TempDir()
	o, err := identitystate.NewOperator(grants, jwt.JetStreamLimits{DiskStorage: 1 << 20})
	fatal("operator", err)
	users, err := o.PlanUsers(state, grants)
	fatal("users", err)
	issuer, err := o.PlanIssuer(state, true)
	fatal("issuer", err)
	s, err := identitystate.Begin(context.Background(), state, identitystate.Host, identitystate.DefaultLimit)
	fatal("lock", err)
	defer func() { fatal("unlock", s.End()) }()
	for _, dir := range []string{identitystate.OperatorDir, identitystate.SharedDir, identitystate.CredsDir, identitystate.IssuerDir, identitystate.NATSDir} {
		fatal(dir, s.EnsureDir(dir, identitystate.DirMode))
	}
	fatal("signing key", s.WriteSigningKey(issuer))
	fatal("operator files", s.WriteOperator(o))
	fatal("system user", s.WriteSystemUser(issuer))
	for _, u := range users {
		fatal(u.Name, s.Write(identitystate.CredsDir+"/"+u.Name+".creds", u.Creds, identitystate.PublicMode))
	}
	fatal("include", s.WriteInclude(o))
	reg := identitystate.Registry{Comment: "made by statetest", Users: []json.RawMessage{json.RawMessage(`{"username": "admin"}`)}}
	for _, hostID := range hosts {
		creds, err := o.MintAgent(hostID)
		fatal(hostID, err)
		_, err = s.SaveCreds(o, hostID, creds)
		fatal(hostID, err)
		reg.Hosts = append(reg.Hosts, identitystate.RegistryHost{HostID: hostID, Name: "Name of " + hostID})
	}
	if len(hosts) > 0 {
		fatal("registry", s.SaveRegistry(reg))
	}
	return state
}

// Options change what Serve starts.
type Options struct {
	PKI natstest.PKI // required: Serve only speaks TLS
	// WithoutSigningKey starts a server that does not trust the operator signing key, as one does that
	// started before init listed it.
	WithoutSigningKey bool
	// JetStream gives the server JetStream with the nats service's file limit, and a store that Recreate and
	// Restart keep. The state must size APP for the streams, as hostctl init does and New does not.
	JetStream bool
}

// maxFileStore is max_file_store of deploy/nats/nats-server.conf. Without it the server takes its limit from the
// disk, and may refuse the account.
const maxFileStore = 3 << 30

// Server is a running server and what a restart of it keeps.
type Server struct {
	*server.Server
	URL string // tls://127.0.0.1:<port>

	opts     Options
	operator *jwt.OperatorClaims
	system   string
	dir      string // the resolver's directory, the nats service's volume
	store    string // JetStream's directory on the same volume; empty without it
}

// Serve starts a server from the state's include, as recreating the nats service does: TLS, operator mode,
// and a full directory resolver (production's type), the only kind that answers $SYS.REQ.CLAIMS.UPDATE. The
// include is read with the server's own parser.
func Serve(t testing.TB, state string, opts Options) *Server {
	t.Helper()
	return serve(t, state, opts, t.TempDir(), "")
}

// Recreate stops the server and starts one from the include as it is now, on the same volume, as make down and
// make up do.
func (s *Server) Recreate(t testing.TB, state string, opts Options) *Server {
	t.Helper()
	s.stop()
	return serve(t, state, opts, s.dir, s.store)
}

// Restart stops the server and starts it again with nothing but what it had stored itself.
func (s *Server) Restart(t testing.TB) *Server {
	t.Helper()
	s.stop()
	next := &Server{opts: s.opts, operator: s.operator, system: s.system, dir: s.dir, store: s.store}
	next.start(t, nil)
	return next
}

// StoredJWT is the JWT of account that the resolver has on disk.
func (s *Server) StoredJWT(t testing.TB, account string) string {
	t.Helper()
	token, err := s.AccountResolver().Fetch(account)
	if err != nil {
		t.Fatalf("statetest: the stored JWT of %s: %v", account, err)
	}
	return token
}

func (s *Server) stop() {
	s.Shutdown()
	s.WaitForShutdown()
}

func serve(t testing.TB, state string, opts Options, dir, store string) *Server {
	t.Helper()
	text, ok, err := identitystate.ReadFile(identitystate.Path(state, identitystate.IncludeRel), identitystate.IncludeRel)
	if err != nil || !ok {
		t.Fatalf("statetest: the include: there %v, %v", ok, err)
	}
	inc, err := conf.Parse(string(text))
	if err != nil {
		t.Fatalf("statetest: the include: %v", err)
	}
	op, err := jwt.DecodeOperatorClaims(fmt.Sprint(inc["operator"]))
	if err != nil {
		t.Fatalf("statetest: the include's operator: %v", err)
	}
	preload, ok := inc["resolver_preload"].(map[string]any)
	if !ok {
		t.Fatal("statetest: the include has no resolver_preload")
	}
	if opts.WithoutSigningKey {
		op.SigningKeys = nil
	}
	s := &Server{opts: opts, operator: op, system: fmt.Sprint(inc["system_account"]), dir: dir, store: store}
	s.start(t, preload)
	return s
}

func (s *Server) start(t testing.TB, preload map[string]any) {
	t.Helper()
	resolver, err := server.NewDirAccResolver(s.dir, 0, 2*time.Minute, server.NoDelete)
	if err != nil {
		t.Fatalf("statetest: the resolver: %v", err)
	}
	for pub, token := range preload {
		if err := resolver.Store(pub, fmt.Sprint(token)); err != nil {
			t.Fatalf("statetest: preloading %s: %v", pub, err)
		}
	}
	o := natstest.Options(t)
	o.JetStream = s.opts.JetStream // off by default: a stream needs APP's limits; the account rules do not
	if s.opts.JetStream {
		if s.store == "" {
			s.store = o.StoreDir
		}
		o.StoreDir, o.JetStreamMaxStore = s.store, maxFileStore
	}
	natstest.RequireTLS(t, o, s.opts.PKI)
	claims := *s.operator
	claims.SigningKeys = slices.Clone(s.operator.SigningKeys)
	o.TrustedOperators, o.SystemAccount, o.AccountResolver = []*jwt.OperatorClaims{&claims}, s.system, resolver
	s.Server = natstest.Start(t, o)
	s.URL = natstest.URL(s.Server, "tls")
}
