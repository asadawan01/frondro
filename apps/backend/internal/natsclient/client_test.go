package natsclient

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Cases run an in-process nats-server on 127.0.0.1 in operator mode with the backend's grants
// (deploy/nats/permissions.json users.backend) at compose width, each identity a run-time .creds
// (spec L1-M1-X04 D8); no test touches the compose stack (spec D18). responder is
// unrestricted: it stands in for the agent (spec MVP-M1-B02 D10, D14).
const (
	backendUser     = "backend"
	responderUser   = "responder"
	rpcPublishGrant = "obs" + "." + "agent.*.rpc.>"
)

// identities is one in-process operator and the .creds it minted, by user name. A server
// restarted from the same identities keeps every .creds valid (spec L1-M1-X04 G7).
type identities struct {
	op    *natstest.Operator
	creds map[string]string
}

// authServer is a running in-process server and the identities it trusts.
type authServer struct {
	*server.Server
	ids *identities
}

// creds is user's .creds path on this server.
func (s *authServer) creds(user string) string { return s.ids.creds[user] }

// backendIDs mints the backend with its compose-width grants and an unrestricted responder.
func backendIDs(t *testing.T) *identities {
	t.Helper()
	op := natstest.NewOperator(t)
	return &identities{op: op, creds: map[string]string{
		backendUser: op.Creds(t, backendUser, &natsgrants.Grants{
			Publish:   []string{"$JS.API.INFO", "$JS.API.STREAM.INFO.OBS_LOGS", rpcPublishGrant},
			Subscribe: []string{subjects.TelemetryStatsAll, subjects.AgentHeartbeatAll, InboxPrefix + ".>"},
		}),
		responderUser: op.Creds(t, responderUser, nil),
	}}
}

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

// startServer runs nats-server on 127.0.0.1:port (-1 = random) trusting ids (nil mints
// backendIDs), retrying a same-port rebind for up to 5 s (Windows).
func startServer(t *testing.T, ids *identities, port int) *authServer {
	t.Helper()
	if ids == nil {
		ids = backendIDs(t)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		o := &server.Options{Host: "127.0.0.1", Port: port, NoLog: true, NoSigs: true}
		ids.op.Configure(o)
		s, err := server.NewServer(o)
		if err != nil {
			t.Fatalf("nats-server options: %v", err)
		}
		go s.Start()
		if s.ReadyForConnections(2 * time.Second) {
			t.Cleanup(s.Shutdown)
			return &authServer{Server: s, ids: ids}
		}
		s.Shutdown()
		if time.Now().After(deadline) {
			t.Fatalf("nats-server did not start on port %d", port)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(within); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not true within %v", what, within)
		}
	}
}

func assertNoFatal(t *testing.T, c *Client, within time.Duration, when string) {
	t.Helper()
	select {
	case err := <-c.Fatal():
		t.Fatalf("%s: unexpected fatal error %v", when, err)
	case <-time.After(within):
	}
}

// T2 — a permissions violation and a NATS outage never reach Fatal, the connection recovers
// after a restart, and requester_id is fixed for the client's life (spec AC4, D10, D11).
func TestClientFailureSemantics(t *testing.T) {
	logs := &syncBuffer{}
	s := startServer(t, nil, -1)
	port := s.Addr().(*net.TCPAddr).Port
	id, err := NewRequesterID()
	if err != nil {
		t.Fatalf("NewRequesterID: %v", err)
	}
	c, err := Connect(context.Background(), Options{
		URLs: []string{s.ClientURL()}, CredsFile: s.creds(backendUser), RequesterID: id,
		Logger: logging.New(logs, slog.LevelDebug), ReconnectBase: 20 * time.Millisecond, ReconnectCap: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	eventually(t, 2*time.Second, "Connected()", c.Connected)
	if inbox := c.Conn().NewRespInbox(); !strings.HasPrefix(inbox, InboxPrefix+".") {
		t.Errorf("reply inbox %q, want prefix %s.", inbox, InboxPrefix)
	}

	denied, err := subjects.TelemetryLogs("host_01", strings.Repeat("0123456789abcdef", 4))
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	if err := c.nc.Publish(denied, []byte("x")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	eventually(t, 2*time.Second, "permissions violation logged", func() bool {
		return strings.Contains(logs.String(), `"level":"ERROR","msg":"nats permissions violation"`)
	})
	assertNoFatal(t, c, time.Second, "after a permissions violation")
	if !c.Connected() {
		t.Error("Connected() is false after a permissions violation")
	}

	s.Shutdown()
	eventually(t, 2*time.Second, "disconnected after Shutdown", func() bool { return !c.Connected() })
	assertNoFatal(t, c, 300*time.Millisecond, "during the outage")
	startServer(t, s.ids, port)
	eventually(t, 5*time.Second, "reconnected after restart", c.Connected)
	assertNoFatal(t, c, 0, "after the restart")

	if c.RequesterID() != id {
		t.Errorf("RequesterID() = %q after reconnect, want %q", c.RequesterID(), id)
	}
	other, err := NewRequesterID()
	if err != nil {
		t.Fatalf("NewRequesterID: %v", err)
	}
	format := regexp.MustCompile(`^backend-[0-9a-f]{32}$`)
	if other == id || !format.MatchString(id) || !format.MatchString(other) {
		t.Errorf("requester ids %q and %q, want two distinct matches of %s", id, other, format)
	}
}

// L1-M1-B01 T6-T7 — with TLS required, a .creds identity minted from the committed
// users.backend grants connects over verified TLS, and a wrong server name is fatal at once
// rather than retried quietly (spec L1-M1-B01 AC1, AC3, D5, D13). TestClientFailureSemantics
// is the control: an outage must still not be fatal.
func TestConnectTLS(t *testing.T) {
	pki, op, o := natstest.NewPKI(t), natstest.NewOperator(t), natstest.Options(t)
	op.Configure(o)
	natstest.RequireTLS(t, o, pki)
	srv := natstest.Start(t, o)
	f, err := natsgrants.Load("../../../../" + natsgrants.Path)
	if err != nil {
		t.Fatalf("loading the committed grants: %v", err)
	}
	g, ok := f.Users["backend"]
	if !ok {
		t.Fatal("permissions.json has no users.backend")
	}
	creds := op.Creds(t, "backend", &g)

	for _, r := range []struct {
		name, serverName string
		cause            error // nil = connects
	}{
		{"creds_tls_default_name", "", nil}, // the 127.0.0.1 IP SAN matches the URL host
		{"wrong_server_name", "wrong.invalid", nats.ErrTLS},
	} {
		t.Run(r.name, func(t *testing.T) {
			logs := &syncBuffer{}
			id, err := NewRequesterID()
			if err != nil {
				t.Fatalf("NewRequesterID: %v", err)
			}
			c, err := Connect(context.Background(), Options{
				URLs: []string{natstest.URL(srv, "tls")}, CredsFile: creds, TLSCA: pki.CAFile,
				TLSRequired: true, TLSServerName: r.serverName, RequesterID: id, Logger: logging.New(logs, slog.LevelDebug),
				ReconnectBase: 20 * time.Millisecond, ReconnectCap: 100 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = c.Close(ctx)
			})
			if r.cause == nil {
				eventually(t, 5*time.Second, "Connected()", c.Connected)
				assertNoFatal(t, c, 100*time.Millisecond, "after a verified TLS connect")
				return
			}
			select {
			case err := <-c.Fatal():
				if !errors.Is(err, ErrTLSRefused) || !errors.Is(err, r.cause) {
					t.Errorf("fatal error %q, want errors.Is ErrTLSRefused and %v", err, r.cause)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("no fatal error within 5s, want ErrTLSRefused wrapping %v\n%s", r.cause, logs)
			}
			if text := logs.String(); c.Connected() || strings.Contains(text, `"msg":"nats connected"`) ||
				!strings.Contains(text, `"level":"ERROR","msg":"nats tls refused"`) {
				t.Errorf("want an Error \"nats tls refused\" line and never a connection\n%s", text)
			}
		})
	}
}
