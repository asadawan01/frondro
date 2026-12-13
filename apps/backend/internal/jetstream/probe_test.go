package jetstream

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Cases run an in-process JetStream nats-server in operator mode with the backend's JetStream
// grants (deploy/nats/permissions.json users.backend), an unrestricted admin and a user with no
// $JS.API grant, each a run-time .creds (spec D18; spec L1-M1-X04 D8).
const (
	backendUser  = "backend"
	adminUser    = "admin"
	deniedUser   = "denied"
	dedupeWindow = 2 * time.Minute // deploy/nats/streams/OBS_LOGS.json duplicate_window
)

// authServer is a running in-process server and the .creds of the identities it trusts.
type authServer struct {
	*server.Server
	creds map[string]string
}

// backendGrants mirrors the JetStream half of users.backend in deploy/nats/permissions.json
// exactly, assembled from the names.go constants: stream INFO, and per durable CREATE, INFO, MSG.NEXT and $JS.ACK. There
// is no six-token CONSUMER.CREATE with a filter token, which is why the consumer config must
// leave FilterSubject empty (spec MVP-M2-B05 D5).
func backendGrants() []string {
	grants := []string{"$JS.API.INFO", "$JS.API.STREAM.INFO." + StreamLogs, "$JS.API.STREAM.INFO." + StreamEvents}
	for _, tg := range DefaultTargets() {
		grants = append(grants,
			"$JS.API.CONSUMER.CREATE."+tg.Stream+"."+tg.Consumer,
			"$JS.API.CONSUMER.INFO."+tg.Stream+"."+tg.Consumer,
			"$JS.API.CONSUMER.MSG.NEXT."+tg.Stream+"."+tg.Consumer,
			"$JS.ACK."+tg.Stream+"."+tg.Consumer+".>")
	}
	return grants
}

func startJetStream(t *testing.T, jetStream bool) *authServer {
	t.Helper()
	inbox := []string{natsclient.InboxPrefix + ".>"}
	op := natstest.NewOperator(t)
	creds := map[string]string{
		backendUser: op.Creds(t, backendUser, &natsgrants.Grants{Publish: backendGrants(), Subscribe: inbox}),
		deniedUser:  op.Creds(t, deniedUser, &natsgrants.Grants{Publish: []string{subjects.TelemetryStatsAll}, Subscribe: inbox}),
		adminUser:   op.Creds(t, adminUser, nil),
	}
	o := &server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: jetStream, StoreDir: t.TempDir()}
	op.Configure(o)
	s, err := server.NewServer(o)
	if err != nil {
		t.Fatalf("nats-server options: %v", err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() }) // before TempDir removal (G3)
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server did not start")
	}
	return &authServer{Server: s, creds: creds}
}

// admin returns an unrestricted JetStream handle that creates streams and durables.
func admin(t *testing.T, s *authServer) natsjs.JetStream {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds[adminUser]))
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatalf("admin jetstream: %v", err)
	}
	return js
}

func createStream(t *testing.T, js natsjs.JetStream, name string, filters ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, natsjs.StreamConfig{
		Name: name, Subjects: filters, MaxBytes: 1 << 20, Duplicates: dedupeWindow,
	}); err != nil {
		t.Fatalf("creating stream %s: %v", name, err)
	}
}

func prober(t *testing.T, s *authServer, user string, targets []Target) *Prober {
	t.Helper()
	c, err := natsclient.Connect(context.Background(), natsclient.Options{
		URLs: []string{s.ClientURL()}, CredsFile: s.creds[user], RequesterID: "backend-test",
	})
	if err != nil {
		t.Fatalf("natsclient.Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	for deadline := time.Now().Add(2 * time.Second); !c.Connected(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("natsclient did not connect")
		}
	}
	p, err := NewProber(c.Conn(), targets, nil)
	if err != nil {
		t.Fatalf("NewProber: %v", err)
	}
	return p
}

func probe(p *Prober, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return p.Probe(ctx)
}

// T3 — readiness means "answered under the backend grant": both streams exist and each durable's
// INFO is answered; a missing stream, disabled JetStream, a required absent durable or a denied
// request fails, and the denied one fails within its deadline (spec AC2, D1, G2).
func TestProbe(t *testing.T) {
	t.Run("ready_with_streams_and_answered_durables", func(t *testing.T) {
		s := startJetStream(t, true)
		js := admin(t, s)
		createStream(t, js, StreamLogs, subjects.TelemetryLogsAll)
		createStream(t, js, StreamEvents, subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll)

		// T13 — DefaultTargets requires backend-realtime-logs (MVP-M2-B05 D12) and, as of
		// MVP-M3-B13 D16, backend-realtime-events too: the process starts both consumers before
		// the listener, so either one missing means ready-for-a-backend-consuming-nothing.
		p := prober(t, s, backendUser, DefaultTargets())
		if err := probe(p, 2*time.Second); !errors.Is(err, natsjs.ErrConsumerNotFound) ||
			!strings.Contains(err.Error(), ConsumerLogs) {
			t.Errorf("Probe with no durables: %v, want ErrConsumerNotFound naming %s", err, ConsumerLogs)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := js.CreateOrUpdateConsumer(ctx, StreamLogs, natsjs.ConsumerConfig{
			Durable: ConsumerLogs, AckPolicy: natsjs.AckExplicitPolicy,
		}); err != nil {
			t.Fatalf("creating durable: %v", err)
		}
		if err := probe(p, 2*time.Second); !errors.Is(err, natsjs.ErrConsumerNotFound) ||
			!strings.Contains(err.Error(), ConsumerEvents) {
			t.Errorf("Probe with only the logs durable: %v, want ErrConsumerNotFound naming %s", err, ConsumerEvents)
		}
		if _, err := js.CreateOrUpdateConsumer(ctx, StreamEvents, natsjs.ConsumerConfig{
			Durable: ConsumerEvents, AckPolicy: natsjs.AckExplicitPolicy,
		}); err != nil {
			t.Fatalf("creating durable: %v", err)
		}
		if err := probe(p, 2*time.Second); err != nil {
			t.Fatalf("Probe with both durables present: %v", err)
		}

		// RequireConsumer stays false-able for a durable no target owns yet; the unrestricted
		// identity is used because the backend grant names only the two real durables.
		optional := prober(t, s, adminUser, []Target{
			{Stream: StreamEvents, Consumer: "backend-realtime-absent"},
		})
		if err := probe(optional, 2*time.Second); err != nil {
			t.Errorf("Probe with an optional absent durable: %v, want nil", err)
		}
	})

	t.Run("not_ready_when_stream_missing_disabled_or_denied", func(t *testing.T) {
		s := startJetStream(t, true)
		createStream(t, admin(t, s), StreamLogs, subjects.TelemetryLogsAll)
		err := probe(prober(t, s, backendUser, DefaultTargets()), 2*time.Second)
		if !errors.Is(err, natsjs.ErrStreamNotFound) || !strings.Contains(err.Error(), StreamEvents) {
			t.Errorf("only %s exists: %v, want ErrStreamNotFound naming %s", StreamLogs, err, StreamEvents)
		}

		noJS := startJetStream(t, false)
		if err := probe(prober(t, noJS, backendUser, DefaultTargets()), 2*time.Second); !errors.Is(err, natsjs.ErrJetStreamNotEnabled) {
			t.Errorf("JetStream disabled: %v, want ErrJetStreamNotEnabled", err)
		}

		start := time.Now()
		if err := probe(prober(t, s, deniedUser, DefaultTargets()), 300*time.Millisecond); err == nil ||
			time.Since(start) > 800*time.Millisecond {
			t.Errorf("denied $JS.API: error %v after %v, want an error within 800ms", err, time.Since(start))
		}
	})
}
