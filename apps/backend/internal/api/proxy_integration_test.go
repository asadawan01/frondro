//go:build integration

package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/demand"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// T35 — the Done-when clause's last words, on the wire: two subscribes to the same logs: channel
// against an in-process nats-server with a stub agent produce exactly one StartLogStream. The
// second acquire is a reference count, not a second RPC, which is the whole reason three browsers
// on one container open one Docker stream (spec MVP-M3-B10 AC1; MVP-M3-B09 D10). One process,
// loopback only: no compose, no Docker.
func TestSubscribeSendsExactlyOneStartLogStreamOnTheWire(t *testing.T) {
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatalf("nats-server options: %v", err)
	}
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats-server did not start")
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })

	host, cid := proxyHost, strings.Repeat("a1", 32)
	starts, renews, stops := stubAgent(t, s, host)

	client, err := natsclient.Connect(context.Background(), natsclient.Options{
		URLs: []string{s.ClientURL()}, RequesterID: "backend-b10-integration",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = client.Close(ctx)
	})
	requests, err := natsclient.NewRequests(client, natsclient.RequestsConfig{
		Timeout: 5 * time.Second, NoResponderTotal: metrics.NewBackend().NATSNoResponderTotal,
		Rejections: admission.NewRejections(admission.RejectionsConfig{}),
		RequestID:  RequestIDFromContext, Logger: logging.New(&strings.Builder{}, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewRequests: %v", err)
	}
	manager, err := demand.New(demand.Config{
		Control: requests, RenewInterval: 20 * time.Second, LeaseDuration: 45 * time.Second,
		EntryTTL: 150 * time.Second, MaxEntries: 1024, MaxEntriesPerHost: 256,
	})
	if err != nil {
		t.Fatalf("demand.New: %v", err)
	}

	deps := Deps{
		Logger: logging.New(&strings.Builder{}, slog.LevelDebug), Metrics: http.NotFoundHandler(),
		Authorizer: &fakeAuthorizer{allow: true}, Demand: manager, CentrifugoProxySecret: proxySecretValue,
		Hosts: hosts.NewRegistry(&countingHosts{}), // without it both hooks answer 503 (spec L1-M1-B03 D3)
	}
	h := newHandler(deps, nil)
	secret := proxySecretValue

	for i := range 2 {
		res, body := postHook(h, http.MethodPost, &secret, hookBody(proxyUser, centrifugo.LogsChannel(host, cid)), nil)
		if res.StatusCode != http.StatusOK || !strings.Contains(body, "expire_at") {
			t.Fatalf("subscribe %d: %d %s, want 200 with an expire_at", i+1, res.StatusCode, body)
		}
	}
	if starts.Load() != 1 || renews.Load() != 0 || stops.Load() != 0 {
		t.Errorf("the agent saw %d start, %d renew and %d stop requests; want exactly one start",
			starts.Load(), renews.Load(), stops.Load())
	}
}

// stubAgent answers the three log stream-control RPCs for host and counts each, so what reached
// the wire is what is asserted, not what a fake was asked.
func stubAgent(t *testing.T, s *server.Server, host string) (starts, renews, stops *atomic.Int32) {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatalf("stub agent connect: %v", err)
	}
	t.Cleanup(nc.Close)
	starts, renews, stops = &atomic.Int32{}, &atomic.Int32{}, &atomic.Int32{}
	reply, err := proto.Marshal(&messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: "gen-1"})
	if err != nil {
		t.Fatalf("marshalling the reply: %v", err)
	}
	for _, row := range []struct {
		build func(string) (string, error)
		count *atomic.Int32
	}{
		{subjects.AgentRPCLogsStart, starts},
		{subjects.AgentRPCLogsRenew, renews},
		{subjects.AgentRPCLogsStop, stops},
	} {
		subject, err := row.build(host)
		if err != nil {
			t.Fatalf("subject: %v", err)
		}
		count := row.count
		if _, err := nc.Subscribe(subject, func(m *nats.Msg) {
			count.Add(1)
			_ = m.Respond(reply)
		}); err != nil {
			t.Fatalf("subscribe %s: %v", subject, err)
		}
	}
	if err := nc.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("stub agent flush: %v", err)
	}
	return starts, renews, stops
}

// T46 — case 11: the refresh half on the wire. A subscribe followed by a refresh against an
// in-process nats-server and a stub agent sends exactly one StartLogStream and nothing else: the
// renewal that keeps the demand entry alive is local state, not a second RPC, and the agent's
// own lease is renewed by the demand loop on its own timer (spec MVP-M3-B11 AC1, AC4;
// MVP_DESIGN.md §2 invariant 6 — Core NATS request/reply only, no JetStream on this path).
func TestSubRefreshRenewsOverNATS(t *testing.T) {
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatalf("nats-server options: %v", err)
	}
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats-server did not start")
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })

	host, cid := proxyHost, strings.Repeat("b2", 32)
	starts, renews, stops := stubAgent(t, s, host)

	client, err := natsclient.Connect(context.Background(), natsclient.Options{
		URLs: []string{s.ClientURL()}, RequesterID: "backend-b11-integration",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = client.Close(ctx)
	})
	requests, err := natsclient.NewRequests(client, natsclient.RequestsConfig{
		Timeout: 5 * time.Second, NoResponderTotal: metrics.NewBackend().NATSNoResponderTotal,
		Rejections: admission.NewRejections(admission.RejectionsConfig{}),
		RequestID:  RequestIDFromContext, Logger: logging.New(&strings.Builder{}, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewRequests: %v", err)
	}
	manager, err := demand.New(demand.Config{
		Control: requests, RenewInterval: 20 * time.Second, LeaseDuration: 45 * time.Second,
		EntryTTL: 150 * time.Second, MaxEntries: 1024, MaxEntriesPerHost: 256,
	})
	if err != nil {
		t.Fatalf("demand.New: %v", err)
	}

	deps := Deps{
		Logger: logging.New(&strings.Builder{}, slog.LevelDebug), Metrics: http.NotFoundHandler(),
		Authorizer: &fakeAuthorizer{allow: true}, Demand: manager, CentrifugoProxySecret: proxySecretValue,
		Hosts: hosts.NewRegistry(&countingHosts{}), // without it both hooks answer 503 (spec L1-M1-B03 D3)
	}
	h := newHandler(deps, nil)
	secret := proxySecretValue
	body := hookBody(proxyUser, centrifugo.LogsChannel(host, cid))

	before := time.Now()
	if res, got := postHookTo(h, http.MethodPost, proxyPath, &secret, body, nil); res.StatusCode != http.StatusOK {
		t.Fatalf("subscribe: %d %s, want 200", res.StatusCode, got)
	}
	res, got := postHookTo(h, http.MethodPost, refreshPath, &secret, body, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("refresh: %d %s, want 200", res.StatusCode, got)
	}
	var reply struct {
		Result *struct {
			ExpireAt *int64 `json:"expire_at"`
			Expired  *bool  `json:"expired"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(got), &reply); err != nil {
		t.Fatalf("decoding %q: %v", got, err)
	}
	if reply.Result == nil || reply.Result.ExpireAt == nil || reply.Result.Expired != nil {
		t.Fatalf("refresh body %s, want a result carrying expire_at and nothing else", got)
	}
	if at := *reply.Result.ExpireAt; at <= before.Unix() || at > before.Add(defaultSubscriptionTTL+time.Second).Unix() {
		t.Errorf("expire_at %d, want the TTL advanced to just after %d", at, before.Unix())
	}
	if starts.Load() != 1 || renews.Load() != 0 || stops.Load() != 0 {
		t.Errorf("the agent saw %d start, %d renew and %d stop requests; want exactly one start: a "+
			"refresh renews the demand entry, it does not re-start the stream",
			starts.Load(), renews.Load(), stops.Load())
	}
}
