//go:build integration

package natsclient

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/metrics"
)

// T13 — against the live compose NATS (`make up`), the agent identity heartbeats as host_01
// and is refused as host_02 (AC1, AC4), over TLS with the dev CA (L1-M1-X03) and the
// agent-host_01 .creds make up minted (L1-M1-X04). A skip when 127.0.0.1:4222 is down is blocked.
func TestAgentIdentityLive(t *testing.T) {
	creds := natstest.LiveCreds(t, "agent-host_01")
	conn, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second)
	if err != nil {
		t.Skipf("blocked: stack not running — make up first (%v)", err)
	}
	_ = conn.Close()

	rows := []struct {
		host   string
		want   error
		within time.Duration
	}{
		{"host_01", nil, time.Second},
		{"host_02", nats.ErrPermissionViolation, 2 * time.Second},
	}
	for _, r := range rows {
		t.Run(r.host, func(t *testing.T) {
			c := connectAgent(t, natstest.LiveURL, r.host, creds, nil, liveTLS(t))
			eventually(t, 5*time.Second, "Connected()", c.Connected)
			newTestHeartbeat(t, c, r.host, time.Second, nil).beat()
			if err := c.nc.FlushTimeout(2 * time.Second); err != nil {
				t.Fatalf("flush: %v", err)
			}
			select {
			case err := <-c.Fatal():
				if r.want == nil || !errors.Is(err, r.want) {
					t.Errorf("fatal error %v, want %v", err, r.want)
				}
			case <-time.After(r.within):
				if r.want != nil {
					t.Errorf("no fatal error within %v, want %v", r.within, r.want)
				} else if !c.Connected() {
					t.Error("agent identity disconnected after its own heartbeat")
				}
			}
		})
	}
}

// L1-M1-P01 T9–T10 — against the live compose NATS, the agent's JetStream publishes on both
// streams are acked through its _INBOX_agent.<host_id> inbox: the minted grant and the client
// prefix agree on the running server (spec L1-M1-P01 D12). Run `make up` first; a skip is
// blocked, not evidence.
func TestAgentJetStreamAckLive(t *testing.T) {
	creds := natstest.LiveCreds(t, "agent-host_01")
	conn, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second)
	if err != nil {
		t.Skipf("blocked: stack not running — make down && make up first (%v)", err)
	}
	_ = conn.Close()

	c := connectAgent(t, natstest.LiveURL, testHost, creds, nil, liveTLS(t))
	eventually(t, 5*time.Second, "Connected()", c.Connected)
	if inbox, want := c.nc.NewRespInbox(), strings.TrimSuffix(inboxGrant(t, testHost), ">"); !strings.HasPrefix(inbox, want) {
		t.Fatalf("reply inbox %q, want prefix %s", inbox, want)
	}
	id := "p01-live-" + strconv.FormatInt(time.Now().UnixNano(), 36) // unique, so dedupe cannot mask a run
	// A denied inbox subscribe surfaces asynchronously on Fatal, not on the publish.
	noFatal := func(t *testing.T) {
		t.Helper()
		select {
		case err := <-c.Fatal():
			t.Fatalf("fatal after the publish: %v", err)
		case <-time.After(500 * time.Millisecond):
		}
	}

	t.Run("obs_logs", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		m := metrics.NewAgent()
		p, err := NewLogPublisher(c, LogPublisherConfig{
			HostID: testHost, ContainerID: testContainer, StreamGeneration: "gen-01", Metrics: m, PublishTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewLogPublisher: %v", err)
		}
		// LogPublisher swallows a transport failure into its counter, so nil alone is not an ack.
		if err := p.Publish(ctx, batch(id, 1, 16)); err != nil || m.JetStreamPublishErrorsTotal.Value() != 0 {
			t.Fatalf("Publish = %v with %d publish errors; want nil and 0 (acked)", err, m.JetStreamPublishErrorsTotal.Value())
		}
		noFatal(t)
	})

	t.Run("obs_events", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		p, _ := newStatusPublisher(t, c, 5*time.Second, &syncBuffer{})
		if err := p.Publish(ctx, warningStatus(id, 1, 0, 0)); err != nil {
			t.Fatalf("Publish = %v, want nil (acked)", err)
		}
		noFatal(t)
	})
}

// liveTLS points Options at the stack's TLS listener, verified against the dev CA (L1-M1-X03).
func liveTLS(t *testing.T) func(*Options) {
	ca := natstest.LiveCA(t)
	return func(o *Options) { o.TLSRequired, o.TLSCA = true, ca }
}
