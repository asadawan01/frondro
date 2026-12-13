//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/config"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// pubAttempt is one /api/publish the double received: the channel, the envelope's batchId and
// when it arrived.
type pubAttempt struct {
	channel, batchID string
	at               time.Time
}

// programmable is a Centrifugo server API double that answers each publish with HTTP 200 and the
// body reply(channel) — Centrifugo's own error shape (spec L1-M2-X07 §6.6, §7 F7) — and records
// every attempt.
type programmable struct {
	*httptest.Server
	mu       sync.Mutex
	attempts []pubAttempt
}

func programmableCentrifugo(t *testing.T, reply func(channel string) string) *programmable {
	t.Helper()
	p := &programmable{}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("X-API-Key") != apiKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/info":
			_, _ = io.WriteString(w, `{"result":{"nodes":[]}}`)
		case "/api/publish":
			at := time.Now()
			var body struct {
				Channel string `json:"channel"`
				Data    struct {
					BatchID string `json:"batchId"`
				} `json:"data"`
			}
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &body)
			p.mu.Lock()
			p.attempts = append(p.attempts, pubAttempt{channel: body.Channel, batchID: body.Data.BatchID, at: at})
			p.mu.Unlock()
			_, _ = io.WriteString(w, reply(body.Channel))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(p.Close)
	return p
}

// on returns the attempts on channel, in arrival order.
func (p *programmable) on(channel string) []pubAttempt {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []pubAttempt
	for _, a := range p.attempts {
		if a.channel == channel {
			out = append(out, a)
		}
	}
	return out
}

// deliveries groups attempts into JetStream deliveries: one delivery's Publish retries are
// 100–200 ms apart (centrifugo.DefaultPublishBackoff), deliveries at least NAK_DELAY apart.
func deliveries(attempts []pubAttempt) [][]pubAttempt {
	var out [][]pubAttempt
	for i, a := range attempts {
		if i == 0 || a.at.Sub(attempts[i-1].at) > time.Second {
			out = append(out, nil)
		}
		out[len(out)-1] = append(out[len(out)-1], a)
	}
	return out
}

// twoHostEnv is validEnv with host_02 registered beside host_01.
func twoHostEnv(t *testing.T, n *testNATS, centrifugoURL string) map[string]string {
	t.Helper()
	env := validEnv(t, n, centrifugoURL)
	doc := fmt.Sprintf(`{"users":[{"username":"admin","password_hash":%q}],"hosts":[{"host_id":"host_01","name":"Local","description":""},{"host_id":"host_02","name":"Second","description":""}]}`, fixtureHash())
	if err := os.WriteFile(env[config.EnvPersistenceFile], []byte(doc), 0o600); err != nil {
		t.Fatalf("writing the two-host persistence fixture: %v", err)
	}
	return env
}

// T8 (spec L1-M2-X07 §6.6; AC6; invariants 8, 9) — the poison batch through the binary at
// production defaults (MAX_DELIVER 20, NAK_DELAY 2s, HOST_LANES 8). A host_02 batch Centrifugo
// refuses (107) is Termed at its first delivery; one it keeps failing (100) is Termed and counted
// at delivery MAX_DELIVER. Each is counted once, under host_02, while host_01 batches published
// every 250 ms keep arriving exactly once within 1 s of their PubAck. In process because the live
// Centrifugo accepts every publish the backend can make (D8).
func TestRunPoisonBatchIsTerminatedPerHost(t *testing.T) {
	const host1, host2 = "host_01", "host_02"
	c1, c2 := strings.Repeat("1", 64), strings.Repeat("2", 64)
	poison, h01Channel := centrifugo.LogsChannel(host2, c2), centrifugo.LogsChannel(host1, c1)
	nak, maxDeliver := config.DefaultJetStreamNakDelay, config.DefaultJetStreamMaxDeliver
	for _, tc := range []struct {
		name, reply      string
		reason           admission.Reason
		deliveries, each int // deliveries of the poison batch, and Publish attempts per delivery
	}{
		{"rejected", `{"error":{"code":107,"message":"bad request"}}`, admission.ReasonPublishRejected, 1, 1},
		{"exhausted", `{"error":{"code":100,"message":"internal server error"}}`, admission.ReasonDeliveryExhausted,
			maxDeliver, centrifugo.DefaultPublishAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := startNATS(t, nil, -1, t.TempDir())
			createStreams(t, s)
			cf := programmableCentrifugo(t, func(channel string) string {
				if channel == poison {
					return tc.reply
				}
				return `{"result":{}}`
			})
			logs := &syncBuffer{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			codes := make(chan int, 1)
			go func() { codes <- run(ctx, nil, getenv(twoHostEnv(t, s, cf.URL)), logs) }()
			var base string
			eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
				for _, l := range logs.lines(t) {
					if l["msg"] == "http listening" {
						base = fmt.Sprintf("http://%v", l["addr"])
						return true
					}
				}
				return false
			})
			nc, err := s.admin()
			if err != nil {
				t.Fatalf("admin connect: %v", err)
			}
			defer nc.Close()
			js, err := natsjs.New(nc)
			if err != nil {
				t.Fatalf("admin jetstream: %v", err)
			}
			// Unique batch ids and no Nats-Msg-Id; one generation with rising sequences, so no
			// host_01 batch is mark-suppressed (B06 D2).
			publish := func(host, cid, id string, seq uint64) time.Time {
				subject, err := subjects.TelemetryLogs(host, cid)
				if err != nil {
					t.Fatalf("building a subject: %v", err)
				}
				data, err := proto.Marshal(&messagingv1.LogBatch{SchemaVersion: 1, BatchId: id, HostId: host, ContainerId: cid,
					StreamGeneration: "gen-" + host, FirstSequence: seq, LastSequence: seq, Entries: []*messagingv1.LogEntry{
						{Sequence: seq, ContainerId: cid, Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte("t8")}}})
				if err != nil {
					t.Fatalf("marshalling: %v", err)
				}
				pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
				defer pcancel()
				if _, err := js.Publish(pctx, subject, data); err != nil {
					t.Fatalf("publishing to %s: %v", subject, err)
				}
				return time.Now()
			}

			publish(host2, c2, "t8-"+tc.name+"-poison", 0)
			acked := map[string]time.Time{}
			// The row ends 3 × NAK_DELAY after the last expected delivery began; a stuck run fails.
			for seq, deadline := uint64(0), time.Now().Add(90*time.Second); ; seq++ {
				id := fmt.Sprintf("t8-%s-h01-%d", tc.name, seq)
				acked[id] = publish(host1, c1, id, seq)
				time.Sleep(250 * time.Millisecond)
				if d := deliveries(cf.on(poison)); len(d) >= tc.deliveries && time.Since(d[len(d)-1][0].at) > 3*nak {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("%d poison deliveries within 90s, want %d\n%s", len(deliveries(cf.on(poison))), tc.deliveries, logs)
				}
			}
			eventually(t, 2*time.Second, "every host_01 batch reached Centrifugo", logs, func() bool {
				return len(cf.on(h01Channel)) >= len(acked)
			})

			got := deliveries(cf.on(poison))
			if len(got) != tc.deliveries {
				t.Errorf("the poison batch was delivered %d time(s), want exactly %d (MAX_DELIVER %d)", len(got), tc.deliveries, maxDeliver)
			}
			for i, d := range got {
				if len(d) != tc.each {
					t.Errorf("delivery %d made %d publish attempt(s), want %d", i+1, len(d), tc.each)
				}
				if gap := d[0].at.Sub(got[max(i-1, 0)][0].at); i > 0 && gap < nak*9/10 {
					t.Errorf("delivery %d began %v after delivery %d, want ≥ %v (NAK_DELAY)", i+1, gap, i, nak*9/10)
				}
			}
			arrivals, worst := map[string]int{}, time.Duration(0)
			for _, a := range cf.on(h01Channel) {
				arrivals[a.batchID]++
				if at, ok := acked[a.batchID]; ok {
					worst = max(worst, a.at.Sub(at))
				}
			}
			for id := range acked {
				if arrivals[id] != 1 {
					t.Errorf("host_01 batch %s reached Centrifugo %d time(s), want exactly once", id, arrivals[id])
				}
			}
			if worst > time.Second {
				t.Errorf("host_01's worst PubAck → Centrifugo arrival = %v, want ≤ 1s: the poison delayed another host", worst)
			}

			key := rejectedSeries(host2, tc.reason)
			var m map[string]uint64
			eventually(t, 5*time.Second, key+" = 1", logs, func() bool { m = scrape(t, base); return m[key] == 1 })
			for k, n := range m {
				if strings.HasPrefix(k, metrics.TelemetryRejectedTotal+"{") && k != key && n != 0 {
					t.Errorf("/metrics %s = %d, want 0: only %s may count", k, n, key)
				}
			}
			var lines []map[string]any
			for _, l := range logs.lines(t) {
				if l["msg"] == "telemetry rejected" {
					lines = append(lines, l)
				}
			}
			if len(lines) != 1 || lines[0][logging.KeyHostID] != host2 || lines[0]["reason"] != string(tc.reason) {
				t.Errorf("telemetry rejected lines %v, want exactly one with host_id %s and reason %s", lines, host2, tc.reason)
			}
			t.Logf("t8 %s: %d delivery(ies), %d publish attempt(s) on the poison channel; host_01 %d batches, worst PubAck → arrival %v",
				tc.name, len(got), len(cf.on(poison)), len(acked), worst.Round(time.Millisecond))

			cancel()
			select {
			case code := <-codes:
				if code != 0 {
					t.Fatalf("run exited %d, want 0\n%s", code, logs)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("run did not return within 20s of cancel\n%s", logs)
			}
		})
	}
}
