package natsclient

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// rpc.logs.tail through the wire: an in-process nats-server, the real handler and pool, and a
// testEngine over the Fake, so the reply, the bound and the shutdown are read off the doubles.

const stoppedID = "e1b2c3d4e5f60718293a4b5c6d7e8f90e1b2c3d4e5f60718293a4b5c6d7e8f90"

// ttySource is a raw (TTY) Docker body of two timestamped lines.
func ttySource() io.ReadCloser {
	return io.NopCloser(strings.NewReader("2026-09-26T10:00:00.000000001Z one\r\n2026-09-26T10:00:01.000000002Z two\n"))
}

func tailReq(id string, until int64) []byte {
	b, _ := proto.Marshal(&messagingv1.TailLogsRequest{RequestId: "r-tail", RequesterId: "viewer-1", ContainerId: id, UntilUnixNano: until})
	return b
}

func decodeTail(t *testing.T, data []byte) *messagingv1.TailLogsResponse {
	t.Helper()
	var resp messagingv1.TailLogsResponse
	if err := proto.Unmarshal(data, &resp); err != nil {
		t.Fatalf("reply does not decode as TailLogsResponse: %v", err)
	}
	return &resp
}

// MVP-M5-A14 T8 — a stopped container is served, tail_lines 0 resolves to the default, until is
// passed through, and nothing reaches the registry: no open, no generation (AC1, AC4; D8, D13).
func TestLogsTailServesStoppedContainerWithoutRegistry(t *testing.T) {
	fake := docker.Fake{LogTTY: true, LogSource: ttySource, Containers: []*messagingv1.ContainerDetail{
		{Container: &messagingv1.ContainerSummary{ContainerId: stoppedID, State: messagingv1.ContainerState_CONTAINER_STATE_EXITED}},
	}}
	a := newControlAgent(t, fake)
	msg, err := a.requester.Request(rpcSubject(t, subjects.AgentRPCLogsTail, testHost), tailReq(stoppedID, 42), 2*time.Second)
	if err != nil {
		t.Fatalf("request: %v\n%s", err, a.logs)
	}
	resp := decodeTail(t, msg.Data)
	var got []string
	for _, e := range resp.GetEntries() {
		got = append(got, string(e.GetData()))
	}
	if resp.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || strings.Join(got, ",") != "one,two" || resp.GetTruncated() {
		t.Errorf("reply %v, want UNSPECIFIED with [one two] untruncated", resp)
	}
	if opts := a.eng.lastTailOptions(); opts.TailLines != 500 || opts.Until != 42 || opts.ContainerID != stoppedID {
		t.Errorf("Engine saw %+v, want TailLines 500 (the default), Until 42 and the stopped id", opts)
	}
	key := stream.LogicalKey{HostID: testHost, ContainerID: stoppedID, StreamType: stream.StreamTypeLogs}
	if n := a.opener.opens(); n != 0 {
		t.Errorf("registry opened %d stream(s), want 0: the tail opens no stream", n)
	}
	if g, live := a.reg.Generation(key); live {
		t.Errorf("registry holds generation %q for the tailed container, want none", g)
	}
	assertNoFatal(t, a.client)
}

// MVP-M5-A14 T9 — invariant 5 on the new boundary: with tailConcurrency reads held, the next
// request is refused at once with LIMIT_EXCEEDED rather than queued, and a slot is free again
// by the time its requester has the reply (AC1; D1).
func TestLogsTailConcurrencyIsBounded(t *testing.T) {
	e := &testEngine{Fake: &docker.Fake{LogTTY: true, LogSource: ttySource}, tailGate: make(chan struct{})}
	c, _, requester, logs := agentWithRequests(t, e, 5*time.Second)
	subject := rpcSubject(t, subjects.AgentRPCLogsTail, testHost)

	held := make([]*nats.Subscription, 0, tailConcurrency)
	for i := 0; i < tailConcurrency; i++ {
		inbox := nats.NewInbox() // one inbox per request: allow_responses admits one reply each (F9)
		sub, err := requester.SubscribeSync(inbox)
		if err != nil {
			t.Fatalf("subscribe %s: %v", inbox, err)
		}
		held = append(held, sub)
		if err := requester.PublishRequest(subject, inbox, tailReq(stoppedID, 0)); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	eventually(t, 2*time.Second, "tailConcurrency reads in flight", func() bool { return e.tailCalls.Load() == tailConcurrency })

	start := time.Now()
	msg, err := requester.Request(subject, tailReq(stoppedID, 0), 2*time.Second)
	if elapsed := time.Since(start); err != nil || elapsed > time.Second {
		t.Fatalf("request past the bound: %v after %v, want an immediate reply\n%s", err, elapsed, logs)
	}
	if over := decodeTail(t, msg.Data); over.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED ||
		over.GetErrorMessage() != "stream limit exceeded" || payloadSize(over) != 0 {
		t.Errorf("reply past the bound %v, want LIMIT_EXCEEDED, its fixed text and no payload", over)
	}
	if n := e.tailCalls.Load(); n != tailConcurrency {
		t.Errorf("Engine saw %d reads, want %d: the refused request must not reach Docker", n, tailConcurrency)
	}

	close(e.tailGate)
	for i, sub := range held {
		m, err := sub.NextMsg(2 * time.Second)
		if err != nil {
			t.Fatalf("held request %d: %v", i, err)
		}
		if r := decodeTail(t, m.Data); r.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || len(r.GetEntries()) != 2 {
			t.Errorf("held request %d answered %v, want UNSPECIFIED with 2 entries", i, r)
		}
	}
	msg, err = requester.Request(subject, tailReq(stoppedID, 0), 2*time.Second)
	if err != nil {
		t.Fatalf("fresh request after release: %v", err)
	}
	if r := decodeTail(t, msg.Data); r.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		t.Errorf("fresh request answered %v first try, want UNSPECIFIED: every slot is released before its reply", r)
	}
	assertNoFatal(t, c)
}

// MVP-M5-A14 T10-T11 — failures answer with the code, the fixed text and no entries, never the
// daemon host; never CONTAINER_NOT_RUNNING (AC4; D22).
func TestLogsTailFailureReplies(t *testing.T) {
	rows := []struct {
		name    string
		fake    docker.Fake
		until   int64
		code    messagingv1.ErrorCode
		message string
	}{
		{"docker_down", docker.Fake{Down: true, Host: "tcp://secret-daemon:2375"}, 0,
			messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, "docker unavailable"},
		{"negative_until", docker.Fake{LogTTY: true, LogSource: ttySource}, -1,
			messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, "invalid request"},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			c, _, requester, logs := agentWithRequests(t, &testEngine{Fake: &r.fake}, 0)
			msg, err := requester.Request(rpcSubject(t, subjects.AgentRPCLogsTail, testHost), tailReq(stoppedID, r.until), 2*time.Second)
			if err != nil {
				t.Fatalf("request: %v\n%s", err, logs)
			}
			got := decodeTail(t, msg.Data)
			if got.GetErrorCode() != r.code || got.GetErrorMessage() != r.message || payloadSize(got) != 0 {
				t.Errorf("reply %v, want %v, %q and no payload", got, r.code, r.message)
			}
			if bytes.Contains(msg.Data, []byte("secret-daemon")) {
				t.Error("reply leaks the daemon host")
			}
			assertNoFatal(t, c)
		})
	}
}

// MVP-M5-A14 T12 — the pool has an owner and a shutdown path: cancelling the registration ctx
// ends every worker even with a read in flight, Wait returns, and the held request gets at
// most one reply (AC5; D2).
func TestLogsTailWorkersStopWithRegistrationContext(t *testing.T) {
	s := startServer(t, agentIDs(t), -1)
	logs := &syncBuffer{}
	c := connectAgent(t, s.ClientURL(), testHost, s.creds(agentUser), logging.New(logs, slog.LevelDebug))
	eventually(t, 2*time.Second, "Connected()", c.Connected)
	e := &testEngine{Fake: &docker.Fake{}, tailGate: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, err := RegisterRequests(ctx, c, RequestsConfig{HostID: testHost, Engine: e, Timeout: 10 * time.Second,
		Registry: newTestRegistry(t, &countingOpener{}, &countingStatsOpener{})})
	if err != nil {
		t.Fatalf("RegisterRequests: %v", err)
	}
	if err := c.nc.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("agent flush: %v", err)
	}
	requester, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds(observerUser)))
	if err != nil {
		t.Fatalf("requester connect: %v", err)
	}
	defer requester.Close()
	inbox := nats.NewInbox()
	sub, err := requester.SubscribeSync(inbox)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := requester.PublishRequest(rpcSubject(t, subjects.AgentRPCLogsTail, testHost), inbox, tailReq(stoppedID, 0)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	eventually(t, 2*time.Second, "one read in flight", func() bool { return e.tailCalls.Load() == 1 })

	cancel()
	joined := make(chan struct{})
	go func() { r.Wait(); close(joined) }()
	select {
	case <-joined:
	case <-time.After(2 * time.Second):
		t.Fatalf("Wait() still blocked 2s after the registration ctx was cancelled\n%s", logs)
	}
	assertNoFatal(t, c)
	if err := requester.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("requester flush: %v", err)
	}
	if n, _, _ := sub.Pending(); n > 1 {
		t.Errorf("held request got %d replies, want at most 1", n)
	}
}
