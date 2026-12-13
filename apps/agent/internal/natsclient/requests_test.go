package natsclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// testEngine counts data calls on an embedded Fake and, like the real Client's SDK errors, puts
// the daemon host into failure text. A non-nil gate holds ListContainers, and a non-nil
// tailGate holds TailLogs, until it closes or ctx expires.
type testEngine struct {
	*docker.Fake
	calls atomic.Int32
	gate  chan struct{}

	tailGate  chan struct{}
	tailCalls atomic.Int32
	mu        sync.Mutex
	lastTail  docker.TailOptions
}

func (e *testEngine) withHost(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w at %s", err, e.DaemonHost())
}

func (e *testEngine) HostInfo(ctx context.Context) (*messagingv1.HostInfo, error) {
	e.calls.Add(1)
	v, err := e.Fake.HostInfo(ctx)
	return v, e.withHost(err)
}

func (e *testEngine) ListContainers(ctx context.Context) (*messagingv1.ListContainersResponse, error) {
	e.calls.Add(1)
	if e.gate != nil {
		select {
		case <-e.gate:
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %v", docker.ErrUnavailable, ctx.Err())
		}
	}
	v, err := e.Fake.ListContainers(ctx)
	return v, e.withHost(err)
}

func (e *testEngine) GetContainer(ctx context.Context, id string) (*messagingv1.ContainerDetail, error) {
	e.calls.Add(1)
	v, err := e.Fake.GetContainer(ctx, id)
	return v, e.withHost(err)
}

func (e *testEngine) TailLogs(ctx context.Context, opts docker.TailOptions) (*messagingv1.TailLogsResponse, error) {
	e.tailCalls.Add(1)
	e.mu.Lock()
	e.lastTail = opts
	e.mu.Unlock()
	if e.tailGate != nil {
		select {
		case <-e.tailGate:
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %v", docker.ErrUnavailable, ctx.Err())
		}
	}
	v, err := e.Fake.TailLogs(ctx, opts)
	return v, e.withHost(err)
}

func (e *testEngine) lastTailOptions() docker.TailOptions {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lastTail
}

// metadataReply is what the three reply types share (D-17).
type metadataReply interface {
	proto.Message
	GetErrorCode() messagingv1.ErrorCode
	GetErrorMessage() string
}

// payloadSize is r's encoded size without its error pair; 0 is a zero payload.
func payloadSize(r metadataReply) int {
	m := proto.Clone(r).ProtoReflect()
	for _, name := range []protoreflect.Name{"error_code", "error_message"} {
		m.Clear(m.Descriptor().Fields().ByName(name))
	}
	return proto.Size(m.Interface())
}

// rpcSubjectCtors is the agent's whole RPC surface as packages/subjects spells it: the list
// the registered set is checked against, in routes order (invariant 3, invariant 4).
var rpcSubjectCtors = []func(string) (string, error){
	subjects.AgentRPCHostInfo, subjects.AgentRPCContainersList, subjects.AgentRPCContainerGet,
	subjects.AgentRPCLogsStart, subjects.AgentRPCLogsRenew, subjects.AgentRPCLogsStop,
	subjects.AgentRPCStatsStart, subjects.AgentRPCStatsRenew, subjects.AgentRPCStatsStop,
	subjects.AgentRPCLogsTail, subjects.AgentRPCStatsWindow,
}

func rpcSubject(t *testing.T, ctor func(string) (string, error), host string) string {
	t.Helper()
	s, err := ctor(host)
	if err != nil {
		t.Fatalf("building an RPC subject for %q: %v", host, err)
	}
	return s
}

// logged reports whether one log line has msg and every fragment.
func logged(logs, msg string, fragments ...string) bool {
	for _, line := range strings.Split(logs, "\n") {
		match := strings.Contains(line, `"msg":"`+msg+`"`)
		for _, f := range fragments {
			match = match && strings.Contains(line, f)
		}
		if match {
			return true
		}
	}
	return false
}

// agentWithRequests registers the handler set for testHost on a fresh server and agent, flushes
// so the SUBs are live before the first request (G2), and returns an unrestricted requester.
// Since L1-M5-A05 the set is eleven subjects, and a registry is required, so every case gets one;
// tune replaces it (streamcontrol_test.go) for the cases that drive the six new rows.
func agentWithRequests(t *testing.T, eng docker.Engine, timeout time.Duration,
	tunes ...func(*RequestsConfig)) (*Client, *Requests, *nats.Conn, *syncBuffer) {
	t.Helper()
	return agentWithRequestsTTL(t, eng, timeout, 2*time.Minute, tunes...)
}

// agentWithRequestsTTL is agentWithRequests with the agent's responses TTL given (spec L1-M2-A03 §8).
func agentWithRequestsTTL(t *testing.T, eng docker.Engine, timeout, ttl time.Duration,
	tunes ...func(*RequestsConfig)) (*Client, *Requests, *nats.Conn, *syncBuffer) {
	t.Helper()
	s := startServer(t, agentIDsTTL(t, ttl), -1)
	logs := &syncBuffer{}
	log := logging.New(logs, slog.LevelDebug)
	c := connectAgent(t, s.ClientURL(), testHost, s.creds(agentUser), log)
	eventually(t, 2*time.Second, "Connected()", c.Connected)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := RequestsConfig{HostID: testHost, Engine: eng, Logger: log, Timeout: timeout,
		Registry: newTestRegistry(t, &countingOpener{}, &countingStatsOpener{})}
	for _, tune := range tunes {
		tune(&cfg)
	}
	r, err := RegisterRequests(ctx, c, cfg)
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
	t.Cleanup(requester.Close)
	return c, r, requester, logs
}

// assertNoFatal flushes the agent and checks Fatal stayed empty. allow_responses admits one
// reply per request, so a second reply would arrive here as a permissions violation (F9).
func assertNoFatal(t *testing.T, c *Client) {
	t.Helper()
	if err := c.nc.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("agent flush: %v", err)
	}
	select {
	case err := <-c.Fatal():
		t.Fatalf("unexpected fatal error: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

// T1 — each subject answers exactly once with its typed reply: success ⇔ UNSPECIFIED; an Engine
// failure → its code, a zero payload and fixed text without the daemon host; undecodable →
// INVALID_REQUEST with no Docker call; a hung Engine → DOCKER_UNAVAILABLE before the requester
// times out; no reply subject → no Docker call and a Warn (AC1, AC2).
func TestRequestHandlersReply(t *testing.T) {
	idA, idB := strings.Repeat("a", 64), strings.Repeat("b", 64)
	containers := []*messagingv1.ContainerDetail{
		{Container: &messagingv1.ContainerSummary{ContainerId: idA, Name: "web"}},
		{Container: &messagingv1.ContainerSummary{ContainerId: idB, Name: "db"}, ExitCode: 3},
	}
	healthy := docker.Fake{Info: &messagingv1.HostInfo{DockerVersion: "29.4.0"}, Containers: containers}

	type call struct {
		subject func(string) (string, error)
		req     proto.Message
		reply   func() metadataReply
	}
	hostInfo := call{subjects.AgentRPCHostInfo, &messagingv1.GetHostInfoRequest{RequestId: "r-host"},
		func() metadataReply { return &messagingv1.HostInfo{} }}
	list := func(requestID string) call {
		return call{subjects.AgentRPCContainersList, &messagingv1.ListContainersRequest{RequestId: requestID},
			func() metadataReply { return &messagingv1.ListContainersResponse{} }}
	}
	get := func(id string) call {
		return call{subjects.AgentRPCContainerGet, &messagingv1.GetContainerRequest{RequestId: "r-get", ContainerId: id},
			func() metadataReply { return &messagingv1.ContainerDetail{} }}
	}
	all := []call{hostInfo, list("r-list"), get(idA)}
	noCalls := func(t *testing.T, _ metadataReply, e *testEngine, _ string) {
		if n := e.calls.Load(); n != 0 {
			t.Errorf("Engine saw %d calls, want 0", n)
		}
	}

	rows := []struct {
		name    string
		fake    docker.Fake
		hang    bool
		timeout time.Duration
		calls   []call
		raw     []byte // non-nil replaces each request's encoding
		noReply bool
		code    messagingv1.ErrorCode
		message string
		check   func(t *testing.T, got metadataReply, e *testEngine, logs string)
	}{
		{name: "host_info_ok", fake: healthy, calls: []call{hostInfo}, check: func(t *testing.T, got metadataReply, _ *testEngine, logs string) {
			if v := got.(*messagingv1.HostInfo).GetDockerVersion(); v != "29.4.0" {
				t.Errorf("docker_version %q, want the Engine's 29.4.0", v)
			}
			if !logged(logs, "rpc handled", `"request_id":"r-host"`) {
				t.Errorf("no rpc handled line with request_id r-host\n%s", logs)
			}
		}},
		{name: "containers_list_ok", fake: healthy, calls: []call{list("r-list")}, check: func(t *testing.T, got metadataReply, _ *testEngine, _ string) {
			var ids []string
			for _, s := range got.(*messagingv1.ListContainersResponse).GetContainers() {
				ids = append(ids, s.GetContainerId())
			}
			if len(ids) != 2 || ids[0] != idA || ids[1] != idB {
				t.Errorf("container ids %v, want [%s %s]", ids, idA, idB)
			}
		}},
		{name: "container_get_ok", fake: healthy, calls: []call{get(idB)}, check: func(t *testing.T, got metadataReply, _ *testEngine, _ string) {
			if !proto.Equal(got, containers[1]) {
				t.Errorf("reply %v, want the Engine's detail %v", got, containers[1])
			}
		}},
		{name: "container_get_not_found", fake: healthy, calls: []call{get(strings.Repeat("0", 64))},
			code: messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND, message: "container not found"},
		{name: "docker_down", fake: docker.Fake{Down: true, Host: "tcp://secret-daemon:2375"}, calls: all,
			code: messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, message: "docker unavailable"},
		{name: "undecodable_payload", fake: healthy, calls: all, raw: []byte{0x0a, 0x05},
			code: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, message: "invalid request", check: noCalls},
		{name: "hung_engine", fake: healthy, hang: true, timeout: 150 * time.Millisecond, calls: []call{list("r-hung")},
			code: messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, message: "docker unavailable"},
		{name: "no_reply_subject", fake: healthy, calls: []call{list("r-noreply")}, noReply: true, check: func(t *testing.T, got metadataReply, e *testEngine, logs string) {
			if !logged(logs, "rpc request without reply subject", `"request_id":"r-noreply"`, `"level":"WARN"`) {
				t.Errorf("no Warn line for r-noreply\n%s", logs)
			}
			noCalls(t, got, e, logs)
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			e := &testEngine{Fake: &r.fake}
			if r.hang {
				e.gate = make(chan struct{})
			}
			c, _, requester, logs := agentWithRequests(t, e, r.timeout)
			for _, cl := range r.calls {
				subject := rpcSubject(t, cl.subject, testHost)
				payload := r.raw
				if payload == nil {
					var err error
					if payload, err = proto.Marshal(cl.req); err != nil {
						t.Fatalf("marshal request: %v", err)
					}
				}
				if r.noReply {
					if err := requester.Publish(subject, payload); err != nil {
						t.Fatalf("publish %s: %v", subject, err)
					}
					eventually(t, 2*time.Second, "no-reply warning logged", func() bool {
						return logged(logs.String(), "rpc request without reply subject")
					})
					r.check(t, nil, e, logs.String())
					continue
				}
				start := time.Now()
				msg, err := requester.Request(subject, payload, 2*time.Second)
				if elapsed := time.Since(start); err != nil || elapsed > time.Second {
					t.Fatalf("request %s: %v after %v, want a reply within 1s\n%s", subject, err, elapsed, logs)
				}
				got := cl.reply()
				if err := proto.Unmarshal(msg.Data, got); err != nil {
					t.Fatalf("reply on %s does not decode as %T: %v", subject, got, err)
				}
				if got.GetErrorCode() != r.code || got.GetErrorMessage() != r.message {
					t.Errorf("reply on %s: error_code %v, error_message %q; want %v, %q", subject, got.GetErrorCode(), got.GetErrorMessage(), r.code, r.message)
				}
				if r.code != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED && payloadSize(got) != 0 {
					t.Errorf("failure reply on %s carries a payload: %v", subject, got)
				}
				if bytes.Contains(msg.Data, []byte("secret-daemon")) {
					t.Errorf("reply on %s leaks the daemon host", subject)
				}
				if r.check != nil {
					r.check(t, got, e, logs.String())
				}
			}
			assertNoFatal(t, c)
		})
	}
}

// T2 — the registered surface is exactly the eleven constructor outputs, and under a grant as
// wide as compose's rpc.> every other RPC subject gets no-responders, not a timeout (AC1, AC3; D5).
func TestRequestSurfaceIsEnumerated(t *testing.T) {
	c, r, requester, _ := agentWithRequests(t, &docker.Fake{}, 0)

	t.Run("registered_set_is_exactly_eleven", func(t *testing.T) {
		want := map[string]bool{}
		for _, ctor := range rpcSubjectCtors {
			want[rpcSubject(t, ctor, testHost)] = true
		}
		if len(want) != 11 {
			t.Fatalf("%d distinct constructor outputs, want 11", len(want))
		}
		if len(r.subs) != 11 || c.nc.NumSubscriptions() != 11 || r.Count() != 11 {
			t.Errorf("%d handler subscriptions (Count %d), %d on the connection; want 11 and 11", len(r.subs), r.Count(), c.nc.NumSubscriptions())
		}
		for _, sub := range r.subs {
			if !want[sub.Subject] {
				t.Errorf("subscription %q is not one of the eleven constructor outputs", sub.Subject)
			}
			delete(want, sub.Subject)
		}
		if len(want) != 0 {
			t.Errorf("subjects without a handler: %v", want)
		}
	})

	t.Run("unknown_subjects_have_no_responder", func(t *testing.T) {
		probes := []string{
			strings.TrimSuffix(rpcSubject(t, subjects.AgentRPCHostInfo, testHost), "host_info") + "containers.exec",
			strings.TrimSuffix(rpcSubject(t, subjects.AgentRPCLogsStart, testHost), "logs.start") + "logs.>",
			rpcSubject(t, subjects.AgentRPCHostInfo, "host_02"),
		}
		for _, p := range probes {
			start := time.Now()
			if _, err := requester.Request(p, nil, 2*time.Second); !errors.Is(err, nats.ErrNoResponders) || time.Since(start) > time.Second {
				t.Errorf("request %s: %v after %v, want nats.ErrNoResponders within 1s", p, err, time.Since(start))
			}
		}
		assertNoFatal(t, c)
	})
}

// T3 — while a handler is blocked, a burst past the pending limit is dropped rather than queued:
// counted, logged with its subject, never fatal, and the agent answers again once Docker returns
// (AC4; invariant 5, D10).
func TestRequestQueueIsBounded(t *testing.T) {
	e := &testEngine{Fake: &docker.Fake{Info: &messagingv1.HostInfo{DockerVersion: "29.4.0"}}, gate: make(chan struct{})}
	c, r, requester, logs := agentWithRequests(t, e, 5*time.Second)
	listSubject := rpcSubject(t, subjects.AgentRPCContainersList, testHost)
	payload, err := proto.Marshal(&messagingv1.ListContainersRequest{RequestId: "r-burst"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for i := 0; i < 64; i++ {
		// One inbox per request: allow_responses admits one reply per reply subject (F9).
		if err := requester.PublishRequest(listSubject, nats.NewInbox(), payload); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if err := requester.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("requester flush: %v", err)
	}
	eventually(t, 2*time.Second, "Dropped() > 0", func() bool {
		n, _ := r.subs[1].Dropped()
		return n > 0
	})
	eventually(t, 2*time.Second, "slow consumer logged with its subject", func() bool {
		return logged(logs.String(), "nats async error", `"subject":"`+listSubject+`"`)
	})
	select {
	case err := <-c.Fatal():
		t.Fatalf("overflow was fatal: %v", err)
	default:
	}

	close(e.gate)
	for _, fresh := range []struct {
		subject string
		reply   metadataReply
	}{
		{listSubject, &messagingv1.ListContainersResponse{}},
		{rpcSubject(t, subjects.AgentRPCHostInfo, testHost), &messagingv1.HostInfo{}},
	} {
		msg, err := requester.Request(fresh.subject, nil, 2*time.Second)
		if err != nil {
			t.Fatalf("fresh request %s after release: %v\n%s", fresh.subject, err, logs)
		}
		if err := proto.Unmarshal(msg.Data, fresh.reply); err != nil || fresh.reply.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			t.Errorf("fresh reply on %s: %v (decode error %v), want UNSPECIFIED", fresh.subject, fresh.reply, err)
		}
	}
	assertNoFatal(t, c)
}

// L1-M2-A03 T1 — a reply the server refuses after the responses TTL is dropped, counted and
// logged once, and the agent keeps answering; a second reply to one request still reaches
// Fatal, so MVP-M1-A03 D9's only runtime guard survives (spec L1-M2-A03 AC1–AC3; D1, D2).
func TestLateReplyIsDropped(t *testing.T) {
	t.Run("late_reply_dropped_and_counted", func(t *testing.T) {
		e := &testEngine{Fake: &docker.Fake{}, gate: make(chan struct{})}
		release := sync.OnceFunc(func() { close(e.gate) })
		t.Cleanup(release)
		c, _, requester, logs := agentWithRequestsTTL(t, e, 5*time.Second, 300*time.Millisecond)
		list := rpcSubject(t, subjects.AgentRPCContainersList, testHost)
		inbox := nats.NewInbox() // fresh: a reused reply subject counts twice and stays fatal (G3)
		sub, err := requester.SubscribeSync(inbox)
		if err != nil {
			t.Fatalf("requester subscribe: %v", err)
		}
		if err := requester.PublishRequest(list, inbox, nil); err != nil {
			t.Fatalf("publish request: %v", err)
		}
		eventually(t, 2*time.Second, "handler holding the request", func() bool { return e.calls.Load() == 1 })
		time.Sleep(time.Second) // > 3 × the TTL, which the server counts from delivery (G6)
		release()

		eventually(t, 2*time.Second, "lateReplies == 1", func() bool { return c.lateReplies.Load() == 1 })
		if m, err := sub.NextMsg(100 * time.Millisecond); err == nil {
			t.Errorf("the refused reply reached the requester (%d bytes)", len(m.Data))
		}
		assertNoFatal(t, c)
		text := logs.String()
		if n := strings.Count(text, `"msg":"nats late reply dropped"`); n != 1 ||
			!logged(text, "nats late reply dropped", `"level":"WARN"`, `"dropped":1`, `"total":1`) {
			t.Errorf("%d drop lines, want exactly one Warn with dropped 1 and total 1\n%s", n, text)
		}
		if _, err := requester.Request(list, nil, 2*time.Second); err != nil {
			t.Fatalf("follow-up request after the drop: %v\n%s", err, text)
		}
		assertNoFatal(t, c)
	})

	t.Run("double_reply_still_fatal", func(t *testing.T) {
		c, _, requester, _ := agentWithRequests(t, &docker.Fake{}, 0)
		// The request comes in on the agent's own inbox grant, built by nats.go from
		// subjects.InboxPrefix, so this case writes no subject.
		sub, err := c.nc.SubscribeSync(c.nc.NewInbox())
		if err != nil {
			t.Fatalf("agent subscribe: %v", err)
		}
		if err := c.nc.FlushTimeout(2 * time.Second); err != nil {
			t.Fatalf("agent flush: %v", err)
		}
		if err := requester.PublishRequest(sub.Subject, nats.NewInbox(), nil); err != nil {
			t.Fatalf("publish request: %v", err)
		}
		m, err := sub.NextMsg(2 * time.Second)
		if err != nil {
			t.Fatalf("agent did not receive the request: %v", err)
		}
		h := &requestHandlers{replies: &c.replies}
		discard := slog.New(slog.DiscardHandler)
		h.reply(discard, m, &messagingv1.HostInfo{})
		h.reply(discard, m, &messagingv1.HostInfo{})
		select {
		case err := <-c.Fatal():
			if !errors.Is(err, nats.ErrPermissionViolation) {
				t.Errorf("fatal error %v, want nats.ErrPermissionViolation", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("a second reply to one request was not fatal within 2s")
		}
		if n := c.lateReplies.Load(); n != 0 {
			t.Errorf("lateReplies = %d after a double reply, want 0", n)
		}
	})
}
