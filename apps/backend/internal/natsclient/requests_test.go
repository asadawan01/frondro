package natsclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/config"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The responder stands in for the agent (D10): tests cannot import apps/agent/internal.
const testHost = "host_01"

var (
	hex32 = regexp.MustCompile(`^[0-9a-f]{32}$`)
	cid1  = strings.Repeat("a1", 32)
	cid2  = strings.Repeat("b2", 32)
)

// idKey carries a caller request_id, as api.RequestIDFromContext does in the binary.
type idKey struct{}

func idFromCtx(ctx context.Context) string { v, _ := ctx.Value(idKey{}).(string); return v }

// newTestRequests connects as backend through Connect (the inbox and grant under test) and
// returns a Requests with its own registry (G4) and Rejections, and a Debug sink holding only
// request lines.
func newTestRequests(t *testing.T, s *authServer, timeout time.Duration, idFrom func(context.Context) string) (*Requests, *metrics.Backend, *syncBuffer) {
	t.Helper()
	c, err := Connect(context.Background(), Options{
		URLs: []string{s.ClientURL()}, CredsFile: s.creds(backendUser), RequesterID: "backend-b02-test",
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
	eventually(t, 2*time.Second, "Connected()", c.Connected)
	logs, m := &syncBuffer{}, metrics.NewBackend()
	r, err := NewRequests(c, RequestsConfig{
		Timeout: timeout, NoResponderTotal: m.NATSNoResponderTotal, Rejections: admission.NewRejections(admission.RejectionsConfig{}),
		RequestID: idFrom, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewRequests: %v", err)
	}
	return r, m, logs
}

// respond subscribes an unrestricted connection to build(testHost) and answers each request with
// reply(data); a nil reply is a silent responder. It flushes before returning (G2).
func respond(t *testing.T, s *authServer, build func(string) (string, error), reply func(data []byte) []byte) *atomic.Int32 {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds(responderUser)))
	if err != nil {
		t.Fatalf("responder connect: %v", err)
	}
	t.Cleanup(nc.Close)
	subject, err := build(testHost)
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	n := &atomic.Int32{}
	if _, err := nc.Subscribe(subject, func(m *nats.Msg) {
		n.Add(1)
		if out := reply(m.Data); out != nil {
			_ = m.Respond(out)
		}
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("responder flush: %v", err)
	}
	return n
}

func encode(m proto.Message) []byte { b, _ := proto.Marshal(m); return b }

// logLine reports whether one log line has level, msg and every fragment.
func logLine(logs *syncBuffer, level, msg string, fragments ...string) bool {
	for _, line := range strings.Split(logs.String(), "\n") {
		ok := strings.Contains(line, `"level":"`+level+`","msg":"`+msg+`"`)
		for _, f := range fragments {
			ok = ok && strings.Contains(line, f)
		}
		if ok {
			return true
		}
	}
	return false
}

func attr(key, value string) string { return `"` + key + `":"` + value + `"` }

// T1, T2 — each helper sends one request on its constructor's subject and returns the agent's
// payload iff ERROR_CODE_UNSPECIFIED; reply codes map to typed errors, and request_id reaches
// the payload and the log (spec AC1, AC2, AC5).
func TestRequestsRoundTrip(t *testing.T) {
	ctx := context.Background()

	t.Run("host_info_ok_generated_id", func(t *testing.T) {
		s := startServer(t, nil, -1)
		r, m, logs := newTestRequests(t, s, 2*time.Second, nil)
		ids := make(chan string, 2)
		respond(t, s, subjects.AgentRPCHostInfo, func(data []byte) []byte {
			var req messagingv1.GetHostInfoRequest
			_ = proto.Unmarshal(data, &req)
			ids <- req.GetRequestId()
			return encode(&messagingv1.HostInfo{DockerVersion: "27.3.1"})
		})
		info, err := r.GetHostInfo(ctx, testHost)
		if err != nil || info.GetDockerVersion() != "27.3.1" {
			t.Fatalf("GetHostInfo = %v, %v; want docker_version 27.3.1", info, err)
		}
		if _, err := r.GetHostInfo(ctx, testHost); err != nil {
			t.Fatalf("second GetHostInfo: %v", err)
		}
		first, second := <-ids, <-ids
		if !hex32.MatchString(first) || !hex32.MatchString(second) || first == second {
			t.Errorf("request ids %q, %q; want two distinct 32-hex ids", first, second)
		}
		subject, _ := subjects.AgentRPCHostInfo(testHost)
		if !logLine(logs, "DEBUG", "nats request ok", attr(logging.KeyRequestID, first), attr(logging.KeyHostID, testHost), attr("subject", subject)) {
			t.Errorf("no Debug ok line with request_id %s, host_id and subject %s\n%s", first, subject, logs)
		}
		if n := m.NATSNoResponderTotal.With(testHost).Value(); n != 0 {
			t.Errorf("nats_no_responder_total = %d, want 0", n)
		}
	})

	t.Run("containers_list_ok_propagated_id", func(t *testing.T) {
		s := startServer(t, nil, -1)
		r, _, logs := newTestRequests(t, s, 2*time.Second, idFromCtx)
		ids := make(chan string, 2)
		respond(t, s, subjects.AgentRPCContainersList, func(data []byte) []byte {
			var req messagingv1.ListContainersRequest
			_ = proto.Unmarshal(data, &req)
			ids <- req.GetRequestId()
			return encode(&messagingv1.ListContainersResponse{Containers: []*messagingv1.ContainerSummary{
				{ContainerId: cid1, Name: "web"}, {ContainerId: cid2, Name: "db"},
			}})
		})
		injected := "0123456789abcdef0123456789abcdef"
		list, err := r.ListContainers(context.WithValue(ctx, idKey{}, injected), testHost)
		if err != nil || len(list) != 2 || list[0].GetContainerId() != cid1 || list[1].GetContainerId() != cid2 {
			t.Fatalf("ListContainers = %v, %v; want [%s %s]", list, err, cid1, cid2)
		}
		if got := <-ids; got != injected {
			t.Errorf("payload request_id %q, want the injected %q", got, injected)
		}
		if !logLine(logs, "DEBUG", "nats request ok", attr(logging.KeyRequestID, injected), attr(logging.KeyHostID, testHost)) {
			t.Errorf("no ok line carrying the injected request_id\n%s", logs)
		}
		if _, err := r.ListContainers(ctx, testHost); err != nil { // RequestID returns "" → generated
			t.Fatalf("ListContainers without a caller id: %v", err)
		}
		if got := <-ids; !hex32.MatchString(got) || got == injected {
			t.Errorf("payload request_id %q with no caller id, want a fresh 32-hex id", got)
		}
	})

	t.Run("container_get_ok", func(t *testing.T) {
		s := startServer(t, nil, -1)
		r, _, logs := newTestRequests(t, s, 2*time.Second, nil)
		sent := make(chan string, 1)
		respond(t, s, subjects.AgentRPCContainerGet, func(data []byte) []byte {
			var req messagingv1.GetContainerRequest
			_ = proto.Unmarshal(data, &req)
			sent <- req.GetContainerId()
			return encode(&messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{ContainerId: req.GetContainerId()}})
		})
		detail, err := r.GetContainer(ctx, testHost, cid1)
		if err != nil || detail.GetContainer().GetContainerId() != cid1 {
			t.Fatalf("GetContainer = %v, %v; want container %s", detail, err, cid1)
		}
		if got := <-sent; got != cid1 {
			t.Errorf("payload container_id %q, want %q", got, cid1)
		}
		if !logLine(logs, "DEBUG", "nats request ok", attr(logging.KeyContainerID, cid1)) {
			t.Errorf("no ok line with container_id\n%s", logs)
		}
	})

	t.Run("reply_codes_map_to_typed_errors", func(t *testing.T) {
		s := startServer(t, nil, -1)
		r, m, logs := newTestRequests(t, s, 2*time.Second, nil)
		var current atomic.Pointer[[]byte]
		replyCurrent := func([]byte) []byte { return *current.Load() }
		for _, build := range []func(string) (string, error){subjects.AgentRPCHostInfo, subjects.AgentRPCContainersList, subjects.AgentRPCContainerGet} {
			respond(t, s, build, replyCurrent)
		}
		hostInfo := func() (bool, error) { v, err := r.GetHostInfo(ctx, testHost); return v != nil, err }
		list := func() (bool, error) { v, err := r.ListContainers(ctx, testHost); return v != nil, err }
		get := func() (bool, error) { v, err := r.GetContainer(ctx, testHost, cid1); return v != nil, err }
		const secret = "secret-detail"
		rows := []struct {
			name    string
			call    func() (bool, error)
			reply   []byte
			want    []error
			notWant error
			logged  string
		}{
			{"docker_unavailable", list, encode(&messagingv1.ListContainersResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, ErrorMessage: secret}),
				[]error{ErrDockerUnavailable, ErrHostUnavailable}, nil, attr("error_code", "ERROR_CODE_DOCKER_UNAVAILABLE")},
			{"container_not_found", get, encode(&messagingv1.ContainerDetail{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND, ErrorMessage: secret}),
				[]error{ErrContainerNotFound}, ErrHostUnavailable, attr("error_code", "ERROR_CODE_CONTAINER_NOT_FOUND")},
			{"invalid_request", hostInfo, encode(&messagingv1.HostInfo{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, ErrorMessage: secret}),
				[]error{ErrInvalidRequest}, ErrHostUnavailable, attr("error_code", "ERROR_CODE_INVALID_REQUEST")},
			{"container_not_running", get, encode(&messagingv1.ContainerDetail{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_RUNNING, ErrorMessage: secret}),
				[]error{ErrUnexpectedReply}, ErrHostUnavailable, attr("error_code", "ERROR_CODE_CONTAINER_NOT_RUNNING")},
			{"unknown_code", list, encode(&messagingv1.ListContainersResponse{ErrorCode: messagingv1.ErrorCode(99), ErrorMessage: secret}),
				[]error{ErrUnexpectedReply}, ErrHostUnavailable, attr("error_code", "99")},
			{"undecodable", hostInfo, []byte{0x0a, 0x05},
				[]error{ErrUnexpectedReply}, ErrHostUnavailable, `"error":"natsclient: host_info`},
		}
		for _, row := range rows {
			current.Store(&row.reply)
			payload, err := row.call()
			if payload || err == nil {
				t.Errorf("%s: payload %v, error %v; want a nil payload and an error", row.name, payload, err)
				continue
			}
			for _, want := range row.want {
				if !errors.Is(err, want) {
					t.Errorf("%s: error %v does not match %v", row.name, err, want)
				}
			}
			if row.notWant != nil && errors.Is(err, row.notWant) {
				t.Errorf("%s: error %v must not match %v", row.name, err, row.notWant)
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("%s: error %q carries the reply's error_message", row.name, err)
			}
			if !logLine(logs, "WARN", "nats request failed", row.logged) {
				t.Errorf("%s: no Warn failed line with %s\n%s", row.name, row.logged, logs)
			}
		}
		if strings.Contains(logs.String(), secret) {
			t.Errorf("logs carry the reply's error_message\n%s", logs)
		}
		if n := m.NATSNoResponderTotal.With(testHost).Value(); n != 0 {
			t.Errorf("nats_no_responder_total = %d, want 0", n)
		}
	})
}

// T3 — every failure is bounded by min(caller deadline, configured timeout), makes one attempt,
// and maps to ErrHostUnavailable except caller cancellation; only a no-responder moves the
// counter; invalid ids and a disconnected backend issue no request (spec AC1, AC3; invariants 4, 5).
// L1-M2-X06 T5: the no-responder lands on the requested host's series only, proven with two
// hosts and asymmetric counts (AC3; invariant 9, D9, D10).
func TestRequestsFailureIsBounded(t *testing.T) {
	t.Run("no_responder_fast_and_counted", func(t *testing.T) {
		s := startServer(t, nil, -1)
		r, m, logs := newTestRequests(t, s, 2*time.Second, idFromCtx)
		calls := []func(context.Context) error{
			func(ctx context.Context) error { _, err := r.GetHostInfo(ctx, otherHost); return err },
			func(ctx context.Context) error { _, err := r.ListContainers(ctx, otherHost); return err },
			func(ctx context.Context) error { _, err := r.GetContainer(ctx, otherHost, cid1); return err },
			func(ctx context.Context) error { _, err := r.StatsWindow(ctx, otherHost, cid1); return err }, // L1-M5-B15 T1(d)
			func(ctx context.Context) error { _, err := r.ListContainers(ctx, testHost); return err },
		}
		for i, call := range calls {
			id := fmt.Sprintf("%032x", i+1)
			start := time.Now()
			err := call(context.WithValue(context.Background(), idKey{}, id))
			elapsed := time.Since(start)
			t.Logf("call %d: no-responder after %v", i, elapsed)
			if !errors.Is(err, ErrHostUnavailable) || !errors.Is(err, nats.ErrNoResponders) || elapsed >= time.Second {
				t.Errorf("call %d: error %v after %v; want ErrHostUnavailable + ErrNoResponders in < 1s", i, err, elapsed)
			}
			if !logLine(logs, "WARN", "nats request failed", attr(logging.KeyRequestID, id)) {
				t.Errorf("call %d: no Warn failed line with request_id %s\n%s", i, id, logs)
			}
		}
		var b strings.Builder
		if err := m.Registry.WriteText(&b); err != nil {
			t.Fatalf("WriteText: %v", err)
		}
		var got []string
		for _, line := range strings.Split(b.String(), "\n") {
			if strings.HasPrefix(line, metrics.NATSNoResponderTotal+"{") {
				got = append(got, line)
			}
		}
		want := []string{
			metrics.NATSNoResponderTotal + `{host_id="` + testHost + `"} 1`,
			metrics.NATSNoResponderTotal + `{host_id="` + otherHost + `"} 4`,
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("no-responder series after 4 calls to %s and 1 to %s:\n%s\nwant exactly:\n%s",
				otherHost, testHost, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})

	t.Run("silent_responder_bounded_by_min_deadline", func(t *testing.T) {
		const bound = 300 * time.Millisecond
		s := startServer(t, nil, -1)
		r, m, _ := newTestRequests(t, s, bound, nil)
		received := respond(t, s, subjects.AgentRPCContainersList, func([]byte) []byte { return nil })
		long, cancelLong := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelLong()
		rows := []struct {
			name     string
			ctx      func() (context.Context, context.CancelFunc)
			min, max time.Duration
		}{
			{"no_caller_deadline", func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, bound, bound + 500*time.Millisecond},
			{"longer_caller_deadline", func() (context.Context, context.CancelFunc) { return context.WithCancel(long) }, bound, bound + 500*time.Millisecond},
			{"shorter_caller_deadline", func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 100*time.Millisecond)
			}, 100 * time.Millisecond, 600 * time.Millisecond},
		}
		for _, row := range rows {
			ctx, cancel := row.ctx()
			start := time.Now()
			_, err := r.ListContainers(ctx, testHost)
			elapsed := time.Since(start)
			cancel()
			t.Logf("%s: timed out after %v", row.name, elapsed)
			if !errors.Is(err, ErrHostUnavailable) || !errors.Is(err, context.DeadlineExceeded) || elapsed < row.min || elapsed > row.max {
				t.Errorf("%s: error %v after %v; want ErrHostUnavailable + DeadlineExceeded in [%v, %v]", row.name, err, elapsed, row.min, row.max)
			}
		}
		eventually(t, time.Second, "three requests received", func() bool { return received.Load() >= 3 })
		time.Sleep(100 * time.Millisecond)
		if n := received.Load(); n != 3 {
			t.Errorf("responder received %d messages, want exactly 3 (one attempt per call)", n)
		}
		if n := m.NATSNoResponderTotal.With(testHost).Value(); n != 0 {
			t.Errorf("nats_no_responder_total = %d after timeouts, want 0", n)
		}
	})

	t.Run("caller_cancel_is_not_host_unavailable", func(t *testing.T) {
		s := startServer(t, nil, -1)
		r, m, logs := newTestRequests(t, s, 2*time.Second, nil)
		received := respond(t, s, subjects.AgentRPCHostInfo, func([]byte) []byte { return nil })
		ctx, cancel := context.WithCancel(context.Background())
		timer := time.AfterFunc(100*time.Millisecond, cancel)
		defer timer.Stop()
		start := time.Now()
		_, err := r.GetHostInfo(ctx, testHost)
		elapsed := time.Since(start)
		t.Logf("cancelled after %v", elapsed)
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrHostUnavailable) || elapsed >= 600*time.Millisecond {
			t.Errorf("cancelled mid-request: error %v after %v; want context.Canceled, not ErrHostUnavailable, in < 600ms", err, elapsed)
		}
		if !logLine(logs, "DEBUG", "nats request cancelled") {
			t.Errorf("no Debug cancelled line\n%s", logs)
		}
		eventually(t, time.Second, "first request received", func() bool { return received.Load() == 1 })

		if _, err := r.GetHostInfo(ctx, testHost); !errors.Is(err, context.Canceled) || errors.Is(err, ErrHostUnavailable) {
			t.Errorf("already-cancelled ctx: error %v, want context.Canceled only", err)
		}
		time.Sleep(200 * time.Millisecond)
		if n, c := received.Load(), m.NATSNoResponderTotal.With(testHost).Value(); n != 1 || c != 0 {
			t.Errorf("responder received %d, counter %d; want 1 and 0 (a done ctx issues no request)", n, c)
		}
	})

	t.Run("backend_disconnected_fails_fast", func(t *testing.T) {
		s := startServer(t, nil, -1)
		port := s.Addr().(*net.TCPAddr).Port
		r, m, logs := newTestRequests(t, s, 2*time.Second, nil)
		s.Shutdown()
		eventually(t, 2*time.Second, "disconnected after Shutdown", func() bool { return !r.nc.IsConnected() })
		start := time.Now()
		_, err := r.ListContainers(context.Background(), testHost)
		elapsed := time.Since(start)
		t.Logf("disconnected failure after %v", elapsed)
		if !errors.Is(err, ErrHostUnavailable) || !errors.Is(err, ErrNotConnected) || elapsed >= 500*time.Millisecond {
			t.Errorf("disconnected: error %v after %v; want ErrHostUnavailable + ErrNotConnected in < 500ms", err, elapsed)
		}
		if !logLine(logs, "WARN", "nats request failed", "not connected") || m.NATSNoResponderTotal.With(testHost).Value() != 0 {
			t.Errorf("want a Warn failed line and counter 0, got counter %d\n%s", m.NATSNoResponderTotal.With(testHost).Value(), logs)
		}

		s = startServer(t, s.ids, port)
		eventually(t, 5*time.Second, "reconnected after restart", r.nc.IsConnected)
		respond(t, s, subjects.AgentRPCContainersList, func([]byte) []byte {
			return encode(&messagingv1.ListContainersResponse{Containers: []*messagingv1.ContainerSummary{{ContainerId: cid1}}})
		})
		if list, err := r.ListContainers(context.Background(), testHost); err != nil || len(list) != 1 {
			t.Errorf("after reconnect: ListContainers = %v, %v; want one container", list, err)
		}
	})

	t.Run("invalid_ids_issue_no_request", func(t *testing.T) {
		s := startServer(t, nil, -1)
		r, m, logs := newTestRequests(t, s, 2*time.Second, nil)
		observer, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds(responderUser)))
		if err != nil {
			t.Fatalf("observer connect: %v", err)
		}
		defer observer.Close()
		var seen atomic.Int32
		if _, err := observer.Subscribe("obs"+"."+">", func(*nats.Msg) { seen.Add(1) }); err != nil {
			t.Fatalf("observer subscribe: %v", err)
		}
		if err := observer.FlushTimeout(2 * time.Second); err != nil {
			t.Fatalf("observer flush: %v", err)
		}
		ctx := context.Background()
		_, errList := r.ListContainers(ctx, "host.01")
		_, errInfo := r.GetHostInfo(ctx, "")
		_, errGet := r.GetContainer(ctx, testHost, "a b")
		if !errors.Is(errList, subjects.ErrInvalidHostID) || !errors.Is(errInfo, subjects.ErrInvalidHostID) || !errors.Is(errGet, subjects.ErrInvalidContainerID) {
			t.Errorf("errors %v | %v | %v; want ErrInvalidHostID, ErrInvalidHostID, ErrInvalidContainerID", errList, errInfo, errGet)
		}
		time.Sleep(200 * time.Millisecond)
		if n := seen.Load(); n != 0 || m.NATSNoResponderTotal.With(testHost).Value() != 0 || logs.String() != "" {
			t.Errorf("observer saw %d messages, counter %d, logs %q; want none of each", n, m.NATSNoResponderTotal.With(testHost).Value(), logs)
		}
	})
}

// T4 — NewRequests rejects a nil client, counter or Rejections (L1-M5-B15 D2), and a zero timeout
// falls back to the same 5 s default the config key uses (spec AC4, D7, R5).
func TestNewRequests(t *testing.T) {
	counter, rejections := metrics.NewBackend().NATSNoResponderTotal, admission.NewRejections(admission.RejectionsConfig{})
	if _, err := NewRequests(nil, RequestsConfig{NoResponderTotal: counter, Rejections: rejections}); err == nil {
		t.Error("NewRequests(nil client) returned no error")
	}
	if _, err := NewRequests(&Client{}, RequestsConfig{Rejections: rejections}); err == nil {
		t.Error("NewRequests without a no-responder counter returned no error")
	}
	if _, err := NewRequests(&Client{}, RequestsConfig{NoResponderTotal: counter}); err == nil {
		t.Error("NewRequests without Rejections returned no error")
	}
	r, err := NewRequests(&Client{}, RequestsConfig{NoResponderTotal: counter, Rejections: rejections})
	if err != nil || r.timeout != DefaultRequestTimeout || DefaultRequestTimeout != config.DefaultNATSRequestTimeout {
		t.Errorf("NewRequests = %v (timeout %v); want DefaultRequestTimeout %v == config default %v",
			err, r.timeout, DefaultRequestTimeout, config.DefaultNATSRequestTimeout)
	}
}

// sentControl is what an agent-side responder decoded from one stream-control request.
type sentControl struct {
	requesterID, hostID, containerID, streamType string
	lease, tail                                  uint32
	stdout, stderr, timestamps                   bool
}

func decodeStart(data []byte) sentControl {
	var req messagingv1.StartStreamRequest
	_ = proto.Unmarshal(data, &req)
	return sentControl{requesterID: req.GetRequesterId(), hostID: req.GetHostId(), containerID: req.GetContainerId(),
		streamType: req.GetStreamType(), lease: req.GetLeaseSeconds(), tail: req.GetTailLines(),
		stdout: req.GetIncludeStdout(), stderr: req.GetIncludeStderr(), timestamps: req.GetIncludeTimestamps()}
}

func decodeRenew(data []byte) sentControl {
	var req messagingv1.RenewStreamRequest
	_ = proto.Unmarshal(data, &req)
	return sentControl{requesterID: req.GetRequesterId(), hostID: req.GetHostId(), containerID: req.GetContainerId(),
		streamType: req.GetStreamType(), lease: req.GetLeaseSeconds()}
}

func decodeStop(data []byte) sentControl {
	var req messagingv1.StopStreamRequest
	_ = proto.Unmarshal(data, &req)
	return sentControl{requesterID: req.GetRequesterId(), hostID: req.GetHostId(), containerID: req.GetContainerId(),
		streamType: req.GetStreamType()}
}

// T16 — each of the six stream-control methods reaches its own subject with the wire field
// values spec §6.1 fixes: the client's requester_id (never a parameter), the lease in whole
// seconds, tail_lines 0 and the three include flags on Start*, a lease and no options on
// Renew*, neither on Stop*; and the agent's stream_generation comes back (spec MVP-M3-B09
// AC2, D3, D13).
func TestStreamControlRoundTrips(t *testing.T) {
	ctx := context.Background()
	const generation = "gen-7"
	s := startServer(t, nil, -1)
	r, _, _ := newTestRequests(t, s, 2*time.Second, nil)
	opts := StreamOptions{IncludeStdout: true, IncludeStderr: true, IncludeTimestamps: true}
	lease := 45 * time.Second
	logsWant := sentControl{requesterID: "backend-b02-test", hostID: testHost, containerID: cid1, streamType: "logs"}
	statsWant := sentControl{requesterID: "backend-b02-test", hostID: testHost, containerID: cid1, streamType: "stats"}
	withLease := func(c sentControl) sentControl { c.lease = 45; return c }
	withOpts := func(c sentControl) sentControl {
		c.lease, c.stdout, c.stderr, c.timestamps = 45, true, true, true
		return c
	}

	for _, row := range []struct {
		name           string
		build          func(string) (string, error)
		decode         func([]byte) sentControl
		call           func() (string, error)
		want           sentControl
		wantGeneration string
	}{
		{"logs_start", subjects.AgentRPCLogsStart, decodeStart,
			func() (string, error) { return r.StartLogStream(ctx, testHost, cid1, lease, opts) },
			withOpts(logsWant), generation},
		{"logs_renew", subjects.AgentRPCLogsRenew, decodeRenew,
			func() (string, error) { return r.RenewLogStream(ctx, testHost, cid1, lease) },
			withLease(logsWant), generation},
		{"logs_stop", subjects.AgentRPCLogsStop, decodeStop,
			func() (string, error) { return "", r.StopLogStream(ctx, testHost, cid1) },
			logsWant, ""},
		{"stats_start", subjects.AgentRPCStatsStart, decodeStart,
			func() (string, error) { return r.StartStatsStream(ctx, testHost, cid1, lease) },
			withLease(statsWant), generation},
		{"stats_renew", subjects.AgentRPCStatsRenew, decodeRenew,
			func() (string, error) { return r.RenewStatsStream(ctx, testHost, cid1, lease) },
			withLease(statsWant), generation},
		{"stats_stop", subjects.AgentRPCStatsStop, decodeStop,
			func() (string, error) { return "", r.StopStatsStream(ctx, testHost, cid1) },
			statsWant, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			sent := make(chan sentControl, 1)
			respond(t, s, row.build, func(data []byte) []byte {
				sent <- row.decode(data)
				return encode(&messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: generation})
			})
			got, err := row.call()
			if err != nil || got != row.wantGeneration {
				t.Fatalf("%s = %q, %v; want %q and no error", row.name, got, err, row.wantGeneration)
			}
			if payload := <-sent; payload != row.want {
				t.Errorf("payload %+v, want %+v", payload, row.want)
			}
		})
	}
}

// T17 — the reply classifier over the whole closed ErrorCode taxonomy plus the one reply the
// codes cannot express: accepted=false with ERROR_CODE_UNSPECIFIED. The two codes MVP-M1-B02
// left unclassified now have their own sentinels and still satisfy errors.Is(…, ErrUnexpectedReply),
// so the API layer's rendering is unchanged (spec MVP-M3-B09 AC5, D2, D3).
func TestStreamControlReplyClassification(t *testing.T) {
	ctx := context.Background()
	s := startServer(t, nil, -1)
	r, _, logs := newTestRequests(t, s, 2*time.Second, nil)
	var current atomic.Pointer[[]byte]
	respond(t, s, subjects.AgentRPCLogsStart, func([]byte) []byte { return *current.Load() })
	const secret = "secret-detail"

	for _, row := range []struct {
		name  string
		reply *messagingv1.StreamControlResponse
		want  []error
	}{
		{"container_not_found", &messagingv1.StreamControlResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND, ErrorMessage: secret},
			[]error{ErrContainerNotFound}},
		{"container_not_running", &messagingv1.StreamControlResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_RUNNING, ErrorMessage: secret},
			[]error{ErrContainerNotRunning, ErrUnexpectedReply}},
		{"docker_unavailable", &messagingv1.StreamControlResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, ErrorMessage: secret},
			[]error{ErrDockerUnavailable, ErrHostUnavailable}},
		{"limit_exceeded", &messagingv1.StreamControlResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED, ErrorMessage: secret},
			[]error{ErrStreamLimitExceeded, ErrUnexpectedReply}},
		{"invalid_request", &messagingv1.StreamControlResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, ErrorMessage: secret},
			[]error{ErrInvalidRequest}},
		{"unspecified_but_not_accepted", &messagingv1.StreamControlResponse{ErrorMessage: secret},
			[]error{ErrUnexpectedReply}},
	} {
		t.Run(row.name, func(t *testing.T) {
			reply := encode(row.reply)
			current.Store(&reply)
			generation, err := r.StartLogStream(ctx, testHost, cid1, 45*time.Second, StreamOptions{})
			if generation != "" || err == nil {
				t.Fatalf("StartLogStream = %q, %v; want no generation and an error", generation, err)
			}
			for _, want := range row.want {
				if !errors.Is(err, want) {
					t.Errorf("error %v does not match %v", err, want)
				}
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("error %q carries the reply's error_message", err)
			}
		})
	}
	// ERROR_CODE_UNSPECIFIED with accepted=true is the only success the taxonomy allows.
	ok := encode(&messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: "gen-1"})
	current.Store(&ok)
	if generation, err := r.StartLogStream(ctx, testHost, cid1, 45*time.Second, StreamOptions{}); generation != "gen-1" || err != nil {
		t.Errorf("accepted reply = %q, %v; want gen-1 and no error", generation, err)
	}
	if strings.Contains(logs.String(), secret) {
		t.Errorf("logs carry the reply's error_message\n%s", logs)
	}
}

// T1, T2 — TailLogs sends one TailLogsRequest on AgentRPCLogsTail carrying the client's
// requester_id, the container id, tail_lines, until_unix_nano and both include flags, and returns
// the agent's entries unchanged and in order; a zero until sends 0 and a non-zero until outside
// (epoch, 2262 max] sends nothing (L1-M2-B12 D1, D3, D4), and LIMIT_EXCEEDED is
// ErrStreamLimitExceeded with error_message in neither the error nor the logs (MVP-M5-B14 AC2, D11).
func TestTailLogs(t *testing.T) {
	ctx := context.Background()
	s := startServer(t, nil, -1)
	r, _, logs := newTestRequests(t, s, 2*time.Second, nil)
	sent := make(chan *messagingv1.TailLogsRequest, 4)
	var current atomic.Pointer[[]byte]
	received := respond(t, s, subjects.AgentRPCLogsTail, func(data []byte) []byte {
		req := &messagingv1.TailLogsRequest{}
		_ = proto.Unmarshal(data, req)
		sent <- req
		return *current.Load()
	})
	entries := []*messagingv1.TailEntry{
		{TimestampUnixNano: 2, Stream: messagingv1.LogEntry_STREAM_STDERR, Data: []byte("older"), DataTruncated: true},
		{TimestampUnixNano: 1, Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte("newer, stamped earlier")},
	}
	ok := encode(&messagingv1.TailLogsResponse{Entries: entries, Truncated: true})
	current.Store(&ok)
	until := time.Date(2026, 9, 26, 12, 0, 0, 123456789, time.UTC)

	resp, err := r.TailLogs(ctx, testHost, cid1, 5, until)
	if err != nil || !resp.GetTruncated() || len(resp.GetEntries()) != len(entries) {
		t.Fatalf("TailLogs = %v, %v; want %d entries, truncated and no error", resp, err, len(entries))
	}
	for i, e := range resp.GetEntries() {
		if !proto.Equal(e, entries[i]) {
			t.Errorf("entry %d = %v, want %v (reply order, unchanged)", i, e, entries[i])
		}
	}
	req := <-sent
	want := &messagingv1.TailLogsRequest{RequestId: req.GetRequestId(), RequesterId: "backend-b02-test", ContainerId: cid1,
		TailLines: 5, UntilUnixNano: until.UnixNano(), IncludeStdout: true, IncludeStderr: true}
	if !hex32.MatchString(req.GetRequestId()) || !proto.Equal(req, want) {
		t.Errorf("request %v, want %v with a 32-hex request_id", req, want)
	}

	// C5: the zero Time is the default, 0 on the wire, so the host's daemon cuts at its own now.
	if _, err := r.TailLogs(ctx, testHost, cid1, 5, time.Time{}); err != nil {
		t.Fatalf("TailLogs(zero until) = %v, want no error", err)
	}
	req = <-sent
	want.RequestId, want.UntilUnixNano = req.GetRequestId(), 0
	if !proto.Equal(req, want) {
		t.Errorf("zero until: request %v, want %v", req, want)
	}

	// C6: the epoch would encode as 0 and silently drop the bound; past 2262 UnixNano overflows.
	for _, bad := range []time.Time{time.Unix(0, 0), time.Unix(0, math.MaxInt64).Add(time.Nanosecond)} {
		if resp, err := r.TailLogs(ctx, testHost, cid1, 0, bad); resp != nil || err == nil {
			t.Errorf("TailLogs(until %v) = %v, %v; want an error before sending", bad, resp, err)
		}
	}
	if n := received.Load(); n != 2 {
		t.Errorf("responder received %d requests, want 2: a non-zero until outside the range must send nothing", n)
	}

	const secret = "secret-detail"
	busy := encode(&messagingv1.TailLogsResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED, ErrorMessage: secret})
	current.Store(&busy)
	resp, err = r.TailLogs(ctx, testHost, cid1, 0, until)
	if resp != nil || !errors.Is(err, ErrStreamLimitExceeded) || strings.Contains(err.Error(), secret) {
		t.Errorf("LIMIT_EXCEEDED: %v, %v; want ErrStreamLimitExceeded without the error_message", resp, err)
	}
	if strings.Contains(logs.String(), secret) || !logLine(logs, "WARN", "nats request failed", attr("error_code", "ERROR_CODE_LIMIT_EXCEEDED")) {
		t.Errorf("want one Warn failed line naming the code and no error_message\n%s", logs)
	}
}

// L1-M5-B15 T1 — StatsWindow sends one GetStatsWindowRequest on AgentRPCStatsWindow and returns
// the samples and truncated unchanged; LIMIT_EXCEEDED is ErrStreamLimitExceeded without the
// error_message; a reply naming another host or container is refused whole and counted once
// under the requested host (AC3, AC4; invariant 8, D2, D13).
func TestStatsWindow(t *testing.T) {
	ctx := context.Background()
	s := startServer(t, nil, -1)
	r, _, logs := newTestRequests(t, s, 2*time.Second, nil)
	sent := make(chan *messagingv1.GetStatsWindowRequest, 4)
	var current atomic.Pointer[[]byte]
	respond(t, s, subjects.AgentRPCStatsWindow, func(data []byte) []byte {
		req := &messagingv1.GetStatsWindowRequest{}
		_ = proto.Unmarshal(data, req)
		sent <- req
		return *current.Load()
	})
	reply := func(m *messagingv1.GetStatsWindowResponse) { b := encode(m); current.Store(&b) }
	window := func() []*messagingv1.ContainerStats {
		out := make([]*messagingv1.ContainerStats, 3)
		for i := range out {
			out[i] = &messagingv1.ContainerStats{HostId: testHost, ContainerId: cid1,
				TimestampUnixNano: int64(i + 1), MemoryUsedBytes: uint64(1000 * (i + 1))}
		}
		return out
	}

	samples := window()
	reply(&messagingv1.GetStatsWindowResponse{Samples: samples, Truncated: true})
	resp, err := r.StatsWindow(ctx, testHost, cid1)
	if err != nil || !resp.GetTruncated() || len(resp.GetSamples()) != len(samples) {
		t.Fatalf("StatsWindow = %v, %v; want %d samples, truncated and no error", resp, err, len(samples))
	}
	for i, got := range resp.GetSamples() {
		if !proto.Equal(got, samples[i]) {
			t.Errorf("sample %d = %v, want %v (reply order, unchanged)", i, got, samples[i])
		}
	}
	req := <-sent
	want := &messagingv1.GetStatsWindowRequest{RequestId: req.GetRequestId(), RequesterId: "backend-b02-test", ContainerId: cid1}
	if !hex32.MatchString(req.GetRequestId()) || !proto.Equal(req, want) {
		t.Errorf("request %v, want %v with a 32-hex request_id", req, want)
	}

	const secret = "secret-detail"
	reply(&messagingv1.GetStatsWindowResponse{ErrorCode: messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED, ErrorMessage: secret})
	resp, err = r.StatsWindow(ctx, testHost, cid1)
	if resp != nil || !errors.Is(err, ErrStreamLimitExceeded) || strings.Contains(err.Error(), secret) {
		t.Errorf("LIMIT_EXCEEDED: %v, %v; want ErrStreamLimitExceeded without the error_message", resp, err)
	}
	if strings.Contains(logs.String(), secret) || !logLine(logs, "WARN", "nats request failed", attr("error_code", "ERROR_CODE_LIMIT_EXCEEDED")) {
		t.Errorf("want one Warn failed line naming the code and no error_message\n%s", logs)
	}

	for _, row := range []struct {
		name   string
		spoof  func([]*messagingv1.ContainerStats)
		reason admission.Reason
	}{
		{"host", func(w []*messagingv1.ContainerStats) { w[1].HostId, w[2].HostId = otherHost, otherHost }, admission.ReasonHostMismatch},
		{"container", func(w []*messagingv1.ContainerStats) { w[1].ContainerId = cid2 }, admission.ReasonContainerMismatch},
	} {
		t.Run(row.name, func(t *testing.T) {
			w := window()
			row.spoof(w)
			reply(&messagingv1.GetStatsWindowResponse{Samples: w})
			resp, err := r.StatsWindow(ctx, testHost, cid1)
			if resp != nil || !errors.Is(err, ErrUnexpectedReply) || !errors.Is(err, admission.ErrSubjectMismatch) {
				t.Errorf("StatsWindow = %v, %v; want nil and ErrUnexpectedReply + admission.ErrSubjectMismatch", resp, err)
			}
			if n := r.rejections.Count(testHost, row.reason); n != 1 {
				t.Errorf("rejections(%s, %s) = %d, want 1 per reply", testHost, row.reason, n)
			}
			if n := strings.Count(logs.String(), attr("reason", string(row.reason))); n != 1 ||
				!logLine(logs, "WARN", "nats request failed", attr("reason", string(row.reason))) {
				t.Errorf("want exactly one Warn failed line with reason %s, got %d\n%s", row.reason, n, logs)
			}
			if strings.Contains(logs.String(), otherHost) || strings.Contains(logs.String(), cid2) {
				t.Errorf("request logs carry a payload id\n%s", logs)
			}
		})
	}
}
