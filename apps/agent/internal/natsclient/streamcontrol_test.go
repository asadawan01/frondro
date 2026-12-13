package natsclient

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The six stream-control subjects are tested through the wire, against an in-process
// nats-server and a registry whose opener is a counting double. Nothing here needs a daemon,
// a network or a clock: "one open, the first requester's options" and "a stats request
// builds a stats key" are both read off those doubles rather than inferred.

const (
	runningID = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"
	secondID  = "b1b2c3d4e5f60718293a4b5c6d7e8f90b1b2c3d4e5f60718293a4b5c6d7e8f90"
	thirdID   = "c1b2c3d4e5f60718293a4b5c6d7e8f90c1b2c3d4e5f60718293a4b5c6d7e8f90"
	absentID  = "d1b2c3d4e5f60718293a4b5c6d7e8f90d1b2c3d4e5f60718293a4b5c6d7e8f90"
)

// fakeSource is the minimum stream.Source: it emits nothing and closes exactly once.
type fakeSource struct {
	key     stream.Key
	entries chan *messagingv1.LogEntry
	once    sync.Once
}

func (s *fakeSource) Key() stream.Key                       { return s.key }
func (s *fakeSource) Entries() <-chan *messagingv1.LogEntry { return s.entries }
func (s *fakeSource) Close() error                          { s.once.Do(func() { close(s.entries) }); return nil }

// openCall is one OpenFunc invocation as the double saw it.
type openCall struct {
	key  stream.LogicalKey
	opts stream.OpenOptions
}

// countingOpener records the key and the OpenOptions of every open. A second open for a key
// that already has one would show up as a second call, which is how "joins what exists" is
// proven from the RPC side rather than assumed.
type countingOpener struct {
	mu    sync.Mutex
	calls []openCall
}

func (o *countingOpener) open(_ context.Context, key stream.LogicalKey, opts stream.OpenOptions) (stream.Source, error) {
	o.mu.Lock()
	o.calls = append(o.calls, openCall{key: key, opts: opts})
	o.mu.Unlock()
	return &fakeSource{
		key:     stream.Key{HostID: key.HostID, ContainerID: key.ContainerID, StreamGeneration: opts.NewGeneration()},
		entries: make(chan *messagingv1.LogEntry, 1),
	}, nil
}

func (o *countingOpener) recorded() []openCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]openCall(nil), o.calls...)
}

func (o *countingOpener) opens() int { o.mu.Lock(); defer o.mu.Unlock(); return len(o.calls) }

// fakeStatsSource and countingStatsOpener are the stats half of the same double. They are
// separate objects from the log pair on purpose: the copy-paste hazard D12 guards against is
// a stats route building a *logs* key, and that is only visible when the two are counted apart.
type fakeStatsSource struct {
	key     stream.Key
	samples chan *messagingv1.ContainerStats
	once    sync.Once
}

func (s *fakeStatsSource) Key() stream.Key { return s.key }
func (s *fakeStatsSource) Samples() <-chan *messagingv1.ContainerStats {
	return s.samples
}
func (s *fakeStatsSource) Close() error { s.once.Do(func() { close(s.samples) }); return nil }

type countingStatsOpener struct {
	mu    sync.Mutex
	calls []stream.LogicalKey
}

func (o *countingStatsOpener) open(_ context.Context, key stream.LogicalKey,
	opts stream.OpenOptions) (stream.StatsSource, error) {
	o.mu.Lock()
	o.calls = append(o.calls, key)
	o.mu.Unlock()
	return &fakeStatsSource{
		key:     stream.Key{HostID: key.HostID, ContainerID: key.ContainerID, StreamGeneration: opts.NewGeneration()},
		samples: make(chan *messagingv1.ContainerStats, 1),
	}, nil
}

func (o *countingStatsOpener) recorded() []stream.LogicalKey {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]stream.LogicalKey(nil), o.calls...)
}

// newTestRegistry builds a registry over o with a sink that discards, so a case observes the
// registry's decisions and nothing else.
func newTestRegistry(t *testing.T, o *countingOpener, so *countingStatsOpener,
	tunes ...func(*stream.RegistryConfig)) *stream.Registry {
	t.Helper()
	cfg := stream.RegistryConfig{
		HostID: testHost,
		Open:   o.open,
		NewSink: func(stream.LogicalKey, string) (stream.SinkFunc, error) {
			return func(context.Context, *messagingv1.LogBatch) error { return nil }, nil
		},
		OpenStats: so.open,
		NewStatsSink: func(stream.LogicalKey) (stream.StatsSinkFunc, error) {
			return func(context.Context, *messagingv1.ContainerStats) error { return nil }, nil
		},
		Limits:  stream.BatchLimits{MaxDelay: time.Second, MaxEntries: 2, MaxBytes: 1 << 20},
		Metrics: metrics.NewAgent(),
	}
	for _, tune := range tunes {
		tune(&cfg)
	}
	reg, err := stream.NewRegistry(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	return reg
}

// controlAgent is a live agent with all eleven routes registered over a counted registry.
type controlAgent struct {
	client      *Client
	requester   *nats.Conn
	logs        *syncBuffer
	reg         *stream.Registry
	metrics     *metrics.Agent
	opener      *countingOpener
	statsOpener *countingStatsOpener
	eng         *testEngine
}

func newControlAgent(t *testing.T, fake docker.Fake, tunes ...func(*stream.RegistryConfig)) *controlAgent {
	t.Helper()
	eng := &testEngine{Fake: &fake}
	opener, statsOpener := &countingOpener{}, &countingStatsOpener{}
	m := metrics.NewAgent()
	tunes = append([]func(*stream.RegistryConfig){func(c *stream.RegistryConfig) { c.Metrics = m }}, tunes...)
	reg := newTestRegistry(t, opener, statsOpener, tunes...)
	c, _, requester, logs := agentWithRequests(t, eng, 0, func(cfg *RequestsConfig) {
		cfg.Registry = reg
		cfg.DefaultTailLines = 500
	})
	return &controlAgent{
		client: c, requester: requester, logs: logs, reg: reg, metrics: m,
		opener: opener, statsOpener: statsOpener, eng: eng,
	}
}

// running is the Fake every case starts from: three containers the daemon reports RUNNING.
func running() docker.Fake {
	detail := func(id string, state messagingv1.ContainerState) *messagingv1.ContainerDetail {
		return &messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{ContainerId: id, State: state}}
	}
	return docker.Fake{Containers: []*messagingv1.ContainerDetail{
		detail(runningID, messagingv1.ContainerState_CONTAINER_STATE_RUNNING),
		detail(secondID, messagingv1.ContainerState_CONTAINER_STATE_RUNNING),
		detail(thirdID, messagingv1.ContainerState_CONTAINER_STATE_RUNNING),
	}}
}

// statsStartReq is startReq on the stats route: the log-only fields are left at zero, which
// is what a stats start carries on the wire (spec MVP-M3-A12 §6.5).
func statsStartReq(id, requester string) *messagingv1.StartStreamRequest {
	return &messagingv1.StartStreamRequest{
		RequestId: "r-" + requester, RequesterId: requester, HostId: testHost, ContainerId: id,
		StreamType: "stats", LeaseSeconds: 45,
	}
}

func startReq(id, requester string) *messagingv1.StartStreamRequest {
	return &messagingv1.StartStreamRequest{
		RequestId: "r-" + requester, RequesterId: requester, HostId: testHost, ContainerId: id,
		StreamType: "logs", LeaseSeconds: 45, TailLines: 250, IncludeStdout: true, IncludeStderr: true,
	}
}

// ask marshals req, sends it and decodes the reply; raw is the reply exactly as it went out.
func (a *controlAgent) ask(t *testing.T, ctor func(string) (string, error), req proto.Message) (*messagingv1.StreamControlResponse, []byte) {
	t.Helper()
	payload, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	return a.askRaw(t, ctor, payload)
}

func (a *controlAgent) askRaw(t *testing.T, ctor func(string) (string, error), payload []byte) (*messagingv1.StreamControlResponse, []byte) {
	t.Helper()
	subject := rpcSubject(t, ctor, testHost)
	msg, err := a.requester.Request(subject, payload, 2*time.Second)
	if err != nil {
		t.Fatalf("request %s: %v\n%s", subject, err, a.logs)
	}
	var resp messagingv1.StreamControlResponse
	if err := proto.Unmarshal(msg.Data, &resp); err != nil {
		t.Fatalf("reply on %s does not decode as StreamControlResponse: %v", subject, err)
	}
	return &resp, msg.Data
}

// assertRejected is the whole of AC3 for one reply: the named code, its fixed text, nothing
// accepted and no generation invented.
func assertRejected(t *testing.T, resp *messagingv1.StreamControlResponse, code messagingv1.ErrorCode, message string) {
	t.Helper()
	if resp.GetAccepted() || resp.GetErrorCode() != code || resp.GetErrorMessage() != message ||
		resp.GetStreamGeneration() != "" {
		t.Errorf("reply %v; want accepted=false, %v, %q and no generation", resp, code, message)
	}
}

// T1 — every one of the six subjects answers with a decodable StreamControlResponse, and
// since MVP-M3-A12 all six accept and name a generation (AC1, AC2).
func TestStreamControlAnswersAllSixSubjects(t *testing.T) {
	a := newControlAgent(t, running())
	rows := []struct {
		name     string
		ctor     func(string) (string, error)
		req      proto.Message
		accepted bool
		code     messagingv1.ErrorCode
		message  string
	}{
		{"logs_start", subjects.AgentRPCLogsStart, startReq(runningID, "req-1"), true, 0, ""},
		{"logs_renew", subjects.AgentRPCLogsRenew, &messagingv1.RenewStreamRequest{
			RequestId: "r-renew", RequesterId: "req-1", HostId: testHost, ContainerId: runningID,
			StreamType: "logs", LeaseSeconds: 45}, true, 0, ""},
		{"logs_stop", subjects.AgentRPCLogsStop, &messagingv1.StopStreamRequest{
			RequestId: "r-stop", RequesterId: "req-1", HostId: testHost, ContainerId: runningID,
			StreamType: "logs"}, true, 0, ""},
		{"stats_start", subjects.AgentRPCStatsStart, statsStartReq(secondID, "req-2"), true, 0, ""},
		{"stats_renew", subjects.AgentRPCStatsRenew, &messagingv1.RenewStreamRequest{
			RequestId: "r-sr", RequesterId: "req-2", HostId: testHost, ContainerId: secondID,
			StreamType: "stats", LeaseSeconds: 45}, true, 0, ""},
		{"stats_stop", subjects.AgentRPCStatsStop, &messagingv1.StopStreamRequest{
			RequestId: "r-ss", RequesterId: "req-2", HostId: testHost, ContainerId: secondID,
			StreamType: "stats"}, true, 0, ""},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			resp, _ := a.ask(t, r.ctor, r.req)
			if !r.accepted {
				assertRejected(t, resp, r.code, r.message)
				return
			}
			if !resp.GetAccepted() || resp.GetStreamGeneration() == "" ||
				resp.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || resp.GetErrorMessage() != "" {
				t.Errorf("reply %v; want accepted=true with a generation and no error", resp)
			}
		})
	}
	assertNoFatal(t, a.client)
}

// T2 — the rejection codes the card names, each with its fixed text and with nothing opened:
// a container Docker does not know, a down daemon, an id the Engine refuses, an empty id, an
// undecodable payload and a stream_type the route does not serve (AC1, AC3).
func TestStartLogStreamRejectionCodes(t *testing.T) {
	rows := []struct {
		name    string
		down    bool
		req     *messagingv1.StartStreamRequest
		raw     []byte
		code    messagingv1.ErrorCode
		message string
	}{
		{name: "unknown_container", req: startReq(absentID, "req-1"),
			code: messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND, message: "container not found"},
		{name: "docker_down", down: true, req: startReq(runningID, "req-1"),
			code: messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, message: "docker unavailable"},
		{name: "container_id_not_hex", req: startReq("not-a-container-id", "req-1"),
			code: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, message: "invalid request"},
		{name: "container_id_empty", req: startReq("", "req-1"),
			code: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, message: "invalid request"},
		{name: "undecodable_payload", raw: []byte{0x0a, 0x05},
			code: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, message: "invalid request"},
		{name: "stream_type_is_not_the_route_s", req: func() *messagingv1.StartStreamRequest {
			r := startReq(runningID, "req-1")
			r.StreamType = "stats"
			return r
		}(), code: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, message: "invalid request"},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			fake := running()
			fake.Down = r.down
			a := newControlAgent(t, fake)
			var resp *messagingv1.StreamControlResponse
			if r.raw != nil {
				resp, _ = a.askRaw(t, subjects.AgentRPCLogsStart, r.raw)
			} else {
				resp, _ = a.ask(t, subjects.AgentRPCLogsStart, r.req)
			}
			assertRejected(t, resp, r.code, r.message)
			if n := a.opener.opens(); n != 0 {
				t.Errorf("OpenFunc called %d times for a rejected start, want 0", n)
			}
			assertNoFatal(t, a.client)
		})
	}
}

// T3 — CONTAINER_NOT_RUNNING, the code nothing on the agent produced before this task: the
// pre-flight inspect is the only place run state is known, and a container in any other state
// is refused before Docker is asked for a log stream (AC3; D3).
func TestStartLogStreamContainerNotRunning(t *testing.T) {
	for _, state := range []messagingv1.ContainerState{
		messagingv1.ContainerState_CONTAINER_STATE_EXITED,
		messagingv1.ContainerState_CONTAINER_STATE_CREATED,
		messagingv1.ContainerState_CONTAINER_STATE_PAUSED,
	} {
		t.Run(strings.ToLower(state.String()), func(t *testing.T) {
			a := newControlAgent(t, docker.Fake{Containers: []*messagingv1.ContainerDetail{
				{Container: &messagingv1.ContainerSummary{ContainerId: runningID, State: state}},
			}})
			resp, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(runningID, "req-1"))
			assertRejected(t, resp, messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_RUNNING, "container not running")
			if n := a.opener.opens(); n != 0 {
				t.Errorf("OpenFunc called %d times for a container that is not running, want 0", n)
			}
			assertNoFatal(t, a.client)
		})
	}
}

// T4 — the per-agent cap is a bound on Docker sources, not on requesters: a start that would
// be the third distinct source is refused with LIMIT_EXCEEDED, while a second requester joining
// one of the two that exist is still accepted at the cap (AC1, AC3; D16).
func TestStartLogStreamOverCapReturnsLimitExceeded(t *testing.T) {
	a := newControlAgent(t, running(), func(cfg *stream.RegistryConfig) { cfg.MaxSources = 2 })

	for _, id := range []string{runningID, secondID} {
		resp, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(id, "req-1"))
		if !resp.GetAccepted() {
			t.Fatalf("start on %s below the cap: %v", id[:8], resp)
		}
	}
	resp, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(thirdID, "req-1"))
	assertRejected(t, resp, messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED, "stream limit exceeded")
	if n := a.opener.opens(); n != 2 {
		t.Errorf("OpenFunc called %d times with a cap of 2, want 2", n)
	}

	joined, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(runningID, "req-2"))
	if !joined.GetAccepted() || joined.GetStreamGeneration() == "" {
		t.Errorf("a join at the cap was refused: %v — the cap bounds sources, not requesters", joined)
	}
	if n := a.opener.opens(); n != 2 {
		t.Errorf("OpenFunc called %d times after the join, want 2", n)
	}
	assertNoFatal(t, a.client)
}

// T5 — the Done-when clause's last sentence: a second requester with different tail_lines
// joins the generation that exists instead of reopening it, and its join costs no Docker
// round trip at all (AC1, AC4; D14).
func TestStartLogStreamJoinsExistingGeneration(t *testing.T) {
	a := newControlAgent(t, running())

	first, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(runningID, "req-1"))
	if !first.GetAccepted() || first.GetStreamGeneration() == "" {
		t.Fatalf("first start: %v\n%s", first, a.logs)
	}
	dockerCalls := a.eng.calls.Load()

	second := startReq(runningID, "req-2")
	second.TailLines, second.IncludeStdout, second.IncludeStderr = 17, true, false
	joined, _ := a.ask(t, subjects.AgentRPCLogsStart, second)

	if !joined.GetAccepted() || joined.GetStreamGeneration() != first.GetStreamGeneration() {
		t.Errorf("second start replied %v; want accepted on generation %q", joined, first.GetStreamGeneration())
	}
	calls := a.opener.recorded()
	if len(calls) != 1 {
		t.Fatalf("OpenFunc called %d times for two starts on one key, want exactly 1", len(calls))
	}
	if calls[0].opts.TailLines != 250 || !calls[0].opts.IncludeStdout || !calls[0].opts.IncludeStderr {
		t.Errorf("the open carried %+v, want the first requester's options", calls[0].opts)
	}
	if n := a.eng.calls.Load(); n != dockerCalls {
		t.Errorf("the join made %d Docker calls, want 0 — a join inspects nothing", n-dockerCalls)
	}
	assertNoFatal(t, a.client)
}

// T6 — the wire lease is bounded here and nowhere else: 0 still means the registry's
// configured default, every positive value is granted clamped into [30s, 60s] rather than
// refused, and no value on the wire can construct a negative duration, so stream.LeaseNoExpiry
// stays unreachable from the network (AC5; D7, D15).
func TestStartLeaseSecondsBounding(t *testing.T) {
	rows := []struct {
		name    string
		seconds uint32
		want    time.Duration
		clamped bool
	}{
		{"zero_defers_to_the_registry_default", 0, 0, false},
		{"below_the_floor_is_raised", 5, MinWireLease, true},
		{"inside_the_window_is_honoured", 45, 45 * time.Second, false},
		{"above_the_ceiling_is_lowered", 3600, MaxWireLease, true},
		{"widest_uint32_does_not_overflow", math.MaxUint32, MaxWireLease, true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			buf := &syncBuffer{}
			h := &requestHandlers{log: logging.New(buf, slog.LevelDebug)}
			got := h.wireLease(h.log, r.seconds)
			if got != r.want {
				t.Errorf("wireLease(%d) = %v, want %v", r.seconds, got, r.want)
			}
			if got < 0 {
				t.Errorf("wireLease(%d) = %v, a never-expiring lease — unreachable from the wire", r.seconds, got)
			}
			if clamped := logged(buf.String(), "lease clamped"); clamped != r.clamped {
				t.Errorf("lease clamped logged = %v, want %v\n%s", clamped, r.clamped, buf)
			}
		})
	}

	t.Run("an_over_bound_request_is_accepted_not_rejected", func(t *testing.T) {
		a := newControlAgent(t, running())
		req := startReq(runningID, "req-1")
		req.LeaseSeconds = 3600
		resp, _ := a.ask(t, subjects.AgentRPCLogsStart, req)
		if !resp.GetAccepted() {
			t.Errorf("an hour-long lease was refused: %v — it is clamped, never rejected", resp)
		}
		assertNoFatal(t, a.client)
	})
}

// T7 — tail_lines and the include flags as they reach the opener: 0 means the agent's
// configured DEFAULT_TAIL_LINES, a value over docker.MaxTailLines is clamped down, and the
// flags are passed through untouched. The both-false → both-streams normalisation deliberately
// lives one layer down, in docker.LogOptions.validate, so every caller of that package shares
// it; docker/logs_test.go asserts it against the daemon's own query string (AC4; D8, D9).
func TestStartTailLinesAndIncludeFlagNormalisation(t *testing.T) {
	rows := []struct {
		name           string
		id             string
		tail           uint32
		stdout, errOut bool
		wantTail       int
	}{
		{"zero_takes_default_tail_lines", runningID, 0, true, true, 500},
		{"above_the_ceiling_is_clamped", secondID, 10000, true, true, docker.MaxTailLines},
		{"in_range_is_honoured_and_flags_pass_through", thirdID, 250, true, false, 250},
	}
	a := newControlAgent(t, running())
	for i, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			req := startReq(r.id, "req-1")
			req.TailLines, req.IncludeStdout, req.IncludeStderr = r.tail, r.stdout, r.errOut
			if resp, _ := a.ask(t, subjects.AgentRPCLogsStart, req); !resp.GetAccepted() {
				t.Fatalf("start: %v\n%s", resp, a.logs)
			}
			got := a.opener.recorded()[i].opts
			if got.TailLines != r.wantTail || got.IncludeStdout != r.stdout || got.IncludeStderr != r.errOut {
				t.Errorf("the open carried %+v, want tail %d and flags %v/%v", got, r.wantTail, r.stdout, r.errOut)
			}
			if got.NewGeneration == nil {
				t.Error("the open carried no generation minter — the registry must supply its own")
			}
		})
	}
	assertNoFatal(t, a.client)
}

// T8 (MVP-M3-A12 T19-T21, replacing the A10 case that asserted the three subjects rejected) —
// the stats triple round-trips through the registry on its own lease, and the start row
// carries the guard D12 exists for: decodeControl is parameterised by the route's stream
// type, so a stats request must build a **stats** key. A prologue copy-pasted with
// StreamTypeLogs left in would build a logs key from a stats request, join that container's
// log stream and put stats behind the JetStream sink — accepted=true either way, and nothing
// about the reply would look wrong (AC2; invariant 6).
func TestStatsControlRoundTrip(t *testing.T) {
	a := newControlAgent(t, running())
	// A log stream on the same container first: a stats route that built a logs key would
	// silently join *this* source, and the open counts below are what catch it.
	logStart, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(runningID, "req-1"))
	if !logStart.GetAccepted() {
		t.Fatalf("setting up the log stream: %v\n%s", logStart, a.logs)
	}

	var generation string
	rows := []struct {
		name  string
		ctor  func(string) (string, error)
		req   proto.Message
		after func(*testing.T)
	}{
		{name: "stats_start", ctor: subjects.AgentRPCStatsStart, req: statsStartReq(runningID, "req-1"),
			after: func(t *testing.T) { assertAC7(t, a) }},
		{name: "stats_renew", ctor: subjects.AgentRPCStatsRenew, req: &messagingv1.RenewStreamRequest{
			RequestId: "r-sr", RequesterId: "req-1", HostId: testHost, ContainerId: runningID,
			StreamType: "stats", LeaseSeconds: 45}},
		{name: "stats_stop", ctor: subjects.AgentRPCStatsStop, req: &messagingv1.StopStreamRequest{
			RequestId: "r-ss", RequesterId: "req-1", HostId: testHost, ContainerId: runningID,
			StreamType: "stats"}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			resp, _ := a.ask(t, r.ctor, r.req)
			if !resp.GetAccepted() || resp.GetStreamGeneration() == "" {
				t.Fatalf("%s replied %v; want accepted=true with a stream_generation\n%s", r.name, resp, a.logs)
			}
			if generation == "" {
				generation = resp.GetStreamGeneration()
			}
			if got := resp.GetStreamGeneration(); got != generation {
				t.Errorf("%s names generation %q, want the one in force %q", r.name, got, generation)
			}
			if r.after != nil {
				r.after(t)
			}
		})
	}

	opened := a.statsOpener.recorded()
	if len(opened) != 1 {
		t.Fatalf("OpenStats was called %d times for one stats lease, want exactly 1", len(opened))
	}
	if opened[0].StreamType != stream.StreamTypeStats {
		t.Errorf("the registry received stream type %q from a stats request, want %q",
			opened[0].StreamType, stream.StreamTypeStats)
	}
	if n := a.opener.opens(); n != 1 {
		t.Errorf("the log OpenFunc was called %d times, want the 1 from the log start — a stats "+
			"request must not build a logs key", n)
	}
	// The log lease is untouched by the whole stats exchange: the two keys are separate.
	renewed, _ := a.ask(t, subjects.AgentRPCLogsRenew, &messagingv1.RenewStreamRequest{
		RequestId: "r-check", RequesterId: "req-1", ContainerId: runningID, StreamType: "logs"})
	if !renewed.GetAccepted() || renewed.GetStreamGeneration() != logStart.GetStreamGeneration() {
		t.Errorf("the log lease reads %v after the stats exchange; want it untouched on %q",
			renewed, logStart.GetStreamGeneration())
	}
	assertNoFatal(t, a.client)
}

// assertAC7 is the regression check, made where one log source and one stats source are both
// open on the same container: the log-named gauge counts only the log source, the lease gauge
// counts both, and AgentHeartbeat.active_stats_streams is a real number taken from the
// registry rather than the hard zero it was before MVP-M3-A12 (AC7; D4, D5).
//
// It lives inside the stats round trip rather than in a case of its own because this is the
// only place in the suite where the whole composition — registry, gauges and heartbeat — is
// live at once. The "no tenth metric name" half is TestMetricSetMatchesScope's, unchanged.
func assertAC7(t *testing.T, a *controlAgent) {
	t.Helper()
	hb, err := NewHeartbeat(&Client{}, HeartbeatConfig{
		HostID: testHost, AgentID: testHost, AgentVersion: "test", Interval: time.Second,
		Metrics:            a.metrics,
		ActiveStatsStreams: func() uint32 { return uint32(a.reg.ActiveStatsStreams()) }, //nolint:gosec // G115: a source count
	})
	if err != nil {
		t.Fatalf("NewHeartbeat: %v", err)
	}
	if got := a.metrics.ActiveDockerLogStreams.Value(); got != 1 {
		t.Errorf("active_docker_log_streams = %d with one log and one stats source, want 1", got)
	}
	if got := a.metrics.ActiveStreamLeases.Value(); got != 2 {
		t.Errorf("active_stream_leases = %d, want 2 across both stream types", got)
	}
	if got := hb.Message().GetActiveStatsStreams(); got != 1 {
		t.Errorf("AgentHeartbeat.active_stats_streams = %d, want 1", got)
	}
}

// T9 — renew keeps the generation and never opens anything; a requester holding no lease is
// INVALID_REQUEST, because the remedy is a Start rather than a retry (AC1; D2).
func TestRenewLogStream(t *testing.T) {
	a := newControlAgent(t, running())
	started, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(runningID, "req-1"))
	if !started.GetAccepted() {
		t.Fatalf("start: %v\n%s", started, a.logs)
	}

	held, _ := a.ask(t, subjects.AgentRPCLogsRenew, &messagingv1.RenewStreamRequest{
		RequestId: "r-renew", RequesterId: "req-1", ContainerId: runningID, StreamType: "logs", LeaseSeconds: 45})
	if !held.GetAccepted() || held.GetStreamGeneration() != started.GetStreamGeneration() {
		t.Errorf("renew replied %v, want accepted on generation %q", held, started.GetStreamGeneration())
	}

	for _, r := range []struct {
		name, requester, container string
	}{
		{"unknown_requester", "req-nobody", runningID},
		{"unknown_key", "req-1", secondID},
	} {
		t.Run(r.name, func(t *testing.T) {
			resp, _ := a.ask(t, subjects.AgentRPCLogsRenew, &messagingv1.RenewStreamRequest{
				RequestId: "r-" + r.name, RequesterId: r.requester, ContainerId: r.container, StreamType: "logs"})
			assertRejected(t, resp, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, "invalid request")
		})
	}
	if n := a.opener.opens(); n != 1 {
		t.Errorf("OpenFunc called %d times across the case, want 1 — a renew opens nothing", n)
	}
	assertNoFatal(t, a.client)
}

// T10 — a stop reply says accepted, not closed: it names the generation the requester was
// holding and the source is still open behind it, to be closed by the sweeper after the idle
// grace. Stopping a key nobody holds is idempotent, not an error (AC1; D12).
func TestStopLogStreamRepliesAcceptedNotClosed(t *testing.T) {
	a := newControlAgent(t, running())
	started, _ := a.ask(t, subjects.AgentRPCLogsStart, startReq(runningID, "req-1"))
	if !started.GetAccepted() {
		t.Fatalf("start: %v\n%s", started, a.logs)
	}

	stopped, _ := a.ask(t, subjects.AgentRPCLogsStop, &messagingv1.StopStreamRequest{
		RequestId: "r-stop", RequesterId: "req-1", ContainerId: runningID, StreamType: "logs"})
	if !stopped.GetAccepted() || stopped.GetStreamGeneration() != started.GetStreamGeneration() {
		t.Errorf("stop replied %v, want accepted on generation %q", stopped, started.GetStreamGeneration())
	}
	key := stream.LogicalKey{HostID: testHost, ContainerID: runningID, StreamType: stream.StreamTypeLogs}
	if generation, live := a.reg.Generation(key); !live || generation != started.GetStreamGeneration() {
		t.Errorf("the source reads %q/%v after the stop; a stop drops a lease, it does not close a stream",
			generation, live)
	}

	unknown, _ := a.ask(t, subjects.AgentRPCLogsStop, &messagingv1.StopStreamRequest{
		RequestId: "r-stop-unknown", RequesterId: "req-1", ContainerId: secondID, StreamType: "logs"})
	if !unknown.GetAccepted() || unknown.GetStreamGeneration() != "" {
		t.Errorf("stop on a key nobody holds replied %v, want accepted with no generation", unknown)
	}
	assertNoFatal(t, a.client)
}

// T11 — no rejection reply carries the daemon host, the container id or the Engine's own error
// text, and a request with no reply subject publishes nothing and opens nothing (AC3).
func TestStreamControlReplyHygiene(t *testing.T) {
	t.Run("failure_text_is_fixed", func(t *testing.T) {
		fake := running()
		fake.Down, fake.Host = true, "tcp://secret-daemon:2375"
		a := newControlAgent(t, fake)
		for _, req := range []proto.Message{
			startReq(runningID, "req-1"),
			&messagingv1.RenewStreamRequest{RequestId: "r-n", RequesterId: "req-1", ContainerId: runningID},
			&messagingv1.StopStreamRequest{RequestId: "r-s", RequesterId: "req-1", ContainerId: absentID},
		} {
			ctor := subjects.AgentRPCLogsStart
			switch req.(type) {
			case *messagingv1.RenewStreamRequest:
				ctor = subjects.AgentRPCLogsRenew
			case *messagingv1.StopStreamRequest:
				ctor = subjects.AgentRPCLogsStop
			}
			_, raw := a.ask(t, ctor, req)
			for _, leak := range []string{"secret-daemon", runningID, absentID, "fake daemon down", "docker:"} {
				if bytes.Contains(raw, []byte(leak)) {
					t.Errorf("the reply to %T leaks %q", req, leak)
				}
			}
		}
		assertNoFatal(t, a.client)
	})

	t.Run("no_reply_subject_publishes_nothing", func(t *testing.T) {
		a := newControlAgent(t, running())
		payload, err := proto.Marshal(startReq(runningID, "req-noreply"))
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if err := a.requester.Publish(rpcSubject(t, subjects.AgentRPCLogsStart, testHost), payload); err != nil {
			t.Fatalf("publish: %v", err)
		}
		eventually(t, 2*time.Second, "the no-reply warning", func() bool {
			return logged(a.logs.String(), "rpc request without reply subject", `"request_id":"r-req-noreply"`)
		})
		if n := a.opener.opens(); n != 0 {
			t.Errorf("OpenFunc called %d times for a request with no reply subject, want 0", n)
		}
		assertNoFatal(t, a.client)
	})
}
