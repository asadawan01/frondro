package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

const ridB18 = "rid-b18"

// hexID is a run-time 64-hex fixture id: prefix, then pad repeated to length.
func hexID(prefix string, pad byte) string {
	return prefix + strings.Repeat(string(pad), 64-len(prefix))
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

// toolCalls decodes every "mcp tool call" record written so far.
func (s *syncBuffer) toolCalls(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(s.String()), "\n") {
		var m map[string]any
		if line != "" && json.Unmarshal([]byte(line), &m) == nil && m["msg"] == "mcp tool call" {
			out = append(out, m)
		}
	}
	return out
}

// fakeRegistry is an ordered host list whose Get validates exactly as hosts.Registry does.
type fakeRegistry struct {
	mu    sync.Mutex
	hosts []hosts.Host
	calls int
}

func (f *fakeRegistry) List(context.Context) ([]hosts.Host, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return slices.Clone(f.hosts), nil
}

func (f *fakeRegistry) Get(_ context.Context, hostID string) (hosts.Host, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if err := subjects.ValidateHostID(hostID); err != nil {
		return hosts.Host{}, err
	}
	for _, h := range f.hosts {
		if h.ID == hostID {
			return h, nil
		}
	}
	return hosts.Host{}, fmt.Errorf("%w: %q", hosts.ErrHostNotFound, hostID)
}

// fakeAuthz denies, or errors on, a host id (host checks) or a container id (container checks),
// and records the user of every check.
type fakeAuthz struct {
	mu         sync.Mutex
	deny, fail map[string]bool
	users      []string
}

func (f *fakeAuthz) check(u auth.User, key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.users = append(f.users, u.Username)
	if f.fail[key] {
		return false, errors.New("authz: policy store unreachable")
	}
	return !f.deny[key], nil
}

func (f *fakeAuthz) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.users)
}

func (f *fakeAuthz) CanViewHost(_ context.Context, u auth.User, hostID string) (bool, error) {
	return f.check(u, hostID)
}

func (f *fakeAuthz) CanViewContainer(_ context.Context, u auth.User, _, containerID string) (bool, error) {
	return f.check(u, containerID)
}

// CanAdminister fails closed: no MCP tool asks it (spec L1-M7-B20 D14).
func (f *fakeAuthz) CanAdminister(context.Context, auth.User) (bool, error) {
	return false, nil
}

type agentCall struct{ method, hostID, containerID string }

var fullHex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// fakeAgent answers per host, records every call, counts calls in flight, and fails the test on a
// GetContainer id that is not 64 lower-hex (invariant 4). hold runs inside ListContainers; the two
// pooled reads have their own scripting, readHold among it (spec L1-M6-B19 §10.3, G4).
type fakeAgent struct {
	t        *testing.T
	mu       sync.Mutex
	info     map[string]*messagingv1.HostInfo
	lists    map[string][]*messagingv1.ContainerSummary
	errs     map[string]error
	hold     map[string]func(ctx context.Context) error
	calls    []agentCall
	inflight atomic.Int32

	tails     map[string]*messagingv1.TailLogsResponse
	windows   map[string]*messagingv1.GetStatsWindowResponse
	readErrs  map[string]error
	busy      map[string]int                                        // leading LIMIT_EXCEEDED replies
	readHold  map[string]func(ctx context.Context, op string) error // inside TailLogs/StatsWindow only
	pool      map[string]chan struct{}                              // the agent's pool of 4, taken without blocking
	tailArgs  []tailArg
	cur, peak map[string]int // concurrent reads, keyed op/host
}

type tailArg struct {
	hostID, containerID string
	lines               uint32
	until               time.Time
}

// read is the pooled reads' path: record the call, take a pool slot or refuse at once as the
// agent does, count concurrency, answer the scripted busy replies, then hold, then the error.
func (f *fakeAgent) read(ctx context.Context, op, hostID, containerID string) error {
	_, _ = f.begin(agentCall{op, hostID, containerID}) // begin's hold and errs are ListContainers' (G4)
	f.mu.Lock()
	pool := f.pool[hostID]
	f.mu.Unlock()
	if pool != nil {
		select {
		case pool <- struct{}{}:
			defer func() { <-pool }()
		default:
			return natsclient.ErrStreamLimitExceeded
		}
	}
	key := op + "/" + hostID
	f.mu.Lock()
	f.cur[key]++
	f.peak[key] = max(f.peak[key], f.cur[key])
	busy, hold, err := f.busy[hostID] > 0, f.readHold[hostID], f.readErrs[hostID]
	if busy {
		f.busy[hostID]--
	}
	f.mu.Unlock()
	defer func() { f.mu.Lock(); f.cur[key]--; f.mu.Unlock() }()
	if busy {
		return natsclient.ErrStreamLimitExceeded
	}
	if hold != nil {
		if herr := hold(ctx, op); herr != nil {
			return herr
		}
	}
	return err
}

func (f *fakeAgent) TailLogs(ctx context.Context, hostID, containerID string, lines uint32, until time.Time) (*messagingv1.TailLogsResponse, error) {
	defer f.inflight.Add(-1)
	f.mu.Lock()
	f.tailArgs = append(f.tailArgs, tailArg{hostID, containerID, lines, until})
	f.mu.Unlock()
	if err := f.read(ctx, "logs.tail", hostID, containerID); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := f.tails[hostID]; r != nil {
		return r, nil
	}
	return &messagingv1.TailLogsResponse{}, nil
}

func (f *fakeAgent) StatsWindow(ctx context.Context, hostID, containerID string) (*messagingv1.GetStatsWindowResponse, error) {
	defer f.inflight.Add(-1)
	if err := f.read(ctx, "stats.window", hostID, containerID); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := f.windows[hostID]; r != nil {
		return r, nil
	}
	return &messagingv1.GetStatsWindowResponse{}, nil
}

// count is how many op calls the fake has recorded since the last take.
func (f *fakeAgent) count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.method == op {
			n++
		}
	}
	return n
}

// peakOf is the most op reads that were ever in flight on hostID at once.
func (f *fakeAgent) peakOf(op, hostID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peak[op+"/"+hostID]
}

func (f *fakeAgent) begin(c agentCall) (func(context.Context) error, error) {
	f.inflight.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
	return f.hold[c.hostID], f.errs[c.hostID]
}

func (f *fakeAgent) take() []agentCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

func (f *fakeAgent) GetHostInfo(_ context.Context, hostID string) (*messagingv1.HostInfo, error) {
	defer f.inflight.Add(-1)
	if _, err := f.begin(agentCall{"host_info", hostID, ""}); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.info[hostID], nil
}

func (f *fakeAgent) ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error) {
	defer f.inflight.Add(-1)
	hold, err := f.begin(agentCall{"containers.list", hostID, ""})
	if hold != nil {
		if herr := hold(ctx); herr != nil {
			return nil, herr
		}
	}
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lists[hostID], nil
}

// GetContainer answers from the host's own list, with a start time and an exit code.
func (f *fakeAgent) GetContainer(_ context.Context, hostID, containerID string) (*messagingv1.ContainerDetail, error) {
	defer f.inflight.Add(-1)
	if !fullHex.MatchString(containerID) {
		f.t.Errorf("GetContainer(%q, %q): not a full 64-hex id from a list reply (invariant 4)", hostID, containerID)
	}
	if _, err := f.begin(agentCall{"container.get", hostID, containerID}); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.lists[hostID] {
		if c.GetContainerId() == containerID {
			return &messagingv1.ContainerDetail{Container: c, StartedAtUnixNano: t0.UnixNano(), ExitCode: 137}, nil
		}
	}
	return nil, natsclient.ErrContainerNotFound
}

// fakeStatus is the status source and the record store; an unscripted host is unknown, unseen.
type fakeStatus struct {
	states map[string]agents.State
	recs   map[string]agents.Liveness
}

func (f *fakeStatus) Status(hostID string) agents.State {
	if s, ok := f.states[hostID]; ok {
		return s
	}
	return agents.State{Status: agents.StatusUnknown}
}

func (f *fakeStatus) Get(hostID string) (agents.Liveness, bool) {
	rec, ok := f.recs[hostID]
	return rec, ok
}

func summary(id, name string, state messagingv1.ContainerState, image string) *messagingv1.ContainerSummary {
	return &messagingv1.ContainerSummary{ContainerId: id, Name: name, State: state, Image: image}
}

const (
	running = messagingv1.ContainerState_CONTAINER_STATE_RUNNING
	exited  = messagingv1.ContainerState_CONTAINER_STATE_EXITED
)

// toolFixture is the MCP handler behind RequireBearer on an httptest server, with h1 and h2
// registered, everything allowed, every host unknown, and an admin token.
type toolFixture struct {
	cfg      Config
	reg      *fakeRegistry
	authz    *fakeAuthz
	agent    *fakeAgent
	status   *fakeStatus
	logs     *syncBuffer
	srv      *httptest.Server
	token    string
	reader   *historytest.Reader // withArchive only
	state    *historytest.State
	stateErr map[string]error // a host's state read fails with it
}

type stateFunc func(ctx context.Context, hostID string) (*messagingv1.ArchiveState, error)

func (f stateFunc) State(ctx context.Context, hostID string) (*messagingv1.ArchiveState, error) {
	return f(ctx, hostID)
}

// withArchive gives the fixture a history.Service over the in-memory store and state, authorized by
// the fixture's fakeAuthz, as cmd/server builds it (spec L1-M9-B27 §8 step 11). Call it in setup.
func withArchive(t *testing.T, f *toolFixture) {
	t.Helper()
	f.reader, f.state, f.stateErr = historytest.NewReader(), historytest.NewState(), map[string]error{}
	src := stateFunc(func(ctx context.Context, hostID string) (*messagingv1.ArchiveState, error) {
		if err := f.stateErr[hostID]; err != nil {
			return nil, err
		}
		return f.state.State(ctx, hostID)
	})
	svc, err := history.New(history.Config{Reader: f.reader, State: src, Authorizer: f.authz,
		QueryTimeout: 10 * time.Second, ExportMaxLines: 1})
	if err != nil {
		t.Fatal(err)
	}
	f.cfg.History = svc
}

// newToolServer lets setup script the fakes and cfg before the server starts.
func newToolServer(t *testing.T, setup func(f *toolFixture)) *toolFixture {
	t.Helper()
	f := &toolFixture{
		reg:   &fakeRegistry{hosts: []hosts.Host{{ID: "h1", Name: "One"}, {ID: "h2", Name: "Two"}}},
		authz: &fakeAuthz{deny: map[string]bool{}, fail: map[string]bool{}},
		agent: &fakeAgent{t: t, info: map[string]*messagingv1.HostInfo{}, lists: map[string][]*messagingv1.ContainerSummary{},
			errs: map[string]error{}, hold: map[string]func(context.Context) error{},
			tails: map[string]*messagingv1.TailLogsResponse{}, windows: map[string]*messagingv1.GetStatsWindowResponse{},
			readErrs: map[string]error{}, busy: map[string]int{}, readHold: map[string]func(context.Context, string) error{},
			pool: map[string]chan struct{}{}, cur: map[string]int{}, peak: map[string]int{}},
		status: &fakeStatus{states: map[string]agents.State{}, recs: map[string]agents.Liveness{}},
		logs:   &syncBuffer{},
	}
	rid := func(context.Context) string { return ridB18 }
	f.cfg = Config{Logger: logging.New(f.logs, slog.LevelDebug), Hosts: f.reg, Requests: f.agent, Authorizer: f.authz,
		Status: f.status, Records: f.status, RequestID: rid, BusyRetryDelay: time.Millisecond}
	if setup != nil {
		setup(f)
	}
	store, token := adminTokenStore(t)
	f.srv = httptest.NewServer(RequireBearer(f.cfg.Logger, store, &fakeProvider{}, rid, nil, NewHandler(f.cfg)))
	t.Cleanup(f.srv.Close)
	f.token = token
	return f
}

type callResult struct {
	text       string // content[0].text
	isError    bool
	rpcError   bool // a JSON-RPC error instead of a result
	structured json.RawMessage
	raw        string
}

// call POSTs one tools/call as a lone stateless request, with the headers the SDK requires
// (§7 gotchas 1, 2).
func (f *toolFixture) call(t *testing.T, tool string, args any) callResult {
	t.Helper()
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": tool, "arguments": args}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, f.srv.URL, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", "2025-11-25")
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := f.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", tool, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("%s: %d %q %s; want 200 application/json", tool, resp.StatusCode, resp.Header.Get("Content-Type"), buf.String())
	}
	var env struct {
		Result *struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			StructuredContent json.RawMessage `json:"structuredContent"`
			IsError           bool            `json:"isError"`
		} `json:"result"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(buf.Bytes(), &env); err != nil {
		t.Fatalf("%s: decoding %s: %v", tool, buf.String(), err)
	}
	r := callResult{raw: buf.String(), rpcError: env.Error != nil}
	if env.Result != nil {
		r.isError, r.structured = env.Result.IsError, env.Result.StructuredContent
		if len(env.Result.Content) > 0 {
			r.text = env.Result.Content[0].Text
		}
	}
	return r
}

// ok fails unless the call succeeded, and decodes its structured content into v.
func (r callResult) ok(t *testing.T, what string, v any) {
	t.Helper()
	if r.isError || r.rpcError || json.Unmarshal(r.structured, v) != nil {
		t.Fatalf("%s: %s; want a successful structured result", what, r.raw)
	}
}

// refused fails unless the call is a tool error with code.
func (r callResult) refused(t *testing.T, what, code string) {
	t.Helper()
	if !r.isError || !strings.HasPrefix(r.text, code+": ") || r.structured != nil {
		t.Errorf("%s: isError %v, text %q, structured %s; want a %s tool error", what, r.isError, r.text, r.structured, code)
	}
}

type bearerTransport struct{ token string }

func (b bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

// T1 — through the SDK's own client: exactly the eleven tools, each read-only and not destructive,
// with the spec's required sets; a call through the same session proves the stateless handshake
// (spec L1-M6-B18 AC3, AC1; D13, D18; spec L1-M6-B19 AC8; spec L1-M9-B27 D18; spec L2-M2-B06 D17).
func TestToolSurface(t *testing.T) {
	f := newToolServer(t, nil)
	ctx := t.Context()
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "b18-test", Version: "1"}, nil)
	cs, err := client.Connect(ctx, &mcpsdk.StreamableClientTransport{Endpoint: f.srv.URL,
		HTTPClient: &http.Client{Transport: bearerTransport{f.token}}, DisableStandaloneSSE: true, MaxRetries: -1}, nil)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = cs.Close() }()
	list, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	want := map[string][]string{"list_hosts": nil, "get_host": {"host"}, "list_containers": nil, "get_container": {"container"},
		"get_container_logs": {"container"}, "search_container_logs": {"container", "query"}, "get_container_stats": {"container"},
		"get_container_stats_history": {"container", "since"}, "get_log_context": {"container", "cursor"},
		"get_log_histogram": {"container"}, "search_logs": {"query"}}
	var names []string
	for _, tool := range list.Tools {
		names = append(names, tool.Name)
		a := tool.Annotations
		if a == nil || !a.ReadOnlyHint || a.DestructiveHint == nil || *a.DestructiveHint {
			t.Errorf("%s: annotations %+v; want readOnlyHint true, destructiveHint false", tool.Name, a)
		}
		raw, _ := json.Marshal(tool.InputSchema)
		var schema struct {
			Required []string `json:"required"`
		}
		if err := json.Unmarshal(raw, &schema); err != nil || !slices.Equal(schema.Required, want[tool.Name]) {
			t.Errorf("%s: required %v (schema %s); want %v", tool.Name, schema.Required, raw, want[tool.Name])
		}
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"get_container", "get_container_logs", "get_container_stats", "get_container_stats_history",
		"get_host", "get_log_context", "get_log_histogram", "list_containers", "list_hosts", "search_container_logs", "search_logs"}) {
		t.Errorf("tools %v; want exactly the eleven read tools", names)
	}
	res, err := cs.CallTool(ctx, &mcpsdk.CallToolParams{Name: "list_hosts"})
	if err != nil || res.IsError {
		t.Fatalf("CallTool(list_hosts): %v, %+v", err, res)
	}
	if raw, _ := json.Marshal(res.StructuredContent); !strings.Contains(string(raw), `"hostId":"h1"`) {
		t.Errorf("list_hosts through the client: %s; want h1", raw)
	}
}

// T2 — one "mcp tool call" record per tools/call, the SDK-rejected and the unknown tool too, with
// the request id, tool, outcome, duration and only resolved ids; no argument, result or username
// text reaches the log (spec L1-M6-B18 AC8; D10). T2a–c: the three B19 tools return a line, a
// match and a stats value, and none of them is logged (spec L1-M6-B19 AC1, AC8; D22). T14 of
// L1-M9-B27 (AC4; D25): the three archive tools log their own names, an archive failure its code,
// a fallback ok, and no cursor, query or returned line. T6 of L2-M2-B06 (AC1, AC5): the stats
// history tool logs its name and ids, and not the value it returns.
func TestToolCallLog(t *testing.T) {
	webID := hexID("e1", 'e')
	cpu := 4242.4242 // a stats value only a leak would put in the log
	cur := logstore.Cursor{Key: logstore.Key{TimeUnixNano: t0.UnixNano(), Stream: "stderr"}, ContainerID: webID}.Encode()
	var down atomic.Bool
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		f.reader.Add(webID, logstore.Entry{Key: logstore.Key{TimeUnixNano: t0.UnixNano(), Stream: "stderr"}, Message: "WARN zz-result zz-arg-query"})
		f.state.Put("h1", archived(webID, "zz-arg-name", t0.UnixNano()-1, t0.UnixNano(), t0.UnixNano(), 0))
		f.reader.Hook = func(context.Context, historytest.Call) error {
			if down.Load() {
				return fmt.Errorf("%w: refused", logstore.ErrUnavailable)
			}
			return nil
		}
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "zz-arg-name", running, "zz-result-image")}
		f.agent.tails["h1"] = &messagingv1.TailLogsResponse{Entries: []*messagingv1.TailEntry{
			{TimestampUnixNano: t0.UnixNano(), Stream: messagingv1.LogEntry_STREAM_STDERR, Data: []byte("WARN zz-result zz-arg-query")}}}
		f.agent.windows["h1"] = &messagingv1.GetStatsWindowResponse{Samples: []*messagingv1.ContainerStats{
			{HostId: "h1", ContainerId: webID, TimestampUnixNano: t0.UnixNano(), CpuPercent: &cpu, MemoryUsedBytes: 1}}}
		store, state := withMetrics(t, f, t0)
		state.Set("h1", &messagingv1.MetricsState{HostId: "h1", UpdatedUnixNano: 1, ResolutionMs: 1000,
			Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: webID, LastSeenUnixNano: t0.UnixNano()}}})
		answer(store, map[string]map[int]float64{"raw avg_over_time container_memory_working_set_bytes": {0: 31337.5}})
	})
	returned := map[string]string{"get_container_logs": "zz-result", "search_container_logs": "zz-result", "get_container_stats": "4242.4242",
		"get_log_context": "zz-result", "search_logs": "zz-result", "get_container_stats_history": "31337.5"}
	for _, r := range []struct {
		tool                string
		args                any
		logged, outcome     string
		hostID, containerID string
		down                bool // the store refuses every read
	}{
		{"list_hosts", map[string]any{}, "list_hosts", "ok", "", "", false},
		{"list_hosts", map[string]any{"bogus": "zz-arg"}, "list_hosts", "invalid_arguments", "", "", false},
		{"get_host", map[string]any{"host": "zz-arg-host"}, "get_host", "host_not_found", "", "", false},
		{"list_containers", map[string]any{"state": "zz-arg"}, "list_containers", "invalid_arguments", "", "", false},
		{"get_container", map[string]any{"container": "zz-arg-name"}, "get_container", "ok", "h1", webID, false},
		{"get_container", map[string]any{"container": "zz-arg-name", "host": "h1"}, "get_container", "ok", "h1", webID, false},
		{"zz-arg-tool", map[string]any{}, "unknown", "protocol_error", "", "", false},
		{"get_container_logs", map[string]any{"container": "zz-arg-name", "level": "warn"}, "get_container_logs", "ok", "h1", webID, false},
		{"search_container_logs", map[string]any{"container": "zz-arg-name", "query": "zz-arg-query"}, "search_container_logs", "ok", "h1", webID, false},
		{"get_container_stats", map[string]any{"container": "zz-arg-name"}, "get_container_stats", "ok", "h1", webID, false},
		{"get_container_stats_history", map[string]any{"container": "zz-arg-name", "since": t0.Add(-time.Hour).Format(time.RFC3339),
			"until": t0.Format(time.RFC3339)}, "get_container_stats_history", "ok", "h1", webID, false},
		{"get_log_context", map[string]any{"container": "zz-arg-name", "cursor": cur}, "get_log_context", "ok", "h1", webID, false},
		{"search_logs", map[string]any{"query": "zz-arg-query", "host": "h1"}, "search_logs", "ok", "h1", "", false},
		{"get_log_histogram", map[string]any{"container": "zz-arg-name", "query": "zz-arg-query"}, "get_log_histogram", "ok", "h1", webID, false},
		{"get_container_logs", map[string]any{"container": "zz-arg-name", "before": cur}, "get_container_logs", "archive_unavailable", "h1", webID, true},
		{"search_container_logs", map[string]any{"container": "zz-arg-name", "query": "zz-arg-query"}, "search_container_logs", "ok", "h1", webID, true},
	} {
		down.Store(r.down)
		before := len(f.logs.toolCalls(t))
		res := f.call(t, r.tool, r.args)
		if want := returned[r.tool]; want != "" && r.outcome == "ok" && (res.isError || !strings.Contains(string(res.structured), want)) {
			t.Errorf("%s: %s; want a result carrying %q, so the leak check below is not vacuous", r.tool, res.raw, want)
		}
		recs := f.logs.toolCalls(t)
		if len(recs) != before+1 {
			t.Fatalf("%s %v: %d new records, want exactly 1 (%s)", r.tool, r.args, len(recs)-before, res.raw)
		}
		rec := recs[before]
		_, hasDuration := rec["duration_ms"].(float64)
		_, hasError := rec["error"]
		hostID, _ := rec["host_id"].(string)
		containerID, _ := rec["container_id"].(string)
		if rec["request_id"] != ridB18 || rec["tool"] != r.logged || rec["outcome"] != r.outcome || !hasDuration || hasError ||
			hostID != r.hostID || containerID != r.containerID {
			t.Errorf("%s %v: record %v; want request_id %s, tool %s, outcome %s, duration_ms, no error, host_id %q, container_id %q",
				r.tool, r.args, rec, ridB18, r.logged, r.outcome, r.hostID, r.containerID)
		}
	}
	for _, leak := range []string{"zz-arg", "zz-result", "admin", "4242.4242", "31337.5", cur} {
		if strings.Contains(f.logs.String(), leak) {
			t.Errorf("the log carries %q:\n%s", leak, f.logs)
		}
	}
}

// T3 — the call budget: a host that never answers is cut off at CallBudget and reported
// host_unavailable, the healthy host's match is still returned, and every worker has finished
// when the call returns (spec L1-M6-B18 AC7; invariant 5, D4, D5).
func TestCallBudget(t *testing.T) {
	const budget = 200 * time.Millisecond
	var deadline atomic.Int64 // h2's time to its deadline, set by its worker
	f := newToolServer(t, func(f *toolFixture) {
		f.cfg.CallBudget = budget
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(hexID("a1", 'a'), "web", running, "nginx")}
		f.agent.hold["h2"] = func(ctx context.Context) error {
			if dl, ok := ctx.Deadline(); ok {
				deadline.Store(int64(time.Until(dl)))
			}
			<-ctx.Done()
			return fmt.Errorf("%w: %w", natsclient.ErrHostUnavailable, ctx.Err())
		}
	})
	start := time.Now()
	res := f.call(t, "get_container", map[string]any{"container": "web"})
	elapsed := time.Since(start)
	var out getContainerOut
	res.ok(t, "a lookup with h2 hanging", &out)
	if out.HostID != "h1" || !slices.Equal(out.Unsearched, []unsearchedHost{{HostID: "h2", Status: "unknown", Error: "host_unavailable"}}) {
		t.Errorf("result %s; want h1's web with h2 unsearched as host_unavailable", res.raw)
	}
	if dl := time.Duration(deadline.Load()); elapsed >= 2*time.Second || dl <= 0 || dl > budget {
		t.Errorf("returned after %v with h2's deadline %v out; want under 2s and a deadline within %v", elapsed, dl, budget)
	}
	if n := f.agent.inflight.Load(); n != 0 {
		t.Errorf("%d agent calls still in flight when the call returned; want every worker joined", n)
	}
}
