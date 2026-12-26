package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

var fixtureHosts = []persistence.Host{
	{HostID: "host_01", Name: "Local Docker host", Description: "The compose agent's Docker engine"},
	{HostID: "host_02", Name: "Two"},
}

// countingHosts is a persistence.Hosts over fixtureHosts that counts reads and fails each with err.
type countingHosts struct {
	mu    sync.Mutex
	reads int
	err   error
}

func (c *countingHosts) read() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads++
	return c.err
}

func (c *countingHosts) take() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.reads
	c.reads = 0
	return n
}

func (c *countingHosts) ListHosts(context.Context) ([]persistence.Host, error) {
	if err := c.read(); err != nil {
		return nil, err
	}
	return slices.Clone(fixtureHosts), nil
}

func (c *countingHosts) HostByID(_ context.Context, hostID string) (persistence.Host, error) {
	if err := c.read(); err != nil {
		return persistence.Host{}, err
	}
	for _, h := range fixtureHosts {
		if h.HostID == hostID {
			return h, nil
		}
	}
	return persistence.Host{}, persistence.ErrNotFound
}

type agentCall struct {
	method, hostID, containerID, requestID string
	lines                                  uint32    // TailLogs only
	until                                  time.Time // TailLogs only
}

type agentScript struct {
	info   *messagingv1.HostInfo
	list   []*messagingv1.ContainerSummary
	detail *messagingv1.ContainerDetail
	tail   *messagingv1.TailLogsResponse
	window *messagingv1.GetStatsWindowResponse
	err    error
}

// fakeAgent is a scripted AgentRequests recording each call with its ctx's request_id (G7). A
// non-nil hold runs after the call is recorded, outside the lock; its error replaces the script.
type fakeAgent struct {
	mu    sync.Mutex
	calls []agentCall
	agentScript
	hold func(ctx context.Context, hostID string) error
}

func (f *fakeAgent) record(ctx context.Context, c agentCall) agentScript {
	f.mu.Lock()
	c.requestID = RequestIDFromContext(ctx)
	f.calls = append(f.calls, c)
	s, hold := f.agentScript, f.hold
	f.mu.Unlock()
	if hold != nil {
		if err := hold(ctx, c.hostID); err != nil {
			return agentScript{err: err}
		}
	}
	return s
}

// Scripts that set err leave the payload nil, as Requests does (D-28).
func (f *fakeAgent) GetHostInfo(ctx context.Context, hostID string) (*messagingv1.HostInfo, error) {
	s := f.record(ctx, agentCall{method: "host_info", hostID: hostID})
	return s.info, s.err
}

func (f *fakeAgent) ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error) {
	s := f.record(ctx, agentCall{method: "containers.list", hostID: hostID})
	return s.list, s.err
}

func (f *fakeAgent) GetContainer(ctx context.Context, hostID, containerID string) (*messagingv1.ContainerDetail, error) {
	s := f.record(ctx, agentCall{method: "container.get", hostID: hostID, containerID: containerID})
	return s.detail, s.err
}

func (f *fakeAgent) TailLogs(ctx context.Context, hostID, containerID string, lines uint32, until time.Time) (*messagingv1.TailLogsResponse, error) {
	s := f.record(ctx, agentCall{method: "logs.tail", hostID: hostID, containerID: containerID, lines: lines, until: until})
	return s.tail, s.err
}

func (f *fakeAgent) StatsWindow(ctx context.Context, hostID, containerID string) (*messagingv1.GetStatsWindowResponse, error) {
	s := f.record(ctx, agentCall{method: "stats.window", hostID: hostID, containerID: containerID})
	return s.window, s.err
}

func (f *fakeAgent) script(s agentScript) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agentScript = s
}

func (f *fakeAgent) take() []agentCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

// fakeStatus is a scripted HostStatusSource and AgentRecords that records every host whose status
// is read. An unscripted host is unknown with no record, as before any heartbeat.
type fakeStatus struct {
	mu     sync.Mutex
	states map[string]agents.State
	recs   map[string]agents.Liveness
	asked  []string
}

func (f *fakeStatus) Status(hostID string) agents.State {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, hostID)
	if s, ok := f.states[hostID]; ok {
		return s
	}
	return agents.State{Status: agents.StatusUnknown}
}

func (f *fakeStatus) Get(hostID string) (agents.Liveness, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.recs[hostID]
	return rec, ok
}

func (f *fakeStatus) script(states map[string]agents.State, recs map[string]agents.Liveness) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states, f.recs, f.asked = states, recs, nil
}

func (f *fakeStatus) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	asked := f.asked
	f.asked = nil
	return asked
}

type resourceFixture struct {
	*authFixture
	authz  *fakeAuthorizer
	store  *countingHosts
	agent  *fakeAgent
	status *fakeStatus
	cookie *http.Cookie
}

// newResourceFixture is newAuthFixture plus the registry over countingHosts, a fakeAgent, an
// allow-all fakeAuthorizer, an unscripted fakeStatus (every host unknown) and an admin session.
func newResourceFixture(t *testing.T) *resourceFixture {
	t.Helper()
	rf := &resourceFixture{authz: &fakeAuthorizer{allow: true}, store: &countingHosts{}, agent: &fakeAgent{}, status: &fakeStatus{}}
	rf.authFixture = newAuthFixture(t, rf.authz)
	rf.deps.Hosts, rf.deps.Requests = hosts.NewRegistry(rf.store), rf.agent
	rf.deps.HostStatus, rf.deps.AgentRecords = rf.status, rf.status
	rf.cookie = sessionFor(t, rf.sessions, "admin")
	return rf
}

// get serves GET path with the admin session through the real route table built from d.
func (rf *resourceFixture) get(d Deps, path string) (*http.Response, string) {
	return serve(newHandler(d, protectedRoutes(d)), http.MethodGet, path, "", "", rf.cookie)
}

const (
	// unknownFields are the six L1-M2-B06 status fields of a host with no heartbeat (D6).
	unknownFields = `"status":"unknown","reasons":[],"lastSeenAt":null,"agentId":null,"agentVersion":null,"clockOffsetMs":null`
	host01Base    = `"hostId":"host_01","name":"Local Docker host","description":"The compose agent's Docker engine"`
	host01JSON    = `{` + host01Base + `,` + unknownFields + `}`
	internalJSON  = `{"version":1,"error":"internal_error"}`
)

// T1 — /me and the host list: exact bodies, per-host CanViewHost filtering in file order, an authz
// or store error → 500 without detail, nil collaborators fail closed, and no agent call (spec
// MVP-M1-B04 AC1, AC2, AC4; D2, D5, D8, D15).
func TestMeAndHostList(t *testing.T) {
	rf := newResourceFixture(t)
	host02JSON := `{"hostId":"host_02","name":"Two","description":"",` + unknownFields + `}`
	hostCall := func(id string) authzCall { return authzCall{"host", "admin", id, ""} }
	both := []authzCall{hostCall("host_01"), hostCall("host_02")}

	for _, r := range []struct {
		name, path         string
		deny               map[string]bool
		authzErr, storeErr error
		status             int
		body               string
		calls              []authzCall
	}{
		{"me", "/api/v1/me", nil, nil, nil, http.StatusOK, `{"version":1,"user":{"username":"admin","role":"admin"},"centralVersion":"dev"}`, nil},
		{"all_hosts", "/api/v1/hosts", nil, nil, nil, http.StatusOK, `{"version":1,"hosts":[` + host01JSON + `,` + host02JSON + `]}`, both},
		{"deny_host_02", "/api/v1/hosts", map[string]bool{"host_02": true}, nil, nil, http.StatusOK, `{"version":1,"hosts":[` + host01JSON + `]}`, both},
		{"deny_both", "/api/v1/hosts", map[string]bool{"host_01": true, "host_02": true}, nil, nil, http.StatusOK, `{"version":1,"hosts":[]}`, both},
		{"authz_error", "/api/v1/hosts", nil, errors.New("secret-detail"), nil, http.StatusInternalServerError, internalJSON, both[:1]},
		{"store_error", "/api/v1/hosts", nil, nil, errors.New("store-down"), http.StatusInternalServerError, internalJSON, nil},
	} {
		rf.authz.script(true, r.authzErr)
		rf.authz.deny, rf.store.err = r.deny, r.storeErr
		rf.logs.Reset()
		res, body := rf.get(rf.deps, r.path)
		if got := rf.authz.take(); res.StatusCode != r.status || strings.TrimSpace(body) != r.body || !slices.Equal(got, r.calls) {
			t.Errorf("%s: %d %s after authz calls %v; want %d %s after %v", r.name, res.StatusCode, body, got, r.status, r.body, r.calls)
		}
		if line := logLine(rf.logs, "authorization check failed"); r.authzErr != nil &&
			(line == nil || line["level"] != "ERROR" || line[logging.KeyRequestID] != res.Header.Get(HeaderRequestID)) {
			t.Errorf("%s: log line %v, want Error with the response's request_id", r.name, line)
		}
	}

	rf.authz.script(true, nil)
	rf.authz.deny, rf.store.err = nil, nil
	d := rf.deps
	d.Authorizer = nil
	if res, body := rf.get(d, "/api/v1/hosts"); res.StatusCode != http.StatusForbidden {
		t.Errorf("nil Authorizer, /api/v1/hosts: %d %s, want 403", res.StatusCode, body)
	}
	d = rf.deps
	d.Hosts = nil
	for _, path := range []string{"/api/v1/hosts", "/api/v1/hosts/host_01", "/api/v1/hosts/host_01/containers"} {
		if res, body := rf.get(d, path); res.StatusCode != http.StatusInternalServerError || strings.TrimSpace(body) != internalJSON {
			t.Errorf("nil Hosts, %s: %d %s, want 500 internal_error", path, res.StatusCode, body)
		}
	}
	if calls := rf.agent.take(); len(calls) != 0 {
		t.Errorf("agent calls %v, want none", calls)
	}
}

// W19-T1 — /me carries Deps.CentralVersion verbatim, and dev when the binary passed none, with no
// agent call (spec L2-M4-W19 AC1, AC2; D1–D4).
func TestMeCentralVersion(t *testing.T) {
	rf := newResourceFixture(t)
	for _, r := range []struct{ in, want string }{
		{"v0.1.0-49-g626e1bf-dirty", "v0.1.0-49-g626e1bf-dirty"},
		{"", "dev"},
		{"dev", "dev"},
	} {
		d := rf.deps
		d.CentralVersion = r.in
		res, body := rf.get(d, "/api/v1/me")
		want := `{"version":1,"user":{"username":"admin","role":"admin"},"centralVersion":"` + r.want + `"}`
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != want {
			t.Errorf("CentralVersion %q: %d %s, want 200 %s", r.in, res.StatusCode, body, want)
		}
	}
	if calls := rf.agent.take(); len(calls) != 0 {
		t.Errorf("agent calls %v, want none", calls)
	}
}

// T2 — the agent-backed routes map payloads to the §6.2 bodies exactly (docker counts; list order,
// state and createdAt; [] for none; per-container filtering after the guard; exitCode only when
// exited), with one agent call per request on its request_id and no error_message text in any body
// (spec MVP-M1-B04 AC1, AC2, AC4; D1, D4, D5, D7, D16; invariant 2).
func TestAgentBackedSuccess(t *testing.T) {
	rf := newResourceFixture(t)
	secondID := strings.Repeat("fedcba9876543210", 4)
	at := func(minute, sec int) int64 { return time.Date(2026, 9, 7, 3, minute, sec, 0, time.UTC).UnixNano() }
	running := &messagingv1.ContainerSummary{ContainerId: containerID, Name: "tailscale", Image: "tailscale/tailscale:latest",
		State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING, Status: "Up 3 hours", CreatedAtUnixNano: at(10, 0)}
	odd := &messagingv1.ContainerSummary{ContainerId: secondID, Name: "job", Image: "busybox", State: 99}
	runningJSON := `{"containerId":"` + containerID + `","name":"tailscale","image":"tailscale/tailscale:latest","state":"running","status":"Up 3 hours","createdAt":"2026-09-07T03:10:00Z"}`
	oddJSON := `{"containerId":"` + secondID + `","name":"job","image":"busybox","state":"unknown","status":"","createdAt":null}`
	detail := func(state messagingv1.ContainerState, status string, finished int64, exit int32) *messagingv1.ContainerDetail {
		return &messagingv1.ContainerDetail{ErrorMessage: "leak-me", StartedAtUnixNano: at(10, 1), FinishedAtUnixNano: finished, ExitCode: exit,
			Container: &messagingv1.ContainerSummary{ContainerId: containerID, Name: "job", Image: "busybox", State: state, Status: status, CreatedAtUnixNano: at(10, 0)}}
	}
	detailJSON := func(state, status, finished, exit string) string {
		return `{"version":1,"container":{"containerId":"` + containerID + `","name":"job","image":"busybox","state":"` + state + `","status":"` + status +
			`","createdAt":"2026-09-07T03:10:00Z","startedAt":"2026-09-07T03:10:01Z","finishedAt":` + finished + `,"exitCode":` + exit + `}}`
	}
	hostAuthz := authzCall{"host", "admin", "host_01", ""}
	ctrAuthz := func(id string) authzCall { return authzCall{"container", "admin", "host_01", id} }
	listed := []authzCall{hostAuthz, ctrAuthz(containerID), ctrAuthz(secondID)}
	const list, one = "/api/v1/hosts/host_01/containers", "/api/v1/hosts/host_01/containers/"

	for _, r := range []struct {
		name, path string
		script     agentScript
		deny       map[string]bool
		body       string
		authz      []authzCall
	}{
		{"host_detail", "/api/v1/hosts/host_01", agentScript{info: &messagingv1.HostInfo{ErrorMessage: "leak-me", DockerVersion: "27.3.1",
			Os: "Ubuntu 24.04.1 LTS", Architecture: "x86_64", ContainersTotal: 5, ContainersRunning: 3, ContainersStopped: 2}}, nil,
			`{"version":1,"host":{` + host01Base + `,` + unknownFields + `,"docker":{"engineVersion":"27.3.1","os":"Ubuntu 24.04.1 LTS","architecture":"x86_64","containersTotal":5,"containersRunning":3,"containersPaused":0,"containersStopped":2}}}`,
			[]authzCall{hostAuthz}},
		{"container_list", list, agentScript{list: []*messagingv1.ContainerSummary{running, odd}}, nil,
			`{"version":1,"containers":[` + runningJSON + `,` + oddJSON + `]}`, listed},
		{"container_list_empty", list, agentScript{}, nil, `{"version":1,"containers":[]}`, []authzCall{hostAuthz}},
		{"container_list_filtered", list, agentScript{list: []*messagingv1.ContainerSummary{running, odd}}, map[string]bool{secondID: true},
			`{"version":1,"containers":[` + runningJSON + `]}`, listed},
		{"detail_exited", one + containerID, agentScript{detail: detail(messagingv1.ContainerState_CONTAINER_STATE_EXITED, "Exited (0) 2 hours ago", at(11, 0), 0)}, nil,
			detailJSON("exited", "Exited (0) 2 hours ago", `"2026-09-07T03:11:00Z"`, "0"), []authzCall{ctrAuthz(containerID)}},
		{"detail_running", one + containerID, agentScript{detail: detail(messagingv1.ContainerState_CONTAINER_STATE_RUNNING, "Up 3 hours", 0, 137)}, nil,
			detailJSON("running", "Up 3 hours", "null", "null"), []authzCall{ctrAuthz(containerID)}},
	} {
		rf.agent.script(r.script)
		rf.authz.deny = r.deny
		res, body := rf.get(rf.deps, r.path)
		calls, authzCalls := rf.agent.take(), rf.authz.take()
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != r.body || !slices.Equal(authzCalls, r.authz) {
			t.Errorf("%s: %d %s after authz %v\nwant 200 %s after %v", r.name, res.StatusCode, body, authzCalls, r.body, r.authz)
		}
		wantCID := strings.TrimPrefix(r.path, one)
		if wantCID == r.path {
			wantCID = ""
		}
		if len(calls) != 1 || calls[0].hostID != "host_01" || calls[0].containerID != wantCID || calls[0].requestID != res.Header.Get(HeaderRequestID) {
			t.Errorf("%s: agent calls %+v, want one for host_01/%q carrying X-Request-ID %s", r.name, calls, wantCID, res.Header.Get(HeaderRequestID))
		}
		for _, leak := range []string{"leak-me", "error_message", "unix_nano"} {
			if strings.Contains(body, leak) {
				t.Errorf("%s: body carries %q", r.name, leak)
			}
		}
	}
}

// T3 — agent failures map per spec §6.3 on every agent-backed route: one degraded 503 naming the
// host for agent- and Docker-down, 404/400/502 by sentinel and route, 500 without the error text
// plus one Error line, nothing written on cancel, and no handler Error line otherwise (spec
// MVP-M1-B04 AC1, AC3; D6, D7). LIMIT_EXCEEDED is 503 busy on the two pooled routes only, the log
// tail and the stats window (MVP-M5-B14 D2; L1-M5-B15 D3).
// L1-M2-B07 T5: ErrHostOffline, which wraps ErrHostUnavailable, is the offline 503 (D7, D12).
func TestAgentFailureMapping(t *testing.T) {
	rf := newResourceFixture(t)
	one := "/api/v1/hosts/host_01/containers/" + containerID
	paths := map[string]string{"host": "/api/v1/hosts/host_01", "list": "/api/v1/hosts/host_01/containers", "detail": one, "tail": one + "/logs/tail",
		"window": one + "/stats/window"}
	const (
		offline    = `503 {"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"offline"}`
		degraded   = `503 {"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"degraded"}`
		badGateway = `502 {"version":1,"error":"bad_gateway"}`
		internal   = `500 ` + internalJSON
	)
	all := func(want string) map[string]string {
		return map[string]string{"host": want, "list": want, "detail": want, "tail": want, "window": want}
	}
	notFound := `404 {"version":1,"error":"container_not_found"}`
	invalidCID := `400 {"version":1,"error":"invalid_container_id"}`
	wrap := func(sentinel error) agentScript {
		return agentScript{err: fmt.Errorf("natsclient: x host_01: %w", sentinel)}
	}

	for _, r := range []struct {
		name   string
		script agentScript
		want   map[string]string // route → "status body"; "" = nothing written
	}{
		{"host_unavailable", agentScript{err: fmt.Errorf("natsclient: x: %w: %w", natsclient.ErrHostUnavailable, context.DeadlineExceeded)}, all(degraded)},
		{"docker_unavailable", wrap(natsclient.ErrDockerUnavailable), all(degraded)},
		{"host_offline", agentScript{err: fmt.Errorf("%w: %w", ErrHostOffline, context.DeadlineExceeded)}, all(offline)},
		{"container_not_found", wrap(natsclient.ErrContainerNotFound), map[string]string{"detail": notFound, "tail": notFound, "window": notFound}},
		{"invalid_request", wrap(natsclient.ErrInvalidRequest), map[string]string{"host": badGateway, "list": badGateway, "detail": invalidCID, "tail": invalidCID,
			"window": invalidCID}},
		{"unexpected_reply", wrap(natsclient.ErrUnexpectedReply), all(badGateway)},
		{"limit_exceeded", wrap(natsclient.ErrStreamLimitExceeded), map[string]string{"host": badGateway, "list": badGateway, "detail": badGateway,
			"tail": `503 {"version":1,"error":"busy"}`, "window": `503 {"version":1,"error":"busy"}`}},
		{"nil_container", agentScript{detail: &messagingv1.ContainerDetail{ErrorMessage: "leak-me"}}, map[string]string{"detail": badGateway}},
		{"unclassified", agentScript{err: errors.New("boom-secret")}, all(internal)},
		{"cancelled", wrap(context.Canceled), all("")},
	} {
		for route, want := range r.want {
			rf.agent.script(r.script)
			rf.logs.Reset()
			res, body := rf.get(rf.deps, paths[route])
			got := fmt.Sprintf("%d %s", res.StatusCode, strings.TrimSpace(body))
			if (want == "" && (body != "" || res.Header.Get("Content-Type") != "")) || (want != "" && got != want) {
				t.Errorf("%s on %s: %s (Content-Type %q), want %q", r.name, route, got, res.Header.Get("Content-Type"), want)
			}
			line := logLine(rf.logs, "resource request failed")
			switch {
			case want == internal:
				if line == nil || line["level"] != "ERROR" || line[logging.KeyRequestID] != res.Header.Get(HeaderRequestID) ||
					line[logging.KeyHostID] != "host_01" || (route == "detail" || route == "tail" || route == "window") != (line[logging.KeyContainerID] == containerID) {
					t.Errorf("%s on %s: log line %v, want Error with request_id, host_id and the detail route's container_id", r.name, route, line)
				}
			case strings.Contains(rf.logs.String(), `"level":"ERROR"`):
				t.Errorf("%s on %s: a handler Error line was logged\n%s", r.name, route, rf.logs)
			}
			if calls := rf.agent.take(); len(calls) != 1 {
				t.Errorf("%s on %s: %d agent calls, want 1", r.name, route, len(calls))
			}
		}
	}
}

// T4 — on every agent-backed route an invalid id is 400 and a denied caller 403 before any registry
// read, and an unregistered host 404 after one; none issues an agent request (spec MVP-M1-B04 AC1,
// AC4; D3; invariant 4).
func TestResourceGuardOrder(t *testing.T) {
	rf := newResourceFixture(t)
	agentRoutes := []string{"", "/containers", "/containers/" + containerID, "/containers/" + containerID + "/logs/tail",
		"/containers/" + containerID + "/stats/window"}
	for _, r := range []struct {
		hostID string
		routes []string
		allow  bool
		status int
		code   string
		reads  int
	}{
		{"host.01", agentRoutes, true, http.StatusBadRequest, codeInvalidHostID, 0},
		{"host%2E01", agentRoutes, true, http.StatusBadRequest, codeInvalidHostID, 0},
		{strings.Repeat("h", 65), agentRoutes, true, http.StatusBadRequest, codeInvalidHostID, 0},
		{"host_01", []string{"/containers/a%20b", "/containers/a%20b/logs/tail", "/containers/a%20b/stats/window"}, true, http.StatusBadRequest, codeInvalidContainerID, 0},
		{"host_01", agentRoutes, false, http.StatusForbidden, codeForbidden, 0},
		{"host_03", agentRoutes, true, http.StatusNotFound, codeHostNotFound, 1},
	} {
		rf.authz.script(r.allow, nil)
		for _, suffix := range r.routes {
			path := "/api/v1/hosts/" + r.hostID + suffix
			res, body := rf.get(rf.deps, path)
			reads, calls := rf.store.take(), rf.agent.take()
			if want := `{"version":1,"error":"` + r.code + `"}`; res.StatusCode != r.status || strings.TrimSpace(body) != want || reads != r.reads || len(calls) != 0 {
				t.Errorf("%s: %d %s after %d registry reads and agent calls %v; want %d %s after %d reads and no agent call",
					path, res.StatusCode, body, reads, calls, r.status, want, r.reads)
			}
		}
	}
}

// T5 — the REST surface is exactly the thirteen GET rows (MVP-M5-B14's log tail the sixth,
// L1-M5-B15's stats window the seventh, L1-M9-B26's four history rows and L1-M9-W22's two search
// rows the rest), MVP-M2-B08's token row, L1-M7-B22's four admin token rows, L1-M9-W21's admin archive status row
// and L1-M9-B28's admin history-delete GET and DELETE: every other method on a row's path is 405 with that path's Allow, and control verbs under
// a container are 404, with no authz or agent call (spec MVP-M1-B04 AC1, D9; MVP-M2-B08 D7;
// L1-M7-B22 D12; L1-M9-B28 D2; invariant 3). L2-M5-B12's eight admin host rows reach the issuer service
// and never an agent.
func TestNoControlRoutes(t *testing.T) {
	rf := newResourceFixture(t)
	want := []string{"DELETE /api/v1/admin/hosts/{hostId}", "DELETE /api/v1/admin/hosts/{hostId}/containers/{containerId}/logs",
		"DELETE /api/v1/admin/hosts/{hostId}/token", "DELETE /api/v1/admin/mcp-tokens/{tokenId}",
		"GET /api/v1/admin/archive/status", "GET /api/v1/admin/hosts", "GET /api/v1/admin/hosts/{hostId}/containers/{containerId}/logs", "GET /api/v1/admin/mcp-tokens",
		"GET /api/v1/admin/metrics/status", "GET /api/v1/hosts", // L2-M2-B05 E4: the metrics status and stats-history rows
		"GET /api/v1/hosts/{hostId}", "GET /api/v1/hosts/{hostId}/archived-containers", "GET /api/v1/hosts/{hostId}/containers",
		"GET /api/v1/hosts/{hostId}/containers/{containerId}", "GET /api/v1/hosts/{hostId}/containers/{containerId}/logs",
		"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/export", "GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/histogram",
		"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/tail", "GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/history",
		"GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/window",
		"GET /api/v1/logs/histogram", "GET /api/v1/logs/search",
		"GET /api/v1/me", "GET /api/v1/users/count", // L2-M4-W17 D4: the people count
		"PATCH /api/v1/admin/hosts/{hostId}", "PATCH /api/v1/admin/mcp-tokens/{tokenId}",
		"POST /api/v1/admin/hosts", "POST /api/v1/admin/hosts/{hostId}/cancel", "POST /api/v1/admin/hosts/{hostId}/finish",
		"POST /api/v1/admin/hosts/{hostId}/token", "POST /api/v1/admin/mcp-tokens", "POST /api/v1/realtime/token"}
	var patterns []string
	for _, rt := range protectedRoutes(Deps{}) {
		patterns = append(patterns, rt.pattern)
	}
	if slices.Sort(patterns); !slices.Equal(patterns, want) {
		t.Errorf("protectedRoutes patterns %v, want exactly %v", patterns, want)
	}

	registered := map[string][]string{} // path → its methods, derived from want
	for _, pattern := range want {
		method, path := requestFor(pattern, "host_01")
		registered[path] = append(registered[path], method)
	}
	h := newHandler(rf.deps, protectedRoutes(rf.deps))
	for path, methods := range registered {
		allow := slices.Clone(methods)
		if slices.Contains(allow, http.MethodGet) {
			allow = append(allow, http.MethodHead)
		}
		slices.Sort(allow)
		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
			if slices.Contains(methods, method) {
				continue
			}
			if res, _ := serve(h, method, path, "", "", rf.cookie); res.StatusCode != http.StatusMethodNotAllowed ||
				res.Header.Get("Allow") != strings.Join(allow, ", ") {
				t.Errorf("%s %s: %d Allow %q, want 405 Allow %q", method, path, res.StatusCode, res.Header.Get("Allow"), strings.Join(allow, ", "))
			}
		}
	}
	for _, verb := range []string{"start", "stop", "restart", "kill", "pause", "unpause", "exec"} {
		path := "/api/v1/hosts/host_01/containers/" + containerID + "/" + verb
		for _, method := range []string{http.MethodPost, http.MethodPut} {
			if res, _ := serve(h, method, path, "", "", rf.cookie); res.StatusCode != http.StatusNotFound {
				t.Errorf("%s %s: %d, want 404", method, path, res.StatusCode)
			}
		}
	}
	if calls, authzCalls := rf.agent.take(), rf.authz.take(); len(calls) != 0 || len(authzCalls) != 0 {
		t.Errorf("agent calls %v and authz calls %v, want none", calls, authzCalls)
	}
}

// T6 (spec L1-M2-B06 AC2, AC1; D6–D9, D13) — both host routes carry the six status fields with
// exact bodies for an online, an offline, a degraded and an unknown host; the list reads status
// only for hosts the user may view and never calls an agent; the detail route still makes its one
// agent call and appends docker after the nine fields; and a nil status source or record source
// is 500 on both routes before any agent call.
func TestHostStatusFields(t *testing.T) {
	rf := newResourceFixture(t)
	rf.agent.script(agentScript{info: &messagingv1.HostInfo{DockerVersion: "27.3.1"}})
	rec01 := agents.Liveness{ReceivedAt: time.Date(2026, 10, 10, 9, 0, 5, 123_456_789, time.UTC), ClockOffset: -12_900 * time.Microsecond,
		ClockOffsetKnown: true, AgentID: "agent-host_01", AgentVersion: "1.4.0"}
	rec02 := agents.Liveness{ReceivedAt: time.Date(2026, 10, 10, 8, 58, 0, 500_000_000, time.UTC), ClockOffset: 1500 * time.Millisecond,
		ClockOffsetKnown: true, AgentID: "agent-host_02", AgentVersion: "1.4.0"}
	noOffset := rec01
	noOffset.ClockOffsetKnown = false
	const (
		host02Base = `"hostId":"host_02","name":"Two","description":""`
		online01   = `"status":"online","reasons":[],"lastSeenAt":"2026-10-10T09:00:05.123Z","agentId":"agent-host_01","agentVersion":"1.4.0","clockOffsetMs":-12`
		offline02  = `"status":"offline","reasons":["heartbeat_expired"],"lastSeenAt":"2026-10-10T08:58:00.500Z","agentId":"agent-host_02","agentVersion":"1.4.0","clockOffsetMs":1500`
		degraded01 = `"status":"degraded","reasons":["docker_unreachable"],"lastSeenAt":"2026-10-10T09:00:05.123Z","agentId":"agent-host_01","agentVersion":"1.4.0","clockOffsetMs":null`
		docker     = `"docker":{"engineVersion":"27.3.1","os":"","architecture":"","containersTotal":0,"containersRunning":0,"containersPaused":0,"containersStopped":0}`
	)
	list := func(items ...string) string { return `{"version":1,"hosts":[{` + strings.Join(items, `},{`) + `}]}` }
	detail := func(item string) string { return `{"version":1,"host":{` + item + `,` + docker + `}}` }

	for _, r := range []struct {
		name                  string
		states                map[string]agents.State
		recs                  map[string]agents.Liveness
		deny                  map[string]bool
		nilStatus, nilRecords bool
		list                  string
		asked                 []string
		detail                map[string]string // hostId → exact body
	}{
		{name: "online_and_offline",
			states: map[string]agents.State{"host_01": {Status: agents.StatusOnline},
				"host_02": {Status: agents.StatusOffline, Reasons: []agents.Reason{agents.ReasonHeartbeatExpired}}},
			recs: map[string]agents.Liveness{"host_01": rec01, "host_02": rec02},
			list: list(host01Base+`,`+online01, host02Base+`,`+offline02), asked: []string{"host_01", "host_02"},
			detail: map[string]string{"host_01": detail(host01Base + `,` + online01), "host_02": detail(host02Base + `,` + offline02)}},
		{name: "degraded_offset_unknown_and_unknown",
			states: map[string]agents.State{"host_01": {Status: agents.StatusDegraded, Reasons: []agents.Reason{agents.ReasonDockerUnreachable}}},
			recs:   map[string]agents.Liveness{"host_01": noOffset},
			list:   list(host01Base+`,`+degraded01, host02Base+`,`+unknownFields), asked: []string{"host_01", "host_02"},
			detail: map[string]string{"host_01": detail(host01Base + `,` + degraded01), "host_02": detail(host02Base + `,` + unknownFields)}},
		{name: "denied_host_status_never_read", deny: map[string]bool{"host_02": true},
			list: list(host01Base + `,` + unknownFields), asked: []string{"host_01"}},
		{name: "nil_host_status", nilStatus: true, list: internalJSON, detail: map[string]string{"host_01": internalJSON}},
		{name: "nil_agent_records", nilRecords: true, list: internalJSON, detail: map[string]string{"host_01": internalJSON}},
	} {
		rf.status.script(r.states, r.recs)
		rf.authz.deny = r.deny
		d := rf.deps
		if r.nilStatus {
			d.HostStatus = nil
		}
		if r.nilRecords {
			d.AgentRecords = nil
		}
		wantCode := http.StatusOK
		if r.list == internalJSON {
			wantCode = http.StatusInternalServerError
		}
		res, body := rf.get(d, "/api/v1/hosts")
		if res.StatusCode != wantCode || strings.TrimSpace(body) != r.list {
			t.Errorf("%s: list = %d %s\nwant %d %s", r.name, res.StatusCode, body, wantCode, r.list)
		}
		if asked, calls := rf.status.take(), rf.agent.take(); !slices.Equal(asked, r.asked) || len(calls) != 0 {
			t.Errorf("%s: list read status for %v with agent calls %v; want %v and no agent call (no NATS request)", r.name, asked, calls, r.asked)
		}
		for hostID, want := range r.detail {
			res, body := rf.get(d, "/api/v1/hosts/"+hostID)
			wantCalls := 1
			if wantCode != http.StatusOK {
				wantCalls = 0
			}
			if calls := rf.agent.take(); res.StatusCode != wantCode || strings.TrimSpace(body) != want || len(calls) != wantCalls {
				t.Errorf("%s: %s = %d %s after %d agent calls\nwant %d %s after %d", r.name, hostID, res.StatusCode, body, len(calls), wantCode, want, wantCalls)
			}
		}
		rf.authz.take()
	}
}
