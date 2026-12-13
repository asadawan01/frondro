package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

var errOffline = fmt.Errorf("%w: host offline", natsclient.ErrHostUnavailable) // what the OfflineGate answers

func offlineState() agents.State {
	return agents.State{Status: agents.StatusOffline, Reasons: []agents.Reason{agents.ReasonHeartbeatExpired}}
}

// Decoded views: the JSON the client reads.
type (
	hostJSON struct {
		HostID        string   `json:"hostId"`
		Name          string   `json:"name"`
		Status        string   `json:"status"`
		Reasons       []string `json:"reasons"`
		LastSeenAt    *string  `json:"lastSeenAt"`
		AgentID       *string  `json:"agentId"`
		AgentVersion  *string  `json:"agentVersion"`
		ClockOffsetMs *int64   `json:"clockOffsetMs"`
	}
	entryJSON struct {
		hostJSON
		Containers *[]struct {
			ContainerID string `json:"containerId"`
			Name        string `json:"name"`
			State       string `json:"state"`
		} `json:"containers"`
		Error string `json:"error"`
	}
)

func entries(t *testing.T, r callResult) []entryJSON {
	t.Helper()
	var out struct {
		Hosts []entryJSON `json:"hosts"`
	}
	r.ok(t, "list_containers", &out)
	return out.Hosts
}

func names(e entryJSON) []string {
	var out []string
	if e.Containers != nil {
		for _, c := range *e.Containers {
			out = append(out, c.Name)
		}
	}
	return out
}

func TestListHosts(t *testing.T) {
	// T4 — a denied host is absent and nothing asks an agent; the viewable host carries its six
	// status fields; the authorizer saw the token's user (spec L1-M6-B18 AC1, AC4; D9, D-99).
	t.Run("hides_denied_host_without_agent_calls", func(t *testing.T) {
		f := newToolServer(t, func(f *toolFixture) {
			f.authz.deny["h2"] = true
			f.status.states["h1"] = agents.State{Status: agents.StatusOnline}
			f.status.recs["h1"] = agents.Liveness{HostID: "h1", ReceivedAt: t0, AgentID: "agent-h1", AgentVersion: "1.4.0",
				ClockOffset: 250 * time.Millisecond, ClockOffsetKnown: true}
		})
		var out struct {
			Hosts []hostJSON `json:"hosts"`
		}
		f.call(t, "list_hosts", map[string]any{}).ok(t, "list_hosts", &out)
		if len(out.Hosts) != 1 {
			t.Fatalf("hosts %+v; want only h1", out.Hosts)
		}
		h := out.Hosts[0]
		if h.HostID != "h1" || h.Name != "One" || h.Status != "online" || h.Reasons == nil || len(h.Reasons) != 0 ||
			h.LastSeenAt == nil || !strings.HasPrefix(*h.LastSeenAt, "2026-10-31T12:00:00") || h.AgentID == nil || *h.AgentID != "agent-h1" ||
			h.AgentVersion == nil || *h.AgentVersion != "1.4.0" || h.ClockOffsetMs == nil || *h.ClockOffsetMs != 250 {
			t.Errorf("h1 = %+v; want One, online, [] reasons, its record's lastSeenAt, agentId, agentVersion and 250 ms", h)
		}
		if calls := f.agent.take(); len(calls) != 0 {
			t.Errorf("agent calls %v; want none", calls)
		}
		if users := f.authz.seen(); !slices.Equal(users, []string{"admin", "admin"}) {
			t.Errorf("authorizer saw %v; want admin for each host", users)
		}
	})

	// T5 — an authz error fails the call closed and names no host (D8).
	t.Run("authz_error_fails_closed", func(t *testing.T) {
		f := newToolServer(t, func(f *toolFixture) { f.authz.fail["h2"] = true })
		res := f.call(t, "list_hosts", map[string]any{})
		res.refused(t, "authz error", "internal_error")
		if strings.Contains(res.raw, "h1") || strings.Contains(res.raw, "h2") || strings.Contains(res.raw, "One") {
			t.Errorf("body %s names a host", res.raw)
		}
	})
}

func TestGetHost(t *testing.T) {
	// T6 — the Docker summary from HostInfo beside the status fields (AC1).
	t.Run("summary_and_status", func(t *testing.T) {
		f := newToolServer(t, func(f *toolFixture) {
			f.agent.info["h1"] = &messagingv1.HostInfo{DockerVersion: "27.3.1", Os: "linux", Architecture: "x86_64",
				ContainersTotal: 5, ContainersRunning: 3, ContainersPaused: 1, ContainersStopped: 1}
		})
		var out map[string]map[string]json.RawMessage
		f.call(t, "get_host", map[string]any{"host": "h1"}).ok(t, "get_host", &out)
		h := out["host"]
		if string(h["hostId"]) != `"h1"` || string(h["status"]) != `"unknown"` || string(h["docker"]) !=
			`{"engineVersion":"27.3.1","os":"linux","architecture":"x86_64","containersTotal":5,"containersRunning":3,"containersPaused":1,"containersStopped":1}` {
			t.Errorf("host %v; want h1, its status and the HostInfo summary", out)
		}
	})

	// T7 — unregistered and hidden are byte-identical and ask no agent; a bad id is
	// invalid_arguments; an offline host is host_unavailable naming its status (D11a, D14).
	t.Run("refusals", func(t *testing.T) {
		f := newToolServer(t, func(f *toolFixture) {
			f.reg.hosts = append(f.reg.hosts, hosts.Host{ID: "h3", Name: "Three"})
			f.authz.deny["h2"] = true
			f.status.states["h3"] = offlineState()
			f.agent.errs["h3"] = errOffline
		})
		unregistered, hidden := f.call(t, "get_host", map[string]any{"host": "h9"}), f.call(t, "get_host", map[string]any{"host": "h2"})
		unregistered.refused(t, "unregistered h9", "host_not_found")
		if hidden.text != unregistered.text {
			t.Errorf("hidden h2 %q, unregistered h9 %q; want identical text", hidden.text, unregistered.text)
		}
		if calls := f.agent.take(); len(calls) != 0 {
			t.Errorf("agent calls %v for unregistered and hidden hosts; want none", calls)
		}
		f.call(t, "get_host", map[string]any{"host": "bad id!"}).refused(t, "bad id", "invalid_arguments")
		off := f.call(t, "get_host", map[string]any{"host": "h3"})
		if off.refused(t, "offline h3", "host_unavailable"); !strings.Contains(off.text, "offline") {
			t.Errorf("offline h3: %q; want its status named", off.text)
		}
	})
}

func TestListContainers(t *testing.T) {
	// T8 — invariant 9: slow, offline and healthy hosts in one host-less call. The healthy host is
	// asked while the slow one is still outstanding and is complete; the others carry their error
	// and status; the call is not an error (AC6; D4, D15).
	t.Run("one_offline_one_slow_healthy_unaffected", func(t *testing.T) {
		healthyAsked := make(chan struct{})
		var slowSawHealthy atomic.Bool
		f := newToolServer(t, func(f *toolFixture) {
			f.reg.hosts = []hosts.Host{{ID: "slow"}, {ID: "offline"}, {ID: "healthy"}}
			f.status.states["offline"] = offlineState()
			f.agent.errs["offline"] = errOffline
			f.agent.hold["slow"] = func(context.Context) error {
				select {
				case <-healthyAsked:
					slowSawHealthy.Store(true)
				case <-time.After(2 * time.Second):
				}
				return fmt.Errorf("%w: timeout", natsclient.ErrHostUnavailable)
			}
			f.agent.hold["healthy"] = func(context.Context) error { close(healthyAsked); return nil }
			f.agent.lists["healthy"] = []*messagingv1.ContainerSummary{summary(hexID("c1", 'c'), "web", running, ""),
				summary(hexID("c2", 'c'), "db", exited, "")}
		})
		got := entries(t, f.call(t, "list_containers", map[string]any{}))
		if len(got) != 3 || got[0].HostID != "slow" || got[1].HostID != "offline" || got[2].HostID != "healthy" {
			t.Fatalf("entries %+v; want slow, offline, healthy in registry order", got)
		}
		if !slices.Equal(names(got[2]), []string{"web", "db"}) || got[2].Error != "" {
			t.Errorf("healthy %+v; want both containers and no error", got[2])
		}
		if got[1].Error != "host_unavailable" || got[1].Containers != nil || got[1].Status != "offline" || got[0].Error != "host_unavailable" {
			t.Errorf("offline %+v, slow %+v; want host_unavailable each, offline with null containers and status offline", got[1], got[0])
		}
		if !slowSawHealthy.Load() {
			t.Error("the healthy host was not asked while the slow host was outstanding: the fan-out is serial")
		}
		if recs := f.logs.toolCalls(t); len(recs) != 1 || recs[0]["outcome"] != "partial" {
			t.Errorf("log records %v; want one with outcome partial", recs)
		}
	})

	// T9 — a denied host and a denied container appear nowhere; a named hidden host is
	// host_not_found (AC4; D9, D14).
	t.Run("hidden_hosts_and_containers", func(t *testing.T) {
		hiddenID := hexID("dead", 'd')
		f := newToolServer(t, func(f *toolFixture) {
			f.authz.deny["h2"], f.authz.deny[hiddenID] = true, true
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(hexID("a1", 'a'), "web", running, ""),
				summary(hiddenID, "c-hidden", running, "")}
			f.agent.lists["h2"] = []*messagingv1.ContainerSummary{summary(hexID("b1", 'b'), "api", running, "")}
		})
		for _, args := range []map[string]any{{}, {"host": "h1"}} {
			res := f.call(t, "list_containers", args)
			if got := entries(t, res); len(got) != 1 || got[0].HostID != "h1" || !slices.Equal(names(got[0]), []string{"web"}) {
				t.Errorf("%v: entries %+v; want h1 with web only", args, got)
			}
			if strings.Contains(res.raw, hiddenID) || strings.Contains(res.raw, "c-hidden") || strings.Contains(res.raw, `"h2"`) {
				t.Errorf("%v: body %s names the hidden container or host", args, res.raw)
			}
		}
		f.call(t, "list_containers", map[string]any{"host": "h2"}).refused(t, "hidden h2", "host_not_found")
		for _, c := range f.agent.take() {
			if c.hostID == "h2" {
				t.Errorf("agent call %v to the hidden host", c)
			}
		}
	})

	// T10 — the state filter, and an unknown state refused before any registry or agent call (D11b).
	t.Run("state_filter", func(t *testing.T) {
		f := newToolServer(t, func(f *toolFixture) {
			f.reg.hosts = f.reg.hosts[:1]
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(hexID("a1", 'a'), "web", running, ""),
				summary(hexID("a2", 'a'), "db", exited, "")}
		})
		if got := entries(t, f.call(t, "list_containers", map[string]any{"state": "running"})); len(got) != 1 ||
			!slices.Equal(names(got[0]), []string{"web"}) {
			t.Errorf("state running: %+v; want web only", got)
		}
		f.reg.mu.Lock()
		f.reg.calls = 0
		f.reg.mu.Unlock()
		f.agent.take()
		f.call(t, "list_containers", map[string]any{"state": "bogus"}).refused(t, "state bogus", "invalid_arguments")
		f.reg.mu.Lock()
		defer f.reg.mu.Unlock()
		if calls := f.agent.take(); f.reg.calls != 0 || len(calls) != 0 {
			t.Errorf("state bogus: %d registry and %d agent calls; want none", f.reg.calls, len(calls))
		}
	})

	// T11 of L1-M9-B27 (AC5; D17) — include_removed: absent without it; with it, each host's removed
	// records newest first, live ones excluded; a failing state read is that host's archiveError with
	// its live list intact; 1,500 long-named records fit the cap with the rest counted; History nil
	// is archive_disabled on every host.
	t.Run("include_removed", func(t *testing.T) {
		live, old1, old2 := hexID("41", '1'), hexID("42", '2'), hexID("43", '3')
		base := t0.UnixNano()
		f := newToolServer(t, func(f *toolFixture) {
			withArchive(t, f)
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(live, "web", running, "")}
			f.agent.lists["h2"] = []*messagingv1.ContainerSummary{summary(hexID("44", '4'), "api", running, "")}
			f.state.Put("h1", archived(live, "web", base+40, base+41, base+50, 0), archived(old1, "web", base, base+1, base+10, base+12),
				archived(old2, "web", base+20, base+21, base+30, base+32))
			f.stateErr["h2"] = fmt.Errorf("%w: timeout", history.ErrStateUnavailable)
		})
		type removedJSON struct {
			HostID     string `json:"hostId"`
			Containers *[]struct {
				Name string `json:"name"`
			} `json:"containers"`
			Removed        *[]archivedView `json:"removed"`
			RemovedOmitted int             `json:"removedOmitted"`
			ArchiveError   string          `json:"archiveError"`
		}
		list := func(f *toolFixture, args map[string]any) []removedJSON {
			t.Helper()
			var out struct {
				Hosts []removedJSON `json:"hosts"`
			}
			f.capped(t, "list_containers", args).ok(t, fmt.Sprint(args), &out)
			return out.Hosts
		}
		if res := f.call(t, "list_containers", map[string]any{}); strings.Contains(string(res.structured), `"removed`) || strings.Contains(string(res.structured), "archiveError") {
			t.Errorf("without the flag: %s; want no removed or archiveError key", res.structured)
		}
		got := list(f, map[string]any{"include_removed": true})
		var h1Removed []string
		for _, r := range *got[0].Removed {
			h1Removed = append(h1Removed, r.ContainerID)
		}
		if !slices.Equal(h1Removed, []string{old2, old1}) || got[0].ArchiveError != "" || got[1].ArchiveError != codeArchiveUnavailable ||
			got[1].Containers == nil || len(*got[1].Containers) != 1 || got[1].Removed == nil || len(*got[1].Removed) != 0 {
			t.Errorf("include_removed: h1 removed %v (%q), h2 %+v; want [old2 old1], and h2 archive_unavailable with its live api", h1Removed, got[0].ArchiveError, got[1])
		}

		f = newToolServer(t, func(f *toolFixture) {
			withArchive(t, f)
			f.reg.hosts = f.reg.hosts[:1]
			var recs []*messagingv1.ArchiveState_ContainerRecord
			for i := range 1500 {
				at := base + int64(i)*10
				recs = append(recs, archived(hexID(fmt.Sprintf("5%04d", i), '5'), strings.Repeat("n", 200)+fmt.Sprint(i), at, at+1, at+2, at+3))
			}
			f.state.Put("h1", recs...)
		})
		h := list(f, map[string]any{"include_removed": true})[0]
		if kept := len(*h.Removed); kept == 0 || kept+h.RemovedOmitted != 1500 || (*h.Removed)[0].ContainerID != hexID("51499", '5') {
			t.Errorf("1500 removed: %d kept, %d omitted; want the newest run within the cap and the rest counted", kept, h.RemovedOmitted)
		}

		f = newToolServer(t, nil)
		for _, h := range list(f, map[string]any{"include_removed": true}) {
			if h.ArchiveError != codeArchiveDisabled {
				t.Errorf("History nil: %s archiveError %q; want archive_disabled", h.HostID, h.ArchiveError)
			}
		}
	})

	// T11 — an authz error on one host's item fails the whole call, with no partial result (D8).
	t.Run("authz_error_fails_whole_call", func(t *testing.T) {
		brokenID := hexID("b1", 'b')
		f := newToolServer(t, func(f *toolFixture) {
			f.authz.fail[brokenID] = true
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(hexID("a1", 'a'), "web", running, "")}
			f.agent.lists["h2"] = []*messagingv1.ContainerSummary{summary(brokenID, "api", running, "")}
		})
		res := f.call(t, "list_containers", map[string]any{})
		if res.refused(t, "authz error on h2's item", "internal_error"); strings.Contains(res.raw, "web") {
			t.Errorf("body %s carries h1's partial result", res.raw)
		}
	})
}
