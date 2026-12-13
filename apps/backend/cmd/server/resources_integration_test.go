//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/api"
	"github.com/asadawan01/frondro/internal/natstest"
)

// liveSession logs the install's admin in to the live compose stack (`make up`) and returns the base URL
// and the session token. It skips when 127.0.0.1:8080 is down.
func liveSession(t *testing.T) (base, token string) {
	t.Helper()
	base = "http://127.0.0.1:8080"
	conn, err := net.DialTimeout("tcp", "127.0.0.1:8080", 2*time.Second)
	if err != nil {
		t.Skipf("backend not running at 127.0.0.1:8080 — make up first; manual case M1 (%v)", err)
	}
	_ = conn.Close()

	body, err := json.Marshal(map[string]string{"username": "admin", "password": natstest.LiveAdminPassword(t)}) // X08-T8 (L2-M4-X08 D6)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(base+"/api/v1/auth/login", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	_ = resp.Body.Close()
	for _, c := range resp.Cookies() {
		if c.Name == api.SessionCookieName {
			token = c.Value
		}
	}
	if resp.StatusCode != http.StatusOK || token == "" {
		t.Fatalf("login = %d with session %q, want 200 and a session cookie", resp.StatusCode, token)
	}
	return base, token
}

// unavailableBody is the exact host_unavailable 503 for hostID with hostStatus degraded or offline.
func unavailableBody(hostID, hostStatus string) string {
	return `{"version":1,"error":"host_unavailable","hostId":"` + hostID + `","hostStatus":"` + hostStatus + `"}`
}

// T8 — against the live compose stack (`make up`), the REST inventory round-trips: login, the host
// list holds host_01, host detail is 200 (or the exact degraded or offline 503, then a skip), and the container
// list and one container's detail carry 64-hex ids (spec MVP-M1-B04 AC1, AC2; manual M1), and that
// container's log tail answers (MVP-M5-B14 T6), then a running container's stats window (L1-M5-B15
// T6). It skips when 127.0.0.1:8080 is down and never starts or stops the stack.
func TestRESTInventoryLive(t *testing.T) {
	base, token := liveSession(t)
	fetch := func(path string, want int, v any) string {
		t.Helper()
		code, body := getSession(t, base+path, token)
		if code != want {
			t.Fatalf("%s = %d %s, want %d", path, code, body, want)
		}
		if err := json.Unmarshal([]byte(body), v); err != nil {
			t.Fatalf("%s: decoding %s: %v", path, body, err)
		}
		return body
	}

	var list struct {
		Hosts []struct {
			HostID string `json:"hostId"`
		} `json:"hosts"`
	}
	if body := fetch("/api/v1/hosts", http.StatusOK, &list); !strings.Contains(body, `"hostId":"host_01"`) {
		t.Fatalf("/api/v1/hosts = %s, want host_01", body)
	}

	switch code, body := getSession(t, base+"/api/v1/hosts/host_01", token); code {
	case http.StatusOK:
		var host struct {
			Host struct {
				Docker struct {
					EngineVersion string `json:"engineVersion"`
				} `json:"docker"`
			} `json:"host"`
		}
		if err := json.Unmarshal([]byte(body), &host); err != nil || host.Host.Docker.EngineVersion == "" {
			t.Fatalf("host detail %s: want a non-empty docker.engineVersion (%v)", body, err)
		}
	case http.StatusServiceUnavailable:
		// An agent the backend heard and then lost is offline, refused unasked (spec L1-M2-B07 D9).
		if b := strings.TrimSpace(body); b != unavailableBody("host_01", "degraded") && b != unavailableBody("host_01", "offline") {
			t.Fatalf("host detail 503 body %s, want the degraded or the offline host_unavailable body", body)
		}
		t.Skipf("agent not answering: host_unavailable path observed")
	default:
		t.Fatalf("host detail = %d %s, want 200 or 503", code, body)
	}

	type item struct {
		ContainerID string `json:"containerId"`
		State       string `json:"state"`
	}
	var containers struct {
		Containers []item `json:"containers"`
	}
	fetch("/api/v1/hosts/host_01/containers", http.StatusOK, &containers)
	fullID := regexp.MustCompile(`^[0-9a-f]{64}$`)
	if len(containers.Containers) == 0 {
		t.Fatal("container list is empty, want the stack's own containers")
	}
	for _, c := range containers.Containers {
		if !fullID.MatchString(c.ContainerID) || c.State == "" {
			t.Errorf("container %+v: want a 64-hex containerId and a state", c)
		}
	}
	var detail struct {
		Container item `json:"container"`
	}
	first := containers.Containers[0].ContainerID
	if fetch("/api/v1/hosts/host_01/containers/"+first, http.StatusOK, &detail); detail.Container.ContainerID != first {
		t.Errorf("detail containerId %q, want %q", detail.Container.ContainerID, first)
	}

	// T6 (spec MVP-M5-B14 AC1) — the same container's log tail: at most lines entries, oldest
	// first, and an until that parses. "Oldest first" is Docker's order, relayed unsorted (D14):
	// the json-file driver copies stdout and stderr separately, so timestamps only rise within
	// one stream — across the two a line can sit microseconds out of order.
	var tail struct {
		Entries []struct {
			Timestamp string `json:"timestamp"`
			Stream    string `json:"stream"`
		} `json:"entries"`
		Until string `json:"until"`
	}
	body := fetch("/api/v1/hosts/host_01/containers/"+first+"/logs/tail?lines=5", http.StatusOK, &tail)
	until, err := time.Parse(time.RFC3339Nano, tail.Until)
	if err != nil || len(tail.Entries) > 5 {
		t.Fatalf("log tail %s: want ≤ 5 entries and an RFC 3339 until (%v)", body, err)
	}
	prev := map[string]time.Time{}
	for i, e := range tail.Entries {
		ts, err := time.Parse(time.RFC3339Nano, e.Timestamp)
		if err != nil || ts.Before(prev[e.Stream]) || ts.After(until) {
			t.Errorf("log tail entry %d %s timestamp %q: want RFC 3339, not before %v, not after until %v (%v)",
				i, e.Stream, e.Timestamp, prev[e.Stream], until, err)
		}
		prev[e.Stream] = ts
	}

	// L1-M5-B15 T6 (AC1) — a running container's stats window through the real gate, Requests and
	// agent: each sample is the live envelope's ten keys for that host and container, oldest first.
	// A window may still be empty right after make up, hence the 5 s poll (R7).
	running := ""
	for _, c := range containers.Containers {
		if c.State == "running" {
			running = c.ContainerID
			break
		}
	}
	if running == "" {
		t.Skip("blocked: host_01 lists no running container to read a stats window for")
	}
	var window struct {
		Samples   []map[string]json.RawMessage `json:"samples"`
		Truncated *bool                        `json:"truncated"`
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		body = fetch("/api/v1/hosts/host_01/containers/"+running+"/stats/window", http.StatusOK, &window)
		if len(window.Samples) > 0 || time.Now().After(deadline) {
			break
		}
	}
	if len(window.Samples) == 0 || window.Truncated == nil {
		t.Fatalf("stats window %s: want at least one sample within 5s and a boolean truncated", body)
	}
	var prevTS time.Time
	for i, s := range window.Samples {
		var typ, host, cid, stamp string
		_ = json.Unmarshal(s["type"], &typ)
		_ = json.Unmarshal(s["hostId"], &host)
		_ = json.Unmarshal(s["containerId"], &cid)
		_ = json.Unmarshal(s["timestamp"], &stamp)
		ts, err := time.Parse(time.RFC3339Nano, stamp)
		if len(s) != 10 || typ != "stats" || host != "host_01" || cid != running || err != nil || ts.Before(prevTS) {
			t.Errorf("stats window sample %d %v: want the ten live keys, type stats, host_01/%s and a non-decreasing RFC 3339 timestamp (%v)",
				i, s, running, err)
		}
		prevTS = ts
	}
}

// T12 (L1-M1-I07 AC4, D7) — on the multihost stack, host_02's agent answers for host_02: the host
// list holds both hosts, host_02's inventory is 200 with 64-hex ids and, one daemon under two
// host_ids (L1_DESIGN.md §6.7), the same id set and engine version as host_01's. It skips as
// blocked while host_02 is unregistered or no agent answers for it (spec D14).
func TestRESTMultihostLive(t *testing.T) {
	base, token := liveSession(t)
	code, body := getSession(t, base+"/api/v1/hosts", token)
	var list struct {
		Hosts []struct {
			HostID string `json:"hostId"`
		} `json:"hosts"`
	}
	if err := json.Unmarshal([]byte(body), &list); code != http.StatusOK || err != nil {
		t.Fatalf("/api/v1/hosts = %d %s, want 200 and a host list (%v)", code, body, err)
	}
	listed := map[string]bool{}
	for _, h := range list.Hosts {
		listed[h.HostID] = true
	}
	if !listed["host_01"] {
		t.Fatalf("/api/v1/hosts = %s, want host_01", body)
	}
	if !listed["host_02"] {
		t.Skip("blocked: host_02 is not registered — COMPOSE_PROFILES=multihost make up first")
	}

	fullID := regexp.MustCompile(`^[0-9a-f]{64}$`)
	containerIDs := func(host string) []string {
		t.Helper()
		code, body := getSession(t, base+"/api/v1/hosts/"+host+"/containers", token)
		if code == http.StatusServiceUnavailable && host == "host_02" {
			if b := strings.TrimSpace(body); b != unavailableBody("host_02", "degraded") && b != unavailableBody("host_02", "offline") {
				t.Fatalf("host_02 inventory 503 body %s, want the degraded or the offline host_unavailable body", body)
			}
			t.Skip("blocked: host_02 is registered but no agent answers for it — COMPOSE_PROFILES=multihost make up first")
		}
		var inv struct {
			Containers []struct {
				ContainerID string `json:"containerId"`
			} `json:"containers"`
		}
		if err := json.Unmarshal([]byte(body), &inv); code != http.StatusOK || err != nil || len(inv.Containers) == 0 {
			t.Fatalf("%s inventory = %d %s, want 200 and a non-empty container list (%v)", host, code, body, err)
		}
		ids := make([]string, 0, len(inv.Containers))
		for _, c := range inv.Containers {
			if !fullID.MatchString(c.ContainerID) {
				t.Fatalf("%s container id %q, want 64 hex", host, c.ContainerID)
			}
			ids = append(ids, c.ContainerID)
		}
		slices.Sort(ids)
		return ids
	}
	// A third-party container may start or stop between the two calls, so the equality is retried.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		h2, h1 := containerIDs("host_02"), containerIDs("host_01")
		if slices.Equal(h2, h1) {
			t.Logf("host_02 and host_01 list the same %d containers", len(h2))
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("host_02 lists %d containers, host_01 %d, and the id sets differ; one daemon under two host_ids lists one set", len(h2), len(h1))
		}
	}

	engine := func(host string) string {
		t.Helper()
		code, body := getSession(t, base+"/api/v1/hosts/"+host, token)
		var detail struct {
			Host struct {
				Docker struct {
					EngineVersion string `json:"engineVersion"`
				} `json:"docker"`
			} `json:"host"`
		}
		if err := json.Unmarshal([]byte(body), &detail); code != http.StatusOK || err != nil || detail.Host.Docker.EngineVersion == "" {
			t.Fatalf("/api/v1/hosts/%s = %d %s, want 200 with a docker.engineVersion (%v)", host, code, body, err)
		}
		return detail.Host.Docker.EngineVersion
	}
	if h2, h1 := engine("host_02"), engine("host_01"); h2 != h1 {
		t.Errorf("host_02 docker.engineVersion %q, host_01 %q; one daemon has one version", h2, h1)
	}
}
