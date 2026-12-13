//go:build integration && exclusive

package skeleton

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/internal/natstest"
)

// L1-M3-X09's host-lifecycle proofs (specs/spec_L1-M3-X09.md §6): hostctl adds, removes and rotates
// a host on the live multihost stack while nats, backend, centrifugo and web keep running. Serial,
// healed before and after (D13). No token, cookie, .creds, JWT, log body or connz body is printed (D-78).

const (
	x09Host       = "host_03"
	x09Rotated    = "host_02"
	x09Project    = "x09-agent"                                // the bundle unit's compose project (D9)
	x09Reload     = 5 * time.Second                            // BACKEND_REGISTRY_RELOAD_INTERVAL; compose forwards no override (.env.example:64)
	x09RevokedWhy = "Credentials Revoked"                      // nats-server 2.14.6 connz close reason on revocation (§7 F3)
	x09Stack      = "deploy/docker-compose/docker-compose.yml" // Makefile STACK_COMPOSE_FILE, from repoRoot
)

// x09Scrubbed are the process-env keys that would beat agent.env in the unit's interpolation (§7 F4).
var x09Scrubbed = []string{"HOST_ID", "DOCKER_SOCKET_GID", "NATS_URL", "NATS_TLS_SERVER_NAME", "NATS_TLS_CA",
	"NATS_CREDS_FILE", "AGENT_HEARTBEAT_INTERVAL", "LOG_LEVEL", "COMPOSE_PROJECT_NAME", "COMPOSE_FILE", "COMPOSE_PROFILES"}

// x09Exec runs cmd and returns its combined output and exit code; a start failure is -1.
func x09Exec(cmd *exec.Cmd) (string, int) {
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return string(out), 0
	case errors.As(err, &exitErr):
		return string(out), exitErr.ExitCode()
	}
	return err.Error(), -1
}

// buildHostctl builds hostctl once per test function, so no compile time enters a measured window (D11).
func buildHostctl(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "hostctl")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	if out, code := runCmd(t, repoRoot(t), []string{"GOPROXY=off"}, "go", "build", "-o", bin, "./scripts/hostctl"); code != 0 {
		t.Fatalf("go build ./scripts/hostctl exited %d:\n%s", code, out)
	}
	return bin
}

// hostctl runs the built binary from the repository root on the stack's state directory. It prints
// only public nkeys (I09 D17), so its output may be logged.
func (s *liveStack) hostctl(t *testing.T, bin string, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command(bin, args...) //nolint:gosec // G204: the test-built hostctl with test-built args
	cmd.Dir = repoRoot(t)
	cmd.Env = append(os.Environ(), "HOSTCTL_STATE_DIR="+s.stateDir)
	return x09Exec(cmd)
}

// x09Route is hostctl bundle's route to NATS from a container on this daemon (D9; I10 H2, F7).
func x09Route(t *testing.T) []string {
	t.Helper()
	gid := natstest.LiveEnv(t, "DOCKER_SOCKET_GID")
	if gid == "" {
		gid = "0"
	}
	out, _ := dockerCLI("info", "--format", "{{.OperatingSystem}}")
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "Docker Desktop" {
			return []string{"-server", "tls://host.docker.internal:4222", "-docker-gid", gid}
		}
	}
	if ip := net.ParseIP(natstest.LiveEnv(t, "NATS_PUBLISH_ADDR")); ip != nil && !ip.IsLoopback() {
		return []string{"-docker-gid", gid}
	}
	t.Skip("blocked: a Linux engine has no route from a container to a loopback-bound NATS port; set a non-loopback NATS_PUBLISH_ADDR (I10 R8)")
	return nil
}

// bundleCompose runs docker compose on the bundle unit in dir as project x09-agent, env scrubbed.
func bundleCompose(dir string, args ...string) (string, int) {
	cmd := exec.Command("docker", append([]string{"compose", "-p", x09Project, "--env-file", "agent.env"}, args...)...) //nolint:gosec // G204: the docker CLI with test-built args
	cmd.Dir = dir
	cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool {
		k, _, _ := strings.Cut(kv, "=")
		return slices.ContainsFunc(x09Scrubbed, func(s string) bool { return strings.EqualFold(k, s) })
	})
	return x09Exec(cmd)
}

// projectID is composeID's lookup in any compose project.
func projectID(project, service string) string {
	out, code := dockerCLI("ps", "-aq", "--no-trunc", "--filter", "label=com.docker.compose.project="+project,
		"--filter", "label=com.docker.compose.service="+service, "--filter", "label=com.docker.compose.oneoff=False")
	id := strings.TrimSpace(out)
	if code != 0 || id == "" || strings.ContainsAny(id, " \n") {
		return ""
	}
	return id
}

// x09Conn is the part of a connz entry X09 reads; the body itself is never printed (§7 F2).
type x09Conn struct {
	CID            uint64     `json:"cid"`
	AuthorizedUser string     `json:"authorized_user"`
	Tags           []string   `json:"tags"`
	Reason         string     `json:"reason"`
	Stop           *time.Time `json:"stop"`
}

// connz reads connz?query inside the nats container. Filter with user=: total ignores it (§7 F2).
func connz(t *testing.T, natsID, query string) []x09Conn {
	t.Helper()
	out, code := dockerCLI("exec", natsID, "wget", "-q", "-O", "-", "http://127.0.0.1:8222/connz?"+query)
	var v struct {
		Connections []x09Conn `json:"connections"`
	}
	i := strings.Index(out, "{")
	if code != 0 || i < 0 || json.Unmarshal([]byte(out[i:]), &v) != nil {
		t.Fatalf("reading connz in the nats container failed (exit %d); its body is never printed", code)
	}
	return v.Connections
}

// revokedAt is the stop time of key's connection the server closed as revoked, polled for 10 s.
func revokedAt(t *testing.T, natsID, key string) time.Time {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		for _, c := range connz(t, natsID, "state=closed&auth=true&user="+key+"&sort=stop&limit=16") {
			if c.Reason == x09RevokedWhy && c.Stop != nil {
				return *c.Stop
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no closed connection of %s's key with reason %q within 10s", x09Host, x09RevokedWhy)
		}
	}
}

// snapshot is each service's container id, RestartCount and StartedAt: a restart or recreate moves it.
func snapshot(t *testing.T, services ...string) map[string]string {
	t.Helper()
	m := map[string]string{}
	for _, svc := range services {
		id := composeID(svc)
		if id == "" {
			t.Skipf("blocked: no single %s container of the docker-observability project — COMPOSE_PROFILES=multihost make up", svc)
		}
		out, code := dockerCLI("inspect", "-f", "{{.RestartCount}} {{.State.StartedAt}}", id)
		if code != 0 {
			t.Fatalf("docker inspect %s exited %d", svc, code)
		}
		m[svc] = id + " " + strings.TrimSpace(out)
	}
	return m
}

func restarted(before, after map[string]string) []string {
	var moved []string
	for svc, v := range before {
		if after[svc] != v {
			moved = append(moved, svc)
		}
	}
	slices.Sort(moved)
	return moved
}

// recreateAgent02 is "install the new bundle" for host_02 (D3; I09 H1): agent_02 alone is recreated on
// the current .creds, and s.agent02ID follows it so the X07 heal addresses it (§7 gotcha 1).
func recreateAgent02(t *testing.T, s *liveStack) error {
	t.Helper()
	root := repoRoot(t)
	if _, err := os.Stat(filepath.Join(root, ".env")); err != nil {
		t.Skip("blocked: no .env — cp .env.example .env, then COMPOSE_PROFILES=multihost make up")
	}
	out, code := runCmd(t, root, []string{"HOSTCTL_STATE_DIR=" + filepath.ToSlash(s.stateDir)}, "docker", "compose",
		"-f", x09Stack, "--env-file", ".env", "--profile", "multihost", "up", "-d", "--no-deps", "--force-recreate",
		"--no-build", "--pull", "never", "--wait", "--wait-timeout", "60", "agent_02")
	if code != 0 {
		return fmt.Errorf("recreating agent_02 exited %d:\n%s", code, out)
	}
	s.agent02ID = composeID("agent_02")
	return nil
}

// refusedCreds dials NATS once with creds held in memory only; nil when the server admits them.
func refusedCreds(t *testing.T, creds []byte) error {
	t.Helper()
	nc, err := nats.Connect(natstest.LivePublishURL(t), nats.UserCredentialBytes(creds), nats.RootCAs(natstest.LiveCA(t)),
		nats.NoReconnect(), nats.Timeout(5*time.Second))
	if err == nil {
		nc.Close()
	}
	return err
}

// awaitREST polls want every 250 ms for at most within; it returns the time from from to the first true.
func awaitREST(ctx context.Context, from time.Time, within time.Duration, want func() bool) (time.Duration, bool) {
	for deadline := time.Now().Add(within); ; time.Sleep(250 * time.Millisecond) {
		if want() {
			return time.Since(from), true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return time.Since(from), false
		}
	}
}

// awaitLines polls container id's log lines msg since the daemon time since for one match.
func awaitLines(t *testing.T, id, since, msg string, within time.Duration, match func(backendLine) bool) []backendLine {
	t.Helper()
	for deadline := time.Now().Add(within); ; time.Sleep(500 * time.Millisecond) {
		var got []backendLine
		for _, l := range containerLines(t, id, since, msg) {
			if match == nil || match(l) {
				got = append(got, l)
			}
		}
		if len(got) > 0 || time.Now().After(deadline) {
			return got
		}
	}
}

// authClosedLines polls agent container id's log since the daemon time since for its "nats connection
// closed" lines whose error is the server's Authorization Violation (D17). backendLine has no error
// field, so the line is decoded here, as containerLines does.
func authClosedLines(t *testing.T, id, since string, within time.Duration) int {
	t.Helper()
	for deadline := time.Now().Add(within); ; time.Sleep(500 * time.Millisecond) {
		out, code := runCmd(t, repoRoot(t), nil, "docker", "logs", "--since", since, id)
		if code != 0 {
			t.Fatalf("docker logs %.12s exited %d", id, code)
		}
		n := 0
		for _, raw := range strings.Split(out, "\n") {
			var l struct {
				Msg   string `json:"msg"`
				Error string `json:"error"`
			}
			if i := strings.Index(raw, "{"); i >= 0 && json.Unmarshal([]byte(raw[i:]), &l) == nil &&
				l.Msg == "nats connection closed" && strings.Contains(l.Error, "Authorization Violation") {
				n++
			}
		}
		if n > 0 || time.Now().After(deadline) {
			return n
		}
	}
}

// x09Heal undoes what a failed or killed run leaves (§6.4): the bundle unit, host_03, its bundle
// directory, and a pending host_02 rotation, installed before it is finished (I09 R1). Errors only.
func x09Heal(t *testing.T, s *liveStack, bin string) {
	t.Helper()
	if out, code := dockerCLI("ps", "-aq", "--filter", "label=com.docker.compose.project="+x09Project); code == 0 {
		for _, id := range strings.Fields(out) {
			if _, code := dockerCLI("rm", "-f", id); code != 0 {
				t.Errorf("x09 heal: docker rm -f %.12s exited %d", id, code)
			}
		}
	}
	_, credsErr := os.Stat(filepath.Join(s.stateDir, "creds", "agent-"+x09Host+".creds"))
	reg, _ := os.ReadFile(filepath.Join(s.stateDir, "registry", "persistence.json")) //nolint:gosec // G304: the dev state's registry, read-only
	if credsErr == nil || bytes.Contains(reg, []byte(`"`+x09Host+`"`)) {
		if out, code := s.hostctl(t, bin, "remove", x09Host); code != 0 {
			t.Errorf("x09 heal: hostctl remove %s exited %d:\n%s", x09Host, code, out)
		}
	}
	if err := os.RemoveAll(filepath.Join(s.stateDir, "bundles", x09Host)); err != nil {
		t.Errorf("x09 heal: %v", err)
	}
	_ = os.Remove(filepath.Join(s.stateDir, "bundles")) // only when empty: hostctl bundle created it
	if _, err := os.Stat(filepath.Join(s.stateDir, "operator", "rotating", "agent-"+x09Rotated+".jwt")); err == nil {
		if err := recreateAgent02(t, s); err != nil {
			t.Errorf("x09 heal: %v", err)
		} else if out, code := s.hostctl(t, bin, "rotate", "-finish", x09Rotated); code != 0 {
			t.Errorf("x09 heal: hostctl rotate -finish %s exited %d:\n%s", x09Rotated, code, out)
		}
	}
}

// x09Open is each function's common opening (§6.3): the stack, hostctl, heal before and after, and a
// state hostctl check finds consistent.
func x09Open(t *testing.T) (*liveStack, string) {
	t.Helper()
	s := requireMultihost(t)
	bin := buildHostctl(t)
	x09Heal(t, s, bin)
	t.Cleanup(func() { x09Heal(t, s, bin) })
	if out, code := s.hostctl(t, bin, "check"); code != 0 {
		t.Fatalf("dev state inconsistent after heal: hostctl check exited %d:\n%s", code, out)
	}
	return s, bin
}

// x09Oracles closes a leg (D8): every poll of the other hosts online, nothing in base restarted.
func x09Oracles(t *testing.T, r *x07Record, p *poller, from time.Time, base map[string]string, others ...string) {
	t.Helper()
	notOnline := 0
	for _, h := range others {
		polls := p.list(h, from, time.Now())
		if len(polls) == 0 {
			t.Errorf("no REST poll of %s during the leg", h)
		}
		for _, q := range polls {
			if q.Status != "online" {
				notOnline++
			}
		}
	}
	r.check(t, "others_not_online_polls", float64(notOnline))
	moved := restarted(base, snapshot(t, slices.Sorted(maps.Keys(base))...))
	if len(moved) > 0 {
		t.Errorf("restarted or recreated during the leg: %v", moved)
	}
	r.check(t, "restarted_services", float64(len(moved)))
}

// T1 and T2 (AC2, AC3): host_03 is added and run from its bundle on this daemon, then removed;
// remove needs add's live host_03, so it is skipped when add fails (D15).
func TestX09AddRemoveHostLive(t *testing.T) {
	s, bin := x09Open(t)
	others := []string{"host_01", "host_02"}
	set := []string{"nats", "backend", "centrifugo", "web", "agent", "agent_02"}
	p := s.pollStatus(t, others...)
	var dir, key string
	added := t.Run("add", func(t *testing.T) { dir, key = x09Add(t, s, bin, p, others, set) })
	t.Run("remove", func(t *testing.T) {
		if !added {
			t.Skip("add did not pass: remove needs host_03 online on its bundle (D15)")
		}
		x09Remove(t, s, bin, p, others, set, dir, key)
	})
}

// x09Add is T1 (§6.3): listed unknown within one reload, online on one connection of its own key.
func x09Add(t *testing.T, s *liveStack, bin string, p *poller, others, set []string) (dir, key string) {
	r := newRecord(t)
	defer r.emit(t)
	r.bound(t, "host03_listed_s", "<=", secs(x09Reload+time.Second))
	r.bound(t, "host03_online_s", "<=", 60)
	r.bound(t, "host03_connections", "==", 1)
	r.bound(t, "check_exit", "==", 0)
	r.bound(t, "restarted_services", "==", 0)
	r.bound(t, "others_not_online_polls", "==", 0)
	route := x09Route(t)
	base, from, t0 := snapshot(t, set...), time.Now(), daemonNow(t)

	if out, code := s.hostctl(t, bin, "add", x09Host); code != 0 {
		t.Fatalf("hostctl add %s exited %d:\n%s", x09Host, code, out)
	}
	first := ""
	listed, ok := awaitREST(t.Context(), time.Now(), 3*x09Reload, func() bool {
		st, _ := s.hostStatus(t.Context(), x09Host)
		if st == "absent" || strings.HasPrefix(st, "http_") {
			return false
		}
		first = st
		return true
	})
	r.check(t, "host03_listed_s", secs(listed))
	if !ok {
		t.Fatalf("%s not listed by GET /api/v1/hosts within %v of hostctl add", x09Host, 3*x09Reload)
	}
	if first != "unknown" {
		t.Errorf("%s first listed as %q, want unknown: no agent has run yet (B05 D2)", x09Host, first)
	}
	if len(awaitLines(t, s.backendID, t0, "host registry reloaded", 5*time.Second, nil)) == 0 {
		t.Errorf("the backend logged no \"host registry reloaded\" since hostctl add (B14 H1)")
	}
	out, code := s.hostctl(t, bin, "check")
	if r.check(t, "check_exit", float64(code)); code != 0 {
		t.Logf("hostctl check:\n%s", out)
	}

	if out, code = s.hostctl(t, bin, append(append([]string{"bundle"}, route...), x09Host)...); code != 0 {
		t.Fatalf("hostctl bundle %s exited %d:\n%s", x09Host, code, out)
	}
	for _, line := range strings.Split(out, "\n") {
		if d, ok := strings.CutPrefix(strings.TrimSpace(line), "hostctl bundle: bundle directory "); ok {
			dir = d
		}
	}
	if dir == "" {
		t.Fatal("hostctl bundle printed no bundle directory")
	}
	key = credsIdentity(t, filepath.Join(dir, "agent-"+x09Host+".creds")).user
	if out, code := bundleCompose(dir, "up", "-d"); code != 0 {
		t.Fatalf("docker compose -p %s up -d exited %d:\n%s", x09Project, code, out)
	}
	online, ok := awaitREST(t.Context(), time.Now(), 90*time.Second, func() bool {
		st, _ := s.hostStatus(t.Context(), x09Host)
		return st == "online"
	})
	r.check(t, "host03_online_s", secs(online))
	if !ok {
		t.Fatalf("%s not online within 90s of the bundle's up -d", x09Host)
	}
	conns := connz(t, s.natsID, "auth=true&user="+key)
	r.check(t, "host03_connections", float64(len(conns)))
	for _, c := range conns {
		if !slices.Contains(c.Tags, "host:"+x09Host) {
			t.Errorf("connection %d on %s's key lacks the host:%s tag (invariant 7)", c.CID, x09Host, x09Host)
		}
	}
	openViewer(t, s, "x09-"+x09Host, true, "events:"+x09Host) // a Centrifugo channel; the control for remove's 403
	x09Oracles(t, r, p, from, base, others...)
	return dir, key
}

// x09Remove is T2 (§6.3): the live connection is revoked within 5 s of the command (D10), and the
// agent's reconnect, a fresh dial, REST and the live channel all refuse host_03.
func x09Remove(t *testing.T, s *liveStack, bin string, p *poller, others, set []string, dir, key string) {
	r := newRecord(t)
	defer r.emit(t)
	r.bound(t, "close_s", "<=", 5)
	r.bound(t, "rest404_s", "<=", secs(x09Reload+time.Second))
	r.bound(t, "auth_closed_lines", ">=", 1)
	r.bound(t, "reconnects_admitted", "==", 0)
	r.bound(t, "check_exit", "==", 0)
	r.bound(t, "restarted_services", "==", 0)
	r.bound(t, "others_not_online_polls", "==", 0)
	creds, err := os.ReadFile(filepath.Join(dir, "agent-"+x09Host+".creds")) //nolint:gosec // G304: hostctl bundle's own output directory
	if err != nil {
		t.Fatalf("reading %s's bundle .creds: %v", x09Host, err)
	}
	base, from := snapshot(t, set...), time.Now()

	t0 := daemonNow(t)
	start := time.Now()
	out, code := s.hostctl(t, bin, "remove", x09Host)
	exited := time.Now()
	r.Observed["remove_wall_s"] = secs(exited.Sub(start))
	if code != 0 || !strings.Contains(out, "(code 200)") || !strings.Contains(out, "host "+x09Host+" removed") {
		t.Fatalf("hostctl remove %s exited %d, want 0 with the APP push (code 200) and \"host %s removed\":\n%s", x09Host, code, x09Host, out)
	}
	since, err := time.Parse(time.RFC3339Nano, t0)
	if err != nil {
		t.Fatalf("parsing the daemon time: %v", err)
	}
	closeS := revokedAt(t, s.natsID, key).Sub(since)
	if closeS < 0 {
		t.Fatalf("the revoked close precedes t0 by %v: the one-clock assumption (D10) does not hold", -closeS)
	}
	r.check(t, "close_s", secs(closeS))

	gone, ok := awaitREST(t.Context(), exited, 3*x09Reload, func() bool {
		code, body, _ := s.request(t.Context(), http.MethodGet, "/api/v1/hosts/"+x09Host, "")
		return code == http.StatusNotFound && bytes.Contains(body, []byte(`"error":"host_not_found"`))
	})
	if r.check(t, "rest404_s", secs(gone)); !ok {
		t.Errorf("GET /api/v1/hosts/%s is not 404 host_not_found within %v of hostctl remove", x09Host, 3*x09Reload)
	}
	if st, _ := s.hostStatus(t.Context(), x09Host); st != "absent" {
		t.Errorf("GET /api/v1/hosts lists %s as %q after the removal, want it absent", x09Host, st)
	}
	if len(awaitLines(t, s.backendID, t0, "host registry released per-host state", 5*time.Second, nil)) == 0 {
		t.Errorf("the backend logged no \"host registry released per-host state\" since hostctl remove (B14 H1)")
	}
	if err := refusedCreds(t, creds); !errors.Is(err, nats.ErrAuthorization) {
		t.Errorf("a fresh dial with %s's saved credential = %v, want nats.ErrAuthorization", x09Host, err)
	}
	unit := projectID(x09Project, "agent")
	if unit == "" {
		t.Fatalf("no single agent container of project %s", x09Project)
	}
	r.check(t, "auth_closed_lines", float64(authClosedLines(t, unit, t0, 20*time.Second)))
	r.check(t, "reconnects_admitted", float64(len(connz(t, s.natsID, "auth=true&user="+key))))

	v := openViewer(t, s, "x09-removed", true)
	if rep := v.call(t, map[string]any{"subscribe": map[string]any{"channel": "events:" + x09Host}}, 15*time.Second); rep.Error == nil || rep.Error.Code != 403 {
		t.Errorf("subscribe to events:%s = %+v, want refused with 403 (X05 H3)", x09Host, rep.Error)
	}
	unregistered := func(l backendLine) bool { return l.Reason == "unregistered_host" && l.HostID == x09Host }
	if len(awaitLines(t, s.backendID, t0, "centrifugo subscribe refused", 5*time.Second, unregistered)) == 0 {
		t.Errorf("the backend logged no \"centrifugo subscribe refused\" with reason unregistered_host for %s", x09Host)
	}

	out, code = s.hostctl(t, bin, "check")
	if r.check(t, "check_exit", float64(code)); code != 0 {
		t.Logf("hostctl check:\n%s", out)
	}
	if out, code := bundleCompose(dir, "down"); code != 0 { // runbook §5
		t.Errorf("docker compose -p %s down exited %d:\n%s", x09Project, code, out)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Errorf("deleting %s's bundle directory: %v", x09Host, err)
	}
	x09Oracles(t, r, p, from, base, others...)
}

// x09Rank orders the statuses for host02_worst: 0 online, 1 unknown, 2 degraded, 3 offline, 4 other.
var x09Rank = map[string]float64{"online": 0, "unknown": 1, "degraded": 2, "offline": 3}

// T3 (AC4): host_02 is re-keyed in two steps with no reinstall (S8; D1–D3). check reports the pending
// rotation while the old key is live, the recreated agent_02 connects on the new key, and -finish
// refuses the old key only.
func TestX09RotateHostLive(t *testing.T) {
	s, bin := x09Open(t)
	p := s.pollStatus(t, "host_01", x09Rotated)
	r := newRecord(t)
	defer r.emit(t)
	r.bound(t, "check_exit_pending", "==", 1)
	r.bound(t, "old_key_connections_before_install", "==", 1)
	r.bound(t, "new_online_s", "<=", 60)
	r.bound(t, "old_key_connections_after_install", "==", 0)
	r.bound(t, "check_exit_after_finish", "==", 0)
	r.bound(t, "new_key_connections_after_finish", "==", 1)
	r.bound(t, "restarted_services", "==", 0)
	r.bound(t, "others_not_online_polls", "==", 0)
	base, from := snapshot(t, "nats", "backend", "centrifugo", "web", "agent"), time.Now()
	path := natstest.LiveCreds(t, "agent-"+x09Rotated)
	old := credsIdentity(t, path)
	oldCreds, err := os.ReadFile(path) //nolint:gosec // G304: make up's own .creds under HOSTCTL_STATE_DIR, held in memory only
	if err != nil {
		t.Fatalf("reading %s's .creds: %v", x09Rotated, err)
	}

	if out, code := s.hostctl(t, bin, "rotate", x09Rotated); code != 0 {
		t.Fatalf("hostctl rotate %s exited %d (R1: a finding, not retried):\n%s", x09Rotated, code, out)
	}
	fresh := credsIdentity(t, path)
	if fresh.user == old.user {
		t.Fatalf("hostctl rotate left %s's .creds on its old key", x09Rotated)
	}
	out, code := s.hostctl(t, bin, "check")
	r.check(t, "check_exit_pending", float64(code))
	if !strings.Contains(out, "rotation-pending") {
		t.Errorf("hostctl check between rotate and -finish does not report rotation-pending (D1):\n%s", out)
	}
	r.check(t, "old_key_connections_before_install", float64(len(connz(t, s.natsID, "auth=true&user="+old.user))))

	install := time.Now()
	if err := recreateAgent02(t, s); err != nil {
		t.Fatal(err)
	}
	took, ok := awaitREST(t.Context(), time.Now(), 90*time.Second, func() bool {
		conns := connz(t, s.natsID, "auth=true&user="+fresh.user)
		st, _ := s.hostStatus(t.Context(), x09Rotated)
		return len(conns) == 1 && slices.Contains(conns[0].Tags, "host:"+x09Rotated) && st == "online"
	})
	r.check(t, "new_online_s", secs(took))
	if !ok {
		t.Fatalf("%s not online on its new key, tagged host:%s, within 90s of the recreate", x09Rotated, x09Rotated)
	}
	worst, rank := "online", 0.0
	for _, q := range p.list(x09Rotated, install, time.Now()) {
		k, known := x09Rank[q.Status]
		if !known {
			k = 4
		}
		if k > rank {
			worst, rank = q.Status, k
		}
	}
	r.Observed["host02_worst"] = rank // recorded, not bounded (R3)
	t.Logf("host_02's worst polled status during the install: %s", worst)
	r.check(t, "old_key_connections_after_install", float64(len(connz(t, s.natsID, "auth=true&user="+old.user))))

	if out, code := s.hostctl(t, bin, "rotate", "-finish", x09Rotated); code != 0 || !strings.Contains(out, "(code 200)") {
		t.Fatalf("hostctl rotate -finish %s exited %d, want 0 with the APP push (code 200):\n%s", x09Rotated, code, out)
	}
	out, code = s.hostctl(t, bin, "check")
	if r.check(t, "check_exit_after_finish", float64(code)); code != 0 {
		t.Logf("hostctl check:\n%s", out)
	}
	if err := refusedCreds(t, oldCreds); !errors.Is(err, nats.ErrAuthorization) {
		t.Errorf("a dial with %s's old credential after -finish = %v, want nats.ErrAuthorization", x09Rotated, err)
	}
	r.check(t, "new_key_connections_after_finish", float64(len(connz(t, s.natsID, "auth=true&user="+fresh.user))))
	if st, _ := s.hostStatus(t.Context(), x09Rotated); st != "online" {
		t.Errorf("%s is %q after -finish, want online on its new key", x09Rotated, st)
	}
	x09Oracles(t, r, p, from, base, "host_01")
}
