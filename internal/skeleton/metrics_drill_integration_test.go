//go:build integration && exclusive

package skeleton

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// L2-M1-X02 cases 2–9 (AC2): the metrics drill on the live stack (spec §6.2–§6.9). It refuses a
// running writer that is not the one built (D18), opens on an undisturbed baseline (D28), then kills
// the agent (SIGKILL, then SIGTERM), the writer, each tier and NATS in turn, swaps both stores for
// read-only clones (the floor) and one agent for a METRICS_RESOLUTION=0 clone, and kills one agent
// under a second host's watch (D6). Two labelled generators are judged on every local host's raw
// tier, on the daemon's clock, against bounds from the deployed config (A0-D22). Killed services
// come back with `docker start`, never compose; heal removes the drill's containers first (D31). No
// internal/metricstore import (A0-D18); every secret and env value reaches a container as `-e NAME`
// (invariant 2).

const (
	x02Label = "x02-drill" // undotted: not subject-shaped
	// x02W and x02AckWait mirror the writer's DurableWait and AckWait (defaultTuning,
	// apps/backend/cmd/metrics-writer/config.go:269-270; D-214): package skeleton cannot import main.
	// The guard refuses a writer that logs other values (D18); every W-dependent wait derives from
	// them (D29).
	x02W           = 20 * time.Second
	x02AckWait     = 60 * time.Second
	x02Settle      = x02W + 5*time.Second // after a floor onset or an off switch: no earlier import still acks
	x02Converge    = x02AckWait + 6*x02W  // a killed writer's in-flight batches: AckWait, then W (D21)
	x02Down        = 20 * time.Second     // how long a killed service stays down
	x02Warm        = 15 * time.Second     // a judged series' newest stored sample before a disturbance
	x02ReadyWithin = 90 * time.Second     // a restarted service's readiness
	x02ROWithin    = 30 * time.Second     // read_only after the floor clones start
	x02Resume      = 15 * time.Second     // a restarted agent's first stored sample after its StartedAt
	x02LogFloor    = 10_000_000           // the logstore's read-only threshold, the VictoriaLogs default (X01 R7)
	x02CPU         = "container_cpu_usage_seconds_total"
	x02WriterURL   = "http://" + b02Writer + ":8082/metrics"
	x02LogQuery    = "http://logstore:9428/select/logsql/query?query="
	x02LogMetrics  = "http://logstore:9428/metrics"
	x02Publisher   = "metrics publisher" // the agent's once-a-minute counter line (publisher.go)
	x02TS          = "2006-01-02T15:04:05.000000000Z07:00"
	x02FloorField  = "-storage.minFreeDiskSpaceBytes="
	x02Written     = "metrics_writer_batches_written_total"
	x02Lag         = "metrics_writer_ingest_lag_seconds"
	x02Dropped     = "metrics_writer_batches_dropped_total"
	x02Rejected    = "metrics_writer_batches_rejected_total"
	x02StoreErrs   = "metrics_writer_store_errors_total"
	x02RollupErrs  = "metrics_writer_rollup_errors_total"
	x02Restarted   = `reason="restarted"`
	x02Unavailable = `reason="unavailable"`
)

var (
	x02PubKeys = []string{"batches_published_total", "points_dropped_total", "markers_dropped_total"}
	x02Stores  = []string{"metricstore", "metricstore_rollup"}
)

type x02Drill struct {
	services       map[string]string  // compose service → container id, running at open
	local          []string           // local hosts: each running agent service's HOST_ID (D30)
	liveHosts      []string           // live hosts: every host_id whose batches_written rose over open's window (D30)
	agents         map[string]string  // local host → its agent's compose service
	r, f, g, hb    time.Duration      // METRICS_RESOLUTION, METRICS_FLUSH_INTERVAL, max(3R, 5 s), AGENT_HEARTBEAT_INTERVAL
	window, hold   time.Duration      // 3F; max(3F, 30 s)
	after, drained time.Duration      // 2F + 10 s; F + W + 15 s
	resumed        time.Duration      // 2F + W + 10 s
	cap            int                // STATS_WINDOW_MAX_CONTAINERS
	msAuth, lsAuth string             // Basic Auth values, only ever in a probe's process env
	state          string             // the hostctl state directory
	durable, ack   string             // the running writer's start line (D18)
	baseLag        map[string]float64 // live host → its largest ingest lag over open's window
	volumes        map[string]string  // store → its named volumes at open
	gens           map[string]string  // "log", "idle" → container id
	nc             *nats.Conn
	open           string                       // the daemon's clock at open
	pubBase        map[string]map[string]uint64 // local host → the last publisher totals before open
	sessions       map[string]string            // host → the last session_id seen
}

type x02Inspect struct {
	ID     string `json:"Id"`
	Config struct {
		Image string
		Cmd   []string
		Env   []string
		User  string
	}
	HostConfig struct {
		GroupAdd       []string
		ReadonlyRootfs bool
		CapDrop        []string
		SecurityOpt    []string
	}
	NetworkSettings struct {
		Networks map[string]struct{ Aliases []string }
	}
	Mounts []struct {
		Type        string
		Name        string
		Source      string
		Destination string
		RW          bool
	}
	State struct {
		Status     string
		StartedAt  string
		FinishedAt string
		Health     *struct{ Status string }
	}
}

func x02Inspected(t *testing.T, id string) x02Inspect {
	t.Helper()
	out, code := dockerCLI("inspect", id)
	var in []x02Inspect
	if code != 0 || json.Unmarshal([]byte(out), &in) != nil || len(in) != 1 {
		t.Fatalf("docker inspect %.12s exited %d", id, code)
	}
	return in[0]
}

// x02Volumes is a container's named-volume mounts, sorted and joined (the close compares them).
func x02Volumes(t *testing.T, id string) string {
	t.Helper()
	var names []string
	for _, m := range x02Inspected(t, id).Mounts {
		if m.Type == "volume" {
			names = append(names, m.Name)
		}
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

func x02EnvMap(env []string) map[string]string {
	m := map[string]string{}
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	return m
}

// x02Duration parses an agent env value; empty is def ("0" is zero, the publisher off).
func x02Duration(v string, def time.Duration) time.Duration {
	if strings.TrimSpace(v) == "" {
		return def
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return -1
	}
	return d
}

// x02StartLine returns durable_wait and ack_wait from the newest line of logs whose JSON msg is
// "metrics-writer starting" (main.go:101-105); ok is false when there is none. Non-JSON lines are skipped.
func x02StartLine(logs string) (durable, ack string, ok bool) {
	for _, line := range strings.Split(logs, "\n") {
		var l struct {
			Msg     string `json:"msg"`
			Durable string `json:"durable_wait"`
			Ack     string `json:"ack_wait"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(line)), &l) == nil && l.Msg == "metrics-writer starting" {
			durable, ack, ok = l.Durable, l.Ack, true
		}
	}
	return durable, ack, ok
}

// x02Guard is D18: the running writer must log the W and AckWait this drill's timing assumes, or the
// drill is blocked; it never passes or fails on another writer.
func x02Guard(t *testing.T) (durable, ack string) {
	t.Helper()
	logs, code := dockerCLI("logs", composeID(b02Writer)) // CombinedOutput: the writer logs to stderr (G6)
	if code != 0 {
		t.Fatalf("docker logs %s exited %d", b02Writer, code)
	}
	durable, ack, ok := x02StartLine(logs)
	switch {
	case !ok:
		t.Skipf("blocked: no metrics-writer starting line in the writer's log: make up")
	case durable != x02W.String() || ack != x02AckWait.String():
		t.Skipf("blocked: the running writer predates the code: make up (durable_wait %q, ack_wait %q; the drill assumes %q, %q)",
			durable, ack, x02W.String(), x02AckWait.String())
	}
	return durable, ack
}

func (d *x02Drill) now(t *testing.T) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339Nano, daemonNow(t))
	if err != nil {
		t.Fatalf("daemon time: %v", err)
	}
	return tm
}

func x02Time(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatalf("a docker time does not parse: %v", err)
	}
	return tm
}

func x02Auth(t *testing.T, state, secret, userKey, userDef string) string {
	t.Helper()
	password, err := os.ReadFile(filepath.Join(state, "secrets", secret)) //nolint:gosec // G304: the dev state's own file
	if err != nil {
		t.Skipf("blocked: no secrets/%s in the state directory — make up", secret)
	}
	user := natstest.LiveEnv(t, userKey)
	if user == "" {
		user = userDef
	}
	return base64.StdEncoding.EncodeToString([]byte(user + ":" + string(bytes.TrimRightFunc(password, unicode.IsSpace))))
}

// x02Open is §6.4's open: blocked without the stack, the built writer (D18), the image, the secrets,
// the creds, R > 0 or the sampler's headroom; it heals, starts the generators, warms, finds the live
// hosts and holds the undisturbed baseline, or stops the drill (D28).
func x02Open(t *testing.T) *x02Drill {
	t.Helper()
	requireTool(t, "docker")
	for _, svc := range []string{"nats", "agent", b02Writer, "metricstore", "metricstore_rollup", "logstore", "archiver"} {
		if id := composeID(svc); id == "" || !strings.HasPrefix(x16Status(id), "running|") {
			t.Skipf("blocked: no running %s container of the docker-observability project — make up", svc)
		}
	}
	durable, ack := x02Guard(t)
	if _, code := dockerCLI("image", "inspect", x07GenImage); code != 0 {
		t.Skipf("blocked: %s is not local (the drill runs --pull never)", x07GenImage)
	}
	state := filepath.Dir(filepath.Dir(natstest.LiveCA(t)))
	natstest.LiveCreds(t, "backend")
	d := &x02Drill{services: map[string]string{}, agents: map[string]string{}, gens: map[string]string{},
		pubBase: map[string]map[string]uint64{}, sessions: map[string]string{}, baseLag: map[string]float64{},
		volumes: map[string]string{}, state: state, durable: durable, ack: ack,
		msAuth: x02Auth(t, state, "metricstore_password", "METRICSTORE_USERNAME", "metricstore"),
		lsAuth: x02Auth(t, state, "logstore_password", "LOGSTORE_USERNAME", "logstore")}
	out, code := dockerCLI("ps", "--no-trunc", "--filter", "label=com.docker.compose.project="+x07Project,
		"--filter", "label=com.docker.compose.oneoff=False", "--format", `{{.ID}} {{.Label "com.docker.compose.service"}}`)
	if code != 0 {
		t.Fatalf("docker ps exited %d", code)
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if id, svc, ok := strings.Cut(strings.TrimSpace(line), " "); ok && len(id) == 64 && svc != "" {
			d.services[svc] = id
		}
	}
	for _, svc := range []string{"agent", "agent_02"} {
		if d.services[svc] == "" {
			continue
		}
		env := x02EnvMap(x02Inspected(t, d.services[svc]).Config.Env)
		h := env["HOST_ID"]
		d.local, d.agents[h] = append(d.local, h), svc
		if len(d.local) == 1 {
			d.r, d.f = x02Duration(env["METRICS_RESOLUTION"], time.Second), x02Duration(env["METRICS_FLUSH_INTERVAL"], 10*time.Second)
			d.hb = x02Duration(env["AGENT_HEARTBEAT_INTERVAL"], 10*time.Second)
			if d.cap = 32; env["STATS_WINDOW_MAX_CONTAINERS"] != "" {
				d.cap, _ = strconv.Atoi(env["STATS_WINDOW_MAX_CONTAINERS"])
			}
		} else if r := x02Duration(env["METRICS_RESOLUTION"], time.Second); r <= 0 {
			d.r = r
		}
	}
	if d.r <= 0 || d.f <= 0 || d.hb <= 0 {
		t.Skipf("blocked: METRICS_RESOLUTION %v, METRICS_FLUSH_INTERVAL %v on a local agent; the drill needs the publisher on", d.r, d.f)
	}
	if running, _ := dockerCLI("ps", "-q"); len(strings.Fields(running))+5 > d.cap {
		t.Skipf("blocked: %d running containers + 5 exceed the sampler cap %d", len(strings.Fields(running)), d.cap)
	}
	d.g, d.window, d.hold, d.after = max(3*d.r, 5*time.Second), 3*d.f, max(3*d.f, 30*time.Second), 2*d.f+10*time.Second
	d.drained, d.resumed = d.f+x02W+15*time.Second, 2*d.f+x02W+10*time.Second
	for _, svc := range x02Stores {
		d.volumes[svc] = x02Volumes(t, d.services[svc])
	}
	x02Heal(t, d, true)
	t.Cleanup(func() { x02Heal(t, d, true) })
	nonce := x16Nonce(t)
	for role, script := range map[string]string{"log": `n=0; while :; do n=$((n+1)); echo "x02 $n"; sleep 1; done`, "idle": "exec sleep 86400"} {
		out, errOut, code := x16Exec(exec.Command("docker", "run", "-d", "--pull", "never", "--network", "none", //nolint:gosec // G204: the docker CLI with test-built args
			"--label", x02Label+"=true", "--name", "x02-gen-"+role+"-"+nonce, x07GenImage, "sh", "-c", script))
		if d.gens[role] = strings.TrimSpace(string(out)); code != 0 || len(d.gens[role]) != 64 {
			t.Fatalf("docker run x02-gen-%s exited %d: %.200s", role, code, errOut)
		}
	}
	d.nc = x16StateConn(t)
	d.open = daemonNow(t)
	for _, h := range d.local {
		lines, err := x02AgentLog(d.services[d.agents[h]], "--until", d.open)
		if err != nil {
			t.Fatalf("%s's agent log: %v", h, err)
		}
		d.pubBase[h] = map[string]uint64{}
		for _, l := range lines {
			if v, ok := x02PubValues(l); ok {
				d.pubBase[h] = v
			}
		}
	}
	if !d.warm(t, d.local, 60*time.Second) {
		t.Fatalf("the generators' series did not reach every local host's raw tier within 60 s")
	}
	// The live hosts and the baseline: the undisturbed 3F window shows no gap and no drop (D28, R3).
	ws, c0 := d.now(t), d.writer()
	lags := map[string]float64{}
	for end := time.Now().Add(d.window); time.Now().Before(end); time.Sleep(2 * time.Second) {
		w := d.writer()
		for _, h := range x02Hosts(w, x02Lag) {
			lags[h] = max(lags[h], x02Sum(w, x02Lag, x02Host(h)))
		}
	}
	we, c1 := d.now(t), d.writer()
	if c0 == nil || c1 == nil {
		t.Fatalf("the writer's /metrics is unreadable at open")
	}
	for _, h := range x02Hosts(c1, x02Written) {
		if x02Sum(c1, x02Written, x02Host(h)) > x02Sum(c0, x02Written, x02Host(h)) {
			d.liveHosts, d.baseLag[h] = append(d.liveHosts, h), lags[h]
		}
	}
	d.converge(t, d.local, we)
	var maxGap int64
	lose := x02Sum(c1, x02Dropped) != x02Sum(c0, x02Dropped)
	for _, h := range d.local {
		v := d.judge(t, "open", h, ws, we, 0, 0, 0)
		maxGap, lose = max(maxGap, v.maxGap), lose || v.fail || v.samples == 0
	}
	if lose {
		t.Fatalf("the undisturbed stack already loses samples: a gap over G = %v or batches dropped over open's %v window (R3); nothing after it would be interpretable", d.g, d.window)
	}
	running, _ := dockerCLI("ps", "-q")
	t.Logf("record: x02 open durable_wait=%s ack_wait=%s local_hosts=%d live_hosts=%d services=%d resolution_ms=%d flush_ms=%d gap_ms=%d baseline_max_gap_ms=%d running=%d cap=%d",
		d.durable, d.ack, len(d.local), len(d.liveHosts), len(d.services), d.r.Milliseconds(), d.f.Milliseconds(), d.g.Milliseconds(), maxGap,
		len(strings.Fields(running)), d.cap)
	return d
}

// x02Heal is A0-D23: remove every drill container (clones hold a store's lock and a service alias),
// then `docker start` every service that ran at open and is down. A leg's own heal keeps the
// generators (gens false); the drill's last heal removes them. It never fails the test.
func x02Heal(t *testing.T, d *x02Drill, gens bool) {
	t.Helper()
	if out, code := dockerCLI("ps", "-aq", "--no-trunc", "--filter", "label="+x02Label); code == 0 {
		for _, id := range strings.Fields(out) {
			if !gens && (id == d.gens["log"] || id == d.gens["idle"]) {
				continue
			}
			if _, code := dockerCLI("rm", "-f", id); code != 0 {
				t.Logf("x02 heal: docker rm -f %.12s exited %d", id, code)
			}
		}
	}
	for _, svc := range x02Keys(d.services) {
		id := d.services[svc]
		if strings.HasPrefix(x16Status(id), "running|") {
			continue
		}
		if _, code := dockerCLI("start", id); code != 0 {
			t.Logf("x02 heal: docker start %s exited %d", svc, code)
		} else if !d.ready(t, svc, id, "") {
			t.Logf("x02 heal: %s not ready within %v", svc, x02ReadyWithin)
		}
	}
}

func x02Keys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// ready waits for svc: healthy where compose defines a healthcheck, else running; an agent also
// heartbeats with a session other than old once the drill's connection exists.
func (d *x02Drill) ready(t *testing.T, svc, id, old string) bool {
	t.Helper()
	deadline := time.Now().Add(x02ReadyWithin)
	for ; time.Now().Before(deadline); time.Sleep(time.Second) {
		if s := x16Status(id); s == "running|healthy" || s == "running|" {
			break
		}
	}
	if time.Now().After(deadline) {
		return false
	}
	if host := d.hostOf(svc); host != "" && d.nc != nil {
		hb := d.heartbeat(t, host, 2*d.hb+10*time.Second, func(hb *messagingv1.AgentHeartbeat) bool { return hb.GetSessionId() != old })
		return hb != nil
	}
	return true
}

func (d *x02Drill) hostOf(svc string) string {
	for h, s := range d.agents {
		if s == svc {
			return h
		}
	}
	return ""
}

// heartbeat is the next heartbeat of host that accept takes, within; nil when none.
func (d *x02Drill) heartbeat(t *testing.T, host string, within time.Duration, accept func(*messagingv1.AgentHeartbeat) bool) *messagingv1.AgentHeartbeat {
	t.Helper()
	subj, err := subjects.AgentHeartbeat(host)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := d.nc.SubscribeSync(subj)
	if err != nil {
		t.Fatalf("subscribing to %s's heartbeat: %v", host, err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	for deadline := time.Now().Add(within); time.Now().Before(deadline); {
		msg, err := sub.NextMsg(time.Until(deadline))
		if err != nil {
			return nil
		}
		var hb messagingv1.AgentHeartbeat
		if proto.Unmarshal(msg.Data, &hb) == nil && (accept == nil || accept(&hb)) {
			d.sessions[host] = hb.GetSessionId()
			return &hb
		}
	}
	return nil
}

// heartbeats is one heartbeat per host of hosts.
func (d *x02Drill) heartbeats(t *testing.T, hosts []string) map[string]*messagingv1.AgentHeartbeat {
	t.Helper()
	out := map[string]*messagingv1.AgentHeartbeat{}
	for _, h := range hosts {
		out[h] = d.heartbeat(t, h, 2*d.hb+5*time.Second, nil)
	}
	return out
}

// writer is every metrics_writer_* series of one /metrics read; nil when the writer is down.
func (d *x02Drill) writer() map[string]float64 {
	out, code := b02Get(i01Default, "", x02WriterURL)
	if code != 0 {
		return nil
	}
	m := map[string]float64{}
	for _, line := range strings.Split(out, "\n") {
		if i := strings.LastIndexByte(line, ' '); i > 0 && strings.HasPrefix(line, "metrics_writer_") {
			if v, err := strconv.ParseFloat(strings.TrimSpace(line[i+1:]), 64); err == nil {
				m[line[:i]] = v
			}
		}
	}
	return m
}

// x02Sum is the sum of name's series holding every label fragment (`host_id="host_01"`).
func x02Sum(m map[string]float64, name string, frags ...string) float64 {
	var s float64
	for k, v := range m {
		if k != name && !strings.HasPrefix(k, name+"{") {
			continue
		}
		ok := true
		for _, f := range frags {
			ok = ok && strings.Contains(k, f)
		}
		if ok {
			s += v
		}
	}
	return s
}

// x02Hosts is every host_id label value among name's series, sorted.
func x02Hosts(m map[string]float64, name string) []string {
	var out []string
	for k := range m {
		if rest, ok := strings.CutPrefix(k, name+"{"); ok {
			if _, v, ok := strings.Cut(rest, `host_id="`); ok {
				if h, _, ok := strings.Cut(v, `"`); ok && !slices.Contains(out, h) {
					out = append(out, h)
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

func x02Host(h string) string { return fmt.Sprintf("host_id=%q", h) }

// x02Deltas is "h:Δ,…" of name per host between two writer reads.
func x02Deltas(a, b map[string]float64, name string, hosts []string) (string, map[string]float64) {
	parts, out := make([]string, 0, len(hosts)), map[string]float64{}
	for _, h := range hosts {
		out[h] = x02Sum(b, name, x02Host(h)) - x02Sum(a, name, x02Host(h))
		parts = append(parts, fmt.Sprintf("%s:%.0f", h, out[h]))
	}
	return strings.Join(parts, ","), out
}

// series is the stored timestamps (ms) of every generator's CPU series on host in [from, to].
func (d *x02Drill) series(t *testing.T, host string, from, to time.Time) map[string][]int64 {
	t.Helper()
	out := map[string][]int64{}
	for role, id := range d.gens {
		for _, ts := range b02Export(t, d.msAuth, fmt.Sprintf(`%s{host_id=%q,container_id=%q}`, x02CPU, host, id), from.Add(-time.Second), to.Add(time.Second)) {
			out[role] = append(out[role], ts...)
		}
	}
	return out
}

func x02Newest(ts []int64) int64 {
	if len(ts) == 0 {
		return 0
	}
	return slices.Max(ts)
}

// warm waits until every judged series on hosts holds a stored sample within x02Warm of now.
func (d *x02Drill) warm(t *testing.T, hosts []string, within time.Duration) bool {
	t.Helper()
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(3 * time.Second) {
		now, ok := d.now(t), true
		for _, h := range hosts {
			for _, role := range []string{"log", "idle"} {
				ok = ok && x02Newest(d.series(t, h, now.Add(-2*time.Minute), now)[role]) >= now.Add(-x02Warm).UnixMilli()
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// converge is D13's convergence: it polls until every judged series on hosts holds a stored sample
// at or after t1 − G, or x02Converge passes; a timeout still judges.
func (d *x02Drill) converge(t *testing.T, hosts []string, t1 time.Time) time.Duration {
	t.Helper()
	start := time.Now()
	for ; time.Since(start) < x02Converge; time.Sleep(3 * time.Second) {
		ok := true
		for _, h := range hosts {
			got := d.series(t, h, t1.Add(-2*time.Minute), t1.Add(time.Minute))
			ok = ok && x02Newest(got["log"]) >= t1.Add(-d.g).UnixMilli() && x02Newest(got["idle"]) >= t1.Add(-d.g).UnixMilli()
		}
		if ok {
			break
		}
	}
	return time.Since(start)
}

// x02Verdict is one host's judgement of a leg over both generators; lost and resum are -1 unless
// the host's agent was the one stopped.
type x02Verdict struct {
	samples, gaps       int
	maxGap, lost, resum int64
	fail                bool
}

// judge is the gap judgement of every generator on host over [t0, t1]; with killMs > 0 the series
// must hold exactly the kill's span, within bound, and resume within x02Resume of startMs.
func (d *x02Drill) judge(t *testing.T, leg, host string, t0, t1 time.Time, killMs, startMs int64, bound time.Duration) x02Verdict {
	t.Helper()
	v := x02Verdict{lost: -1, resum: -1}
	got := d.series(t, host, t0, t1)
	for _, role := range []string{"log", "idle"} {
		g := x02Judge(got[role], t0.UnixMilli(), t1.UnixMilli(), d.g.Milliseconds())
		v.samples, v.gaps, v.maxGap = v.samples+g.Samples, v.gaps+len(g.Spans), max(v.maxGap, g.MaxGapMs)
		if killMs == 0 {
			if len(g.Spans) != 0 {
				v.fail = true
				t.Errorf("%s %s gen-%s: gaps over G = %d ms %v; want none", leg, host, role, d.g.Milliseconds(), g.Spans)
			}
			continue
		}
		lost, resume, ok := x02Loss(g, killMs, startMs)
		v.lost, v.resum = max(v.lost, lost), max(v.resum, resume)
		if !ok || lost > bound.Milliseconds() || resume > x02Resume.Milliseconds() {
			v.fail = true
			t.Errorf("%s %s gen-%s: spans %v around the stop at %d (start %d): lost %d ms, resume %d ms, one span %v; want lost ≤ %d ms, resume ≤ %d ms",
				leg, host, role, g.Spans, killMs, startMs, lost, resume, ok, bound.Milliseconds(), x02Resume.Milliseconds())
		}
	}
	return v
}

func (d *x02Drill) record(t *testing.T, leg, host string, v x02Verdict, t0, t1 time.Time, bound, took time.Duration) {
	t.Helper()
	dash := func(n int64) string {
		if n < 0 {
			return "-"
		}
		return strconv.FormatInt(n, 10)
	}
	b, verdict := int64(-1), "PASS"
	if v.lost >= 0 {
		b = bound.Milliseconds()
	}
	if v.fail || v.samples == 0 {
		verdict = "FAIL"
	}
	t.Logf("record: x02 leg=%s host=%s samples=%d judged_s=%d max_gap_ms=%d gaps=%d lost_ms=%s resume_ms=%s bound_ms=%s converge_ms=%d verdict=%s",
		leg, host, v.samples, int64(t1.Sub(t0).Seconds()), v.maxGap, v.gaps, dash(v.lost), dash(v.resum), dash(b), took.Milliseconds(), verdict)
}

// live is the live-path probe (invariant 6): the agent's stats window for the idle generator is fresh.
func (d *x02Drill) live(t *testing.T, host string) bool {
	t.Helper()
	subj, err := subjects.AgentRPCStatsWindow(host)
	if err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(&messagingv1.GetStatsWindowRequest{RequestId: x16Nonce(t), RequesterId: x02Label, ContainerId: d.gens["idle"]})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := d.nc.Request(subj, data, 5*time.Second)
	if err != nil {
		return false
	}
	var resp messagingv1.GetStatsWindowResponse
	if proto.Unmarshal(msg.Data, &resp) != nil || resp.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || len(resp.GetSamples()) == 0 {
		return false
	}
	newest := resp.GetSamples()[len(resp.GetSamples())-1].GetTimestampUnixNano()
	return d.now(t).UnixNano()-newest <= d.g.Nanoseconds()
}

func (d *x02Drill) liveAll(t *testing.T, hosts []string) string {
	t.Helper()
	for _, h := range hosts {
		if !d.live(t, h) {
			t.Errorf("%s's stats window for the idle generator is not fresh (within G = %v)", h, d.g)
			return "stale"
		}
	}
	return "fresh"
}

// watermark is host's rollup watermark by the backend identity's direct get; 0 on a 404.
func (d *x02Drill) watermark(t *testing.T, host string) int64 {
	t.Helper()
	key, err := subjects.MetricsStateSubject(host)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"last_by_subj": key})
	reply, err := d.nc.Request(subjects.MetricsStateDirectGetAll, body, 5*time.Second)
	if err != nil {
		t.Errorf("%s state direct get: %v", host, err)
		return -1
	}
	if reply.Header.Get("Status") == "404" {
		return 0
	}
	var st messagingv1.MetricsState
	if err := proto.Unmarshal(reply.Data, &st); err != nil {
		t.Errorf("%s state: %d bytes do not decode", host, len(reply.Data))
		return -1
	}
	return st.GetRollupWatermarkUnixNano()
}

// x02ReadyWithin200 polls the writer's /health/ready until it answers 200, within x02ReadyWithin.
func x02ReadyWithin200() string {
	ready := ""
	for deadline := time.Now().Add(x02ReadyWithin); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		if ready = b02Ready(); strings.Contains(ready, " 200 ") {
			break
		}
	}
	return ready
}

// logsExact: the store's rows of gen-log on host over the Docker timestamps in [lo, hi] equal
// `docker logs`' lines there; it polls up to 30 s for the archive to catch up (A0 §6.3.4).
func (d *x02Drill) logsExact(t *testing.T, host string, lo, hi time.Time) (rows, lines int) {
	t.Helper()
	out, _, code := x16Exec(exec.Command("docker", "logs", "--timestamps", d.gens["log"])) //nolint:gosec // G204: the docker CLI with test-built args
	if code != 0 {
		t.Fatalf("docker logs gen-log exited %d", code)
	}
	var a, b time.Time
	for _, line := range strings.Split(string(out), "\n") {
		ts, _, ok := strings.Cut(line, " ")
		tm, err := time.Parse(time.RFC3339Nano, ts)
		if !ok || err != nil || tm.Before(lo) || tm.After(hi) {
			continue
		}
		if lines++; a.IsZero() {
			a = tm
		}
		b = tm
	}
	q := fmt.Sprintf(`{host_id=%q,container_id=%q} _time:[%s, %s] | stats count() as n`, host, d.gens["log"], a.UTC().Format(x02TS), b.UTC().Format(x02TS))
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(3 * time.Second) {
		body, code := i01Probe(i12Network, d.lsAuth, `wget -q -T 10 -O - --header "Authorization: Basic $MSAUTH" "$0"`, x02LogQuery+url.QueryEscape(q))
		rows = -1
		if code == 0 {
			var r struct {
				N string `json:"n"`
			}
			if s := strings.TrimSpace(body); s == "" {
				rows = 0
			} else if json.Unmarshal([]byte(s), &r) == nil {
				rows, _ = strconv.Atoi(r.N)
			}
		}
		if rows == lines || time.Now().After(deadline) {
			break
		}
	}
	if lines == 0 || rows != lines {
		t.Errorf("%s gen-log: %d stored rows over its %d docker lines in the judged span; want them equal and > 0", host, rows, lines)
	}
	return rows, lines
}

// x02AgentLog is the "metrics publisher" lines of an agent's `docker logs` in the window args gives.
func x02AgentLog(id string, args ...string) ([][]byte, error) {
	pr, pw := io.Pipe()
	defer func() { _ = pr.Close() }()
	cmd := exec.Command("docker", append(append([]string{"logs"}, args...), id)...) //nolint:gosec // G204: the docker CLI with test-built args
	cmd.Stdout, cmd.Stderr = pw, pw
	go func() { pw.CloseWithError(cmd.Run()) }()
	var lines [][]byte
	sc := bufio.NewScanner(pr)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		if bytes.Contains(sc.Bytes(), []byte(`"msg":"`+x02Publisher+`"`)) {
			lines = append(lines, bytes.Clone(sc.Bytes()))
		}
	}
	return lines, sc.Err()
}

func x02PubValues(line []byte) (map[string]uint64, bool) {
	var m map[string]any
	if json.Unmarshal(line, &m) != nil || m["msg"] != x02Publisher {
		return nil, false
	}
	v := map[string]uint64{}
	for _, k := range x02PubKeys {
		f, _ := m[k].(float64)
		v[k] = uint64(f)
	}
	return v, true
}

// x02PubTotals sums each counter's increase across the agent's processes after base: a value below
// its predecessor starts a new process, whose totals restart at 0 (X16's collector rule).
func x02PubTotals(lines [][]byte, base map[string]uint64) map[string]uint64 {
	sum, prev := map[string]uint64{}, map[string]uint64{}
	for k, v := range base {
		prev[k] = v
	}
	for _, line := range lines {
		v, ok := x02PubValues(line)
		if !ok {
			continue
		}
		reset := false
		for _, k := range x02PubKeys {
			reset = reset || v[k] < prev[k]
		}
		for _, k := range x02PubKeys {
			if reset {
				sum[k] += v[k]
			} else {
				sum[k] += v[k] - prev[k]
			}
		}
		prev = v
	}
	return sum
}

// x02CloneArgs is the hardening and network flags a clone copies from orig (A0 §6.3.3).
func x02CloneArgs(orig x02Inspect, network string) []string {
	args := []string{"--network", network}
	for _, g := range orig.HostConfig.GroupAdd {
		args = append(args, "--group-add", g) // the socket gid, or the agent's Docker is disconnected (G8)
	}
	if orig.Config.User != "" {
		args = append(args, "--user", orig.Config.User)
	}
	if orig.HostConfig.ReadonlyRootfs {
		args = append(args, "--read-only")
	}
	for _, c := range orig.HostConfig.CapDrop {
		args = append(args, "--cap-drop", c)
	}
	for _, s := range orig.HostConfig.SecurityOpt {
		args = append(args, "--security-opt", s)
	}
	return args
}

// x02CloneEnv adds each env value of orig, with overrides, as `-e NAME`, the value only in the
// returned process env (invariant 2); the image's own defaults (PATH, …) are inherited.
func x02CloneEnv(t *testing.T, orig x02Inspect, env map[string]string, args []string) ([]string, []string, bool) {
	t.Helper()
	img := struct{ Config struct{ Env []string } }{}
	if out, code := dockerCLI("image", "inspect", "-f", "{{json .}}", orig.Config.Image); code != 0 || json.Unmarshal([]byte(out), &img) != nil {
		t.Errorf("docker image inspect of %.12s's image exited %d", orig.ID, code)
		return nil, nil, false
	}
	vals, imageEnv := x02EnvMap(orig.Config.Env), x02EnvMap(img.Config.Env)
	for k, v := range env {
		vals[k] = v
	}
	cmdEnv := os.Environ()
	for _, k := range x02Keys(vals) {
		if iv, inImage := imageEnv[k]; inImage && iv == vals[k] {
			continue
		}
		args, cmdEnv = append(args, "-e", k), append(cmdEnv, k+"="+vals[k])
	}
	return args, cmdEnv, true
}

func x02Networks(orig x02Inspect) []string {
	return x02Keys(orig.NetworkSettings.Networks)
}

// clone is A0 §6.3.3: the stopped original svc run again as a labelled clone of its image on the
// same volumes, under the service alias, with env overrides and argEdit over its Cmd. The mounts are
// self-checked against the original's; "" (and the leg failed) on any miss.
func (d *x02Drill) clone(t *testing.T, role, svc string, env map[string]string, argEdit func([]string) ([]string, bool)) string {
	t.Helper()
	orig := x02Inspected(t, d.services[svc])
	if orig.State.Status != "exited" {
		t.Errorf("%s is %q before its clone; want exited", svc, orig.State.Status)
		return ""
	}
	cmdArgs, ok := argEdit(slices.Clone(orig.Config.Cmd))
	if !ok {
		t.Errorf("%s's command has no field to edit", svc)
		return ""
	}
	nets := x02Networks(orig)
	if len(nets) == 0 {
		t.Errorf("%s has no network", svc)
		return ""
	}
	name := "x02-" + role + "-" + svc + "-" + x16Nonce(t)
	args := append([]string{"create", "--pull", "never", "--name", name, "--label", x02Label + "=true", "--volumes-from", orig.ID,
		"--network-alias", svc}, x02CloneArgs(orig, nets[0])...)
	args, cmdEnv, ok := x02CloneEnv(t, orig, env, args)
	if !ok {
		return ""
	}
	create := exec.Command("docker", append(append(args, orig.Config.Image), cmdArgs...)...) //nolint:gosec // G204: the docker CLI with test-built args
	create.Env = cmdEnv
	out, errOut, code := x16Exec(create)
	id := strings.TrimSpace(string(out))
	if code != 0 || len(id) != 64 {
		t.Errorf("docker create the %s clone exited %d: %.200s", svc, code, errOut)
		return ""
	}
	for _, n := range nets[1:] {
		if _, code := dockerCLI("network", "connect", "--alias", svc, n, id); code != 0 {
			t.Errorf("docker network connect the %s clone to %s exited %d", svc, n, code)
			return ""
		}
	}
	if _, code := dockerCLI("start", id); code != 0 {
		t.Errorf("docker start the %s clone exited %d", svc, code)
		return ""
	}
	got := x02Inspected(t, id)
	want := map[string]bool{}
	for _, m := range orig.Mounts {
		want[m.Destination] = m.RW
	}
	for _, m := range got.Mounts {
		if rw, ok := want[m.Destination]; ok && rw == m.RW {
			delete(want, m.Destination)
		}
	}
	if len(want) != 0 || len(got.Mounts) != len(orig.Mounts) {
		t.Errorf("the %s clone's mounts differ from the original's (%d left unmatched, %d vs %d)", svc, len(want), len(got.Mounts), len(orig.Mounts))
		return ""
	}
	return id
}

// restore is the clone removed, the original started and ready.
func (d *x02Drill) restore(t *testing.T, svc, cloneID string) {
	t.Helper()
	if _, code := dockerCLI("rm", "-f", cloneID); code != 0 {
		t.Errorf("docker rm -f the %s clone exited %d", svc, code)
	}
	if _, code := dockerCLI("start", d.services[svc]); code != 0 {
		t.Fatalf("docker start %s exited %d", svc, code)
	}
	if !d.ready(t, svc, d.services[svc], d.sessions[d.hostOf(svc)]) {
		t.Fatalf("%s not ready within %v of docker start", svc, x02ReadyWithin)
	}
}

// free is a store's own free-disk gauge (X01 R5; spec §7 R6), its first sample in url's /metrics,
// read with Basic Auth on network.
func (d *x02Drill) free(t *testing.T, network, auth, metricsURL, name string) uint64 {
	t.Helper()
	out, code := i01Probe(network, auth, `wget -q -T 5 -O - --header "Authorization: Basic $MSAUTH" "$0" | grep '^`+name+`'`, metricsURL)
	for _, line := range strings.Split(out, "\n") {
		if f := strings.Fields(line); code == 0 && len(f) == 2 {
			if v, err := strconv.ParseFloat(f[1], 64); err == nil && v > 0 {
				return uint64(v)
			}
		}
	}
	t.Fatalf("%s's %s: exit %d", metricsURL, name, code)
	return 0
}

// x02Kill is one row of §6.5's kill legs.
type x02Kill struct {
	row     string        // the record's leg name
	svc     string        // the compose service disturbed
	term    bool          // docker stop -t 10 (SIGTERM) instead of docker kill
	bound   time.Duration // the stopped agent's loss bound
	outage  bool          // the live path is probed during the outage
	writerR bool          // the writer restarted: its post-restart values are the deltas (D21)
}

// killLeg is §6.5: warm, t0; counters and live-host heartbeats; disturb at t0 + 5 s; down x02Down;
// `docker start`; ready; x02After, then t1; converge; judge every local host; record.
func (d *x02Drill) killLeg(t *testing.T, k x02Kill) {
	if !d.warm(t, d.local, 60*time.Second) {
		t.Errorf("%s: the generators' series are not warm within 60 s", k.row)
	}
	t0 := d.now(t)
	c0, hb0 := d.writer(), d.heartbeats(t, d.liveHosts)
	rollup := k.svc == "metricstore_rollup"
	killedHost, live, wm, during := d.hostOf(k.svc), "-", "-", "-"
	t.Cleanup(func() { x02Heal(t, d, false) })
	time.Sleep(5 * time.Second) // the disturbance at t0 + 5 s
	id := d.services[k.svc]
	verb := []string{"kill", id}
	if k.term {
		verb = []string{"stop", "-t", "10", id}
	}
	down := time.Now()
	if _, code := dockerCLI(verb...); code != 0 {
		t.Fatalf("docker %s %s exited %d", verb[0], k.svc, code)
	}
	killMs := x02Time(t, x02Inspected(t, id).State.FinishedAt).UnixMilli()
	cKill := d.writer()
	if k.outage {
		time.Sleep(5 * time.Second)
		live = d.liveAll(t, d.local)
	}
	var wKill map[string]int64
	if rollup { // D17: readiness tells, the watermark holds, ingest goes on
		time.Sleep(time.Until(down.Add(5 * time.Second)))
		wKill = map[string]int64{}
		for _, h := range d.liveHosts {
			wKill[h] = d.watermark(t, h)
		}
		if r := b02Ready(); strings.Contains(r, " 200 ") || strings.Contains(r, `"rollup":"ok"`) {
			t.Errorf("/health/ready with the rollup tier down: %.200q; want not 200 and the rollup check not ok (B03 AC3)", r)
		}
	}
	time.Sleep(time.Until(down.Add(x02Down)))
	if rollup {
		wm = "held"
		for _, h := range d.liveHosts {
			if w := d.watermark(t, h); w != wKill[h] {
				wm = "moved"
				t.Errorf("%s's watermark moved from %d to %d during the rollup tier's outage; want it held", h, wKill[h], w)
			}
		}
	}
	if _, code := dockerCLI("start", id); code != 0 {
		t.Fatalf("docker start %s exited %d", k.svc, code)
	}
	started := time.Now()
	if rollup {
		time.Sleep(time.Until(started.Add(5 * time.Second)))
		var written map[string]float64
		during, written = x02Deltas(cKill, d.writer(), x02Written, d.local)
		for _, h := range d.local {
			if written[h] <= 0 {
				t.Errorf("%s: %s wrote %v batches over [kill, start + 5 s]; want > 0 (ingest does not wait on the rollup tier)", k.row, h, written[h])
			}
		}
	}
	if !d.ready(t, k.svc, id, d.sessions[killedHost]) {
		t.Fatalf("%s not ready within %v of docker start", k.svc, x02ReadyWithin)
	}
	startMs := x02Time(t, x02Inspected(t, id).State.StartedAt).UnixMilli()
	if killedHost == "" {
		if ready := x02ReadyWithin200(); !strings.Contains(ready, " 200 ") {
			t.Errorf("/health/ready after %s's restart: %.200q; want 200", k.svc, ready)
		}
	}
	if rollup {
		for _, h := range d.liveHosts {
			if w := d.watermark(t, h); w < wKill[h] {
				t.Errorf("%s's watermark went back from %d to %d after the rollup tier's restart", h, wKill[h], w)
			}
		}
	}
	time.Sleep(d.after)
	t1 := d.now(t)
	took := d.converge(t, d.local, t1)
	for _, h := range d.local {
		if h == killedHost {
			// The stop's loss may reach back past t0 by up to its bound (a SIGKILL drops the unflushed cut): the
			// window opens that far earlier, so x02Loss sees the last stored sample before the stop. The bound
			// is unchanged; a loss beyond it still touches the window's edge and fails.
			from := t0.Add(-k.bound)
			d.record(t, k.row, h, d.judge(t, k.row, h, from, t1, killMs, startMs, k.bound), from, t1, k.bound, took)
		} else {
			d.record(t, k.row, h, d.judge(t, k.row, h, t0, t1, 0, 0, 0), t0, t1, 0, took)
		}
	}

	c1, hb1 := d.writer(), d.heartbeats(t, d.liveHosts)
	delta := func(name string, frags ...string) float64 {
		if k.writerR {
			return x02Sum(c1, name, frags...)
		}
		return x02Sum(c1, name, frags...) - x02Sum(c0, name, frags...)
	}
	dropped := delta(x02Dropped)
	if c0 == nil || c1 == nil || dropped != 0 {
		t.Errorf("%s: batches_dropped Δ %v (writer read before %v, after %v); want 0", k.row, dropped, c0 != nil, c1 != nil)
	}
	var rejected float64
	for _, h := range d.liveHosts {
		if n := delta(x02Rejected, x02Host(h)); n != 0 {
			rejected += n
			t.Errorf("%s: batches_rejected{%s} Σ Δ %v; want 0", k.row, h, n)
		}
	}
	storeRestarted, rollupRestarted := delta(x02StoreErrs, x02Restarted), delta(x02RollupErrs, x02Restarted)
	if k.svc == "metricstore" && storeRestarted < 1 {
		t.Errorf("%s: store_errors{restarted} Δ %v; want ≥ 1 (B02 H1)", k.row, storeRestarted)
	}
	if rollup && rollupRestarted < 1 {
		t.Errorf("%s: rollup_errors{restarted} Δ %v; want ≥ 1 (one per rollup-tier epoch change, D17)", k.row, rollupRestarted)
	}
	var agentDropped []string
	for _, h := range d.liveHosts {
		a, b := hb0[h], hb1[h]
		if a == nil || b == nil {
			t.Errorf("%s: no heartbeat from %s before or after the leg", k.row, h)
			continue
		}
		switch {
		case h == killedHost:
			if b.GetSessionId() == a.GetSessionId() || b.GetMetricsPublisher().GetBatchesDroppedTotal() != 0 {
				t.Errorf("%s: %s's heartbeat after the restart: new session %v, batches_dropped_total %d; want a new session and 0",
					k.row, h, b.GetSessionId() != a.GetSessionId(), b.GetMetricsPublisher().GetBatchesDroppedTotal())
			}
			agentDropped = append(agentDropped, fmt.Sprintf("%s:%d", h, b.GetMetricsPublisher().GetBatchesDroppedTotal()))
		case b.GetSessionId() != a.GetSessionId():
			t.Errorf("%s: %s's agent restarted during the leg; want one session", k.row, h)
		default:
			n := b.GetMetricsPublisher().GetBatchesDroppedTotal() - a.GetMetricsPublisher().GetBatchesDroppedTotal()
			agentDropped = append(agentDropped, fmt.Sprintf("%s:%d", h, n))
			if n != 0 {
				t.Errorf("%s: %s's heartbeat batches_dropped_total Δ %d; want 0", k.row, h, n)
			}
		}
	}
	t.Logf("record: x02 counters leg=%s batches_dropped=%.0f rejected=%.0f store_unavailable=%.0f store_restarted=%.0f rollup_restarted=%.0f rollup_unavailable=%.0f written_during=%s agent_dropped=%s live=%s watermark=%s",
		k.row, dropped, rejected, delta(x02StoreErrs, x02Unavailable), storeRestarted, rollupRestarted, delta(x02RollupErrs, x02Unavailable),
		during, strings.Join(agentDropped, ","), live, wm)
	if rollup {
		t.Logf("record: x02 counters leg=%s rollup_errors_total=%.0f", k.row, delta(x02RollupErrs))
	}
}

// floorLeg is §6.6 (D16): both stores re-run read-only on their own volumes by a floor above their
// free space; nothing is written or dropped and the lag grows (the backlog held), logs archive
// exactly, and the backlog drains with no gap.
func (d *x02Drill) floorLeg(t *testing.T) {
	if !d.warm(t, d.local, 60*time.Second) {
		t.Errorf("floor: the generators' series are not warm within 60 s")
	}
	t0 := d.now(t)
	free, configured := map[string]uint64{}, map[string]uint64{}
	for _, svc := range x02Stores {
		free[svc] = d.free(t, i01Network, d.msAuth, "http://"+svc+":8428/metrics", "vm_free_disk_space_bytes")
		for _, a := range x02Inspected(t, d.services[svc]).Config.Cmd {
			if v, ok := strings.CutPrefix(a, x02FloorField); ok {
				configured[svc], _ = strconv.ParseUint(v, 10, 64)
			}
		}
	}
	freeLog := d.free(t, i12Network, d.lsAuth, x02LogMetrics, "vl_free_disk_space_bytes")
	c0 := d.writer()
	clones := map[string]string{}
	t.Cleanup(func() { x02Heal(t, d, false) }) // a failed leg leaves no clone holding a store's volume
	var cloned time.Time
	for _, svc := range x02Stores {
		if _, code := dockerCLI("stop", "-t", "10", d.services[svc]); code != 0 { // a clean flush: the store holds a flock (G2)
			t.Fatalf("docker stop %s exited %d", svc, code)
		}
		floor := free[svc] + 1<<30
		cloned = time.Now()
		clones[svc] = d.clone(t, "floor", svc, nil, func(cmd []string) ([]string, bool) {
			n := 0
			for i, a := range cmd {
				if strings.HasPrefix(a, x02FloorField) {
					cmd[i], n = x02FloorField+strconv.FormatUint(floor, 10), n+1
				}
			}
			return cmd, n == 1
		})
		if clones[svc] == "" {
			x02Heal(t, d, false)
			t.FailNow()
		}
	}
	ready, readOnlyMs := "", int64(-1)
	for deadline := time.Now().Add(x02ROWithin); time.Now().Before(deadline); time.Sleep(time.Second) {
		if ready = b02Ready(); strings.Contains(ready, `"store":"read_only"`) && strings.Contains(ready, `"rollup":"read_only"`) {
			readOnlyMs = time.Since(cloned).Milliseconds()
			break
		}
	}
	if readOnlyMs < 0 {
		t.Errorf("floor: /health/ready within %v of the clones: %.200q; want store and rollup read_only", x02ROWithin, ready)
	}
	onset := d.now(t)
	time.Sleep(x02Settle)
	ca := d.writer()
	live := d.liveAll(t, d.local)
	time.Sleep(d.hold)
	cb := d.writer()
	holdEnd := d.now(t)
	_, written := x02Deltas(ca, cb, x02Written, d.local)
	_, lagGrowth := x02Deltas(ca, cb, x02Lag, d.local)
	var during float64
	var growth []string
	for _, h := range d.local {
		during += written[h]
		growth = append(growth, fmt.Sprintf("%s:%.0f", h, lagGrowth[h]))
		if ca == nil || cb == nil || written[h] != 0 {
			t.Errorf("floor: %s batches_written Δ %v over the hold; want 0 (nothing acked at a read-only store)", h, written[h])
		}
		if lagGrowth[h] < (d.hold - 5*time.Second).Seconds() {
			t.Errorf("floor: %s ingest_lag_seconds grew %.0f s over the %v hold; want ≥ %v (the backlog held)", h, lagGrowth[h], d.hold, d.hold-5*time.Second)
		}
	}
	if n := x02Sum(cb, x02Dropped) - x02Sum(ca, x02Dropped); n != 0 {
		t.Errorf("floor: batches_dropped Δ %v over the hold; want 0 (held, not shed)", n)
	}
	pending := x02Sum(cb, "metrics_writer_consumer_pending") // recorded only (D13)
	var rows, lines int
	for _, h := range d.local {
		r, l := d.logsExact(t, h, onset, holdEnd.Add(-12*time.Second))
		rows, lines = rows+r, lines+l
	}
	restored := time.Now()
	for _, svc := range []string{"metricstore_rollup", "metricstore"} {
		d.restore(t, svc, clones[svc])
		clones[svc] = ""
	}
	if ready = x02ReadyWithin200(); !strings.Contains(ready, " 200 ") {
		t.Errorf("floor: /health/ready after the restore: %.200q; want 200", ready)
	}
	drainMs := int64(-1)
	for deadline := time.Now().Add(x02Converge); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		w, ok := d.writer(), true
		for _, h := range d.local {
			ok = ok && w != nil && x02Sum(w, x02Lag, x02Host(h)) <= d.drained.Seconds()
		}
		if ok {
			drainMs = time.Since(restored).Milliseconds()
			break
		}
	}
	if drainMs < 0 {
		t.Errorf("floor: the held backlog did not drain: ingest_lag_seconds above %v on a local host %v after the restore", d.drained, x02Converge)
	}
	time.Sleep(d.after)
	t1 := d.now(t)
	took := d.converge(t, d.local, t1)
	c1 := d.writer()
	for _, h := range d.local {
		d.record(t, "floor", h, d.judge(t, "floor", h, t0, t1, 0, 0, 0), t0, t1, 0, took)
		if x02Sum(c1, x02Written, x02Host(h)) <= x02Sum(cb, x02Written, x02Host(h)) {
			t.Errorf("floor: %s batches_written did not rise after the restore", h)
		}
	}
	order := "ok"
	for _, svc := range x02Stores {
		diff := max(free[svc], freeLog) - min(free[svc], freeLog)
		if configured[svc] <= x02LogFloor || diff >= configured[svc]-x02LogFloor {
			order = "wrong"
			t.Errorf("floor: the stores and the logstore do not share a filesystem: metrics may not stop before logs (%s free %d, logstore free %d, floor %d)",
				svc, free[svc], freeLog, configured[svc])
		}
	}
	verdict := "PASS"
	if t.Failed() {
		verdict = "FAIL"
	}
	t.Logf("record: x02 floor free_raw=%d free_rollup=%d free_logstore=%d order=%s read_only_ms=%d written_during=%.0f lag_growth_s=%s consumer_pending=%.0f log_rows=%d docker_lines=%d drain_ms=%d verdict=%s",
		free["metricstore"], free["metricstore_rollup"], freeLog, order, readOnlyMs, during, strings.Join(growth, ","), pending, rows, lines, drainMs, verdict)
	t.Logf("record: x02 counters leg=floor batches_dropped=%.0f rejected=%.0f store_unavailable=%.0f store_restarted=%.0f rollup_restarted=%.0f rollup_unavailable=%.0f written_during=- agent_dropped=- live=%s watermark=-",
		x02Sum(c1, x02Dropped)-x02Sum(c0, x02Dropped), x02Sum(c1, x02Rejected)-x02Sum(c0, x02Rejected),
		x02Sum(c1, x02StoreErrs, x02Unavailable)-x02Sum(c0, x02StoreErrs, x02Unavailable),
		x02Sum(c1, x02StoreErrs, x02Restarted)-x02Sum(c0, x02StoreErrs, x02Restarted),
		x02Sum(c1, x02RollupErrs, x02Restarted)-x02Sum(c0, x02RollupErrs, x02Restarted),
		x02Sum(c1, x02RollupErrs, x02Unavailable)-x02Sum(c0, x02RollupErrs, x02Unavailable), live)
}

// offLeg is §6.7 (A0-D4): the last local agent swapped for a METRICS_RESOLUTION=0 clone publishes
// and writes nothing, reports resolution_ms 0 and zero counters, keeps its live path and its log
// archive; restored, it writes again. No control is judged here: `control` owns that (D6).
func (d *x02Drill) offLeg(t *testing.T) {
	off := d.local[len(d.local)-1]
	svc := d.agents[off]
	if !d.warm(t, d.local, 60*time.Second) {
		t.Errorf("off: the generators' series are not warm within 60 s")
	}
	old := d.heartbeat(t, off, 2*d.hb+5*time.Second, nil)
	if old == nil {
		t.Fatalf("off: no heartbeat from %s", off)
	}
	if _, code := dockerCLI("stop", "-t", "10", d.services[svc]); code != 0 {
		t.Fatalf("docker stop %s exited %d", svc, code)
	}
	started := time.Now()
	id := d.clone(t, "off", svc, map[string]string{"METRICS_RESOLUTION": "0"}, func(c []string) ([]string, bool) { return c, true })
	t.Cleanup(func() { x02Heal(t, d, false) })
	if id == "" {
		x02Heal(t, d, false)
		t.FailNow()
	}
	hb := d.heartbeat(t, off, 2*d.hb+10*time.Second, func(hb *messagingv1.AgentHeartbeat) bool { return hb.GetSessionId() != old.GetSessionId() })
	mp := hb.GetMetricsPublisher()
	if hb == nil || mp.GetResolutionMs() != 0 || mp.GetBatchesPublishedTotal() != 0 || mp.GetBatchesDroppedTotal() != 0 || mp.GetBufferedBytes() != 0 {
		t.Errorf("off: %s's clone heartbeat %v: resolution_ms %d, published %d, dropped %d, buffered %d; want a new session and all 0",
			off, hb != nil, mp.GetResolutionMs(), mp.GetBatchesPublishedTotal(), mp.GetBatchesDroppedTotal(), mp.GetBufferedBytes())
	}
	// The stopped agent's final Close flush is acked up to W after it: wait it out (D29).
	time.Sleep(time.Until(started.Add(x02Settle)))
	ca := d.writer()
	holdStart := d.now(t)
	time.Sleep(d.hold)
	cb := d.writer()
	holdEnd := d.now(t)
	written := x02Sum(cb, x02Written, x02Host(off)) - x02Sum(ca, x02Written, x02Host(off))
	rejected := x02Sum(cb, x02Rejected, x02Host(off)) - x02Sum(ca, x02Rejected, x02Host(off))
	if ca == nil || cb == nil || written != 0 || rejected != 0 {
		t.Errorf("off: %s batches_written Δ %v, rejected Σ Δ %v with metrics off; want 0 and 0", off, written, rejected)
	}
	live := d.liveAll(t, []string{off})
	rows, lines := d.logsExact(t, off, holdStart, holdEnd.Add(-12*time.Second))
	before := d.writer()
	d.restore(t, svc, id)
	if hb := d.heartbeat(t, off, 2*d.hb+10*time.Second, nil); hb == nil || hb.GetMetricsPublisher().GetResolutionMs() == 0 {
		t.Errorf("off: %s's restored agent reports resolution_ms 0 or no heartbeat; want > 0", off)
	}
	restored, resumedMs := time.Now(), int64(-1)
	for deadline := restored.Add(d.resumed); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		if x02Sum(d.writer(), x02Written, x02Host(off)) > x02Sum(before, x02Written, x02Host(off)) {
			resumedMs = time.Since(restored).Milliseconds()
			break
		}
	}
	if resumedMs < 0 {
		t.Errorf("off: %s wrote no batch within 2F + W + 10 s = %v of the restore", off, d.resumed)
	}
	verdict := "PASS"
	if t.Failed() {
		verdict = "FAIL"
	}
	t.Logf("record: x02 off host=%s resolution_ms=%d published=%d written_during=%.0f rejected_during=%.0f live=%s log_rows=%d docker_lines=%d resumed_ms=%d verdict=%s",
		off, mp.GetResolutionMs(), mp.GetBatchesPublishedTotal(), written, rejected, live, rows, lines, resumedMs, verdict)
}

// controlClone is §6.8 step 2: a drill-owned host_02 agent, a labelled clone of the first agent with
// HOST_ID=host_02 and host_02's own .creds bind (invariant 7), never --volumes-from (that would carry
// host_01's .creds in). It returns once host_02 heartbeats, is warm and has written.
func (d *x02Drill) controlClone(t *testing.T, host string) {
	t.Helper()
	first := d.local[0]
	orig := x02Inspected(t, d.services[d.agents[first]])
	nets := x02Networks(orig)
	if len(nets) == 0 {
		t.Fatalf("control: %s's agent has no network", first)
	}
	from, to := "agent-"+first+".creds", "agent-"+host+".creds"
	args := append([]string{"run", "-d", "--pull", "never", "--name", "x02-control-agent-" + x16Nonce(t), "--label", x02Label + "=true"},
		x02CloneArgs(orig, nets[0])...)
	swapped := 0
	for _, m := range orig.Mounts {
		if m.Type != "bind" {
			continue
		}
		src, dst := m.Source, m.Destination
		if strings.HasSuffix(dst, "/"+from) {
			src, dst, swapped = strings.TrimSuffix(src, from)+to, strings.TrimSuffix(dst, from)+to, swapped+1
		}
		spec := "type=bind,src=" + src + ",dst=" + dst
		if !m.RW {
			spec += ",readonly"
		}
		args = append(args, "--mount", spec) // one argv element: a Windows source holds a drive colon and spaces (G11)
	}
	if swapped != 1 {
		t.Fatalf("control: %d .creds binds named %s on %s's agent; want exactly 1", swapped, from, first)
	}
	creds := x02EnvMap(orig.Config.Env)["NATS_CREDS_FILE"]
	args, cmdEnv, ok := x02CloneEnv(t, orig, map[string]string{"HOST_ID": host, "NATS_CREDS_FILE": strings.TrimSuffix(creds, from) + to}, args)
	if !ok {
		t.FailNow()
	}
	run := exec.Command("docker", append(append(args, orig.Config.Image), orig.Config.Cmd...)...) //nolint:gosec // G204: the docker CLI with test-built args
	run.Env = cmdEnv
	c0 := d.writer()
	if out, errOut, code := x16Exec(run); code != 0 || len(strings.TrimSpace(string(out))) != 64 {
		t.Fatalf("control: docker run the %s agent exited %d: %.200s", host, code, errOut)
	}
	if d.heartbeat(t, host, 2*d.hb+10*time.Second, nil) == nil {
		t.Fatalf("control: no %s heartbeat within %v of its clone's start", host, 2*d.hb+10*time.Second)
	}
	if !d.warm(t, []string{host}, 60*time.Second) {
		t.Fatalf("control: the generators' %s series are not warm within 60 s", host)
	}
	wrote := false
	for deadline := time.Now().Add(2*d.f + x02W + 30*time.Second); !wrote && time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		wrote = x02Sum(d.writer(), x02Written, x02Host(host)) > x02Sum(c0, x02Written, x02Host(host))
	}
	if !wrote {
		t.Fatalf("control: %s wrote no batch within 2F + W + 30 s of its clone's start", host)
	}
	for end := time.Now().Add(d.window); time.Now().Before(end); time.Sleep(2 * time.Second) {
		d.baseLag[host] = max(d.baseLag[host], x02Sum(d.writer(), x02Lag, x02Host(host)))
	}
}

// controlLeg is §6.8 (D6; invariant 9): the first local agent killed while every other live host —
// or a drill-owned host_02 agent — keeps its lag, its writes, its session and its samples.
func (d *x02Drill) controlLeg(t *testing.T) {
	first := d.local[0]
	var controls, localControls []string
	for _, h := range d.liveHosts {
		if h != first {
			controls = append(controls, h)
			if slices.Contains(d.local, h) {
				localControls = append(localControls, h)
			}
		}
	}
	source := "live"
	t.Cleanup(func() { x02Heal(t, d, false) })
	if len(controls) == 0 {
		if _, err := os.Stat(filepath.Join(d.state, "creds", "agent-host_02.creds")); err != nil {
			t.Skipf("blocked: one agent and no host_02 identity: COMPOSE_PROFILES=multihost make up (owner)")
		}
		d.controlClone(t, "host_02")
		controls, localControls, source = []string{"host_02"}, []string{"host_02"}, "clone"
	}
	lagBound := func(h string) float64 {
		return max((d.f + x02W + 15*time.Second).Seconds(), d.baseLag[h]+10)
	}
	if !d.warm(t, append(slices.Clone(d.local), localControls...), 60*time.Second) {
		t.Errorf("control: the generators' series are not warm within 60 s")
	}
	t0 := d.now(t)
	hb0, c0 := d.heartbeats(t, controls), d.writer()
	svc := d.agents[first]
	id := d.services[svc]
	time.Sleep(5 * time.Second)
	if _, code := dockerCLI("kill", id); code != 0 {
		t.Fatalf("docker kill %s exited %d", svc, code)
	}
	down, cKill := time.Now(), d.writer()
	maxLag := map[string]float64{}
	poll := func(until time.Time) {
		for ; time.Now().Before(until); time.Sleep(2 * time.Second) {
			if w := d.writer(); w != nil {
				for _, h := range controls {
					maxLag[h] = max(maxLag[h], x02Sum(w, x02Lag, x02Host(h)))
				}
			}
		}
	}
	poll(down.Add(x02Down))
	if _, code := dockerCLI("start", id); code != 0 {
		t.Fatalf("docker start %s exited %d", svc, code)
	}
	poll(time.Now().Add(x02W + d.f))
	cEnd := d.writer()
	if !d.ready(t, svc, id, d.sessions[first]) {
		t.Fatalf("%s not ready within %v of docker start", svc, x02ReadyWithin)
	}
	time.Sleep(d.after)
	t1 := d.now(t)
	written, writtenDelta := x02Deltas(cKill, cEnd, x02Written, controls)
	hb1 := d.heartbeats(t, controls)
	var lags, bounds, agentDropped []string
	for _, h := range controls {
		lags, bounds = append(lags, fmt.Sprintf("%s:%.0f", h, maxLag[h])), append(bounds, fmt.Sprintf("%s:%.0f", h, lagBound(h)))
		if maxLag[h] > lagBound(h) {
			t.Errorf("control: %s's ingest lag reached %.0f s while %s's agent was down; want ≤ %.0f s", h, maxLag[h], first, lagBound(h))
		}
		if writtenDelta[h] <= 0 {
			t.Errorf("control: %s wrote %v batches while %s's agent was down; want > 0", h, writtenDelta[h], first)
		}
		a, b := hb0[h], hb1[h]
		if a == nil || b == nil {
			t.Errorf("control: no heartbeat from %s before or after the leg", h)
			continue
		}
		n := b.GetMetricsPublisher().GetBatchesDroppedTotal() - a.GetMetricsPublisher().GetBatchesDroppedTotal()
		agentDropped = append(agentDropped, fmt.Sprintf("%s:%d", h, n))
		if b.GetSessionId() != a.GetSessionId() || n != 0 {
			t.Errorf("control: %s's heartbeat: same session %v, batches_dropped_total Δ %d; want the same session and 0", h, b.GetSessionId() == a.GetSessionId(), n)
		}
	}
	gaps := 0
	if len(localControls) > 0 {
		took := d.converge(t, localControls, t1)
		for _, h := range localControls {
			v := d.judge(t, "control", h, t0, t1, 0, 0, 0)
			d.record(t, "control", h, v, t0, t1, 0, took)
			gaps += v.gaps
		}
	}
	if n := x02Sum(d.writer(), x02Dropped) - x02Sum(c0, x02Dropped); n != 0 {
		t.Errorf("control: batches_dropped Δ %v; want 0", n)
	}
	verdict := "PASS"
	if t.Failed() {
		verdict = "FAIL"
	}
	t.Logf("record: x02 control disturbed=%s source=%s controls=%d max_lag_s=%s lag_bound_s=%s written=%s agent_dropped=%s local_gaps=%d verdict=%s",
		first, source, len(controls), strings.Join(lags, ","), strings.Join(bounds, ","), written, strings.Join(agentDropped, ","), gaps, verdict)
}

// close is §6.4's close, the drill's postcondition: the stack healed, running and ready on the same
// volumes, no drill container left, nothing evicted or invalid, and no publisher drop since open.
func (d *x02Drill) close(t *testing.T) {
	t.Helper()
	x02Heal(t, d, true)
	running := 0
	for _, svc := range x02Keys(d.services) {
		if s := x16Status(d.services[svc]); s == "running|healthy" || s == "running|" {
			running++
		} else {
			t.Errorf("close: %s is %q; want running (healthy where it has a healthcheck)", svc, s)
		}
	}
	ready := x02ReadyWithin200()
	code := "-"
	if f := strings.Fields(ready); len(f) > 1 {
		code = f[1]
	}
	if !strings.Contains(ready, " 200 ") {
		t.Errorf("close: the writer's /health/ready %.200q; want 200", ready)
	}
	volumes := "same"
	for _, svc := range x02Stores {
		if got := x02Volumes(t, d.services[svc]); got != d.volumes[svc] {
			volumes = "changed"
			t.Errorf("close: %s mounts the volumes %q; want %q as at open", svc, got, d.volumes[svc])
		}
	}
	left, _ := dockerCLI("ps", "-aq", "--filter", "label="+x02Label)
	if n := len(strings.Fields(left)); n != 0 {
		t.Errorf("close: %d %s-labelled containers remain; want 0", n, x02Label)
	}
	w := d.writer()
	if w == nil {
		t.Errorf("close: the writer's /metrics is unreadable")
	}
	evicted, invalid := x02Sum(w, "metrics_writer_state_records_evicted_total"), x02Sum(w, "metrics_writer_samples_dropped_total", `reason="invalid"`)
	if evicted != 0 || invalid != 0 {
		t.Errorf("close: state_records_evicted_total Σ %v, samples_dropped_total{invalid} %v; want 0 and 0", evicted, invalid)
	}
	t.Logf("record: x02 close services_running=%d/%d ready=%s volumes=%s leftovers=%d evicted=%.0f invalid=%.0f",
		running, len(d.services), code, volumes, len(strings.Fields(left)), evicted, invalid)
	for _, h := range d.local {
		lines, err := x02AgentLog(d.services[d.agents[h]], "--since", d.open)
		if err != nil {
			t.Errorf("%s's agent log: %v", h, err)
			continue
		}
		v := x02PubTotals(lines, d.pubBase[h])
		if v["points_dropped_total"] != 0 || v["markers_dropped_total"] != 0 {
			t.Errorf("close: %s's publisher dropped %d points and %d markers since open; want 0 and 0", h, v["points_dropped_total"], v["markers_dropped_total"])
		}
		t.Logf("record: x02 publisher host=%s batches_published=%d points_dropped=%d markers_dropped=%d",
			h, v["batches_published_total"], v["points_dropped_total"], v["markers_dropped_total"])
	}
}

func TestX02MetricsDrill(t *testing.T) {
	d := x02Open(t)
	sigkill := d.f + d.g // origin :320, one flush, plus G for sampling (A0-D22)

	t.Run("agent", func(t *testing.T) { // A01 H2: SIGKILL against SIGTERM, one record line each (D28)
		d.killLeg(t, x02Kill{row: "agent/kill", svc: "agent", bound: sigkill})
		d.killLeg(t, x02Kill{row: "agent/term", svc: "agent", term: true, bound: d.g})
	})
	t.Run("writer", func(t *testing.T) { d.killLeg(t, x02Kill{row: "writer", svc: b02Writer, outage: true, writerR: true}) })
	t.Run("metricstore", func(t *testing.T) { d.killLeg(t, x02Kill{row: "metricstore", svc: "metricstore", outage: true}) })
	t.Run("metricstore_rollup", func(t *testing.T) { d.killLeg(t, x02Kill{row: "metricstore_rollup", svc: "metricstore_rollup"}) })
	t.Run("nats", func(t *testing.T) { d.killLeg(t, x02Kill{row: "nats", svc: "nats"}) })
	t.Run("floor", d.floorLeg)
	t.Run("off", d.offLeg)
	t.Run("control", d.controlLeg)
	d.close(t)
}
