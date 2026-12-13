//go:build integration && exclusive

package skeleton

import (
	"context"
	"hash/fnv"
	"maps"
	"math"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/packages/metrics"
)

// L1-M2-X07's destructive multihost proofs (spec §6.4): two hosts on one daemon, one of them
// misbehaving, judged against bounds stated before each injection. They run only under
// `make test-exclusive` (tags integration,exclusive), serially and never beside another live
// suite (D1); each heals the stack before it starts and in Cleanup (§6.3).

// host01Probe is the D14 "host_01 unaffected" oracle: x07-probe at 20 lines/s under a host_01
// viewer on logs:host_01:<probe> and events:host_01 (plus stats in T2), judged over one window.
type host01Probe struct {
	s     *liveStack
	gen   *generator
	view  *viewer
	poll  *poller
	mu    sync.Mutex
	sent  []time.Time // H_i by line number, capped at maxSamples
	from  time.Time
	since string
	rej0  float64
}

func startHost01Probe(t *testing.T, s *liveStack, stats bool) *host01Probe {
	t.Helper()
	p := &host01Probe{s: s, gen: startGenerator(t, "probe"), sent: make([]time.Time, 0, 4096)}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.gen.pace(ctx, 20, func(i uint64, h time.Time) {
			p.mu.Lock()
			if i == uint64(len(p.sent)) && len(p.sent) < maxSamples {
				p.sent = append(p.sent, h)
			}
			p.mu.Unlock()
		})
	}()
	t.Cleanup(func() { cancel(); waitDone(done, 10*time.Second) })
	s.awaitVisible(t, p.gen.ID, "host_01")
	channels := []string{"logs:host_01:" + p.gen.ID, "events:host_01"}
	if stats {
		channels = append(channels, "stats:host_01:"+p.gen.ID)
	}
	p.view = openViewer(t, s, "host_01", false, channels...)
	awaitEntries(t, p.view, 10, 20*time.Second)
	p.poll = s.pollStatus(t, "host_01", "host_02")
	return p
}

// bounds states D14 (1)–(6) before the injection.
func (p *host01Probe) bounds(t *testing.T, r *x07Record) {
	t.Helper()
	for _, b := range []struct {
		name, op string
		v        float64
	}{
		{"h01_generations", "==", 1}, {"h01_holes", "==", 0}, {"h01_dup_keys", "==", 0}, {"h01_missing", "==", 0},
		{"h01_p95_ms", "<", 1000}, {"h01_max_ms", "<", 5000}, {"h01_polls_not_online", "==", 0},
		{"h01_status_envelopes", "==", 0}, {"h01_demand_fault_lines", "==", 0}, {"h01_rejected_delta", "==", 0},
	} {
		r.bound(t, b.name, b.op, b.v)
	}
}

// begin opens the judged window.
func (p *host01Probe) begin(t *testing.T) {
	t.Helper()
	p.from, p.since = time.Now(), daemonNow(t)
	p.rej0 = rejectedSum(p.s.metrics(t), "host_01")
}

// judge closes the window and checks D14: (1) one generation, (2) no hole or repeated key, (3)
// p95(C−H) < 1 s and max < RT, every line written before to−5 s delivered, (4) online at every
// poll and no host_status envelope, (5) no host_01 demand-fault line, (6) no host_01 rejection.
func (p *host01Probe) judge(t *testing.T, r *x07Record) {
	t.Helper()
	to := time.Now()
	r.check(t, "h01_rejected_delta", rejectedSum(p.s.metrics(t), "host_01")-p.rej0)
	p.mu.Lock()
	sent := slices.Clone(p.sent)
	p.mu.Unlock()
	gens, got := map[string]bool{}, map[uint64]bool{}
	var lat []time.Duration
	for _, sm := range p.view.samples() {
		if sm.Recv.Before(p.from) || sm.Recv.After(to) {
			continue
		}
		gens[sm.Gen], got[sm.Line] = true, true
		if sm.Line < uint64(len(sent)) && !sent[sm.Line].Before(p.from) {
			lat = append(lat, sm.Recv.Sub(sent[sm.Line]))
		}
	}
	missing := 0
	for i, h := range sent {
		if !h.Before(p.from) && h.Before(to.Add(-5*time.Second)) && !got[uint64(i)] {
			missing++
		}
	}
	slices.Sort(lat)
	tal := p.view.tally()
	if tal.Overflowed > 0 || tal.RefreshErrors > 0 || len(lat) == 0 {
		t.Errorf("host_01 viewer: %d samples over the cap, %d refused refreshes, %d latency samples; want 0, 0, > 0",
			tal.Overflowed, tal.RefreshErrors, len(lat))
	}
	if code, reason, closed := p.view.serverClose(); closed {
		t.Errorf("host_01 viewer closed by the server: %d %s", code, reason)
	}
	r.Observed["h01_n"] = float64(len(lat))
	r.Observed["h01_p50_ms"], r.Observed["h01_p99_ms"] = ms(nearestRank(lat, 0.50)), ms(nearestRank(lat, 0.99))
	r.Observed["h01_window_s"] = secs(to.Sub(p.from))
	r.check(t, "h01_generations", float64(len(gens)))
	r.check(t, "h01_holes", float64(tal.Holes))
	r.check(t, "h01_dup_keys", float64(tal.Dup))
	r.check(t, "h01_missing", float64(missing))
	r.check(t, "h01_p95_ms", ms(nearestRank(lat, 0.95)))
	r.check(t, "h01_max_ms", ms(nearestRank(lat, 1)))
	notOnline, polls := 0, p.poll.list("host_01", p.from, to)
	for _, q := range polls {
		if q.Status != "online" {
			notOnline++
		}
	}
	r.Observed["h01_polls"] = float64(len(polls))
	r.check(t, "h01_polls_not_online", float64(notOnline))
	r.check(t, "h01_status_envelopes", float64(len(p.view.statuses())))
	faults := 0
	for _, l := range p.s.backendLines(t, p.since, "demand host pass cut short", "demand renew failed, retrying next tick",
		"demand lease lost, restarting next tick", "demand started") {
		if l.HostID == "host_01" {
			faults++
		}
	}
	r.check(t, "h01_demand_fault_lines", float64(faults))
}

// awaitEntries waits until v has received at least n log entries.
func awaitEntries(t *testing.T, v *viewer, n uint64, within time.Duration) {
	t.Helper()
	for deadline := time.Now().Add(within); v.tally().Entries < n; time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("viewer %s received %d log entries within %v, want ≥ %d", v.label, v.tally().Entries, within, n)
		}
	}
}

func waitDone(done <-chan struct{}, within time.Duration) {
	select {
	case <-done:
	case <-time.After(within):
	}
}

// sleepFor waits d unless the test's context ends first.
func sleepFor(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case <-t.Context().Done():
		t.Fatal("test context ended while waiting")
	case <-time.After(d):
	}
}

// watchStatus polls host's REST status every 250 ms until done holds or within passes, recording
// when each status and each "status/reason" was first seen, relative to from.
func (s *liveStack) watchStatus(t *testing.T, host string, from time.Time, within time.Duration,
	done func(seen map[string]time.Duration) bool) map[string]time.Duration {
	t.Helper()
	seen := map[string]time.Duration{}
	for deadline := from.Add(within); ; time.Sleep(250 * time.Millisecond) {
		st, reasons := s.hostStatus(t.Context(), host)
		at := time.Since(from)
		keys := []string{st}
		for _, r := range reasons {
			keys = append(keys, st+"/"+r)
		}
		for _, k := range keys {
			if _, ok := seen[k]; !ok {
				seen[k] = at
			}
		}
		if done(seen) || time.Now().After(deadline) || t.Context().Err() != nil {
			return seen
		}
	}
}

// firstEnvelope is the first host_status envelope for host with status (and reason, if set)
// received after from, as an offset from from.
func firstEnvelope(v *viewer, host, status, reason string, from time.Time) (time.Duration, bool) {
	for _, e := range v.statuses() {
		if e.Host == host && e.Status == status && e.Recv.After(from) && (reason == "" || slices.Contains(e.Reasons, reason)) {
			return e.Recv.Sub(from), true
		}
	}
	return 0, false
}

// countEnvelopes counts host's envelopes with status received in [from, to).
func countEnvelopes(v *viewer, host, status string, from, to time.Time) int {
	n := 0
	for _, e := range v.statuses() {
		if e.Host == host && e.Status == status && !e.Recv.Before(from) && e.Recv.Before(to) {
			n++
		}
	}
	return n
}

// newGeneration waits until v receives a log_batch under a generation not in before, returning
// when it first arrived as an offset from from.
func newGeneration(t *testing.T, v *viewer, before map[string]bool, from time.Time, within time.Duration) (time.Duration, bool) {
	t.Helper()
	for deadline := time.Now().Add(within); ; time.Sleep(250 * time.Millisecond) {
		for _, g := range v.tally().Gens {
			if !before[g.Gen] {
				return g.FirstRecv.Sub(from), true
			}
		}
		if time.Now().After(deadline) {
			return 0, false
		}
	}
}

func generationSet(v *viewer) map[string]bool {
	m := map[string]bool{}
	for _, g := range v.tally().Gens {
		m[g.Gen] = true
	}
	return m
}

// docker runs the docker CLI as a step of the test and fails it on a non-zero exit.
func docker(t *testing.T, args ...string) {
	t.Helper()
	if out, code := dockerCLI(args...); code != 0 {
		t.Fatalf("docker %s exited %d: %s", strings.Join(args, " "), code, strings.TrimSpace(out))
	}
}

// neverSeen is above every bound and JSON-encodable (+Inf is not).
const neverSeen = 1e9

// seenSecs is d in seconds, or neverSeen when the event never happened.
func seenSecs(d time.Duration, ok bool) float64 {
	if !ok {
		return neverSeen
	}
	return secs(d)
}

// T1 (AC7) — S2's basis: 300 s with no injection, heartbeat inter-arrival gaps per host and
// session at a provisioner subscriber (D13). Keep 25 s / 35 s only if max g ≤ I + 5 s.
func TestX07HeartbeatJitterLive(t *testing.T) {
	s := requireMultihost(t)
	hb := watchHeartbeats(t)
	r := newRecord(t)
	defer r.emit(t)
	const idle = 300 * time.Second
	hosts := []string{"host_01", "host_02"}
	for _, h := range hosts {
		r.bound(t, h+"_gaps", ">=", float64(idle/s.interval)-2)
		r.bound(t, h+"_max_gap_s", "<=", secs(s.interval+5*time.Second))
	}
	from := time.Now()
	sleepFor(t, idle)
	to := time.Now()
	for _, h := range hosts {
		g := hb.gaps(h, from, to)
		slices.Sort(g)
		r.check(t, h+"_gaps", float64(len(g)))
		if len(g) == 0 {
			continue
		}
		r.check(t, h+"_max_gap_s", secs(g[len(g)-1]))
		dev := time.Duration(0)
		for _, x := range g {
			dev = max(dev, (x - s.interval).Abs())
		}
		r.Observed[h+"_min_gap_s"], r.Observed[h+"_p50_gap_s"] = secs(g[0]), secs(nearestRank(g, 0.5))
		r.Observed[h+"_p95_gap_s"], r.Observed[h+"_max_dev_ms"] = secs(nearestRank(g, 0.95)), ms(dev)
	}
}

// T2 (AC4, AC5) — noisy host and S1: x07-noisy at 3,500 lines/s under a lean host_02 viewer while
// the probe runs under host_01's viewer; 15 s warm-up, then a 120 s window judged by D14, the B10
// H1 checks and the jitter rule. B09 R1, B13 H2 and host_02's holes are recorded (D11).
func TestX07NoisyHostLive(t *testing.T) {
	s := requireMultihost(t)
	hb := watchHeartbeats(t)
	r := newRecord(t)
	defer r.emit(t)
	probe := startHost01Probe(t, s, true)
	noisy := startGenerator(t, "noisy")
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	paced := make(chan struct{})
	go func() { defer close(paced); noisy.pace(ctx, 3500, nil) }()
	t.Cleanup(func() { cancel(); waitDone(paced, 10*time.Second) })
	s.awaitVisible(t, noisy.ID, "host_02")
	nv := openViewer(t, s, "host_02 noisy", true, "logs:host_02:"+noisy.ID, "stats:host_02:"+noisy.ID)
	sleepFor(t, 15*time.Second)

	const window = 120 * time.Second
	probe.bounds(t, r)
	r.bound(t, "noisy_written_lps", ">=", 3000)
	r.bound(t, "noisy_viewer_server_closed", "==", 0)
	r.bound(t, "h01_stats_shed_delta", "==", 0)
	r.bound(t, "nats_async_error_lines", "==", 0)
	for _, h := range []string{"host_01", "host_02"} {
		r.bound(t, h+"_max_gap_s", "<=", secs(s.interval+5*time.Second))
	}
	shed := metrics.TelemetryRejectedTotal + `{host_id="host_01",reason="stats_shed"}`
	m0, w0, e0 := s.metrics(t), noisy.written.Load(), nv.tally().Entries
	hb0, _ := hb.latest("host_02", time.Now())
	probe.begin(t)
	var pendMax float64
	scraped := make(chan struct{})
	sctx, stop := context.WithCancel(t.Context())
	go func() {
		defer close(scraped)
		for tick := time.NewTicker(time.Second); ; {
			if m, ok := s.scrape(sctx); ok {
				pendMax = max(pendMax, m[metrics.JetStreamConsumerPending])
			}
			select {
			case <-sctx.Done():
				tick.Stop()
				return
			case <-tick.C:
			}
		}
	}()
	sleepFor(t, window)
	stop()
	<-scraped
	to := time.Now()
	m1, w1, tal := s.metrics(t), noisy.written.Load(), nv.tally()
	hb1, _ := hb.latest("host_02", to)
	probe.judge(t, r)

	r.check(t, "noisy_written_lps", float64(w1-w0)/window.Seconds())
	closed := 0.0
	if code, reason, c := nv.serverClose(); c {
		closed = 1
		t.Logf("noisy viewer closed by the server: %d %s", code, reason)
	}
	r.check(t, "noisy_viewer_server_closed", closed)
	r.check(t, "h01_stats_shed_delta", m1[shed]-m0[shed])
	r.check(t, "nats_async_error_lines", float64(len(s.backendLines(t, r.Started, "nats async error"))))
	for _, h := range []string{"host_01", "host_02"} {
		g := hb.gaps(h, probe.from, to)
		slices.Sort(g)
		if len(g) == 0 {
			t.Errorf("%s: no heartbeat gap inside the window", h)
			continue
		}
		r.check(t, h+"_max_gap_s", secs(g[len(g)-1]))
	}
	notOnline := 0
	for _, q := range probe.poll.list("host_02", probe.from, to) {
		if q.Status != "online" {
			notOnline++
		}
	}
	lane := func(h string) float64 { f := fnv.New32a(); _, _ = f.Write([]byte(h)); return float64(f.Sum32() % 8) }
	for k, v := range map[string]float64{
		"noisy_delivered_lps": float64(tal.Entries-e0) / window.Seconds(), "h02_holes": float64(tal.Holes),
		"h02_dup_keys": float64(tal.Dup), "h02_polls_not_online": float64(notOnline), "jetstream_consumer_pending_max": pendMax,
		"redeliveries_delta":        m1[metrics.JetStreamConsumerRedeliveriesTotal] - m0[metrics.JetStreamConsumerRedeliveriesTotal],
		"centrifugo_pub_errs_delta": m1[metrics.CentrifugoPublishErrorsTotal] - m0[metrics.CentrifugoPublishErrorsTotal],
		"h02_rejected_delta":        rejectedSum(m1, "host_02") - rejectedSum(m0, "host_02"),
		"h02_hb_dropped_delta":      float64(hb1.Dropped) - float64(hb0.Dropped), "h02_hb_overflow_delta": float64(hb1.Overflow) - float64(hb0.Overflow),
		"h02_hb_puberrs_delta": float64(hb1.PubErrs) - float64(hb0.PubErrs), "lane_host_01": lane("host_01"), "lane_host_02": lane("host_02"),
	} {
		r.Observed[k] = v
	}
}

// T3 (AC2) — duplicate agent: agent_02's own service definition and .creds started a second time
// with `compose run` (D12) → degraded with duplicate_agent within 2I, host_01 untouched, and
// online again within O + I of its removal.
func TestX07DuplicateAgentLive(t *testing.T) {
	s := requireMultihost(t)
	r := newRecord(t)
	defer r.emit(t)
	ev := openViewer(t, s, "events", true, "events:host_01", "events:host_02")
	poll := s.pollStatus(t, "host_01")
	detect, clear := secs(2*s.interval), secs(35*time.Second+s.interval)
	r.bound(t, "detect_rest_s", "<=", detect)
	r.bound(t, "detect_envelope_s", "<=", detect)
	r.bound(t, "clear_s", "<=", clear)
	r.bound(t, "h01_polls_not_online", "==", 0)
	r.bound(t, "h01_status_envelopes", "==", 0)
	from := time.Now()

	out, code := runCmd(t, repoRoot(t), []string{"HOSTCTL_STATE_DIR=" + filepath.ToSlash(s.stateDir)}, "docker", "compose",
		"-f", "deploy/docker-compose/docker-compose.yml", "--env-file", ".env", "run", "-d", "--no-deps", "--name", "x07-dup-agent", "agent_02")
	if code != 0 {
		lines := strings.Split(strings.TrimSpace(out), "\n")
		t.Fatalf("compose run of the duplicate agent exited %d: %s", code, lines[len(lines)-1])
	}
	ran := time.Now()
	seen := s.watchStatus(t, "host_02", ran, 2*s.interval+10*time.Second, func(seen map[string]time.Duration) bool {
		_, rest := seen["degraded/duplicate_agent"]
		_, env := firstEnvelope(ev, "host_02", "degraded", "duplicate_agent", ran)
		return rest && env
	})
	d, ok := seen["degraded/duplicate_agent"]
	r.check(t, "detect_rest_s", seenSecs(d, ok))
	r.check(t, "detect_envelope_s", seenSecs(firstEnvelope(ev, "host_02", "degraded", "duplicate_agent", ran)))
	sleepFor(t, time.Until(ran.Add(30*time.Second)))

	removed := time.Now()
	docker(t, "rm", "-f", "x07-dup-agent")
	seen = s.watchStatus(t, "host_02", removed, 35*time.Second+s.interval+10*time.Second, func(seen map[string]time.Duration) bool {
		_, ok := seen["online"]
		return ok
	})
	d, ok = seen["online"]
	r.check(t, "clear_s", seenSecs(d, ok))
	notOnline, polls := 0, poll.list("host_01", from, time.Now())
	for _, q := range polls {
		if q.Status != "online" {
			notOnline++
		}
	}
	r.Observed["h01_polls"] = float64(len(polls))
	r.check(t, "h01_polls_not_online", float64(notOnline))
	h01 := 0
	for _, e := range ev.statuses() {
		if e.Host == "host_01" {
			h01++
		}
	}
	r.check(t, "h01_status_envelopes", float64(h01))
}

// T4 (AC2, AC4) — agent killed: SIGKILL agent_02 → exactly one offline envelope pushed to an open
// subscriber within O + I and the exact offline 503 in < 1 s; restart → online, and host_02's view
// resumes as a new generation. The D14 oracle holds from the kill until online + 10 s (D5).
func TestX07AgentKilledLive(t *testing.T) {
	s := requireMultihost(t)
	r := newRecord(t)
	defer r.emit(t)
	probe := startHost01Probe(t, s, false)
	s.awaitVisible(t, probe.gen.ID, "host_02")
	h2 := openViewer(t, s, "host_02", true, "logs:host_02:"+probe.gen.ID, "events:host_02")
	awaitEntries(t, h2, 10, 20*time.Second)
	offlineBound := secs(35*time.Second + s.interval)
	probe.bounds(t, r)
	r.bound(t, "offline_envelope_s", "<=", offlineBound)
	r.bound(t, "offline_rest_s", "<=", offlineBound)
	r.bound(t, "offline_envelopes", "==", 1)
	r.bound(t, "offline_503_ms", "<", 1000)
	r.bound(t, "offline_503_exact", "==", 1)
	r.bound(t, "online_s", "<=", secs(16*time.Second+s.interval+time.Second))
	r.bound(t, "resume_s", "<=", 43)
	before := generationSet(h2)
	probe.begin(t)

	killed := time.Now()
	docker(t, "kill", "-s", "KILL", s.agent02ID)
	seen := s.watchStatus(t, "host_02", killed, 35*time.Second+s.interval+15*time.Second, func(seen map[string]time.Duration) bool {
		_, rest := seen["offline"]
		_, env := firstEnvelope(h2, "host_02", "offline", "", killed)
		return rest && env
	})
	d, ok := seen["offline"]
	r.check(t, "offline_rest_s", seenSecs(d, ok))
	r.check(t, "offline_envelope_s", seenSecs(firstEnvelope(h2, "host_02", "offline", "", killed)))
	if d, ok := seen["degraded"]; ok {
		r.Observed["degraded_rest_s"] = secs(d)
	}
	start503 := time.Now()
	code, body, _ := s.request(t.Context(), http.MethodGet, "/api/v1/hosts/host_02/containers", "")
	r.check(t, "offline_503_ms", ms(time.Since(start503)))
	exact := 0.0
	if code == http.StatusServiceUnavailable &&
		strings.TrimSpace(string(body)) == `{"version":1,"error":"host_unavailable","hostId":"host_02","hostStatus":"offline"}` {
		exact = 1
	} else {
		t.Logf("host_02 containers while offline: HTTP %d %s", code, body)
	}
	r.check(t, "offline_503_exact", exact)
	sleepFor(t, 10*time.Second)

	started := time.Now()
	r.check(t, "offline_envelopes", float64(countEnvelopes(h2, "host_02", "offline", killed, started)))
	docker(t, "start", s.agent02ID)
	seen = s.watchStatus(t, "host_02", started, 40*time.Second, func(seen map[string]time.Duration) bool {
		_, ok := seen["online"]
		return ok
	})
	d, ok = seen["online"]
	r.check(t, "online_s", seenSecs(d, ok))
	r.check(t, "resume_s", seenSecs(newGeneration(t, h2, before, started, 60*time.Second)))
	sleepFor(t, 10*time.Second)
	probe.judge(t, r)
	changed := 0
	for _, l := range s.backendLines(t, probe.since, "agent session changed") {
		if l.HostID == "host_02" {
			changed++
		}
	}
	r.Observed["h02_session_changed_lines"] = float64(changed)
}

// T5 (AC7) — readiness: /health/ready is 200 at every 1 s poll from 5 s before both agents stop
// until 10 s after both hosts are offline; both are online again after the start.
func TestX07ReadinessEveryAgentStoppedLive(t *testing.T) {
	s := requireMultihost(t)
	r := newRecord(t)
	defer r.emit(t)
	offlineBound := secs(35*time.Second + s.interval)
	r.bound(t, "ready_non_200_polls", "==", 0)
	r.bound(t, "host_01_offline_s", "<=", offlineBound)
	r.bound(t, "host_02_offline_s", "<=", offlineBound)
	r.bound(t, "online_s", "<=", secs(16*time.Second+s.interval+time.Second))
	var polls, bad int
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for tick := time.NewTicker(time.Second); ; {
			if code, _, _ := s.request(ctx, http.MethodGet, "/health/ready", ""); ctx.Err() == nil {
				polls++
				if code != http.StatusOK {
					bad++
				}
			}
			select {
			case <-ctx.Done():
				tick.Stop()
				return
			case <-tick.C:
			}
		}
	}()
	sleepFor(t, 5*time.Second)
	stopped := time.Now()
	docker(t, "stop", s.agent01ID, s.agent02ID)
	for _, h := range []string{"host_01", "host_02"} {
		seen := s.watchStatus(t, h, stopped, 35*time.Second+s.interval+15*time.Second, func(seen map[string]time.Duration) bool {
			_, ok := seen["offline"]
			return ok
		})
		d, ok := seen["offline"]
		r.check(t, h+"_offline_s", seenSecs(d, ok))
	}
	sleepFor(t, 10*time.Second)
	stop()
	<-done
	r.Observed["ready_polls"] = float64(polls)
	r.check(t, "ready_non_200_polls", float64(bad))
	started := time.Now()
	docker(t, "start", s.agent01ID, s.agent02ID)
	worst := time.Duration(0)
	for _, h := range []string{"host_01", "host_02"} {
		seen := s.watchStatus(t, h, started, 40*time.Second, func(seen map[string]time.Duration) bool {
			_, ok := seen["online"]
			return ok
		})
		d, ok := seen["online"]
		if !ok {
			d = time.Hour
		}
		worst = max(worst, d)
	}
	r.check(t, "online_s", secs(worst))
}

// T6 (AC2, AC4) — partition: agent_02 disconnected from every network it shares with nats for 90 s
// → degraded, then offline; reconnected → online with the same session, its loss counted, and its
// view resumed as a new generation (D3 a–c, no stream_warning required). D14 holds throughout.
func TestX07PartitionLive(t *testing.T) {
	s := requireMultihost(t)
	hb := watchHeartbeats(t)
	r := newRecord(t)
	defer r.emit(t)
	probe := startHost01Probe(t, s, false)
	s.awaitVisible(t, probe.gen.ID, "host_02")
	h2 := openViewer(t, s, "host_02", true, "logs:host_02:"+probe.gen.ID, "events:host_02")
	awaitEntries(t, h2, 10, 20*time.Second)
	natsNets, agentNets := networksOf(s.natsID), networksOf(s.agent02ID)
	shared := map[string][]string{}
	for n, aliases := range agentNets {
		if _, ok := natsNets[n]; ok {
			shared[n] = slices.DeleteFunc(aliases, func(a string) bool { return strings.HasPrefix(s.agent02ID, a) })
		}
	}
	if len(shared) == 0 {
		t.Fatal("agent_02 shares no network with nats before the partition")
	}
	inspect := func() string {
		out, _ := dockerCLI("inspect", "-f", "{{.RestartCount}} {{.State.StartedAt}}", s.agent02ID)
		return strings.TrimSpace(out)
	}
	identity := inspect()
	probe.bounds(t, r)
	r.bound(t, "degraded_rest_s", "<=", secs(25*time.Second+s.interval+time.Second))
	r.bound(t, "degraded_envelope_s", "<=", secs(25*time.Second+s.interval+time.Second))
	r.bound(t, "offline_rest_s", "<=", secs(35*time.Second+s.interval))
	r.bound(t, "offline_envelope_s", "<=", secs(35*time.Second+s.interval))
	r.bound(t, "degraded_before_offline", "==", 1)
	// D18: the same-session heartbeat (≤ 26 s) carries D3 (c)'s field-13 rise, and B05 D5 then holds
	// degraded/publish_errors for O = 35 s; + 1 s for the poll.
	r.bound(t, "online_s", "<=", secs(26*time.Second+35*time.Second+time.Second))
	r.bound(t, "same_session_hb_s", "<=", 26)
	r.bound(t, "restart_or_start_changed", "==", 0)
	r.bound(t, "resume_s", "<=", 43)
	r.bound(t, "d3a_new_generation", "==", 1)
	r.bound(t, "d3b_dup_keys", "==", 0)
	r.bound(t, "d3c_loss_delta", ">", 0)
	for deadline := time.Now().Add(2 * s.interval); ; time.Sleep(250 * time.Millisecond) { // H0 must exist (D3 c)
		if _, ok := hb.latest("host_02", time.Now()); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no host_02 heartbeat within %v of watching", 2*s.interval)
		}
	}
	before := generationSet(h2)
	probe.begin(t)

	cut := time.Now()
	h0, _ := hb.latest("host_02", cut)
	for n := range shared {
		docker(t, "network", "disconnect", n, s.agent02ID)
	}
	seen := s.watchStatus(t, "host_02", cut, 35*time.Second+s.interval+15*time.Second, func(seen map[string]time.Duration) bool {
		_, rest := seen["offline"]
		_, env := firstEnvelope(h2, "host_02", "offline", "", cut)
		return rest && env
	})
	dr, okDR := seen["degraded"]
	or, okOR := seen["offline"]
	de, okDE := firstEnvelope(h2, "host_02", "degraded", "", cut)
	oe, okOE := firstEnvelope(h2, "host_02", "offline", "", cut)
	r.check(t, "degraded_rest_s", seenSecs(dr, okDR))
	r.check(t, "degraded_envelope_s", seenSecs(de, okDE))
	r.check(t, "offline_rest_s", seenSecs(or, okOR))
	r.check(t, "offline_envelope_s", seenSecs(oe, okOE))
	order := 0.0
	if okDR && okOR && okDE && okOE && dr < or && de < oe {
		order = 1
	}
	r.check(t, "degraded_before_offline", order)
	sleepFor(t, time.Until(cut.Add(90*time.Second)))

	joined := time.Now()
	for n, aliases := range shared {
		args := []string{"network", "connect"}
		for _, a := range aliases {
			args = append(args, "--alias", a)
		}
		docker(t, append(args, n, s.agent02ID)...)
	}
	r.Observed["partition_s"] = secs(joined.Sub(cut))
	// Watched for 90 s so the record carries the true time even past the 62 s bound.
	seen = s.watchStatus(t, "host_02", joined, 90*time.Second, func(seen map[string]time.Duration) bool {
		_, ok := seen["online"]
		return ok
	})
	d, ok := seen["online"]
	r.check(t, "online_s", seenSecs(d, ok))
	var h1 hbSample
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		if h1, ok = hb.firstAfter("host_02", h0.Session, joined); ok || time.Now().After(deadline) {
			break
		}
	}
	r.check(t, "same_session_hb_s", seenSecs(h1.Recv.Sub(joined), ok))
	changed := 0.0
	if inspect() != identity {
		changed = 1
	}
	r.check(t, "restart_or_start_changed", changed)
	resume, resumed := newGeneration(t, h2, before, joined, 60*time.Second)
	r.check(t, "resume_s", seenSecs(resume, resumed))
	newGen := 0.0
	if resumed {
		newGen = 1
	}
	r.check(t, "d3a_new_generation", newGen)
	loss := 0.0
	if ok {
		loss = float64(h1.lossTotal()) - float64(h0.lossTotal())
	}
	r.Observed["h02_hb_dropped_delta"], r.Observed["h02_hb_overflow_delta"] = float64(h1.Dropped)-float64(h0.Dropped), float64(h1.Overflow)-float64(h0.Overflow)
	r.Observed["h02_hb_puberrs_delta"] = float64(h1.PubErrs) - float64(h0.PubErrs)
	r.check(t, "d3c_loss_delta", loss)

	sleepFor(t, time.Until(joined.Add(d+30*time.Second)))
	probe.judge(t, r)
	tal := h2.tally()
	r.check(t, "d3b_dup_keys", float64(tal.Dup))
	r.Observed["h02_generations_before"], r.Observed["h02_generations_after"] = float64(len(before)), float64(len(tal.Gens)-len(before))
	r.Observed["h02_holes"], r.Observed["h02_stream_warnings"] = float64(tal.Holes), float64(tal.Warnings)
	r.Observed["agent_nats_reconnected_lines"] = float64(len(containerLines(t, s.agent02ID, probe.since, "nats reconnected")))
}

// T7 (AC3, AC4) — hung host: agent_02 paused for 180 s with streams open on both hosts, aligned so
// one reconcile tick falls 5–25 s into the freeze (D4): no new host_01 generation through unpause
// + 60 s, that sweep reconciles host_01 before host_02's failure, and every demand cut-short line
// names host_02. host_02's viewer holds two demand entries (logs, stats) so a failed renewal
// leaves work to cut short. online's bound is D18's: 62 s if the first same-session heartbeat after
// the unpause shows field 13 above the last one before the pause, else 27 s.
func TestX07HungHostLive(t *testing.T) {
	s := requireMultihost(t)
	hb := watchHeartbeats(t)
	r := newRecord(t)
	defer r.emit(t)
	probe := startHost01Probe(t, s, false)
	s.awaitVisible(t, probe.gen.ID, "host_02")
	h2 := openViewer(t, s, "host_02", true, "logs:host_02:"+probe.gen.ID, "stats:host_02:"+probe.gen.ID, "events:host_02")
	awaitEntries(t, h2, 10, 20*time.Second)
	for deadline := time.Now().Add(2 * s.interval); ; time.Sleep(250 * time.Millisecond) { // a pre-pause heartbeat must exist (D18)
		if _, ok := hb.latest("host_02", time.Now()); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no host_02 heartbeat within %v of watching", 2*s.interval)
		}
	}

	// D4: T_next = T + interval from the last sweep, not from startup: the ticker drifts against the
	// daemon clock (~20 ms per 5 m tick here). A failed host holds a sweep up to its host timeout, so
	// only a sweep with no failure dates its tick.
	interval, anchor := x07Interval, time.Time{}
	for _, l := range s.backendLines(t, "", "inventory reconcile started", "inventory sweep finished") {
		switch {
		case l.Msg == "inventory reconcile started":
			anchor = l.Time
			if d, err := time.ParseDuration(l.Interval); err == nil && d > 0 {
				interval = d
			}
		case l.Failed == 0:
			anchor = l.Time
		}
	}
	if anchor.IsZero() {
		t.Fatal("no \"inventory reconcile started\" line in the backend's log to anchor the sweep ticks on")
	}
	off := clockOffset(t)
	nowD := time.Now().Add(off)
	next := anchor.Add(time.Duration(math.Ceil(float64(nowD.Sub(anchor))/float64(interval))) * interval)
	pauseAt := next.Add(-15 * time.Second)
	switch lead := next.Sub(nowD); {
	case lead < 5*time.Second:
		next = next.Add(interval)
		pauseAt = next.Add(-15 * time.Second)
	case lead <= 15*time.Second:
		pauseAt = nowD
	}
	alignWait := pauseAt.Sub(nowD)
	r.Observed["align_wait_s"] = secs(alignWait)
	t.Logf("sweep tick predicted at %s (anchor %s, interval %v); pausing in %v", next.Format(time.RFC3339Nano), anchor.Format(time.RFC3339Nano), interval, alignWait.Round(time.Millisecond))
	sleepFor(t, alignWait)

	probe.bounds(t, r)
	r.bound(t, "tick_into_freeze_s", ">=", 5)
	r.bound(t, "tick_into_freeze_max_s", "<=", 25)
	r.bound(t, "sweep_h01_before_h02_failure", "==", 1)
	r.bound(t, "sweep_reconciled", ">=", 1)
	r.bound(t, "sweep_failed", "==", 1)
	r.bound(t, "sweep_finished_after_tick_s", "<=", 7)
	r.bound(t, "cut_short_h01", "==", 0)
	r.bound(t, "cut_short_h02", ">=", 1)
	r.bound(t, "cut_short_h02_max", "<=", 10)
	// D18: both bounds are stated now; the post-thaw field-13 reading picks the one that is judged.
	r.bound(t, "online_s_if_puberrs_flat", "<=", secs(16*time.Second+s.interval+time.Second))
	r.bound(t, "online_s_if_puberrs_rose", "<=", secs(26*time.Second+35*time.Second+time.Second))
	probe.begin(t)
	paused := time.Now()
	docker(t, "pause", s.agent02ID)
	pausedD := paused.Add(off)
	r.check(t, "tick_into_freeze_s", secs(next.Sub(pausedD)))
	r.check(t, "tick_into_freeze_max_s", secs(next.Sub(pausedD)))
	seen := s.watchStatus(t, "host_02", paused, 175*time.Second, func(map[string]time.Duration) bool { return false })
	for k, d := range seen { // degraded and offline, each with its reasons
		if k != "online" && !strings.HasPrefix(k, "online/") {
			r.Observed["h02_"+k+"_s"] = secs(d)
		}
	}
	sleepFor(t, time.Until(paused.Add(180*time.Second)))
	thawed := time.Now()
	docker(t, "unpause", s.agent02ID)
	before := generationSet(h2)
	// Watched for 90 s so the record carries the true time even past the 62 s bound.
	seen = s.watchStatus(t, "host_02", thawed, 90*time.Second, func(seen map[string]time.Duration) bool {
		_, ok := seen["online"]
		return ok
	})
	d, ok := seen["online"]
	for k, at := range seen {
		if k != "online" {
			r.Observed["h02_thaw_"+k+"_s"] = secs(at)
		}
	}
	if out, _ := dockerCLI("inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", s.agent02ID); !ok {
		t.Logf("agent_02 after the thaw: running, exit code = %s", strings.TrimSpace(out))
	}
	// D18's field-13 reading. A frozen agent sends nothing, so the last heartbeat received before the
	// unpause is the last one sent before the pause.
	h0, ok0 := hb.latest("host_02", thawed)
	var h1 hbSample
	ok1 := false
	for deadline := time.Now().Add(30 * time.Second); ok0; time.Sleep(250 * time.Millisecond) {
		if h1, ok1 = hb.firstAfter("host_02", h0.Session, thawed); ok1 || time.Now().After(deadline) {
			break
		}
	}
	rose := ok0 && ok1 && h1.PubErrs > h0.PubErrs
	applied := "online_s_if_puberrs_flat"
	if rose {
		applied = "online_s_if_puberrs_rose"
	}
	r.Observed["h02_hb_puberrs_before_pause"], r.Observed["h02_hb_puberrs_first_after_thaw"] = -1, -1
	if ok0 {
		r.Observed["h02_hb_puberrs_before_pause"] = float64(h0.PubErrs)
	}
	if ok1 {
		r.Observed["h02_hb_puberrs_first_after_thaw"] = float64(h1.PubErrs)
	}
	r.Observed["h02_same_session_hb_after_thaw_s"] = seenSecs(h1.Recv.Sub(thawed), ok1)
	r.Observed["h02_puberrs_rose"], r.Observed["online_s"] = 0, seenSecs(d, ok)
	if rose {
		r.Observed["h02_puberrs_rose"] = 1
	}
	r.Observed["online_bound_applied_s"] = r.Bounds[applied].Value
	t.Logf("x07 T7 field 13: %v before the pause, %v first after the unpause → %s applies",
		r.Observed["h02_hb_puberrs_before_pause"], r.Observed["h02_hb_puberrs_first_after_thaw"], applied)
	r.check(t, applied, seenSecs(d, ok))
	sleepFor(t, time.Until(thawed.Add(60*time.Second)))
	probe.judge(t, r)

	var h01Rec, h02Fail, fin *backendLine
	cutH01, cutH02 := 0, 0
	thawedD := thawed.Add(off)
	for _, l := range s.backendLines(t, probe.since, "inventory reconciled", "inventory reconcile failed for host",
		"inventory sweep finished", "demand host pass cut short") {
		inTick := !l.Time.Before(next.Add(-time.Second)) && !l.Time.After(next.Add(10*time.Second))
		switch {
		case l.Msg == "demand host pass cut short" && !l.Time.Before(pausedD) && !l.Time.After(thawedD):
			if l.HostID == "host_01" {
				cutH01++
			} else {
				cutH02++
			}
		case l.Msg == "inventory reconciled" && l.HostID == "host_01" && inTick && h01Rec == nil:
			h01Rec = &l
		case l.Msg == "inventory reconcile failed for host" && l.HostID == "host_02" && inTick && h02Fail == nil:
			h02Fail = &l
		case l.Msg == "inventory sweep finished" && inTick && fin == nil:
			fin = &l
		}
	}
	order := 0.0
	if h01Rec != nil && h02Fail != nil && h01Rec.Time.Before(h02Fail.Time) {
		order = 1
	}
	r.check(t, "sweep_h01_before_h02_failure", order)
	if fin == nil {
		t.Errorf("no \"inventory sweep finished\" line within 10s of the predicted tick %s", next.Format(time.RFC3339Nano))
		fin = &backendLine{Time: next.Add(time.Hour), Failed: -1}
	}
	r.check(t, "sweep_reconciled", float64(fin.Reconciled))
	r.check(t, "sweep_failed", float64(fin.Failed))
	r.check(t, "sweep_finished_after_tick_s", secs(fin.Time.Sub(next)))
	r.check(t, "cut_short_h01", float64(cutH01))
	r.check(t, "cut_short_h02", float64(cutH02))
	r.check(t, "cut_short_h02_max", float64(cutH02))
	r.Observed["h02_generations_after_thaw"] = float64(len(generationSet(h2)) - len(before))
	// L1-M2-A03's behaviour, observed only: the agent stays up and drops the refused late replies.
	if last, ok := hb.latest("host_02", time.Now()); ok && last.Session == h0.Session {
		r.Observed["h02_hb_puberrs_end"] = float64(last.PubErrs)
	}
	running := 0.0
	if out, _ := dockerCLI("inspect", "-f", "{{.State.Running}}", s.agent02ID); strings.TrimSpace(out) == "true" {
		running = 1
	}
	r.Observed["h02_agent_running_end"] = running
	agentMsgs := map[string]string{"agent stopping on fatal nats error": "h02_agent_fatal_exits",
		"nats late reply dropped": "h02_late_reply_dropped_lines", "nats permissions violation": "h02_permissions_violation_lines"}
	for _, key := range agentMsgs {
		r.Observed[key] = 0
	}
	for _, l := range containerLines(t, s.agent02ID, probe.since, slices.Collect(maps.Keys(agentMsgs))...) {
		r.Observed[agentMsgs[l.Msg]]++
	}
}
