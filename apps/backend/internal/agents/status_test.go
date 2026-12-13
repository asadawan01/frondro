package agents

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// Tracker cases drive observe + Observe and pass directly on the fake clock, so every step is
// deterministic; only T7 uses the Tick channel. Thresholds are scope's defaults at a 10 s cadence.

var testThresholds = Thresholds{StaleAfter: 25 * time.Second, OfflineAfter: 35 * time.Second, ClockSkewWarn: 2 * time.Second}

const (
	connected   = messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED
	unavailable = messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE
)

func (c *fakeClock) at(d time.Duration) { c.ns.Store(base.Add(d).UnixNano()) }

// hostList is a map-backed HostLister with an error knob.
type hostList struct {
	mu  sync.Mutex
	ids []string
	err error
}

func (h *hostList) ListHostIDs(context.Context) ([]string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.ids), h.err
}

func (h *hostList) set(err error, ids ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ids, h.err = ids, err
}

type trackerFixture struct {
	tr    *Tracker
	reg   *Registry
	clock *fakeClock
	hosts *hostList
	m     *metrics.Backend
	feed  *Feed
	logs  *syncBuffer
}

func newTracker(t *testing.T, tick <-chan time.Time, ids ...string) *trackerFixture {
	t.Helper()
	f := &trackerFixture{reg: NewRegistry(), clock: newClock(), hosts: &hostList{ids: ids}, m: metrics.NewBackend(), logs: &syncBuffer{}}
	tr, err := NewTracker(TrackerConfig{Registry: f.reg, Hosts: f.hosts, Thresholds: testThresholds,
		ActiveAgentHeartbeats: f.m.ActiveAgentHeartbeats, HostStatus: f.m.HostStatus,
		Logger: logging.New(f.logs, slog.LevelDebug), Now: f.clock.Now, Tick: tick})
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}
	f.tr = tr
	if f.feed, err = tr.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return f
}

// hbOpt edits a heartbeat about to be received at recv.
type hbOpt func(hb *messagingv1.AgentHeartbeat, recv time.Time)

func session(id string) hbOpt {
	return func(hb *messagingv1.AgentHeartbeat, _ time.Time) { hb.SessionId = id }
}
func docker(v messagingv1.DockerConnectivity) hbOpt {
	return func(hb *messagingv1.AgentHeartbeat, _ time.Time) { hb.DockerConnectivity = v }
}

// offset sets sent_at so that the recorded offset recv − sent_at is d (positive = agent behind).
func offset(d time.Duration) hbOpt {
	return func(hb *messagingv1.AgentHeartbeat, recv time.Time) { hb.SentAtUnixNano = recv.Add(-d).UnixNano() }
}
func pubErrs(n uint64) hbOpt {
	return func(hb *messagingv1.AgentHeartbeat, _ time.Time) { hb.JetstreamPublishErrorsTotal = n }
}

// beat is one accepted heartbeat for host at the clock's now, as handle runs it: observe, then
// the OnAccepted hook. The default is a healthy agent with a zero clock offset.
func (f *trackerFixture) beat(host string, opts ...hbOpt) {
	recv := f.clock.Now()
	hb := heartbeat(host, "s-"+host, recv)
	for _, o := range opts {
		o(hb, recv)
	}
	f.reg.observe(host, hb, recv)
	f.tr.Observe(host)
}

func fmtState(s State) string {
	if len(s.Reasons) == 0 {
		return string(s.Status)
	}
	rs := make([]string, len(s.Reasons))
	for i, r := range s.Reasons {
		rs[i] = string(r)
	}
	return string(s.Status) + "[" + strings.Join(rs, " ") + "]"
}

func fmtTransitions(trs []Transition) []string {
	out := []string{}
	for _, tr := range trs {
		out = append(out, fmt.Sprintf("@%v %s %s>%s", tr.At.Sub(base), tr.HostID, fmtState(tr.From), fmtState(tr.To)))
	}
	return out
}

// tstep is one scenario step at base+at: a host_02 heartbeat with opts, or a timer pass.
type tstep struct {
	at   time.Duration
	pass bool
	opts []hbOpt
	want []string // the transitions drained after the step
}

func beatAt(at time.Duration, want []string, opts ...hbOpt) tstep {
	return tstep{at: at, opts: opts, want: want}
}
func passAt(at time.Duration, want ...string) tstep { return tstep{at: at, pass: true, want: want} }

// runSteps lists host_01..host_03, runs the startup pass at 0, then each step. Before each step
// healthy host_01 beats on its 10 s cadence up to the step's time, so every step also proves
// host_02's condition never moves host_01 (invariant 9); host_03 never beats.
func runSteps(t *testing.T, steps []tstep) *trackerFixture {
	t.Helper()
	f := newTracker(t, nil, host1, host2, host3)
	f.clock.at(0)
	f.tr.pass(context.Background())
	if got := f.feed.Drain(); len(got) != 0 {
		t.Fatalf("startup pass emitted %v, want nothing: every host starts unknown", fmtTransitions(got))
	}
	want02 := State{Status: StatusUnknown}
	next01 := time.Duration(0)
	for i, s := range steps {
		for ; next01 <= s.at; next01 += 10 * time.Second {
			f.clock.at(next01)
			f.beat(host1)
		}
		f.clock.at(s.at)
		if s.pass {
			f.tr.pass(context.Background())
		} else {
			f.beat(host2, s.opts...)
		}
		drained := f.feed.Drain()
		if got, want := fmtTransitions(drained), append([]string{}, s.want...); !slices.Equal(got, want) {
			t.Errorf("step %d at %v: transitions %q, want %q", i, s.at, got, want)
		}
		for _, tr := range drained {
			if tr.HostID == host2 {
				want02 = tr.To
			}
		}
		if got := f.tr.Status(host2); !got.Equal(want02) {
			t.Errorf("step %d at %v: Status(host_02) = %s, want %s", i, s.at, fmtState(got), fmtState(want02))
		}
		if got := f.tr.Status(host1); got.Status != StatusOnline || f.tr.Status(host3).Status != StatusUnknown {
			t.Errorf("step %d at %v: host_01 %s, host_03 %s; want online and unknown", i, s.at, fmtState(got), fmtState(f.tr.Status(host3)))
		}
	}
	return f
}

// T1 — the §3.4.2 table as a pure function (D2–D9): each boundary, each reason alone, offline
// carrying only heartbeat_expired, and every non-expiry reason together in canonical order.
func TestDeriveStatusTable(t *testing.T) {
	s := time.Second
	// live is a record received at base+recv by one healthy session.
	live := func(recv time.Duration, edit ...func(*Liveness)) Liveness {
		l := Liveness{HostID: host2, ReceivedAt: base.Add(recv), Docker: connected, ClockOffsetKnown: true,
			Sessions: []Session{{ID: "A", FirstReceivedAt: base.Add(recv), LastReceivedAt: base.Add(recv), Heartbeats: 1}}}
		for _, e := range edit {
			e(&l)
		}
		return l
	}
	ses := func(id string, first, last time.Duration) Session {
		return Session{ID: id, FirstReceivedAt: base.Add(first), LastReceivedAt: base.Add(last)}
	}
	sessions := func(ss ...Session) func(*Liveness) { return func(l *Liveness) { l.Sessions = ss } }
	dock := func(v messagingv1.DockerConnectivity) func(*Liveness) { return func(l *Liveness) { l.Docker = v } }
	skew := func(d time.Duration, known bool) func(*Liveness) {
		return func(l *Liveness) { l.ClockOffset, l.ClockOffsetKnown = d, known }
	}
	rose := func(at time.Duration) func(*Liveness) {
		return func(l *Liveness) { l.Sessions[0].PublishErrorsRoseAt = base.Add(at) }
	}
	degraded := func(rs ...Reason) State { return State{Status: StatusDegraded, Reasons: rs} }
	online, offline := State{Status: StatusOnline}, State{Status: StatusOffline, Reasons: []Reason{ReasonHeartbeatExpired}}

	for _, r := range []struct {
		name string
		rec  Liveness
		seen bool
		now  time.Duration
		want State
	}{
		{"no_record", Liveness{}, false, 0, State{Status: StatusUnknown}},
		{"no_record_after_10x_offline", Liveness{}, false, 350 * s, State{Status: StatusUnknown}},
		{"fresh_connected", live(0), true, 0, online},
		{"negative_age_clamps_to_fresh", live(5 * s), true, 0, online},
		{"age_24.999s", live(0), true, 25*s - time.Millisecond, online},
		{"age_25s_late", live(0), true, 25 * s, degraded(ReasonHeartbeatLate)},
		{"age_35s_offline_only_expired", live(0, dock(unavailable), skew(10*s, true),
			sessions(ses("A", -20*s, 0), ses("B", -15*s, -s))), true, 35 * s, offline},
		{"docker_unavailable", live(0, dock(unavailable)), true, 0, degraded(ReasonDockerUnreachable)},
		{"docker_unspecified", live(0, dock(messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED)), true, 0,
			degraded(ReasonDockerUnreachable)},
		{"agent_behind_2.001s", live(0, skew(2001*time.Millisecond, true)), true, 0, degraded(ReasonClockSkew)},
		{"agent_ahead_2.001s", live(0, skew(-2001*time.Millisecond, true)), true, 0, degraded(ReasonClockSkew)},
		{"offset_exactly_+2s", live(0, skew(2*s, true)), true, 0, online},
		{"offset_exactly_-2s", live(0, skew(-2*s, true)), true, 0, online},
		{"offset_10s_unknown", live(0, skew(10*s, false)), true, 0, online},
		{"duplicate_overlap", live(10*s, sessions(ses("A", 0, 10*s), ses("B", 3*s, 3*s))), true, 10 * s, degraded(ReasonDuplicateAgent)},
		{"restart_consecutive", live(7*s, sessions(ses("B", 7*s, 7*s), ses("A", 0, 0))), true, 7 * s, online},
		{"windows_touch_only", live(10*s, sessions(ses("B", 10*s, 10*s), ses("A", 0, 10*s))), true, 10 * s, online},
		{"overlap_but_one_aged_out", live(45*s, sessions(ses("A", 0, 45*s), ses("B", 3*s, 10*s))), true, 45 * s, online},
		{"rise_34.999s_ago", live(35*s-time.Millisecond, rose(0)), true, 35*s - time.Millisecond, degraded(ReasonPublishErrors)},
		{"rise_35s_ago", live(35*s, rose(0)), true, 35 * s, online},
		{"every_live_reason_in_canonical_order", live(0, dock(unavailable), skew(3*s, true),
			sessions(ses("A", -15*s, 0), ses("B", -10*s, -s)), rose(-5*s)), true, 25 * s,
			degraded(ReasonHeartbeatLate, ReasonDockerUnreachable, ReasonDuplicateAgent, ReasonClockSkew, ReasonPublishErrors)},
	} {
		t.Run(r.name, func(t *testing.T) {
			if got := Derive(r.rec, r.seen, base.Add(r.now), testThresholds); !reflect.DeepEqual(got, r.want) {
				t.Errorf("Derive = %s %#v, want %s", fmtState(got), got.Reasons, fmtState(r.want))
			}
		})
	}
}

// T2 — every reachable transition on a fake clock, re-derived per heartbeat and per pass, each
// with host_01 healthy beside it and never moved (AC2; D6, D9).
func TestTrackerTransitionsOnAFakeClock(t *testing.T) {
	s := time.Second
	for _, r := range []struct {
		name  string
		steps []tstep
	}{
		{"late_offline_back_online", []tstep{
			beatAt(0, []string{"@0s host_01 unknown>online", "@0s host_02 unknown>online"}),
			passAt(25*s, "@25s host_02 online>degraded[heartbeat_late]"),
			passAt(35*s, "@35s host_02 degraded[heartbeat_late]>offline[heartbeat_expired]"),
			beatAt(95*s, []string{"@1m35s host_02 offline[heartbeat_expired]>online"}),
		}},
		{"docker_reasons_change_within_degraded", []tstep{
			beatAt(0, []string{"@0s host_01 unknown>online", "@0s host_02 unknown>degraded[docker_unreachable]"}, docker(unavailable)),
			passAt(25*s, "@25s host_02 degraded[docker_unreachable]>degraded[heartbeat_late docker_unreachable]"),
			passAt(35*s, "@35s host_02 degraded[heartbeat_late docker_unreachable]>offline[heartbeat_expired]"),
			beatAt(40*s, []string{"@40s host_02 offline[heartbeat_expired]>degraded[docker_unreachable]"}, docker(unavailable)),
			beatAt(50*s, []string{"@50s host_02 degraded[docker_unreachable]>online"}),
		}},
		{"clock_jump_online_straight_to_offline", []tstep{
			beatAt(0, []string{"@0s host_01 unknown>online", "@0s host_02 unknown>online"}),
			passAt(40*s, "@40s host_02 online>offline[heartbeat_expired]"),
		}},
		{"clock_skew_either_sign", []tstep{
			beatAt(0, []string{"@0s host_01 unknown>online", "@0s host_02 unknown>degraded[clock_skew]"}, offset(-2500*time.Millisecond)),
			beatAt(10*s, []string{"@10s host_02 degraded[clock_skew]>online"}, offset(time.Second)),
			beatAt(20*s, []string{"@20s host_02 online>degraded[clock_skew]"}, offset(2500*time.Millisecond)),
			beatAt(30*s, []string{"@30s host_02 degraded[clock_skew]>online"}, offset(-time.Second)),
		}},
		{"publish_errors_rise_then_age_out", []tstep{
			beatAt(0, []string{"@0s host_01 unknown>online", "@0s host_02 unknown>online"}, pubErrs(0)),
			beatAt(10*s, nil, pubErrs(0)),
			beatAt(20*s, []string{"@20s host_02 online>degraded[publish_errors]"}, pubErrs(3)),
			beatAt(30*s, nil, pubErrs(3)),
			beatAt(40*s, nil, pubErrs(3)),
			beatAt(50*s, nil, pubErrs(3)),
			passAt(54 * s),
			passAt(55*s, "@55s host_02 degraded[publish_errors]>online"),
			beatAt(60*s, nil, pubErrs(3)),
		}},
		{"never_heard_stays_unknown", func() []tstep {
			steps := []tstep{passAt(0, "@0s host_01 unknown>online")}
			for k := 1; k <= 10; k++ {
				steps = append(steps, passAt(time.Duration(k)*testThresholds.OfflineAfter))
			}
			return steps
		}()},
	} {
		t.Run(r.name, func(t *testing.T) { runSteps(t, r.steps) })
	}
}

// T3 — the Done-when's duplicate agent (D3): B joining at t=3 is flagged on A's next heartbeat
// at t=10, 7 s after B's first and inside the two-interval (20 s) bound, and clears one offline
// window after B's last heartbeat; a restart (consecutive sessions) is never flagged.
func TestDuplicateAgentWithinTwoHeartbeatIntervals(t *testing.T) {
	s := time.Second
	a, b := session("A"), session("B")
	for _, r := range []struct {
		name  string
		steps []tstep
	}{
		{"duplicate", []tstep{
			beatAt(0, []string{"@0s host_01 unknown>online", "@0s host_02 unknown>online"}, a),
			beatAt(3*s, nil, b),
			beatAt(10*s, []string{"@10s host_02 online>degraded[duplicate_agent]"}, a),
			beatAt(13*s, nil, b), beatAt(20*s, nil, a), beatAt(23*s, nil, b), // B's last heartbeat
			beatAt(30*s, nil, a), beatAt(40*s, nil, a), beatAt(50*s, nil, a),
			passAt(57 * s),
			passAt(58*s, "@58s host_02 degraded[duplicate_agent]>online"),
			beatAt(60*s, nil, a),
		}},
		{"restart", []tstep{
			beatAt(0, []string{"@0s host_01 unknown>online", "@0s host_02 unknown>online"}, a),
			beatAt(10*s, nil, a), beatAt(20*s, nil, a),
			beatAt(25*s, nil, b), passAt(30 * s), beatAt(35*s, nil, b), beatAt(45*s, nil, b), passAt(50 * s),
			beatAt(55*s, nil, b), passAt(60 * s),
		}},
	} {
		t.Run(r.name, func(t *testing.T) { runSteps(t, r.steps) })
	}
}

// statusSeries reads host's four host_status series.
func statusSeries(m *metrics.Backend, host string) map[Status]int64 {
	out := map[Status]int64{}
	for _, s := range Statuses() {
		out[s] = m.HostStatus.With(host, string(s)).Value()
	}
	return out
}

// T5 — the two metrics follow the derived status (AC3; D4, D14): four series per listed host from
// Start, exactly one 1 and matching Status; active counts fresh hosts (late is not fresh); a host
// dropped from the lister leaves the gauge and the tracker.
func TestTrackerMetricsReflectDerivedStatus(t *testing.T) {
	f := newTracker(t, make(chan time.Time), host1, host2, host3)
	if err := f.tr.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = f.tr.Stop(context.Background()) })
	check := func(step string, wantActive int64, listed ...string) {
		t.Helper()
		if got := f.m.ActiveAgentHeartbeats.Value(); got != wantActive {
			t.Errorf("%s: active_agent_heartbeats = %d, want %d", step, got, wantActive)
		}
		for _, h := range listed {
			got, cur := statusSeries(f.m, h), f.tr.Status(h).Status
			want := map[Status]int64{StatusUnknown: 0, StatusOnline: 0, StatusDegraded: 0, StatusOffline: 0, cur: 1}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %s host_status %v, want only %s = 1", step, h, got, cur)
			}
		}
	}
	check("after Start", 0, host1, host2, host3)
	f.beat(host1)
	check("host_01 online", 1, host1, host2, host3)
	f.beat(host2, docker(unavailable))
	check("host_02 degraded but fresh", 2, host1, host2, host3)
	f.clock.at(26 * time.Second)
	f.beat(host1)
	f.tr.pass(context.Background())
	check("host_02 late", 1, host1, host2, host3)
	f.clock.at(36 * time.Second)
	f.beat(host1)
	f.tr.pass(context.Background())
	check("host_02 offline", 1, host1, host2, host3)
	if f.m.HostStatus.With(host2, string(StatusOffline)).Value() != 1 {
		t.Errorf("host_02 offline series = 0, want 1")
	}
	f.hosts.set(nil, host2, host3)
	f.tr.pass(context.Background())
	check("host_01 dropped", 0, host2, host3)
	if got := f.tr.Status(host1); got.Status != StatusUnknown {
		t.Errorf("Status(host_01) after its removal = %s, want unknown", fmtState(got))
	}
}

// T6 — invariants 5 and 9 at the seam (D13): 1,001 Docker flips with two undrained feeds never
// block the hook, each feed keeps one net transition per host, a flip back nets to nothing, and
// a fifth feed is refused.
func TestFeedCoalescesAndNeverBlocks(t *testing.T) {
	f := newTracker(t, nil, host1, host2)
	other, err := f.tr.Subscribe()
	if err != nil {
		t.Fatalf("second Subscribe: %v", err)
	}
	f.beat(host2)
	f.feed.Drain()
	other.Drain()
	select {
	case <-other.Ready(): // the signal from the drained transition
	default:
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 1001 {
			if i == 500 {
				f.beat(host1)
			}
			f.beat(host2, docker([]messagingv1.DockerConnectivity{unavailable, connected}[i%2]))
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("1,001 heartbeats with two undrained feeds did not complete: the hook blocked")
	}
	want := []string{"@0s host_01 unknown>online", "@0s host_02 online>degraded[docker_unreachable]"}
	if got := fmtTransitions(f.feed.Drain()); !slices.Equal(got, want) {
		t.Errorf("first feed after 1,001 flips: %q, want %q", got, want)
	}
	f.beat(host2) // flip back: online again, a net no-op on the undrained feed
	select {
	case <-other.Ready():
	default:
		t.Error("the undrained feed's Ready was never signalled")
	}
	if got, want := fmtTransitions(other.Drain()), []string{"@0s host_01 unknown>online"}; !slices.Equal(got, want) {
		t.Errorf("second feed after 1,002 flips: %q, want %q", got, want)
	}
	for range maxFeeds - 2 {
		if _, err := f.tr.Subscribe(); err != nil {
			t.Fatalf("Subscribe within maxFeeds: %v", err)
		}
	}
	if fd, err := f.tr.Subscribe(); err == nil || fd != nil {
		t.Errorf("Subscribe beyond %d feeds = %v, %v; want an error", maxFeeds, fd, err)
	}
}

// T7 — construction refuses a missing collaborator or impossible thresholds; the lifecycle is one
// Start that leaves the series present, ticks that re-derive, an idempotent bounded Stop after
// which ticks go unread, and a lister error that still re-derives tracked hosts with one Warn per
// minute (AC4; D10, D12).
func TestTrackerConfigAndLifecycle(t *testing.T) {
	m := metrics.NewBackend()
	full := TrackerConfig{Registry: NewRegistry(), Hosts: &hostList{}, Thresholds: testThresholds,
		ActiveAgentHeartbeats: m.ActiveAgentHeartbeats, HostStatus: m.HostStatus}
	for _, r := range []struct {
		name  string
		edit  func(*TrackerConfig)
		valid bool
	}{
		{"nil_registry", func(c *TrackerConfig) { c.Registry = nil }, false},
		{"nil_hosts", func(c *TrackerConfig) { c.Hosts = nil }, false},
		{"nil_active_gauge", func(c *TrackerConfig) { c.ActiveAgentHeartbeats = nil }, false},
		{"nil_host_status", func(c *TrackerConfig) { c.HostStatus = nil }, false},
		{"offline_equal_to_stale", func(c *TrackerConfig) { c.Thresholds.OfflineAfter = c.Thresholds.StaleAfter }, false},
		{"zero_skew", func(c *TrackerConfig) { c.Thresholds.ClockSkewWarn = 0 }, false},
		{"nil_logger_now_and_tick", func(c *TrackerConfig) { c.Logger, c.Now, c.Tick = nil, nil, nil }, true},
	} {
		cfg := full
		r.edit(&cfg)
		if tr, err := NewTracker(cfg); (err == nil) != r.valid || (tr != nil) != r.valid {
			t.Errorf("%s: NewTracker = %v, %v; want valid %t", r.name, tr, err, r.valid)
		}
	}

	tick := make(chan time.Time, 1)
	f := newTracker(t, tick, host1, host2)
	if err := f.tr.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := statusSeries(f.m, host2); got[StatusUnknown] != 1 {
		t.Errorf("host_02 series after Start %v, want unknown = 1 before any tick", got)
	}
	f.beat(host2)
	f.clock.at(26 * time.Second)
	tick <- f.clock.Now()
	eventually(t, 5*time.Second, "host_02 late after one tick", func() bool {
		return f.tr.Status(host2).Equal(State{Status: StatusDegraded, Reasons: []Reason{ReasonHeartbeatLate}})
	})
	if err := f.tr.Start(context.Background()); err == nil {
		t.Error("a second Start returned nil, want an error")
	}

	warns := func() int {
		return len(f.logs.lines("host status: listing registered hosts failed, re-evaluating tracked hosts"))
	}
	f.hosts.set(errors.New("registry unavailable"))
	for _, at := range []time.Duration{36 * time.Second, 37 * time.Second} {
		f.clock.at(at)
		f.tr.pass(context.Background())
	}
	if got := f.tr.Status(host2).Status; got != StatusOffline || warns() != 1 {
		t.Errorf("with the lister failing: host_02 %s, %d warns; want offline (still re-derived) and 1 warn", got, warns())
	}
	f.clock.at(97 * time.Second)
	f.tr.pass(context.Background())
	if warns() != 2 {
		t.Errorf("%d warns a minute later, want 2", warns())
	}
	f.hosts.set(nil, host1, host2)
	f.beat(host2) // online at 97s: a pass at 200s would make it offline

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	for i := range 2 {
		if err := f.tr.Stop(ctx); err != nil {
			t.Fatalf("Stop #%d: %v", i+1, err)
		}
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Stop took %v, past its deadline", elapsed)
	}
	f.clock.at(200 * time.Second)
	tick <- f.clock.Now()
	if len(tick) != 1 || f.tr.Status(host2).Status != StatusOnline {
		t.Errorf("after Stop: %d unread ticks, host_02 %s; want the tick unread and host_02 unchanged", len(tick), fmtState(f.tr.Status(host2)))
	}
	if err := f.tr.Start(context.Background()); err == nil {
		t.Error("Start after Stop returned nil, want an error")
	}
}

// L1-M3-B14 T8 — a host the lister drops loses its four host_status series and its fresh count
// at the next pass; re-listed with its record forgotten, it is exported unknown again rather
// than its old status (spec L1-M3-B14 AC2, AC4, D9).
func TestTrackerDropRetiresSeries(t *testing.T) {
	f := newTracker(t, make(chan time.Time), host1, host2)
	if err := f.tr.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = f.tr.Stop(context.Background()) })
	exported := func() string {
		var b strings.Builder
		if err := f.m.Registry.WriteText(&b); err != nil {
			t.Fatalf("WriteText: %v", err)
		}
		var lines []string
		for _, l := range strings.Split(b.String(), "\n") {
			if strings.HasPrefix(l, metrics.HostStatus+`{host_id="`+host2+`"`) {
				lines = append(lines, l)
			}
		}
		return strings.Join(lines, "\n")
	}
	f.beat(host2)
	if f.tr.Status(host2).Status != StatusOnline || f.m.ActiveAgentHeartbeats.Value() != 1 {
		t.Fatalf("host_02 %s with %d fresh, want online and 1", fmtState(f.tr.Status(host2)), f.m.ActiveAgentHeartbeats.Value())
	}
	f.hosts.set(nil, host1)
	f.tr.pass(context.Background())
	if got := exported(); got != "" || f.m.ActiveAgentHeartbeats.Value() != 0 {
		t.Errorf("after the drop: host_02 series\n%s\nand %d fresh; want none and 0", got, f.m.ActiveAgentHeartbeats.Value())
	}
	f.reg.RetainHosts(func(id string) bool { return id != host2 })
	f.hosts.set(nil, host1, host2)
	f.tr.pass(context.Background())
	want := strings.Join([]string{
		metrics.HostStatus + `{host_id="host_02",status="degraded"} 0`, metrics.HostStatus + `{host_id="host_02",status="offline"} 0`,
		metrics.HostStatus + `{host_id="host_02",status="online"} 0`, metrics.HostStatus + `{host_id="host_02",status="unknown"} 1`,
	}, "\n")
	if got := exported(); got != want || f.tr.Status(host2).Status != StatusUnknown {
		t.Errorf("re-added host_02 (%s) exports\n%s\nwant\n%s", fmtState(f.tr.Status(host2)), got, want)
	}
}
