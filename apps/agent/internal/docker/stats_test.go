package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The stats source is driven entirely by scripted daemon records: every rate, every guard and
// the pacer itself read the Read timestamps in the JSON, never a wall clock, so nothing here
// sleeps. Fixture numbers are deliberately dyadic — usages are powers of two over their
// limits, CPU deltas divide exactly — so the expected float64 is exact and the assertion can
// be proto.Equal over the whole message rather than a tolerance per field.

var (
	statsT0 = time.Date(2026, 9, 16, 10, 0, 0, 0, time.UTC)
	statsT1 = statsT0.Add(time.Second)

	statsStreamKey = stream.Key{HostID: logHost, ContainerID: statsID, StreamGeneration: "gen-stats-1"}
)

// record builds one daemon sample. Every field a derivation reads is explicit at the call
// site; everything else stays zero.
type record struct {
	read        time.Time
	totalUsage  uint64
	systemUsage uint64
	onlineCPUs  uint32
	percpu      []uint64
	memUsage    uint64
	memLimit    uint64
	memStats    map[string]uint64
	rx, tx      uint64
	noNetwork   bool
}

func (r record) response() container.StatsResponse {
	resp := container.StatsResponse{
		Read: r.read,
		CPUStats: container.CPUStats{
			CPUUsage:    container.CPUUsage{TotalUsage: r.totalUsage, PercpuUsage: r.percpu},
			SystemUsage: r.systemUsage,
			OnlineCPUs:  r.onlineCPUs,
		},
		MemoryStats: container.MemoryStats{Usage: r.memUsage, Limit: r.memLimit, Stats: r.memStats},
	}
	if !r.noNetwork {
		resp.Networks = map[string]container.NetworkStats{"eth0": {RxBytes: r.rx, TxBytes: r.tx}}
	}
	return resp
}

func statsJSON(t *testing.T, records ...record) []byte {
	t.Helper()
	var buf bytes.Buffer
	for _, r := range records {
		b, err := json.Marshal(r.response())
		if err != nil {
			t.Fatalf("marshalling a stats record: %v", err)
		}
		buf.Write(b)
	}
	return buf.Bytes()
}

// statsPipe scripts a stats stream one record at a time. The pipe write is the
// synchronisation: it returns only once the decoder has consumed the bytes, so a test writes
// a record, takes the sample it produced — or does not, when the pacer discarded it — and
// only then writes the next. No sample can be superseded behind the test's back.
type statsPipe struct {
	w io.WriteCloser
	s *StatsStream
}

func newStatsPipe(t *testing.T, interval time.Duration) *statsPipe {
	t.Helper()
	pr, pw := io.Pipe()
	s := newStatsStream(context.Background(), pr, statsStreamKey, interval)
	t.Cleanup(func() { _ = pw.Close(); _ = s.Close() })
	return &statsPipe{w: pw, s: s}
}

func (p *statsPipe) write(t *testing.T, r record) {
	t.Helper()
	if _, err := p.w.Write(statsJSON(t, r)); err != nil {
		t.Fatalf("writing a stats record: %v", err)
	}
}

func (p *statsPipe) next(t *testing.T) *messagingv1.ContainerStats {
	t.Helper()
	select {
	case m, ok := <-p.s.Samples():
		if !ok {
			t.Fatal("Samples() closed before the sample arrived")
		}
		return m
	case <-time.After(streamDeadline):
		t.Fatalf("no sample within %v", streamDeadline)
		return nil
	}
}

// want builds an expected message with the four fields every sample carries already set.
func wantStats(ts time.Time, mutate func(*messagingv1.ContainerStats)) *messagingv1.ContainerStats {
	m := &messagingv1.ContainerStats{
		SchemaVersion: 1, HostId: logHost, ContainerId: statsID, TimestampUnixNano: ts.UnixNano(),
	}
	mutate(m)
	return m
}

func f64(v float64) *float64 { return &v }

// T1-T8 — the whole wire contract (spec §6.3) over scripted records: which of the 14 fields
// are set, which are nil, and the exact arithmetic behind each. The interval is a
// millisecond, far below the records' own spacing, so the pacer emits every one and these
// rows are about derivation alone (AC4, AC5, AC6).
func TestStatsDerivation(t *testing.T) {
	rows := []struct {
		name    string
		records []record
		want    *messagingv1.ContainerStats
	}{
		{
			// The first sample of a stream has no predecessor, so fields 5, 10 and 11 are
			// absent rather than 0 — "no rate rather than a wrong one" (the Done when clause).
			name: "first_sample_carries_totals_and_no_rate",
			records: []record{{
				read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 2,
				memUsage: 300, memLimit: 1024, memStats: map[string]uint64{"inactive_file": 44},
				rx: 1000, tx: 500,
			}},
			want: wantStats(statsT0, func(m *messagingv1.ContainerStats) {
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 256, 1024, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 1000, 500
				m.OnlineCpus = 2
				m.CpuUsageNanosecondsTotal = 1e9
			}),
		},
		{
			// OnlineCPUs is 0 and four per-core entries stand in for it, so this row proves the
			// fallback and the formula at once: 1e9/8e9 × 4 × 100 = 50 (AC5).
			name: "steady_second_sample_derives_cpu_and_both_rates",
			records: []record{
				{read: statsT0, totalUsage: 1e9, systemUsage: 8e9, percpu: []uint64{1, 2, 3, 4},
					memUsage: 512, memLimit: 2048, rx: 1000, tx: 500},
				{read: statsT1, totalUsage: 2e9, systemUsage: 16e9, percpu: []uint64{1, 2, 3, 4},
					memUsage: 512, memLimit: 2048, rx: 3000, tx: 1500},
			},
			want: wantStats(statsT1, func(m *messagingv1.ContainerStats) {
				m.CpuPercent = f64(50)
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 512, 2048, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 3000, 1500
				m.NetworkRxBytesPerSecond, m.NetworkTxBytesPerSecond = f64(2000), f64(1000)
				m.OnlineCpus = 4
				m.CpuUsageNanosecondsTotal = 2e9
			}),
		},
		{
			// A counter reset takes out its own rate and nothing else: the tx rate and the CPU
			// percent survive, and field 8 carries the new, lower total (telemetry.proto:62).
			name: "rx_counter_reset_drops_only_the_rx_rate",
			records: []record{
				{read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 5000, tx: 500},
				{read: statsT1, totalUsage: 2e9, systemUsage: 16e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 100, tx: 1500},
			},
			want: wantStats(statsT1, func(m *messagingv1.ContainerStats) {
				m.CpuPercent = f64(25)
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 512, 2048, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 100, 1500
				m.NetworkTxBytesPerSecond = f64(1000)
				m.OnlineCpus = 2
				m.CpuUsageNanosecondsTotal = 2e9
			}),
		},
		{
			// The CPU counter reset (L2-M1-A01): field 14 is the counter itself, so it carries the
			// new, lower total while cpu_percent, a rate across the reset, is unset.
			name: "cpu_counter_reset_carries_the_lower_total_and_no_cpu",
			records: []record{
				{read: statsT0, totalUsage: 5e9, systemUsage: 8e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 1000, tx: 500},
				{read: statsT1, totalUsage: 3e9, systemUsage: 16e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 3000, tx: 1500},
			},
			want: wantStats(statsT1, func(m *messagingv1.ContainerStats) {
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 512, 2048, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 3000, 1500
				m.NetworkRxBytesPerSecond, m.NetworkTxBytesPerSecond = f64(2000), f64(1000)
				m.OnlineCpus = 2
				m.CpuUsageNanosecondsTotal = 3e9
			}),
		},
		{
			name: "unchanged_system_usage_leaves_cpu_unset",
			records: []record{
				{read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 1000, tx: 500},
				{read: statsT1, totalUsage: 2e9, systemUsage: 8e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 3000, tx: 1500},
			},
			want: wantStats(statsT1, func(m *messagingv1.ContainerStats) {
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 512, 2048, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 3000, 1500
				m.NetworkRxBytesPerSecond, m.NetworkTxBytesPerSecond = f64(2000), f64(1000)
				m.OnlineCpus = 2
				m.CpuUsageNanosecondsTotal = 2e9
			}),
		},
		{
			// An idle container is derivable and its answer is 0. docker/cli cannot tell this
			// apart from "cannot compute"; optional double can, and does (spec D14).
			name: "idle_container_publishes_a_present_zero_cpu",
			records: []record{
				{read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 1000, tx: 500},
				{read: statsT1, totalUsage: 1e9, systemUsage: 16e9, onlineCPUs: 2,
					memUsage: 512, memLimit: 2048, rx: 1000, tx: 500},
			},
			want: wantStats(statsT1, func(m *messagingv1.ContainerStats) {
				m.CpuPercent = f64(0)
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 512, 2048, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 1000, 500
				m.NetworkRxBytesPerSecond, m.NetworkTxBytesPerSecond = f64(0), f64(0)
				m.OnlineCpus = 2
				m.CpuUsageNanosecondsTotal = 1e9
			}),
		},
		{
			// No OnlineCPUs and no per-core usage: online_cpus is a real 0 (field 13's
			// documented unknown) while cpu_percent, which needs it as a multiplier, is unset.
			name: "unknown_core_count_zeroes_field_13_and_unsets_cpu",
			records: []record{
				{read: statsT0, totalUsage: 1e9, systemUsage: 8e9, memUsage: 512, memLimit: 2048, rx: 1000, tx: 500},
				{read: statsT1, totalUsage: 2e9, systemUsage: 16e9, memUsage: 512, memLimit: 2048, rx: 3000, tx: 1500},
			},
			want: wantStats(statsT1, func(m *messagingv1.ContainerStats) {
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 512, 2048, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 3000, 1500
				m.NetworkRxBytesPerSecond, m.NetworkTxBytesPerSecond = f64(2000), f64(1000)
				m.CpuUsageNanosecondsTotal = 2e9
			}),
		},
		{
			// cgroup v2, no limit, networking disabled: the cache is subtracted, memory_percent
			// is the documented 0 rather than unset, and an absent Networks map sums to 0, 0.
			name: "cgroup_v2_subtracts_inactive_file_and_no_limit_is_zero_percent",
			records: []record{{
				read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 2,
				memUsage: 1000, memLimit: 0, memStats: map[string]uint64{"inactive_file": 300},
				noNetwork: true,
			}},
			want: wantStats(statsT0, func(m *messagingv1.ContainerStats) {
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 700, 0, 0
				m.OnlineCpus = 2
				m.CpuUsageNanosecondsTotal = 1e9
			}),
		},
		{
			// Both keys present: cgroup v1's total_inactive_file is tried first, so the used
			// figure is 1000-300, not 1000-100, and memory_percent derives from that same number.
			name: "cgroup_v1_total_inactive_file_wins_over_v2",
			records: []record{{
				read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 2,
				memUsage: 1000, memLimit: 2800,
				memStats: map[string]uint64{"total_inactive_file": 300, "inactive_file": 100},
				rx:       64, tx: 32,
			}},
			want: wantStats(statsT0, func(m *messagingv1.ContainerStats) {
				m.MemoryUsedBytes, m.MemoryLimitBytes, m.MemoryPercent = 700, 2800, 25
				m.NetworkRxBytesTotal, m.NetworkTxBytesTotal = 64, 32
				m.OnlineCpus = 2
				m.CpuUsageNanosecondsTotal = 1e9
			}),
		},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			p := newStatsPipe(t, time.Millisecond)
			var got *messagingv1.ContainerStats
			for _, rec := range r.records {
				p.write(t, rec)
				got = p.next(t)
			}
			if !proto.Equal(got, r.want) {
				t.Errorf("last sample\ngot  %v\nwant %v", got, r.want)
			}
		})
	}
}

// T9-T10 — the published cadence is the configured one, not the daemon's. The tolerance row
// is the regression: with a strict >= a 1 s interval would skip every 999 ms record and halve
// the cadence. The decimation row also proves the rate window follows the *emitted* pair, not
// the daemon's (AC8, D7).
func TestStatsPacing(t *testing.T) {
	t.Run("sub_interval_jitter_never_halves_the_cadence", func(t *testing.T) {
		p := newStatsPipe(t, time.Second)
		jitter := 999 * time.Millisecond
		for i := 0; i < 3; i++ {
			at := statsT0.Add(time.Duration(i) * jitter)
			p.write(t, record{read: at, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 1, rx: 100, tx: 50})
			if got := p.next(t).GetTimestampUnixNano(); got != at.UnixNano() {
				t.Fatalf("sample %d is stamped %d, want %d — a record 999 ms after the last was skipped",
					i, got, at.UnixNano())
			}
		}
	})

	t.Run("records_faster_than_the_interval_are_decimated", func(t *testing.T) {
		p := newStatsPipe(t, 2*time.Second)
		p.write(t, record{read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 1, rx: 1000, tx: 500})
		if got := p.next(t).GetTimestampUnixNano(); got != statsT0.UnixNano() {
			t.Fatalf("the first record was not emitted: %d", got)
		}
		// Written but never emitted: one second is under the 1.8 s floor.
		p.write(t, record{read: statsT0.Add(time.Second), totalUsage: 2e9, systemUsage: 12e9,
			onlineCPUs: 1, rx: 9000, tx: 9000})
		due := statsT0.Add(2 * time.Second)
		p.write(t, record{read: due, totalUsage: 3e9, systemUsage: 24e9, onlineCPUs: 1, rx: 5000, tx: 2500})

		got := p.next(t)
		if got.GetTimestampUnixNano() != due.UnixNano() {
			t.Fatalf("the second emitted sample is stamped %d, want %d — the skipped record was published",
				got.GetTimestampUnixNano(), due.UnixNano())
		}
		// The window is the emitted pair's two seconds: (5000-1000)/2 and (2500-500)/2. Had the
		// discarded record advanced prev, both rates would be double these.
		if got.GetNetworkRxBytesPerSecond() != 2000 || got.GetNetworkTxBytesPerSecond() != 1000 {
			t.Errorf("rates %v / %v, want 2000 / 1000 over the 2 s emitted window",
				got.GetNetworkRxBytesPerSecond(), got.GetNetworkTxBytesPerSecond())
		}
		// cpu over the same pair: 2e9/16e9 × 1 × 100.
		if got.GetCpuPercent() != 12.5 {
			t.Errorf("cpu_percent = %v, want 12.5 over the emitted pair", got.GetCpuPercent())
		}
	})
}

// T11 — the real SDK client against a loopback daemon: the request is a streaming one, a
// derived sample comes back, the key carries a generation for the registry's bookkeeping
// (D9), and Close is idempotent, joins the reader and leaves both channels closed (AC1).
func TestOpenStatsRequestsStreamingSamples(t *testing.T) {
	d := newFakeDaemon(t)
	d.serveStats(statsJSON(t, record{
		read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 2,
		memUsage: 512, memLimit: 2048, rx: 1000, tx: 500,
	}), true)
	c := openClient(t, d.host)

	s, err := c.OpenStats(context.Background(), StatsOptions{
		HostID: logHost, ContainerID: statsID, Interval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenStats: %v", err)
	}
	if s.Key().StreamGeneration == "" {
		t.Error("Key() carries no stream_generation — the registry validates it on every open")
	}

	select {
	case m, ok := <-s.Samples():
		if !ok || m.GetTimestampUnixNano() != statsT0.UnixNano() || m.GetMemoryUsedBytes() != 512 {
			t.Fatalf("first sample = %v, ok=%v", m, ok)
		}
	case <-time.After(streamDeadline):
		t.Fatalf("no sample within %v", streamDeadline)
	}

	var asked string
	for _, r := range d.requests() {
		if strings.Contains(r, "/stats?") {
			asked = r
		}
	}
	if !strings.Contains(asked, "stream=true") || strings.Contains(asked, "one-shot") {
		t.Errorf("stats request %q; want stream=true and no one-shot", asked)
	}

	_ = s.Close()
	if err := s.Close(); err != nil && !errors.Is(err, ErrStreamClosed) {
		t.Errorf("second Close() = %v, want nil or ErrStreamClosed", err)
	}
	if _, ok := <-s.Samples(); ok {
		t.Error("Samples() still delivers after Close()")
	}
	select {
	case <-s.Done():
	default:
		t.Error("Done() is still open after Close() returned — the reader was not joined")
	}
}

// T12 — the option set is validated in one place, so Client and Fake cannot diverge. A
// non-positive interval is the only rule this task adds; the id rules are already covered.
func TestStatsOptionsValidate(t *testing.T) {
	_, err := (&Fake{}).OpenStats(context.Background(), StatsOptions{HostID: logHost, ContainerID: statsID})
	if !errors.Is(err, ErrInvalidStatsOptions) {
		t.Fatalf("OpenStats with a zero interval = %v, want ErrInvalidStatsOptions", err)
	}
	if code := ErrorCode(err); code != messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST {
		t.Errorf("ErrorCode = %v, want INVALID_REQUEST", code)
	}
}

// T13 — invariant 5 on the one async boundary this task adds. Three records are decoded while
// nobody reads; the consumer then gets exactly one sample and it is the newest. A queue would
// hand it three, oldest first — stale numbers published late, which is the defect a
// supersede buffer exists to prevent (spec D3).
func TestStatsSamplesSupersede(t *testing.T) {
	body := statsJSON(t,
		record{read: statsT0, totalUsage: 1e9, systemUsage: 8e9, onlineCPUs: 1, rx: 1000, tx: 500},
		record{read: statsT1, totalUsage: 2e9, systemUsage: 16e9, onlineCPUs: 1, rx: 2000, tx: 1000},
		record{read: statsT1.Add(time.Second), totalUsage: 3e9, systemUsage: 24e9, onlineCPUs: 1, rx: 4000, tx: 2000},
	)
	s := newStatsStream(context.Background(), io.NopCloser(bytes.NewReader(body)), statsStreamKey, time.Millisecond)
	t.Cleanup(func() { _ = s.Close() })

	<-s.Done() // every record is decoded and the channel is closed before the first receive
	if err := s.Err(); err != nil {
		t.Fatalf("stream ended with %v, want a clean EOF", err)
	}
	var got []*messagingv1.ContainerStats
	for m := range s.Samples() {
		got = append(got, m)
	}
	if len(got) != 1 {
		t.Fatalf("a consumer that never read received %d samples, want exactly 1", len(got))
	}
	if ts := got[0].GetTimestampUnixNano(); ts != statsT1.Add(time.Second).UnixNano() {
		t.Errorf("the surviving sample is stamped %d, want the newest record's %d",
			ts, statsT1.Add(time.Second).UnixNano())
	}
}
