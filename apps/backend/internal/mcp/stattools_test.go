package mcp

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

func ptr(v float64) *float64 { return &v }

// statsServer is h1 with one container, web, whose window reply is resp.
func statsServer(t *testing.T, resp *messagingv1.GetStatsWindowResponse) *toolFixture {
	t.Helper()
	return newToolServer(t, func(f *toolFixture) {
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, "")}
		f.agent.windows["h1"] = resp
	})
}

func sample(sec int64, cpu, rx, tx *float64, used, limit uint64, memPct float64) *messagingv1.ContainerStats {
	return &messagingv1.ContainerStats{HostId: "h1", ContainerId: webID, TimestampUnixNano: t0.Add(time.Duration(sec) * time.Second).UnixNano(),
		CpuPercent: cpu, NetworkRxBytesPerSecond: rx, NetworkTxBytesPerSecond: tx, MemoryUsedBytes: used, MemoryLimitBytes: limit, MemoryPercent: memPct}
}

// W1 — the summary skips an absent rate and a NaN, leaves the limit-0 sample out of memory %, and
// reads memory % from the proto; the NaN does not fail the call (AC5; D5, §7 F17, G2).
func TestGetContainerStatsSummary(t *testing.T) {
	f := statsServer(t, &messagingv1.GetStatsWindowResponse{Samples: []*messagingv1.ContainerStats{
		sample(0, nil, nil, nil, 100, 1000, 10),
		sample(1, ptr(20), ptr(1000), ptr(10), 200, 0, 0),
		sample(2, ptr(math.NaN()), ptr(3000), ptr(30), 300, 1000, 30),
		sample(3, ptr(40), ptr(2000), ptr(20), 400, 2000, 20),
	}})
	res := f.call(t, "get_container_stats", map[string]any{"container": "web"})
	var out statsOut
	res.ok(t, "get_container_stats", &out)
	for _, m := range []struct {
		name string
		got  *metricSummary
		want metricSummary
	}{
		{"cpuPercent", out.CPUPercent, metricSummary{Latest: 40, Min: 20, Avg: 30, Max: 40}},
		{"memoryUsedBytes", out.MemoryUsedBytes, metricSummary{Latest: 400, Min: 100, Avg: 250, Max: 400}},
		{"memoryPercent", out.MemoryPercent, metricSummary{Latest: 20, Min: 10, Avg: 20, Max: 30}},
		{"networkRxBytesPerSecond", out.NetworkRxBytesPerSecond, metricSummary{Latest: 2000, Min: 1000, Avg: 2000, Max: 3000}},
		{"networkTxBytesPerSecond", out.NetworkTxBytesPerSecond, metricSummary{Latest: 20, Min: 10, Avg: 20, Max: 30}},
	} {
		if m.got == nil || *m.got != m.want {
			t.Errorf("%s: %+v; want %+v", m.name, m.got, m.want)
		}
	}
	if !out.Sampled || out.First != "2026-10-31T12:00:00Z" || out.Last != "2026-10-31T12:00:03Z" || out.SampleCount != 4 ||
		out.MemoryLimitBytes != 2000 || out.ContainerID != webID || strings.Contains(string(res.structured), `"samples"`) ||
		strings.Contains(string(res.structured), `"note"`) {
		t.Errorf("reply %s; want sampled, first/last, 4 samples, the newest limit, no samples or note key", res.structured)
	}
}

// W2 — include_samples gives 60 evenly spaced samples of 600, the first and the last among them,
// in time order, within the cap (AC5; §6.8).
func TestGetContainerStatsSamples(t *testing.T) {
	resp := &messagingv1.GetStatsWindowResponse{}
	for i := range 600 {
		resp.Samples = append(resp.Samples, &messagingv1.ContainerStats{HostId: "h1", ContainerId: webID,
			TimestampUnixNano: t0.Add(time.Duration(i) * 500 * time.Millisecond).UnixNano(), CpuPercent: ptr(1.5), MemoryUsedBytes: 1 << 30})
	}
	f := statsServer(t, resp)
	res := f.call(t, "get_container_stats", map[string]any{"container": "web", "include_samples": true})
	var out statsOut
	res.ok(t, "include_samples", &out)
	if len(out.Samples) != 60 || out.Samples[0].Timestamp != stamp(resp.Samples[0].GetTimestampUnixNano()) ||
		out.Samples[59].Timestamp != stamp(resp.Samples[599].GetTimestampUnixNano()) || len(res.structured) > maxReplyBytes {
		t.Fatalf("%d samples, %d bytes; want 60 from sample 0 to sample 599 within %d", len(out.Samples), len(res.structured), maxReplyBytes)
	}
	for i := 1; i < len(out.Samples); i++ {
		prev, _ := time.Parse(time.RFC3339Nano, out.Samples[i-1].Timestamp)
		cur, _ := time.Parse(time.RFC3339Nano, out.Samples[i].Timestamp)
		if !cur.After(prev) {
			t.Fatalf("sample %d at %s is not after %s; want strictly increasing", i, out.Samples[i].Timestamp, out.Samples[i-1].Timestamp)
		}
	}
}

// W3 — an empty window is a success with sampled false, the note and five null summaries, logged
// ok; the identity mismatch natsclient reports is bad_gateway (AC5; D4, invariant 8).
func TestGetContainerStatsNotSampled(t *testing.T) {
	f := statsServer(t, &messagingv1.GetStatsWindowResponse{})
	res := f.call(t, "get_container_stats", map[string]any{"container": "web"})
	var out statsOut
	res.ok(t, "an empty window", &out)
	if out.Sampled || out.Note != notSampledNote || out.SampleCount != 0 {
		t.Errorf("reply %s; want sampled false with the note", res.structured)
	}
	for _, k := range []string{"cpuPercent", "memoryUsedBytes", "memoryPercent", "networkRxBytesPerSecond", "networkTxBytesPerSecond"} {
		if !strings.Contains(string(res.structured), fmt.Sprintf(`"%s":null`, k)) {
			t.Errorf("%s is not null in %s", k, res.structured)
		}
	}
	if recs := f.logs.toolCalls(t); len(recs) != 1 || recs[0]["outcome"] != outcomeOK {
		t.Errorf("log records %v; want one with outcome ok", recs)
	}
	f.agent.mu.Lock()
	f.agent.readErrs["h1"] = fmt.Errorf("natsclient: stats.window h1: %w: sample names another host", natsclient.ErrUnexpectedReply)
	f.agent.mu.Unlock()
	f.call(t, "get_container_stats", map[string]any{"container": "web"}).refused(t, "a mismatched sample", codeBadGateway)
}
