package main

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

type sample = messagingv1.ContainerMetrics_Sample

// U3 (AC4; D14, D24) — a golden batch converts to exactly the §6.5 series: names, the verified
// host's scope, labels with empty compose values omitted, ms timestamps (a sub-ms remainder
// truncated), CPU in seconds, no point for an unknown online_cpus or memory limit, peaks only
// where sent, nothing from a marker-only part, and the point count samples_written adds.
func TestConvertBatch(t *testing.T) {
	const t1, t2 = int64(1_795_000_000_123_456_789), int64(1_795_000_001_123_456_789)
	const m1, m2 = int64(1_795_000_000_123), int64(1_795_000_001_123)
	b := batchOf("host_a",
		&messagingv1.ContainerMetrics{ContainerId: cid(1), Identity: &messagingv1.ContainerMetrics_Identity{Name: "web", ComposeProject: "shop", ComposeService: "front"},
			Samples: []*sample{
				{TimestampUnixNano: t1, CpuUsageNanosecondsTotal: 1_500_000_000, NetworkRxBytesTotal: 100, NetworkTxBytesTotal: 200, MemoryUsedBytes: 300,
					OnlineCpus: 2, CpuPercentPeak: proto.Float64(12.5), MemoryUsedBytesPeak: proto.Uint64(400)},
				{TimestampUnixNano: t2, CpuUsageNanosecondsTotal: 3_000_000_000, NetworkRxBytesTotal: 110, NetworkTxBytesTotal: 210, MemoryUsedBytes: 310,
					MemoryLimitBytes: 1024, CpuPercentPeak: proto.Float64(25), MemoryUsedBytesPeak: proto.Uint64(410)},
			}},
		&messagingv1.ContainerMetrics{ContainerId: cid(2), Identity: &messagingv1.ContainerMetrics_Identity{Name: "b"},
			Samples: []*sample{{TimestampUnixNano: t1, MemoryUsedBytes: 5, MemoryLimitBytes: 7, OnlineCpus: 1}}},
		&messagingv1.ContainerMetrics{ContainerId: cid(3), Identity: &messagingv1.ContainerMetrics_Identity{Name: "gone"}, RemovedUnixNano: t2},
	)
	if err := shape(b); err != nil {
		t.Fatalf("the golden batch is malformed: %v", err)
	}
	got := convert("host_a", b)

	a := metricstore.Scope{HostID: "host_a", ContainerID: cid(1)}
	bs := metricstore.Scope{HostID: "host_a", ContainerID: cid(2)}
	la := map[string]string{"container_name": "web", "compose_project": "shop", "compose_service": "front"}
	lb := map[string]string{"container_name": "b"}
	at := func(ms int64, v float64) metricstore.Sample { return metricstore.Sample{UnixMilli: ms, Value: v} }
	pts := func(p ...metricstore.Sample) []metricstore.Sample { return p }
	want := []metricstore.Series{
		{Name: "container_cpu_usage_seconds_total", Scope: a, Labels: la, Samples: pts(at(m1, 1.5), at(m2, 3))},
		{Name: "container_memory_working_set_bytes", Scope: a, Labels: la, Samples: pts(at(m1, 300), at(m2, 310))},
		{Name: "container_spec_memory_limit_bytes", Scope: a, Labels: la, Samples: pts(at(m2, 1024))},
		{Name: "container_network_receive_bytes_total", Scope: a, Labels: la, Samples: pts(at(m1, 100), at(m2, 110))},
		{Name: "container_network_transmit_bytes_total", Scope: a, Labels: la, Samples: pts(at(m1, 200), at(m2, 210))},
		{Name: "container_online_cpus", Scope: a, Labels: la, Samples: pts(at(m1, 2))},
		{Name: "container_cpu_usage_peak_percent", Scope: a, Labels: la, Samples: pts(at(m1, 12.5), at(m2, 25))},
		{Name: "container_memory_working_set_peak_bytes", Scope: a, Labels: la, Samples: pts(at(m1, 400), at(m2, 410))},
		{Name: "container_cpu_usage_seconds_total", Scope: bs, Labels: lb, Samples: pts(at(m1, 0))},
		{Name: "container_memory_working_set_bytes", Scope: bs, Labels: lb, Samples: pts(at(m1, 5))},
		{Name: "container_spec_memory_limit_bytes", Scope: bs, Labels: lb, Samples: pts(at(m1, 7))},
		{Name: "container_network_receive_bytes_total", Scope: bs, Labels: lb, Samples: pts(at(m1, 0))},
		{Name: "container_network_transmit_bytes_total", Scope: bs, Labels: lb, Samples: pts(at(m1, 0))},
		{Name: "container_online_cpus", Scope: bs, Labels: lb, Samples: pts(at(m1, 1))},
	}
	if !reflect.DeepEqual(got.series, want) {
		t.Errorf("series:\n%+v\nwant:\n%+v", got.series, want)
	}
	wantParts := []part{{containerID: cid(1), newestNs: t2}, {containerID: cid(2), newestNs: t1}, {containerID: cid(3), removedNs: t2}}
	if got.points != 20 || got.invalid != 0 || got.newestNs != t2 || !reflect.DeepEqual(got.parts, wantParts) {
		t.Errorf("points %d, invalid %d, newest %d, parts %+v; want 20, 0, %d, %+v", got.points, got.invalid, got.newestNs, got.parts, t2, wantParts)
	}
}

// U4 (AC3, AC4; D22, D23) — every proto-shape violation is malformed_batch for the whole batch;
// a series the store would refuse is removed before the import and its points counted invalid,
// as is a non-finite peak point, and the rest of the batch still imports.
func TestShapeAndSeriesRefusals(t *testing.T) {
	const ts = int64(1_795_000_000_000_000_000)
	valid := func() *messagingv1.ContainerMetricsBatch {
		return batchOf("host_a",
			&messagingv1.ContainerMetrics{ContainerId: cid(1), Identity: &messagingv1.ContainerMetrics_Identity{Name: "a"},
				Samples: []*sample{{TimestampUnixNano: ts}, {TimestampUnixNano: ts + 1e9}}},
			&messagingv1.ContainerMetrics{ContainerId: cid(2), Identity: &messagingv1.ContainerMetrics_Identity{}, RemovedUnixNano: ts})
	}
	for name, edit := range map[string]func(b *messagingv1.ContainerMetricsBatch){
		"schema 2":            func(b *messagingv1.ContainerMetricsBatch) { b.SchemaVersion = 2 },
		"resolution 0":        func(b *messagingv1.ContainerMetricsBatch) { b.ResolutionMs = 0 },
		"resolution 999":      func(b *messagingv1.ContainerMetricsBatch) { b.ResolutionMs = 999 },
		"resolution 60001":    func(b *messagingv1.ContainerMetricsBatch) { b.ResolutionMs = 60001 },
		"duplicate id":        func(b *messagingv1.ContainerMetricsBatch) { b.Containers[1].ContainerId = cid(1) },
		"63 hex":              func(b *messagingv1.ContainerMetricsBatch) { b.Containers[0].ContainerId = cid(1)[1:] },
		"uppercase":           func(b *messagingv1.ContainerMetricsBatch) { b.Containers[0].ContainerId = strings.ToUpper(cid(0xabc)) },
		"nil identity":        func(b *messagingv1.ContainerMetricsBatch) { b.Containers[0].Identity = nil },
		"no samples, no mark": func(b *messagingv1.ContainerMetricsBatch) { b.Containers[1].RemovedUnixNano = 0 },
		"equal timestamps":    func(b *messagingv1.ContainerMetricsBatch) { b.Containers[0].Samples[1].TimestampUnixNano = ts },
		"decreasing":          func(b *messagingv1.ContainerMetricsBatch) { b.Containers[0].Samples[1].TimestampUnixNano = ts - 1 },
		"timestamp 0":         func(b *messagingv1.ContainerMetricsBatch) { b.Containers[0].Samples[0].TimestampUnixNano = 0 },
	} {
		b := valid()
		edit(b)
		if err := shape(b); err == nil {
			t.Errorf("%s: shape accepted it; want malformed_batch", name)
		}
	}
	if err := shape(valid()); err != nil {
		t.Fatalf("the valid batch: %v", err)
	}

	b := valid()
	b.Containers = append(b.Containers, partOf(3, time.Unix(0, ts), 2))
	b.Containers[0].Identity.Name = strings.Repeat("n", 4097)
	b.Containers[2].Samples[1].CpuPercentPeak = proto.Float64(math.NaN())
	b.Containers[2].Samples[0].CpuPercentPeak = proto.Float64(40)
	c := convert("host_a", b)
	// Part 0: cpu, mem, rx, tx (limit and online_cpus are 0) × 2 samples refused; part 2: one NaN peak.
	if c.invalid != 4*2+1 {
		t.Errorf("invalid points = %d; want 9", c.invalid)
	}
	for _, s := range c.series {
		if s.Scope.ContainerID != cid(3) {
			t.Errorf("a series of the refused part was kept: %s %s", s.Scope.ContainerID, s.Name)
		}
		if s.Name == seriesCPUPeak && (len(s.Samples) != 1 || s.Samples[0].Value != 40) {
			t.Errorf("peak series %+v; want only the finite point", s.Samples)
		}
	}
	if c.points != 2*pointsPer+1 || len(c.parts) != 3 || c.parts[0].newestNs != 0 || c.parts[2].newestNs == 0 {
		t.Errorf("points %d, parts %+v; want %d and part 0 not imported", c.points, c.parts, 2*pointsPer+1)
	}
}
