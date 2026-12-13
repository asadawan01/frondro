package mcp

import (
	"context"
	"math"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

type statsIn struct {
	Container      string `json:"container" jsonschema:"a container name, full id, or id prefix of at least 12 hex characters"`
	Host           string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
	IncludeSamples bool   `json:"include_samples,omitempty" jsonschema:"also return up to 60 evenly spaced samples"`
}

// notSampledNote is the fixed answer for an empty window: the wire cannot say which reason
// applies, so it names them all (D4).
const notSampledNote = "not sampled: the agent holds no stats window for this container. It samples running " +
	"containers, up to its configured cap, and keeps about 5 minutes; a stopped, just-started or over-the-cap " +
	"container, or a host with the window turned off, has none. Its recorded history, older than about 5 " +
	"minutes, is read with get_container_stats_history."

type metricSummary struct {
	Latest float64 `json:"latest"` // the newest sample that carries the metric
	Min    float64 `json:"min"`
	Avg    float64 `json:"avg"` // the arithmetic mean over the samples that carry it
	Max    float64 `json:"max"`
}

type sampleView struct {
	Timestamp               string   `json:"timestamp"`  // UTC RFC3339Nano
	CPUPercent              *float64 `json:"cpuPercent"` // null: not derivable or not finite
	MemoryUsedBytes         uint64   `json:"memoryUsedBytes"`
	MemoryPercent           *float64 `json:"memoryPercent"` // null when memory_limit_bytes is 0
	NetworkRxBytesPerSecond *float64 `json:"networkRxBytesPerSecond"`
	NetworkTxBytesPerSecond *float64 `json:"networkTxBytesPerSecond"`
}

// statsOut is get_container_stats' result (§6.8). At most 60 fixed-width samples keep it far
// under maxReplyBytes by construction.
type statsOut struct {
	HostID                  string           `json:"hostId"`
	ContainerID             string           `json:"containerId"`
	ContainerName           string           `json:"containerName"`
	Sampled                 bool             `json:"sampled"`
	Note                    string           `json:"note,omitempty"`  // set only when not sampled
	First                   string           `json:"first,omitempty"` // the oldest sample's time
	Last                    string           `json:"last,omitempty"`  // the newest sample's time
	SampleCount             int              `json:"sampleCount"`
	Truncated               bool             `json:"truncated"`        // the agent dropped the oldest samples
	MemoryLimitBytes        uint64           `json:"memoryLimitBytes"` // the newest sample's; 0 when none
	CPUPercent              *metricSummary   `json:"cpuPercent"`       // null when no sample carries it
	MemoryUsedBytes         *metricSummary   `json:"memoryUsedBytes"`
	MemoryPercent           *metricSummary   `json:"memoryPercent"`
	NetworkRxBytesPerSecond *metricSummary   `json:"networkRxBytesPerSecond"`
	NetworkTxBytesPerSecond *metricSummary   `json:"networkTxBytesPerSecond"`
	Samples                 []sampleView     `json:"samples,omitempty"` // include_samples only; ≤ 60, oldest first
	Unsearched              []unsearchedHost `json:"unsearched"`
}

// metric accumulates one metric over the samples that carry a finite value of it (D5, §7 F17).
type metric struct {
	n                   int
	latest, lo, hi, avg float64
}

func (m *metric) add(v *float64) {
	if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
		return
	}
	x := *v
	m.n++
	if m.n == 1 {
		m.lo, m.hi = x, x
	}
	m.latest, m.lo, m.hi = x, min(m.lo, x), max(m.hi, x)
	m.avg += (x - m.avg) / float64(m.n) // the running mean, which cannot overflow as a sum can
}

func (m *metric) summary() *metricSummary {
	if m.n == 0 {
		return nil
	}
	return &metricSummary{Latest: m.latest, Min: m.lo, Avg: m.avg, Max: m.hi}
}

// finite is v when it is present and finite, else nil: a sample's null.
func finite(v *float64) *float64 {
	if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
		return nil
	}
	return v
}

// memoryPercent is proto field 12, which counts only when there is a limit (D5).
func memoryPercent(s *messagingv1.ContainerStats) *float64 {
	if s.GetMemoryLimitBytes() == 0 {
		return nil
	}
	p := s.GetMemoryPercent()
	return &p
}

func stamp(unixNano int64) string { return time.Unix(0, unixNano).UTC().Format(time.RFC3339Nano) }

// summarise is the window's summary, oldest first, with up to maxSamplesOut samples when asked.
// The optional rates are read through the struct pointers, never the getters, which answer 0
// for an absent rate (§7 G2).
func summarise(samples []*messagingv1.ContainerStats, includeSamples bool) statsOut {
	if len(samples) == 0 {
		return statsOut{Note: notSampledNote}
	}
	var cpu, used, mem, rx, tx metric
	for _, s := range samples {
		u := float64(s.GetMemoryUsedBytes())
		cpu.add(s.CpuPercent)
		used.add(&u)
		mem.add(memoryPercent(s))
		rx.add(s.NetworkRxBytesPerSecond)
		tx.add(s.NetworkTxBytesPerSecond)
	}
	newest := samples[len(samples)-1]
	out := statsOut{Sampled: true, First: stamp(samples[0].GetTimestampUnixNano()), Last: stamp(newest.GetTimestampUnixNano()),
		SampleCount: len(samples), MemoryLimitBytes: newest.GetMemoryLimitBytes(),
		CPUPercent: cpu.summary(), MemoryUsedBytes: used.summary(), MemoryPercent: mem.summary(),
		NetworkRxBytesPerSecond: rx.summary(), NetworkTxBytesPerSecond: tx.summary()}
	if includeSamples {
		for _, i := range pickSamples(len(samples)) {
			s := samples[i]
			out.Samples = append(out.Samples, sampleView{Timestamp: stamp(s.GetTimestampUnixNano()),
				CPUPercent: finite(s.CpuPercent), MemoryUsedBytes: s.GetMemoryUsedBytes(), MemoryPercent: finite(memoryPercent(s)),
				NetworkRxBytesPerSecond: finite(s.NetworkRxBytesPerSecond), NetworkTxBytesPerSecond: finite(s.NetworkTxBytesPerSecond)})
		}
	}
	return out
}

// pickSamples is every index when n ≤ maxSamplesOut, else maxSamplesOut evenly spaced ones,
// k*(n-1)/(maxSamplesOut-1), which include the first and the last and strictly increase.
func pickSamples(n int) []int {
	out := make([]int, 0, min(n, maxSamplesOut))
	if n <= maxSamplesOut {
		for i := range n {
			out = append(out, i)
		}
		return out
	}
	for k := range maxSamplesOut {
		out = append(out, k*(n-1)/(maxSamplesOut-1))
	}
	return out
}

// getContainerStats resolves the container, takes a window slot and summarises the window. An
// empty window is a success with sampled false, not an error (D4).
func (s *server) getContainerStats(ctx context.Context, user auth.User, rec *callRecord, in statsIn) (any, bool, error) {
	m, unsearched, err := s.resolveContainer(ctx, user, rec, in.Container, in.Host, false)
	if err != nil {
		return nil, false, err
	}
	id := m.c.GetContainerId()
	resp, err := readAgent(ctx, s, m.host.ID, kindWindow, func() (*messagingv1.GetStatsWindowResponse, error) {
		return s.requests.StatsWindow(ctx, m.host.ID, id)
	})
	if err != nil {
		return nil, false, err
	}
	out := summarise(resp.GetSamples(), in.IncludeSamples)
	out.HostID, out.ContainerID, out.ContainerName = m.host.ID, id, m.c.GetName()
	out.Truncated, out.Unsearched = resp.GetTruncated(), unsearched
	return out, len(unsearched) > 0, nil
}
