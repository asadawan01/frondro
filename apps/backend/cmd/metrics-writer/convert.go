package main

import (
	"errors"
	"fmt"
	"math"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The series written to the raw tier (L2_SCOPE.md §3.4.8; spec §6.5): counters as stored values,
// never rates; the peaks only when the agent sent them. Nothing else is recorded.
const (
	seriesCPU      = "container_cpu_usage_seconds_total"
	seriesMemory   = "container_memory_working_set_bytes"
	seriesLimit    = "container_spec_memory_limit_bytes"
	seriesRx       = "container_network_receive_bytes_total"
	seriesTx       = "container_network_transmit_bytes_total"
	seriesCPUs     = "container_online_cpus"
	seriesCPUPeak  = "container_cpu_usage_peak_percent"
	seriesMemPeak  = "container_memory_working_set_peak_bytes"
	labelName      = "container_name"
	labelProject   = "compose_project"
	labelService   = "compose_service"
	schemaVersion  = 1
	minResolution  = 1000
	maxResolution  = 60000
	nanosPerMilli  = 1_000_000
	nanosPerSecond = 1e9
)

// part is what the state document takes from one batch part when its item applies (§6.8).
type part struct {
	containerID string
	newestNs    int64 // the part's newest sample, when any of its series is imported; else 0
	removedNs   int64 // its removal marker; 0 when none
}

// refusal names a series Series.Validate refused: ids and the series name only, never a value.
type refusal struct {
	containerID, series string
	err                 error
}

// converted is one batch as the lane imports and applies it.
type converted struct {
	series   []metricstore.Series
	points   int   // the points of series, what samples_written adds at settle
	invalid  int   // points dropped before the import: counted samples_dropped{invalid}
	newestNs int64 // the newest imported sample of the batch; 0 when none
	oldestNs int64 // the oldest sample of a part with an imported series (L2-M1-B03 D8, D19); 0 when none
	parts    []part
	refused  []refusal
}

// shape refuses what metrics.proto's field comments rule out (spec §6.4). The error names indexes,
// never a payload value.
func shape(b *messagingv1.ContainerMetricsBatch) error {
	if v := b.GetSchemaVersion(); v != schemaVersion {
		return fmt.Errorf("schema_version %d is not %d", v, schemaVersion)
	}
	if r := b.GetResolutionMs(); r < minResolution || r > maxResolution {
		return fmt.Errorf("resolution_ms %d is outside %d..%d", r, minResolution, maxResolution)
	}
	seen := make(map[string]bool, len(b.GetContainers()))
	for i, c := range b.GetContainers() {
		id := c.GetContainerId()
		switch {
		case !fullContainerID(id):
			return fmt.Errorf("part %d: container_id is not 64 lowercase hex", i)
		case seen[id]:
			return fmt.Errorf("part %d repeats a container_id", i)
		case c.GetIdentity() == nil:
			return fmt.Errorf("part %d has no identity", i)
		case c.GetRemovedUnixNano() < 0:
			return fmt.Errorf("part %d: removed_unix_nano is negative", i)
		case len(c.GetSamples()) == 0 && c.GetRemovedUnixNano() == 0:
			return fmt.Errorf("part %d has neither samples nor a removal marker", i)
		}
		seen[id] = true
		var prev int64
		for j, s := range c.GetSamples() {
			t := s.GetTimestampUnixNano()
			if t <= prev {
				return fmt.Errorf("part %d sample %d: timestamps must be positive and strictly increasing", i, j)
			}
			prev = t
		}
	}
	return nil
}

// convert turns a shape-valid batch into its §6.5 series under the verified subject host. A
// series Series.Validate refuses is removed before the import and its points counted invalid, as
// is a non-finite peak point; the rest of the batch imports (D23). A marker-only part yields no
// series (A01 H1).
func convert(host string, b *messagingv1.ContainerMetricsBatch) converted {
	var c converted
	for _, p := range b.GetContainers() {
		pi := part{containerID: p.GetContainerId(), removedNs: p.GetRemovedUnixNano()}
		ss := p.GetSamples()
		if len(ss) == 0 {
			c.parts = append(c.parts, pi)
			continue
		}
		labels := map[string]string{}
		id := p.GetIdentity()
		for k, v := range map[string]string{labelName: id.GetName(), labelProject: id.GetComposeProject(), labelService: id.GetComposeService()} {
			if v != "" {
				labels[k] = v
			}
		}
		if len(labels) == 0 {
			labels = nil
		}
		var cpu, mem, limit, rx, tx, cpus, cpuPeak, memPeak []metricstore.Sample
		for _, s := range ss {
			ms := s.GetTimestampUnixNano() / nanosPerMilli
			cpu = append(cpu, metricstore.Sample{UnixMilli: ms, Value: float64(s.GetCpuUsageNanosecondsTotal()) / nanosPerSecond})
			mem = append(mem, metricstore.Sample{UnixMilli: ms, Value: float64(s.GetMemoryUsedBytes())})
			if v := s.GetMemoryLimitBytes(); v != 0 {
				limit = append(limit, metricstore.Sample{UnixMilli: ms, Value: float64(v)})
			}
			rx = append(rx, metricstore.Sample{UnixMilli: ms, Value: float64(s.GetNetworkRxBytesTotal())})
			tx = append(tx, metricstore.Sample{UnixMilli: ms, Value: float64(s.GetNetworkTxBytesTotal())})
			if v := s.GetOnlineCpus(); v != 0 {
				cpus = append(cpus, metricstore.Sample{UnixMilli: ms, Value: float64(v)})
			}
			if s.CpuPercentPeak != nil {
				if v := s.GetCpuPercentPeak(); math.IsNaN(v) || math.IsInf(v, 0) {
					c.invalid++
					c.refused = append(c.refused, refusal{pi.containerID, seriesCPUPeak, errors.New("a non-finite cpu_percent_peak")})
				} else {
					cpuPeak = append(cpuPeak, metricstore.Sample{UnixMilli: ms, Value: v})
				}
			}
			if s.MemoryUsedBytesPeak != nil {
				memPeak = append(memPeak, metricstore.Sample{UnixMilli: ms, Value: float64(s.GetMemoryUsedBytesPeak())})
			}
		}
		scope := metricstore.Scope{HostID: host, ContainerID: pi.containerID}
		imported := false
		for _, sr := range []metricstore.Series{
			{Name: seriesCPU, Samples: cpu}, {Name: seriesMemory, Samples: mem}, {Name: seriesLimit, Samples: limit},
			{Name: seriesRx, Samples: rx}, {Name: seriesTx, Samples: tx}, {Name: seriesCPUs, Samples: cpus},
			{Name: seriesCPUPeak, Samples: cpuPeak}, {Name: seriesMemPeak, Samples: memPeak},
		} {
			if len(sr.Samples) == 0 {
				continue
			}
			sr.Scope, sr.Labels = scope, labels
			if err := sr.Validate(); err != nil {
				c.invalid += len(sr.Samples)
				c.refused = append(c.refused, refusal{pi.containerID, sr.Name, err})
				continue
			}
			c.series = append(c.series, sr)
			c.points += len(sr.Samples)
			imported = true
		}
		if imported {
			pi.newestNs = ss[len(ss)-1].GetTimestampUnixNano()
			c.newestNs = max(c.newestNs, pi.newestNs)
			if o := ss[0].GetTimestampUnixNano(); c.oldestNs == 0 || o < c.oldestNs {
				c.oldestNs = o
			}
		}
		c.parts = append(c.parts, pi)
	}
	return c
}

func fullContainerID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if (id[i] < '0' || id[i] > '9') && (id[i] < 'a' || id[i] > 'f') {
			return false
		}
	}
	return true
}
