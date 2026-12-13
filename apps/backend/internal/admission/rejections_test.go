package admission

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

var errSpoof = errors.New("spoofed payload")

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// rejectedLines decodes the "telemetry rejected" lines written so far.
func rejectedLines(t *testing.T, logs *syncBuffer) []map[string]any {
	t.Helper()
	logs.mu.Lock()
	text := logs.b.String()
	logs.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		var m map[string]any
		if line != "" {
			if err := json.Unmarshal([]byte(line), &m); err != nil {
				t.Fatalf("log line %q is not JSON: %v", line, err)
			}
			if m["msg"] == "telemetry rejected" {
				out = append(out, m)
			}
		}
	}
	return out
}

func logsSrc(host string) subjects.Telemetry {
	return subjects.Telemetry{Kind: subjects.KindLogs, HostID: host, ContainerID: strings.Repeat("2", 64)}
}

// T5 — design §6.6 and invariant 9: the first rejection for a host logs at once, a flood within
// the minute folds into the next line's counts, and host_02's flood never silences host_01
// (spec AC1 flood clause, AC4; D11).
func TestRejectionLogIsPerHostPerMinute(t *testing.T) {
	logs := &syncBuffer{}
	t0 := time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	now := t0
	at := func(d time.Duration) { mu.Lock(); now = t0.Add(d); mu.Unlock() }
	r := NewRejections(RejectionsConfig{
		Logger: logging.New(logs, slog.LevelDebug),
		Now:    func() time.Time { mu.Lock(); defer mu.Unlock(); return now },
	})

	var wg sync.WaitGroup
	for range 100 { // the flood arrives from concurrent consumers
		wg.Go(func() { r.Reject(logsSrc("host_02"), ReasonHostMismatch, errSpoof) })
	}
	wg.Wait()
	at(10 * time.Second)
	r.Reject(logsSrc("host_01"), ReasonContainerMismatch, errSpoof)
	at(59 * time.Second)
	r.Reject(logsSrc("host_02"), ReasonHostMismatch, errSpoof)
	if n := len(rejectedLines(t, logs)); n != 2 {
		t.Fatalf("%d lines after a 101-rejection host_02 flood and one host_01 rejection inside the minute, want 2", n)
	}
	at(60 * time.Second)
	r.Reject(logsSrc("host_02"), ReasonHostMismatch, errSpoof)

	lines := rejectedLines(t, logs)
	want := []struct {
		host            string
		reason          Reason
		rejected, total float64
	}{
		{"host_02", ReasonHostMismatch, 1, 1},
		{"host_01", ReasonContainerMismatch, 1, 1},
		{"host_02", ReasonHostMismatch, 101, 102},
	}
	if len(lines) != len(want) {
		t.Fatalf("%d telemetry rejected lines, want %d: %v", len(lines), len(want), lines)
	}
	for i, w := range want {
		l := lines[i]
		if l[logging.KeyHostID] != w.host || l["reason"] != string(w.reason) || l["kind"] != "logs" ||
			l["rejected"] != w.rejected || l["rejected_total"] != w.total || l["level"] != "WARN" {
			t.Errorf("line %d = %v, want host_id %s reason %s rejected %v rejected_total %v", i, l, w.host, w.reason, w.rejected, w.total)
		}
	}
	if got := r.Count("host_02", ReasonHostMismatch); got != 102 {
		t.Errorf("Count(host_02, host_mismatch) = %d, want 102: the limiter throttles lines, never counts", got)
	}
}

// T6 — invariant 5, the one guard B02 builds: beyond the host bound a rejection is counted
// under Unattributed with the host named, and no earlier host's count is evicted (spec AC4; D9).
func TestRejectionsBoundHosts(t *testing.T) {
	logs := &syncBuffer{}
	r := newRejections(RejectionsConfig{Logger: logging.New(logs, slog.LevelDebug)}, 2)
	for _, h := range []string{"host_a", "host_b", "host_c"} {
		r.Reject(logsSrc(h), ReasonHostMismatch, errSpoof)
	}
	r.Reject(subjects.Telemetry{}, ReasonInvalidSubject, errSpoof)
	r.Reject(logsSrc("host_a"), ReasonHostMismatch, errSpoof)

	if got := r.Count("host_c", ReasonHostMismatch); got != 0 {
		t.Errorf("Count(host_c) = %d, want 0: the third host is beyond the bound of 2", got)
	}
	if got := r.Count(Unattributed, ReasonHostMismatch); got != 1 {
		t.Errorf("Count(Unattributed, host_mismatch) = %d, want host_c's 1", got)
	}
	if got := r.Count(Unattributed, ReasonInvalidSubject); got != 1 {
		t.Errorf("Count(Unattributed, invalid_subject) = %d, want 1: a refused subject still lands in the bucket", got)
	}
	if got := r.Count("host_a", ReasonHostMismatch); got != 2 {
		t.Errorf("Count(host_a) = %d, want 2: a held host keeps counting and is never evicted", got)
	}
	var hosts []string
	for _, s := range r.Snapshot() {
		if len(hosts) == 0 || hosts[len(hosts)-1] != s.HostID {
			hosts = append(hosts, s.HostID)
		}
	}
	if strings.Join(hosts, ",") != ",host_a,host_b" {
		t.Errorf("Snapshot hosts %q, want exactly Unattributed, host_a and host_b in order", hosts)
	}
	var named bool
	for _, l := range rejectedLines(t, logs) {
		if l[logging.KeyHostID] == Unattributed && strings.Contains(l["error"].(string), "host_c beyond the 2-host bound") {
			named = true
		}
	}
	if !named {
		t.Errorf("no Unattributed line names host_c and the bound: %v", rejectedLines(t, logs))
	}
}

// T6 (spec L1-M2-X06) — telemetry_rejected_total is driven by Rejections itself: each count lands
// on its final key, so beyond the bound it is host_id="", an unregistered host keeps its own id,
// and the rendered series equal Snapshot row for row (AC4; D2, D3, D8).
func TestRejectionsExportsTotal(t *testing.T) {
	m := metrics.NewBackend()
	r := newRejections(RejectionsConfig{Total: m.TelemetryRejectedTotal}, 2)
	r.Reject(logsSrc("host_a"), ReasonHostMismatch, errSpoof)
	r.Reject(logsSrc("host_a"), ReasonHostMismatch, errSpoof)
	r.Reject(logsSrc("host_b"), ReasonUnregisteredHost, nil)
	r.Reject(logsSrc("host_c"), ReasonHostMismatch, errSpoof) // beyond the bound of 2
	r.Reject(subjects.Telemetry{}, ReasonInvalidSubject, errSpoof)

	var b strings.Builder
	if err := m.Registry.WriteText(&b); err != nil {
		t.Fatalf("WriteText: %v", err)
	}
	var exported, snapshot []string
	for _, line := range strings.Split(b.String(), "\n") {
		if strings.HasPrefix(line, metrics.TelemetryRejectedTotal+"{") {
			exported = append(exported, line)
		}
	}
	for _, row := range r.Snapshot() {
		snapshot = append(snapshot, fmt.Sprintf(`%s{host_id="%s",reason="%s"} %d`,
			metrics.TelemetryRejectedTotal, row.HostID, row.Reason, row.Count))
	}
	want := strings.Join([]string{
		`telemetry_rejected_total{host_id="",reason="host_mismatch"} 1`,
		`telemetry_rejected_total{host_id="",reason="invalid_subject"} 1`,
		`telemetry_rejected_total{host_id="host_a",reason="host_mismatch"} 2`,
		`telemetry_rejected_total{host_id="host_b",reason="unregistered_host"} 1`,
	}, "\n")
	if got, snap := strings.Join(exported, "\n"), strings.Join(snapshot, "\n"); got != want || snap != got {
		t.Errorf("exported series:\n%s\nSnapshot:\n%s\nwant both:\n%s", got, snap, want)
	}
}
