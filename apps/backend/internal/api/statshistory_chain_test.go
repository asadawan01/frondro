package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The chain fixture on statsQuery's grid (window ends 05:00…14:00 on 2026-11-24, rollup to 09:00):
// the path container was created at 11:17, so it owns 12:00–14:00, and its linked predecessor
// olderID, created at 06:30 inside the range, owns 05:00–11:00 (spec L2-M4-B10 D3, D6).
var (
	cPathStart  = time.Date(2026, 11, 24, 11, 17, 0, 0, time.UTC)
	cOlderStart = time.Date(2026, 11, 24, 6, 30, 0, 0, time.UTC)
	cMem        = map[string]float64{containerID: 2e8, olderID: 1e8}
)

type statsChainFixture struct {
	*historyFixture
	store *metricstorefake.Store
	ms    *metricstorefake.State
}

func archived(id string, created, lastArchived time.Time) *messagingv1.ArchiveState_ContainerRecord {
	return historytest.Record(id, historytest.Container("web", "p", "web", 1, false, created.UnixNano()), created.UnixNano()+1, lastArchived.UnixNano(), 0)
}

// newStatsChainFixture: the archive links olderID → containerID at real creation times; the metrics
// state records both; the store answers each member's memory constant at every grid point.
func newStatsChainFixture(t *testing.T) *statsChainFixture {
	t.Helper()
	f := &statsChainFixture{historyFixture: newHistoryFixture(t, 1000, 0), store: metricstorefake.New(), ms: metricstorefake.NewState()}
	f.state.Put("host_01", archived(containerID, cPathStart, cPathStart.Add(time.Hour)), archived(olderID, cOlderStart, cPathStart.Add(-time.Second)))
	f.ms.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: 1, ResolutionMs: 1000, RollupWatermarkUnixNano: sW.UnixNano(),
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: containerID, LastSeenUnixNano: 1}, {ContainerId: olderID, LastSeenUnixNano: 1}}})
	f.store.Range = func(_ metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
		s := metricstore.Series{Scope: q.Scope}
		for i := range 10 {
			s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: sW.Add(time.Duration(i-4) * time.Hour).UnixMilli(), Value: cMem[q.Scope.ContainerID]})
		}
		return []metricstore.Series{s}, nil
	}
	f.deps.MetricsHistory = newMetricsReader(t, f.store, f.ms)
	return f
}

type chainBody struct {
	Segments []struct {
		From, To, Tier, Status string
	} `json:"segments"`
	MemoryBytes struct {
		Avg []*float64 `json:"avg"`
	} `json:"memoryBytes"`
	Containers []struct {
		ContainerID string  `json:"containerId"`
		Name        string  `json:"name"`
		From        *string `json:"from"`
		To          *string `json:"to"`
	} `json:"containers"`
	StartReason *string `json:"startReason"`
	Candidates  []struct {
		ID string `json:"id"`
	} `json:"candidates"`
}

// get serves the stats-history route with query appended to statsQuery; keys are the body's top-level keys.
func (f *statsChainFixture) get(t *testing.T, query string) (int, chainBody, map[string]json.RawMessage, string) {
	t.Helper()
	res, raw := serve(newHandler(f.deps, protectedRoutes(f.deps)), http.MethodGet, statsPath("host_01", containerID, statsQuery+query), "", "", f.cookie)
	var b chainBody
	var keys map[string]json.RawMessage
	_ = json.Unmarshal([]byte(raw), &b)
	_ = json.Unmarshal([]byte(raw), &keys)
	return res.StatusCode, b, keys, raw
}

// scopes is the distinct container ids the store was queried for, in first-call order.
func (f *statsChainFixture) scopes() []string {
	var out []string
	for _, c := range f.store.Calls() {
		if c.Scope.HostID != "host_01" {
			out = append(out, "other host")
		}
		if !slices.Contains(out, c.Scope.ContainerID) {
			out = append(out, c.Scope.ContainerID)
		}
	}
	return out
}

func (f *statsChainFixture) lines() []string {
	var out []string
	for _, l := range logLines(f.logs.String()) {
		s := fmt.Sprint(l["level"], " ", l["msg"])
		if tier, ok := l[keyMetricsTier]; ok {
			s += fmt.Sprint(" ", tier)
		}
		out = append(out, s)
	}
	return out
}

// mems renders memoryBytes.avg as the member each value came from: P (path), O (older), - (null).
func mems(b chainBody) string {
	var sb strings.Builder
	for _, v := range b.MemoryBytes.Avg {
		switch {
		case v == nil:
			sb.WriteByte('-')
		case *v == cMem[containerID]:
			sb.WriteByte('P')
		case *v == cMem[olderID]:
			sb.WriteByte('O')
		default:
			sb.WriteByte('?')
		}
	}
	return sb.String()
}

func noChainKeys(keys map[string]json.RawMessage) bool {
	_, c := keys["containers"]
	_, s := keys["startReason"]
	_, d := keys["candidates"]
	return keys != nil && !c && !s && !d
}

// T12–T14 (AC4, AC1; D3, D4, D6, D10, D11) — the default chain is one grid with containers and the
// stop reason, each query one member's scope; chain=false and a container the archive does not know
// read the path container alone with none of the three keys (and chain=false never reads the archive).
func TestStatsHistoryChain(t *testing.T) {
	f := newStatsChainFixture(t)
	status, b, _, raw := f.get(t, "")
	str := func(p *string) string {
		if p == nil {
			return "null"
		}
		return *p
	}
	var cs []string
	for _, c := range b.Containers {
		cs = append(cs, c.ContainerID[:2]+" "+c.Name+" "+str(c.From)+" "+str(c.To))
	}
	wantCs := []string{containerID[:2] + " web 2026-11-24T11:17:00Z null", olderID[:2] + " web 2026-11-24T06:30:00Z 2026-11-24T11:17:00Z"}
	if status != 200 || !slices.Equal(cs, wantCs) || str(b.StartReason) != "container-start" || b.Candidates != nil || mems(b) != "OOOOOOOPPP" ||
		!slices.Equal(f.scopes(), []string{containerID, olderID}) || len(b.Segments) != 2 {
		t.Errorf("T12 default chain: %d containers %q reason %s values %s scopes %d segments %d\n%s", status, cs, str(b.StartReason), mems(b), len(f.scopes()), len(b.Segments), raw)
	}

	f = newStatsChainFixture(t)
	status, b, keys, raw := f.get(t, "&chain=false")
	if status != 200 || !noChainKeys(keys) || mems(b) != "PPPPPPPPPP" || !slices.Equal(f.scopes(), []string{containerID}) || f.state.Reads() != 0 {
		t.Errorf("T13 chain=false: %d values %s, %d archive reads, scopes %d\n%s", status, mems(b), f.state.Reads(), len(f.scopes()), raw)
	}

	f = newStatsChainFixture(t)
	f.state.Put("host_01", archived(olderID, cOlderStart, cPathStart.Add(-time.Second)))
	status, b, keys, raw = f.get(t, "")
	if status != 200 || !noChainKeys(keys) || mems(b) != "PPPPPPPPPP" || !slices.Equal(f.scopes(), []string{containerID}) || len(f.lines()) != 0 {
		t.Errorf("T14 not archived: %d values %s lines %q\n%s", status, mems(b), f.lines(), raw)
	}
}

// T15–T18 (AC4, AC5; D5, D8, D10, D12; invariant 11) — chain's own validation, the archive's failure
// modes, a busy older member and an ambiguous predecessor.
func TestStatsHistoryChainOutcomes(t *testing.T) {
	f := newStatsChainFixture(t)
	if status, _, _, raw := f.get(t, "&chain=yes"); status != 400 || !strings.Contains(raw, `"invalid_chain"`) || f.state.Reads() != 0 || f.ms.Reads() != 0 {
		t.Errorf("T15 chain=yes: %d %s, %d archive reads, %d metrics reads; want 400 invalid_chain, nothing read", status, raw, f.state.Reads(), f.ms.Reads())
	}

	f = newStatsChainFixture(t)
	f.state.Err = errors.New("direct get: timeout")
	status, _, keys, raw := f.get(t, "")
	if lines := f.lines(); status != 200 || !noChainKeys(keys) || !slices.Equal(lines, []string{"WARN " + msgMetricsChainUnavailable}) {
		t.Errorf("T16a archive unreadable: %d lines %q; want 200 alone and one Warn\n%s", status, lines, raw)
	}

	f = newStatsChainFixture(t)
	f.members.errs[olderID] = errors.New("policy store down")
	status, _, _, raw = f.get(t, "")
	if lines := f.lines(); status != 500 || !strings.Contains(raw, `"internal_error"`) || !slices.Equal(lines, []string{"ERROR " + msgAuthorizationFailed}) ||
		len(f.store.Calls()) != 0 {
		t.Errorf("T16b member authz error: %d %s lines %q, %d store calls; want 500, one Error, no query", status, raw, lines, len(f.store.Calls()))
	}

	f = newStatsChainFixture(t)
	inner := f.store.Range
	f.store.Range = func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
		if tier == metricstore.Raw && q.Scope.ContainerID == olderID {
			return nil, fmt.Errorf("pool: %w", metricstore.ErrBusy)
		}
		return inner(tier, q)
	}
	status, b, _, raw := f.get(t, "")
	var segs []string
	for _, s := range b.Segments {
		segs = append(segs, s.From[11:16]+"-"+s.To[11:16]+" "+s.Tier+" "+s.Status)
	}
	wantSegs := []string{"04:00-09:00 rollup ok", "09:00-11:00 raw unavailable", "11:00-14:00 raw ok"}
	if lines := f.lines(); status != 200 || !slices.Equal(segs, wantSegs) || mems(b) != "OOOOO--PPP" ||
		!slices.Equal(lines, []string{"WARN " + msgMetricsSegmentUnavailable + " raw"}) {
		t.Errorf("T17 older raw busy: %d segments %q values %s lines %q\n%s", status, segs, mems(b), lines, raw)
	}

	f = newStatsChainFixture(t)
	candA, candB := strings.Repeat("a", 64), strings.Repeat("b", 64)
	at := func(h int) time.Time { return time.Date(2026, 11, 24, h, 0, 0, 0, time.UTC) }
	f.state.Put("host_01", archived(containerID, cPathStart, cPathStart.Add(time.Hour)), archived(candA, at(6), at(9)), archived(candB, at(7), at(10)))
	status, b, _, raw = f.get(t, "")
	var cands []string
	for _, c := range b.Candidates {
		cands = append(cands, c.ID[:1])
	}
	if status != 200 || len(b.Containers) != 1 || b.StartReason == nil || *b.StartReason != "ambiguous-predecessor" || !slices.Equal(cands, []string{"b", "a"}) {
		t.Errorf("T18 ambiguous: %d containers %d candidates %q\n%s", status, len(b.Containers), cands, raw)
	}
}
