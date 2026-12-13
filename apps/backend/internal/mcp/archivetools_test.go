package mcp

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The archive-only tools (spec L1-M9-B27 §10 T8–T10).

// T8 (AC4) — the histogram over C1 ← C0: the total spans both members, chain false counts C0 only,
// since and until narrow it inclusively, and 200 zero-filled buckets fit with a finite step.
func TestLogHistogram(t *testing.T) {
	c0, c1 := hexID("90", '0'), hexID("91", '1')
	base, sec := t0.UnixNano(), int64(time.Second)
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		for i := range 6 {
			word := "miss"
			if i%2 == 0 {
				word = "hit"
			}
			f.reader.Add(c1, row(base+(1+int64(i))*sec, i, "C1 "+word))
			f.reader.Add(c0, row(base+(20+int64(i))*sec, i, "C0 "+word))
		}
		f.state.Put("h1", archived(c1, "web", base, base+sec, base+6*sec, base+10*sec),
			archived(c0, "web", base+15*sec, base+20*sec, base+25*sec, 0))
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(c0, "web", running, "")}
	})
	hist := func(args map[string]any) histogramOut {
		t.Helper()
		args["container"] = "web"
		var out histogramOut
		f.capped(t, "get_log_histogram", args).ok(t, fmt.Sprint(args), &out)
		return out
	}
	for _, r := range []struct {
		args  map[string]any
		total uint64
	}{
		{map[string]any{"query": "HIT"}, 6},
		{map[string]any{"query": "hit", "chain": false}, 3},
		{map[string]any{"query": "hit", "since": stamp(base + 20*sec), "until": stamp(base + 22*sec)}, 2},
	} {
		if out := hist(r.args); out.Total != r.total || out.ArchiveHorizon == nil {
			t.Errorf("%v: total %d, horizon %v; want %d and the horizon", r.args, out.Total, out.ArchiveHorizon, r.total)
		}
	}
	out := hist(map[string]any{"buckets": 200})
	var sum uint64
	for _, b := range out.Buckets {
		sum += b.Stdout + b.Stderr
	}
	if len(out.Buckets) != 200 || sum != 12 || out.Total != 12 || out.StepSeconds <= 0 || out.From != stamp(base+sec) {
		t.Errorf("200 buckets: %d buckets summing %d, total %d, step %v, from %s; want 200 summing 12, a positive step, from C1's first line",
			len(out.Buckets), sum, out.Total, out.StepSeconds, out.From)
	}
}

// searchLogsOf decodes a search_logs reply and its blocks' container ids.
func searchLogsOf(t *testing.T, f *toolFixture, args map[string]any) (searchLogsOut, []string) {
	t.Helper()
	var out searchLogsOut
	f.capped(t, "search_logs", args).ok(t, fmt.Sprint(args), &out)
	var ids []string
	for _, c := range out.Containers {
		ids = append(ids, c.ContainerID)
	}
	return out, ids
}

// T9 (AC4) — search_logs picks archived records by host set, name, compose service and
// include_removed, newest last archived line first, each block with its host, metadata, cursored
// matches and its own olderCursor; a denied record never appears; past 25 is counted; and no
// read follows a chain.
func TestSearchLogsSelection(t *testing.T) {
	w0, w1, a1, k1 := hexID("70", '0'), hexID("71", '1'), hexID("72", '2'), hexID("73", '3')
	base := t0.UnixNano()
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		for i, id := range []string{w0, a1, w1, k1} {
			at := base + int64(i)*10
			f.reader.Add(id, row(at+1, 0, "boom one"), row(at+2, 1, "boom two"), row(at+3, 2, "quiet"))
		}
		f.state.Put("h1", archived(w0, "web", base, base+1, base+3, base+5),
			historytest.Record(a1, historytest.Container("api-1", "p", "api", 1, false, base+10), base+11, base+13, 0),
			archived(w1, "web", base+20, base+21, base+23, 0)) // w0 links as w1's predecessor
		f.state.Put("h2", archived(k1, "worker", base+30, base+31, base+33, 0))
	})
	out, ids := searchLogsOf(t, f, map[string]any{"query": "boom", "limit": 3})
	if !slices.Equal(ids, []string{k1, w1, a1}) || out.ContainersSearched != 3 {
		t.Fatalf("default: blocks %v, searched %d; want the live records k1, w1, a1, newest first", ids, out.ContainersSearched)
	}
	for _, c := range out.Containers {
		if c.HostID == "" || c.Name == "" || c.LastArchivedAt == nil || len(c.Matches) != 1 || c.Matches[0].Cursor == "" || c.OlderCursor == nil {
			t.Errorf("block %+v; want its host, metadata, one cursored match and an olderCursor", c)
		}
	}
	if out.Containers[0].HostID != "h2" || out.Containers[1].HostID != "h1" {
		t.Errorf("hosts %s, %s; want h2 then h1", out.Containers[0].HostID, out.Containers[1].HostID)
	}
	f.reader.Calls()
	searchLogsOf(t, f, map[string]any{"query": "boom"})
	for _, c := range f.reader.Calls() {
		if c.ContainerID == w0 {
			t.Errorf("a Reader call for w0, w1's predecessor: search_logs followed a chain")
		}
	}
	for _, r := range []struct {
		args map[string]any
		want []string
	}{
		{map[string]any{"query": "boom", "include_removed": true}, []string{k1, w1, a1, w0}},
		{map[string]any{"query": "boom", "name": "/web"}, []string{w1}},
		{map[string]any{"query": "boom", "compose_service": "api"}, []string{a1}},
	} {
		if _, ids := searchLogsOf(t, f, r.args); !slices.Equal(ids, r.want) {
			t.Errorf("%v: blocks %v; want %v", r.args, ids, r.want)
		}
	}
	f.authz.mu.Lock()
	f.authz.deny[a1] = true
	f.authz.mu.Unlock()
	if out, ids := searchLogsOf(t, f, map[string]any{"query": "boom"}); slices.Contains(ids, a1) || out.ContainersSearched != 2 {
		t.Errorf("a1 denied: blocks %v, searched %d; want a1 nowhere", ids, out.ContainersSearched)
	}

	f = newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		var recs []*messagingv1.ArchiveState_ContainerRecord
		for i := range 30 {
			id := hexID(fmt.Sprintf("6%02d", i), '6')
			f.reader.Add(id, row(base+int64(i)*10+1, 0, "boom"))
			recs = append(recs, archived(id, fmt.Sprintf("svc%02d", i), base+int64(i)*10, base+int64(i)*10+1, base+int64(i)*10+1, 0))
		}
		f.state.Put("h1", recs...)
		f.state.Put("h2", archived(hexID("ff", 'f'), "other", base, base, base, 0))
	})
	if out, _ := searchLogsOf(t, f, map[string]any{"query": "boom", "host": "h1"}); out.ContainersSearched+out.ContainersNotSearched != 30 || out.ContainersSearched > maxSearchContainers {
		t.Errorf("30 records: searched %d, not searched %d; want 30 in all, at most %d searched", out.ContainersSearched, out.ContainersNotSearched, maxSearchContainers)
	}
}

// T10 (AC4; invariant 9) — h2's state read fails while h1 answers: h1's blocks come back, h2 is
// unsearched with archive_unavailable, partial. A store failure on the second container ends the
// walk with the first block kept and the rest counted, partial.
func TestSearchLogsFailingHost(t *testing.T) {
	r1, r2, r3 := hexID("51", '1'), hexID("52", '2'), hexID("53", '3')
	base := t0.UnixNano()
	var failSecond atomic.Bool
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		for i, id := range []string{r3, r2, r1} {
			at := base + int64(i)*10
			f.reader.Add(id, row(at+1, 0, "boom a"), row(at+2, 1, "boom b"))
		}
		f.state.Put("h1", archived(r3, "c3", base, base+1, base+2, 0), archived(r2, "c2", base+10, base+11, base+12, 0),
			archived(r1, "c1", base+20, base+21, base+22, 0))
		f.stateErr["h2"] = fmt.Errorf("%w: timeout", history.ErrStateUnavailable)
		f.reader.Hook = func(_ context.Context, c historytest.Call) error {
			if failSecond.Load() && c.ContainerID == r2 {
				return fmt.Errorf("%w: 502", logstore.ErrUnavailable)
			}
			return nil
		}
	})
	out, ids := searchLogsOf(t, f, map[string]any{"query": "boom"})
	if !slices.Equal(ids, []string{r1, r2, r3}) || !slices.Equal(out.Unsearched, []unsearchedHost{{HostID: "h2", Status: "unknown", Error: codeArchiveUnavailable}}) {
		t.Errorf("h2 down: blocks %v, unsearched %+v; want h1's three and h2 archive_unavailable", ids, out.Unsearched)
	}
	failSecond.Store(true)
	out, ids = searchLogsOf(t, f, map[string]any{"query": "boom", "host": "h1"})
	if !slices.Equal(ids, []string{r1}) || out.ContainersSearched != 1 || out.ContainersNotSearched != 2 || !strings.Contains(fmt.Sprint(out.Containers[0].Matches), "boom") {
		t.Errorf("store fails on r2: blocks %v, searched %d, not searched %d; want r1's block, 1, 2", ids, out.ContainersSearched, out.ContainersNotSearched)
	}
	if recs := f.logs.toolCalls(t); len(recs) != 2 || recs[0]["outcome"] != outcomePartial || recs[1]["outcome"] != outcomePartial {
		t.Errorf("log records %v; want both calls partial", recs)
	}
}
