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

// The archive-backed log tools against historytest's Reader and State (spec L1-M9-B27 §10 T2–T7).

const ms = int64(time.Millisecond)

// archived is a compose-identity record (project p, service = name, number 1), so same-name records
// on a host form one chain under history's linking rules.
func archived(id, name string, created, first, last, removed int64) *messagingv1.ArchiveState_ContainerRecord {
	return historytest.Record(id, historytest.Container(name, "p", name, 1, false, created), first, last, removed)
}

func row(ns int64, ord int, msg string) logstore.Entry {
	o := uint32(ord) //nolint:gosec // G115: fixture ordinals are small and non-negative
	return logstore.Entry{Key: logstore.Key{TimeUnixNano: ns, Stream: "stdout", Ord: logstore.OrdOf(o, 0)}, Message: msg}
}

// capped is call with every reply held to the cap as the SDK measures it (D-136).
func (f *toolFixture) capped(t *testing.T, tool string, args map[string]any) callResult {
	t.Helper()
	res := f.call(t, tool, args)
	if len(res.structured) > maxReplyBytes {
		t.Errorf("%s %v: structuredContent is %d bytes; want ≤ %d", tool, args, len(res.structured), maxReplyBytes)
	}
	return res
}

// T2 (card test 1; AC1, AC2, AC3) — C1 (removed, 1,500 rows) ← C0 (2,000 rows) under a binding cap:
// the default call reads the tail and hands back the seam; before to null visits every row once
// (the seam's line twice) with one divider, ending at container-start; after from C1's start
// visits every row once in order; Limit stays ≤ 1,000, the caller is the token's owner, and no
// archive read touches the agent.
func TestArchivePaging(t *testing.T) {
	c0, c1 := hexID("c0", '0'), hexID("c1", '1')
	base := t0.UnixNano()
	c1At, c0At := base+int64(time.Second), base+int64(10*time.Second)
	msg := func(m, i int) string { return fmt.Sprintf("C%d row %04d ", m, i) + strings.Repeat("x", 380) }
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		var r1, r0 []logstore.Entry
		tail := &messagingv1.TailLogsResponse{}
		for i := range 2000 {
			if i < 1500 {
				r1 = append(r1, row(c1At+int64(i)*ms, i, msg(1, i)))
			}
			r0 = append(r0, row(c0At+int64(i)*ms, i, msg(0, i)))
			if i >= 1700 {
				tail.Entries = append(tail.Entries, &messagingv1.TailEntry{TimestampUnixNano: c0At + int64(i)*ms, Stream: streamOut, Data: []byte(msg(0, i))})
			}
		}
		f.reader.Add(c1, r1...)
		f.reader.Add(c0, r0...)
		f.state.Put("h1", archived(c1, "web", base, c1At, c1At+1499*ms, c1At+2000*ms),
			archived(c0, "web", base+int64(5*time.Second), c0At, c0At+1999*ms, 0))
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(c0, "web", running, "img")}
		f.agent.tails["h1"] = tail
	})

	var def logsOut
	f.capped(t, "get_container_logs", map[string]any{"container": "web"}).ok(t, "default", &def)
	if def.Source != sourceTail || def.Archive != archiveArchived || def.OlderCursor == nil || def.NewerCursor != nil ||
		def.ArchiveHorizon == nil || len(def.Lines) != 100 || len(f.reader.Calls()) != 0 {
		t.Fatalf("default: source %q archive %q older %v newer %v horizon %v, %d lines; want the tail's 100, archived, a seam, no Reader call",
			def.Source, def.Archive, def.OlderCursor, def.NewerCursor, def.ArchiveHorizon, len(def.Lines))
	}
	var calls []historytest.Call
	seen := map[string]int{}
	for _, l := range def.Lines {
		seen[l.Message]++
	}
	follow := func(what, dir, cur string, each func(lineView)) logsOut {
		t.Helper()
		var out logsOut
		for range 100 {
			out = logsOut{}
			f.capped(t, "get_container_logs", map[string]any{"container": "web", dir: cur, "lines": 1000}).ok(t, what, &out)
			calls = append(calls, f.reader.Calls()...)
			if out.Source != sourceArchive || out.Omitted == 0 && len(out.Lines) > 200 {
				t.Fatalf("%s: source %q, %d lines, omitted %d; want the archive under a binding cap", what, out.Source, len(out.Lines), out.Omitted)
			}
			for _, l := range out.Lines {
				each(l)
			}
			next := out.OlderCursor
			if dir == "after" {
				next = out.NewerCursor
			}
			if next == nil {
				return out
			}
			cur = *next
		}
		t.Fatalf("%s: no end after 100 pages", what)
		return out
	}
	dividers := 0
	divider := func(l lineView) {
		if dividers++; l.ContainerID != c1 || !strings.Contains(l.Message, c1[:12]) {
			t.Errorf("divider %+v; want C1's full id and its short id named", l)
		}
	}
	last := follow("older", "before", *def.OlderCursor, func(l lineView) {
		if l.Kind == kindDivider {
			divider(l)
		} else {
			seen[l.Message]++
		}
	})
	twins := 0
	for m, n := range seen {
		if n == 2 && m == msg(0, 1900) {
			twins++
		} else if n != 1 {
			t.Errorf("%.12q seen %d times", m, n)
		}
	}
	if len(seen) != 3500 || twins != 1 || dividers != 1 || last.StartReason != string(history.ReasonContainerStart) {
		t.Errorf("older walk: %d distinct rows, %d seam twins, %d dividers, ends %q; want 3500, the seam line twice, 1, container-start",
			len(seen), twins, dividers, last.StartReason)
	}

	var asc []string
	dividers = 0
	start := logstore.Cursor{Key: logstore.Key{Stream: "stderr"}, ContainerID: c1}.Encode()
	follow("newer", "after", start, func(l lineView) {
		if l.Kind == kindDivider {
			divider(l)
		} else {
			asc = append(asc, l.Message)
		}
	})
	want := make([]string, 0, 3500)
	for i := range 1500 {
		want = append(want, msg(1, i))
	}
	for i := range 2000 {
		want = append(want, msg(0, i))
	}
	if !slices.Equal(asc, want) || dividers != 1 {
		t.Errorf("newer walk: %d rows, equal in order %v, %d dividers; want all 3500 once in order and 1 divider", len(asc), slices.Equal(asc, want), dividers)
	}

	f.capped(t, "get_container_logs", map[string]any{"container": "web", "before": *def.OlderCursor, "lines": 5000}).ok(t, "lines 5000", &logsOut{})
	calls = append(calls, f.reader.Calls()...)
	for _, c := range calls {
		if c.Page.Limit > maxPageLimit || c.Caller != "admin" {
			t.Fatalf("Reader call %+v; want Limit ≤ %d and the token owner admin as Caller", c, maxPageLimit)
		}
	}
	if got := f.agent.fetched(); len(got) != 1 {
		t.Errorf("TailLogs calls %v; want only the default call's", got)
	}
}

// T3 (card test 2; AC1, AC2, AC4) — a match 5,800 rows from the newest, outside the tail's 5,000:
// the search finds it with a cursor and a total over the store's own filter; its context is 7
// lines around it, and at 200 a side it stays within the cap around the anchor with edge cursors.
func TestArchiveOldMatchAndContext(t *testing.T) {
	c0 := hexID("d0", '0')
	base := t0.UnixNano()
	filler := strings.Repeat("y", 1500)
	msg := func(i int) string {
		if i == 199 {
			return fmt.Sprintf("row %04d needle ", i) + filler
		}
		return fmt.Sprintf("row %04d ", i) + filler
	}
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		rows := make([]logstore.Entry, 0, 6000)
		tail := &messagingv1.TailLogsResponse{}
		for i := range 6000 {
			rows = append(rows, row(base+int64(i)*ms, i, msg(i)))
			if i >= 1000 {
				tail.Entries = append(tail.Entries, &messagingv1.TailEntry{TimestampUnixNano: base + int64(i)*ms, Stream: streamOut, Data: []byte(msg(i))})
			}
		}
		f.reader.Add(c0, rows...)
		f.state.Put("h1", archived(c0, "web", base-1, base, base+5999*ms, 0))
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(c0, "web", running, "img")}
		f.agent.tails["h1"] = tail
	})
	var s searchOut
	f.capped(t, "search_container_logs", map[string]any{"container": "web", "query": "needle"}).ok(t, "search", &s)
	if len(s.Matches) != 1 || !strings.HasPrefix(s.Matches[0].Message, "row 0199 needle") || s.Matches[0].Cursor == "" ||
		s.TotalMatches == nil || *s.TotalMatches != 1 || s.Source != sourceArchive {
		t.Fatalf("search: %d matches, total %v, source %q; want row 0199 with a cursor, totalMatches 1, the archive", len(s.Matches), s.TotalMatches, s.Source)
	}
	queried := false
	for _, c := range f.reader.Calls() {
		if q := c.Page.Filter.Q; q == "needle" {
			queried = true
		} else if q != "" {
			t.Errorf("Reader call with Filter.Q %q", q)
		}
	}
	if !queried {
		t.Error("no Reader call carried the query in Filter.Q")
	}

	var c3 contextOut
	f.capped(t, "get_log_context", map[string]any{"container": "web", "cursor": s.Matches[0].Cursor, "lines_before": 3, "lines_after": 3}).ok(t, "context 3", &c3)
	if len(c3.Lines) != 7 || c3.Anchor != 3 || !strings.HasPrefix(c3.Lines[0].Message, "row 0196 ") || !strings.HasPrefix(c3.Lines[3].Message, "row 0199 needle") {
		t.Errorf("context 3/3: %d lines, anchor %d; want rows 196–202 with the match at 3", len(c3.Lines), c3.Anchor)
	}
	var wide contextOut
	f.capped(t, "get_log_context", map[string]any{"container": "web", "cursor": s.Matches[0].Cursor, "lines_before": 200, "lines_after": 200}).ok(t, "context 200", &wide)
	a, n := wide.Anchor, len(wide.Lines)
	if a < 0 || a >= n || !strings.HasPrefix(wide.Lines[a].Message, "row 0199 needle") || wide.Omitted == 0 || n+wide.Omitted != 199+201 ||
		wide.OlderCursor == nil || wide.NewerCursor == nil {
		t.Fatalf("context 200/200: %d lines, anchor %d, omitted %d; want the match kept, the rest of the 400 read counted, both cursors", n, a, wide.Omitted)
	}
	older, err1 := logstore.DecodeCursor(*wide.OlderCursor)
	newer, err2 := logstore.DecodeCursor(*wide.NewerCursor)
	if err1 != nil || err2 != nil || stamp(older.TimeUnixNano) != wide.Lines[0].Timestamp || stamp(newer.TimeUnixNano) != wide.Lines[n-1].Timestamp {
		t.Errorf("edge cursors at %v and %v; want the kept edges %s and %s", older.Key, newer.Key, wide.Lines[0].Timestamp, wide.Lines[n-1].Timestamp)
	}
	res := f.capped(t, "search_container_logs", map[string]any{"container": "web", "query": "needle", "before": s.Matches[0].Cursor})
	if res.isError || strings.Contains(string(res.structured), "totalMatches") {
		t.Errorf("second page: %s; want a page with no totalMatches", res.raw)
	}
}

// T4 (card test 3; AC3) — not archived, as no record and as History nil: the two log tools read
// the tail exactly as B19 does and say not_archived; a call needing the archive, and the three
// archive-only tools, answer archive_disabled, with no registry call when History is nil.
func TestArchiveNotArchived(t *testing.T) {
	webID := hexID("e0", '0')
	cur := logstore.Cursor{Key: logstore.Key{TimeUnixNano: t0.UnixNano(), Stream: "stdout"}}.Encode()
	for _, archive := range []bool{true, false} {
		f := newToolServer(t, func(f *toolFixture) {
			if archive {
				withArchive(t, f)
			}
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, "")}
			f.agent.tails["h1"] = &messagingv1.TailLogsResponse{Entries: []*messagingv1.TailEntry{
				entry(1, streamOut, "tail line one"), entry(2, streamOut, "tail line two")}}
		})
		for _, args := range []map[string]any{{"container": "web"}, {"container": "web", "until": stamp(t0.UnixNano() + 10)}} {
			var out logsOut
			f.capped(t, "get_container_logs", args).ok(t, fmt.Sprint(args), &out)
			if out.Source != sourceTail || out.Archive != archiveNotArchived || out.OlderCursor != nil || out.NewerCursor != nil ||
				fmt.Sprint(messages(out.Lines)) != "[tail line one tail line two]" {
				t.Errorf("archive %v %v: %+v; want the tail's two lines, not_archived, null cursors", archive, args, out)
			}
		}
		var s searchOut
		f.capped(t, "search_container_logs", map[string]any{"container": "web", "query": "TWO"}).ok(t, "search", &s)
		if s.Source != sourceTail || s.Archive != archiveNotArchived || fmt.Sprint(messages(s.Matches)) != "[tail line two]" {
			t.Errorf("archive %v search: %+v; want the tail's match, not_archived", archive, s)
		}
		f.reg.mu.Lock()
		f.reg.calls = 0
		f.reg.mu.Unlock()
		for _, c := range []struct {
			tool string
			args map[string]any
		}{
			{"get_container_logs", map[string]any{"container": "web", "before": cur}},
			{"get_container_logs", map[string]any{"container": "web", "since": stamp(t0.UnixNano())}},
			{"get_log_context", map[string]any{"container": "web", "cursor": cur}},
			{"get_log_histogram", map[string]any{"container": "web"}},
			{"search_logs", map[string]any{"query": "x"}},
		} {
			f.call(t, c.tool, c.args).refused(t, fmt.Sprintf("archive %v %s %v", archive, c.tool, c.args), codeArchiveDisabled)
		}
		f.reg.mu.Lock()
		if !archive && f.reg.calls != 0 {
			t.Errorf("History nil: %d registry calls for calls needing the archive; want none", f.reg.calls)
		}
		f.reg.mu.Unlock()
	}
}

// T5 (AC3) — the state or the store down: the log tools fall back to the tail saying unavailable,
// and a before call is archive_unavailable; busy once is retried, busy twice is busy with the
// archive's message, two Reader calls and no tail read.
func TestArchiveDownAndBusy(t *testing.T) {
	webID := hexID("f0", '0')
	base := t0.UnixNano()
	var busy atomic.Int32
	var storeDown atomic.Bool
	setup := func(f *toolFixture) {
		withArchive(t, f)
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, "")}
		f.agent.tails["h1"] = &messagingv1.TailLogsResponse{Entries: []*messagingv1.TailEntry{entry(5, streamOut, "tail says hello")}}
		f.reader.Add(webID, row(base+1, 0, "archived hello"), row(base+2, 1, "archived hello again"))
		f.state.Put("h1", archived(webID, "web", base, base+1, base+2, 0))
		f.reader.Hook = func(context.Context, historytest.Call) error {
			if storeDown.Load() {
				return fmt.Errorf("%w: refused", logstore.ErrUnavailable)
			}
			if busy.Add(-1) >= 0 {
				return fmt.Errorf("%w: caller share", logstore.ErrBusy)
			}
			return nil
		}
	}
	cur := logstore.Cursor{Key: logstore.Key{TimeUnixNano: base + 3, Stream: "stdout"}}.Encode()
	until := stamp(base + 10)
	down := func(what string, f *toolFixture, logsArgs map[string]any) {
		t.Helper()
		var out logsOut
		f.capped(t, "get_container_logs", logsArgs).ok(t, what, &out)
		var s searchOut
		f.capped(t, "search_container_logs", map[string]any{"container": "web", "query": "hello"}).ok(t, what, &s)
		if out.Source != sourceTail || out.Archive != archiveUnavailable || fmt.Sprint(messages(out.Lines)) != "[tail says hello]" ||
			s.Source != sourceTail || s.Archive != archiveUnavailable || fmt.Sprint(messages(s.Matches)) != "[tail says hello]" {
			t.Errorf("%s: logs %+v, search %+v; want the tail's line, saying unavailable", what, out, s)
		}
		f.call(t, "get_container_logs", map[string]any{"container": "web", "before": cur}).refused(t, what+" before", codeArchiveUnavailable)
	}
	f := newToolServer(t, func(f *toolFixture) {
		setup(f)
		f.stateErr["h1"] = fmt.Errorf("%w: no reply", history.ErrStateUnavailable)
	})
	down("state down", f, map[string]any{"container": "web"})
	storeDown.Store(true)
	f = newToolServer(t, setup)
	down("store down", f, map[string]any{"container": "web", "until": until})
	storeDown.Store(false)

	f = newToolServer(t, setup)
	busy.Store(1)
	var out logsOut
	f.capped(t, "get_container_logs", map[string]any{"container": "web", "before": cur}).ok(t, "busy once", &out)
	if calls := f.reader.Calls(); out.Source != sourceArchive || len(out.Lines) != 2 || len(calls) != 2 {
		t.Errorf("busy once: source %q, %d lines, %d Reader calls; want the archive's 2 lines after 2 calls", out.Source, len(out.Lines), len(calls))
	}
	busy.Store(100)
	res := f.call(t, "get_container_logs", map[string]any{"container": "web", "until": until})
	if res.text != errArchiveBusy.Error() || len(f.reader.Calls()) != 2 || len(f.agent.fetched()) != 0 {
		t.Errorf("busy: %q; want %q after exactly 2 Reader calls and no TailLogs", res.text, errArchiveBusy.Error())
	}
}

// T6 (AC2) — ranges and markers over C1 (removed, a gap row) ← C0: until keeps rows ≤ until across
// the divider; since + until keeps the range and nulls olderCursor; since alone is oldest first
// and continues newer; after + until nulls newerCursor past until; the gap and divider render.
func TestArchiveRangesAndMarkers(t *testing.T) {
	c0, c1 := hexID("a0", '0'), hexID("a1", '1')
	base := t0.UnixNano()
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		for i := range 5 {
			e := row(base+10+int64(i), i, fmt.Sprintf("C1 row %d", i))
			if i == 2 {
				e.Kind, e.Message = kindGap, "C1 gap"
			}
			f.reader.Add(c1, e)
			f.reader.Add(c0, row(base+110+int64(i), i, fmt.Sprintf("C0 row %d", i)))
		}
		f.state.Put("h1", archived(c1, "web", base, base+10, base+14, base+50), archived(c0, "web", base+100, base+110, base+114, 0))
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(c0, "web", running, "")}
	})
	get := func(args map[string]any) logsOut {
		t.Helper()
		args["container"] = "web"
		var out logsOut
		f.capped(t, "get_container_logs", args).ok(t, fmt.Sprint(args), &out)
		return out
	}
	out := get(map[string]any{"until": stamp(base + 112)})
	got := messages(out.Lines)
	if len(got) != 9 || fmt.Sprint(got[:5]) != "[C1 row 0 C1 row 1 C1 gap C1 row 3 C1 row 4]" || fmt.Sprint(got[6:]) != "[C0 row 0 C0 row 1 C0 row 2]" {
		t.Fatalf("until: %q; want C1's five rows, the divider, C0's rows to the until", got)
	}
	if d := out.Lines[5]; out.Lines[2].Kind != kindGap || d.Kind != kindDivider || d.ContainerID != c1 || d.Stream != "" ||
		!strings.HasPrefix(d.Message, "earlier container web ("+c1[:12]+"), image img, archived ") || !strings.Contains(d.Message, ", removed ") {
		t.Errorf("markers: gap %+v, divider %+v; want kind gap, and a divider naming C1's name, id and image", out.Lines[2], d)
	}
	if out = get(map[string]any{"since": stamp(base + 111), "until": stamp(base + 113)}); fmt.Sprint(messages(out.Lines)) != "[C0 row 1 C0 row 2 C0 row 3]" || out.OlderCursor != nil {
		t.Errorf("since + until: %q, older %v; want C0 rows 1–3 and a null olderCursor", messages(out.Lines), out.OlderCursor)
	}
	out = get(map[string]any{"since": stamp(base + 12), "lines": 2})
	if fmt.Sprint(messages(out.Lines)) != "[C1 gap C1 row 3]" || out.NewerCursor == nil {
		t.Fatalf("since: %q, newer %v; want the oldest two from since and a newerCursor", messages(out.Lines), out.NewerCursor)
	}
	if next := get(map[string]any{"after": *out.NewerCursor, "lines": 2}); len(next.Lines) == 0 || next.Lines[0].Message != "C1 row 4" {
		t.Errorf("after the since page: %q; want C1 row 4 next", messages(next.Lines))
	}
	start := logstore.Cursor{Key: logstore.Key{Stream: "stderr"}, ContainerID: c1}.Encode()
	if out = get(map[string]any{"after": start, "until": stamp(base + 12)}); fmt.Sprint(messages(out.Lines)) != "[C1 row 0 C1 row 1 C1 gap]" || out.NewerCursor != nil {
		t.Errorf("after + until: %q, newer %v; want C1 rows to the until and a null newerCursor", messages(out.Lines), out.NewerCursor)
	}
}

// T7 (AC2, AC4) — every argument refusal answers its fixed text, which never carries the argument,
// before any state or Reader read; only the cursor-scope refusal needs the state read.
func TestArchiveArgumentRefusals(t *testing.T) {
	c0, other := hexID("b0", '0'), hexID("b9", '9')
	base := t0.UnixNano()
	f := newToolServer(t, func(f *toolFixture) {
		withArchive(t, f)
		f.reader.Add(c0, row(base+1, 0, "x"))
		f.state.Put("h1", archived(c0, "web", base, base+1, base+1, 0), archived(other, "db", base, base+1, base+1, 0))
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(c0, "web", running, "")}
	})
	cur := logstore.Cursor{Key: logstore.Key{TimeUnixNano: base + 1, Stream: "stdout"}, ContainerID: c0}.Encode()
	foreign := logstore.Cursor{Key: logstore.Key{TimeUnixNano: base + 1, Stream: "stdout"}, ContainerID: other}.Encode()
	late, early := stamp(base+5), stamp(base+2)
	for _, r := range []struct {
		tool string
		args map[string]any
		want *toolError
	}{
		{"get_container_logs", map[string]any{"before": cur, "after": cur}, errModeConflict},
		{"get_container_logs", map[string]any{"before": cur, "until": late}, errModeConflict},
		{"get_container_logs", map[string]any{"after": cur, "since": early}, errModeConflict},
		{"search_container_logs", map[string]any{"query": "x", "since": late, "until": early}, errInvalidRange},
		{"get_container_logs", map[string]any{"since": "zz-yesterday"}, errInvalidSince},
		{"get_container_logs", map[string]any{"before": "zz-tampered"}, errInvalidCursor},
		{"get_log_context", map[string]any{"cursor": foreign}, errCursorScope},
		{"get_log_context", map[string]any{"cursor": cur, "lines_before": 201}, errInvalidContext},
		{"get_log_histogram", map[string]any{"buckets": -1}, errInvalidBuckets},
		{"get_log_histogram", map[string]any{"buckets": 201}, errInvalidBuckets},
		{"search_logs", map[string]any{"query": "x", "name": strings.Repeat("n", 256)}, errInvalidSelector},
	} {
		if r.tool != "search_logs" {
			r.args["container"] = "web"
		}
		res := f.call(t, r.tool, r.args)
		calls, reads := f.reader.Calls(), f.state.Reads()
		if res.text != r.want.Error() || len(calls) != 0 || (reads != 0) != (r.want == errCursorScope) {
			t.Errorf("%s %v: %q after %d Reader calls, %d state reads; want %q with no Reader call and a state read only for the cursor scope",
				r.tool, r.args, res.text, len(calls), reads, r.want.Error())
		}
	}
}
