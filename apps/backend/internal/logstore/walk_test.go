package logstore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// U7 (AC6) — the pure planner: windows widen from the frontier and stop at the edge and at
// maxSlices; the chosen slice is the run of buckets nearest K that fits, empty buckets are free,
// the progress rule takes one bucket when nothing is scanned yet, and a stop names its boundary.
func TestPlannerPicksTheNearestRunThatFits(t *testing.T) {
	h := int64(time.Hour)
	for _, c := range []struct {
		name           string
		dir            direction
		i              int
		frontier, edge int64
		lo, hi         int64
		ok             bool
	}{
		{"older first window", older, 0, 10 * h, 0, 9 * h, 10 * h, true},
		{"older clamped at first", older, 2, 5 * h, 3 * h, 3 * h, 5 * h, true},
		{"newer second window", newer, 1, 0, 100 * h, 0, 6 * h, true},
		{"newer clamped at last", newer, 3, 50 * h, 60 * h, 50 * h, 60 * h, true},
		{"30d repeats", older, 9, 2000 * h, 0, 1280 * h, 2000 * h, true},
		{"maxSlices", older, maxSlices, 2000 * h, 0, 0, 0, false},
	} {
		if lo, hi, ok := window(c.dir, c.i, c.frontier, c.edge); lo != c.lo || hi != c.hi || ok != c.ok {
			t.Errorf("window %s: [%d, %d) %v; want [%d, %d) %v", c.name, lo, hi, ok, c.lo, c.hi, c.ok)
		}
	}
	for width, want := range map[time.Duration]time.Duration{time.Hour: time.Minute, 6 * time.Hour: time.Minute,
		7 * 24 * time.Hour: 28 * time.Minute, 30 * 24 * time.Hour: 2 * time.Hour, 6*time.Hour + 1: 2 * time.Minute} {
		if got := probeStep(int64(width)); got != int64(want) {
			t.Errorf("probeStep(%v) = %v, want %v", width, time.Duration(got), want)
		}
	}
	m := int64(time.Minute)
	got := probeBuckets(older, 90*m+5, 210*m, 60*m, map[int64]int64{60 * m: 7, 180 * m: 9})
	want := []probeBucket{{180 * m, 210 * m, 9}, {120 * m, 180 * m, 0}, {90*m + 5, 120 * m, 7}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Errorf("probeBuckets older: %v, want %v (nearest first, clamped, unanswered steps free)", got, want)
	}

	bs := func(costs ...int64) []probeBucket {
		out := make([]probeBucket, len(costs))
		for i, c := range costs {
			out[i] = probeBucket{int64(i), int64(i + 1), c}
		}
		return out
	}
	for _, c := range []struct {
		name    string
		buckets []probeBucket
		budget  int64
		scanned bool
		take    int
		cost    int64
		cut     bool
	}{
		{"all fit", bs(10, 20, 30), 100, true, 3, 60, false},
		{"nearest run only, never skips ahead", bs(10, 50, 5), 40, true, 1, 10, true},
		{"empty buckets are free", bs(0, 0, 30, 0), 30, true, 4, 30, false},
		{"zero budget still crosses empty buckets", bs(0, 0, 5), 0, true, 2, 0, true},
		{"progress rule", bs(50, 1), 10, false, 1, 50, true},
		{"nothing fits once scanned", bs(50), 10, true, 0, 0, true},
	} {
		if take, cost, cut := choose(c.buckets, c.budget, c.scanned); take != c.take || cost != c.cost || cut != c.cut {
			t.Errorf("choose %s: take %d cost %d cut %v; want %d %d %v", c.name, take, cost, cut, c.take, c.cost, c.cut)
		}
	}

	k := Key{100, streamStdout, 7}
	for _, c := range []struct {
		name      string
		dir       direction
		tie, incl bool
		want      Key
	}{
		{"older, tie pending: K itself", older, true, false, k},
		{"older: rows below the frontier", older, false, false, Key{40, streamStderr, 0}},
		{"newer, tie pending, inclusive: from K on", newer, true, true, Key{100, streamStdout, 6}},
		{"newer, tie pending: after K", newer, true, false, k},
		{"newer: rows from the frontier on", newer, false, false, Key{39, streamStdout, OrdMax}},
	} {
		if got := boundary(c.dir, 40, c.tie, k, c.incl); got != c.want {
			t.Errorf("boundary %s: %+v, want %+v", c.name, got, c.want)
		}
	}
}

// U8 (AC6; D16) — a deadline after slice 1 gives a partial page whose older cursor is slice 1's
// edge; a deadline before any slice is ErrQueryTimeout; the caller's own cancel is ctx.Err().
func TestDeadlineGivesAPartialPageOrErrQueryTimeout(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC).UnixNano()
	scope := Scope{HostID: "host_a", ContainerID: strings.Repeat("ef", 32)}
	for _, c := range []struct {
		name    string
		blockAt int // the page query that never answers
		cancel  bool
	}{
		{"deadline after slice 1", 2, false},
		{"deadline before any slice", 1, false},
		{"the caller cancels", 1, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			pages := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.FormValue("query")
				enc := json.NewEncoder(w)
				switch {
				case strings.Contains(q, "stats min(_time)"):
					_ = enc.Encode(map[string]string{"first": ftime(now - 30*24*int64(time.Hour)), "last": ftime(now)})
				case strings.Contains(q, "sum_len"):
					_ = enc.Encode(map[string]string{"_time": ftime(now - int64(time.Minute)), "b": "100"})
				case strings.Contains(q, "sort by"):
					if pages++; pages >= c.blockAt {
						if c.cancel {
							cancel()
						}
						<-r.Context().Done()
						return
					}
					for i := range 3 {
						_ = enc.Encode(map[string]string{"_time": ftime(now - int64(i+1)*int64(time.Minute)), "_msg": "needle",
							"log_stream": "stdout", "ord": "0000000001000", "level": "", "split": "", "kind": ""})
					}
				}
			}))
			defer srv.Close()
			r, err := newReader(testConfig(t, srv.URL, "pw"), readerOptions{timeout: 300 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			p, err := r.Page(ctx, PageRequest{Caller: "u", Scope: scope, Filter: Filter{Q: "needle"}, Limit: 10,
				Before: &Cursor{Key: Key{now, streamStderr, 0}}})
			switch {
			case c.cancel:
				if !errors.Is(err, context.Canceled) || errors.Is(err, ErrQueryTimeout) {
					t.Fatalf("caller's cancel: %v; want context.Canceled", err)
				}
			case c.blockAt == 1:
				if !errors.Is(err, ErrQueryTimeout) {
					t.Fatalf("%v; want ErrQueryTimeout", err)
				}
			default:
				edge := olderBoundary(now - int64(time.Hour))
				if err != nil || len(p.Entries) != 3 || !p.ScannedOlder || p.Older == nil || p.Older.Key != edge || p.ReachedStart {
					t.Fatalf("partial page: %d entries, scanned %v, older %+v, %v; want 3, true, %+v", len(p.Entries), p.ScannedOlder, p.Older, err, edge)
				}
			}
		})
	}
}
