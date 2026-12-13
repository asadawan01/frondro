package metricstore

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// U7 (AC4; invariant 9) — each tier's read pool answers ErrBusy at its total or at a caller's share
// of min(2, N), at once and with no request; a slot is released once on every path; the tiers'
// pools are independent and no other call takes a slot or waits.
func TestReadPool(t *testing.T) {
	want := func(s *slots, caller string, target error) func() {
		t.Helper()
		start := time.Now()
		release, err := s.acquire(caller)
		if !errors.Is(err, target) || (err == nil) != (release != nil) || time.Since(start) > 100*time.Millisecond {
			t.Fatalf("acquire(%q) = %v after %v; want %v at once", caller, err, time.Since(start), target)
		}
		return release
	}
	for _, n := range []int{1, 2, 8} {
		s := newSlots(n)
		var held []func()
		for range min(2, n) {
			held = append(held, want(s, "a", nil))
		}
		want(s, "a", ErrBusy) // the caller's share
		for i := len(held); i < n; i++ {
			held = append(held, want(s, "c"+strconv.Itoa(i), nil))
		}
		want(s, "z", ErrBusy) // the total
		held[0]()
		held[0]() // idempotent: frees one slot, not two
		release := want(s, "z", nil)
		want(s, "y", ErrBusy)
		release()
		want(s, "a", nil)
		want(s, "", ErrInvalidRequest)
	}

	// Through Client: queries naming h_block hang until released; the first released answers an
	// empty matrix and the rest 503. Everything else answers at once.
	var queries, released atomic.Int64
	release := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == queryPath {
			queries.Add(1)
			if strings.Contains(string(body), "h_block") {
				<-release
				if released.Add(1) > 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
			}
		}
		okBody(w, r.URL.Path)
	})
	rawSrv, rollupSrv := httptest.NewServer(handler), httptest.NewServer(handler)
	defer rawSrv.Close()
	defer rollupSrv.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	cfg, _ := testConfig(t, rawSrv.URL, rollupSrv.URL, 10*time.Second)
	cfg.MaxConcurrentQueries = 3
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	blocked, free := rateQuery(), rateQuery()
	blocked.Scope.HostID = "h_block"
	query := func(caller string, tier Tier, q RangeQuery) error {
		_, err := c.QueryRange(t.Context(), caller, tier, q)
		return err
	}
	var wg sync.WaitGroup
	results := make(chan error, 3)
	inFlight := func(caller string, wantQueries int64) {
		wg.Add(1)
		go func() { defer wg.Done(); results <- query(caller, Raw, blocked) }()
		for deadline := time.Now().Add(5 * time.Second); queries.Load() < wantQueries; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s's query never reached the server", caller)
			}
		}
	}
	busy := func(caller string, tier Tier) {
		t.Helper()
		before, start := queries.Load(), time.Now()
		if err := query(caller, tier, free); !errors.Is(err, ErrBusy) || time.Since(start) > 100*time.Millisecond || queries.Load() != before {
			t.Fatalf("%s on %s: %v after %v, %d new requests; want ErrBusy at once and none", caller, tier, err, time.Since(start), queries.Load()-before)
		}
	}
	inFlight("A", 1)
	inFlight("A", 2)
	busy("A", Raw) // A's share of two
	if err := query("B", Raw, free); err != nil {
		t.Fatalf("B beside A's two: %v", err)
	}
	inFlight("C", 4)
	busy("D", Raw) // the raw pool's three are taken
	if err := query("D", Rollup, free); err != nil {
		t.Fatalf("a full raw pool blocked a rollup query: %v", err)
	}
	start := time.Now()
	if err := c.Import(t.Context(), Raw, []Series{cpuSeries()}); err != nil {
		t.Fatalf("import beside a full pool: %v", err)
	}
	if _, err := c.Export(t.Context(), Raw, scopeA, t0, t0.Add(time.Second)); err != nil || time.Since(start) > 2*time.Second {
		t.Fatalf("export beside a full pool: %v after %v", err, time.Since(start))
	}
	close(release)
	wg.Wait()
	close(results)
	var ok, unavailable int
	for err := range results {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, ErrUnavailable):
			unavailable++
		}
	}
	if ok != 1 || unavailable != 2 {
		t.Errorf("released queries: %d ok, %d unavailable; want 1 and 2", ok, unavailable)
	}
	if p := c.pools[Raw]; p.total != 0 || len(p.byCaller) != 0 {
		t.Errorf("after every return the raw pool holds %d slots %v; want none", p.total, p.byCaller)
	}
	if err := query("A", Raw, free); err != nil {
		t.Errorf("A after its queries returned: %v", err)
	}
}
