//go:build integration

package logstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore/logstoretest"
)

// The integration store (spec §6.9, D1): one VictoriaLogs per test binary from the locally pinned
// image, run by logstoretest (L1-M8-B25 D15). A missing Docker or image skips as "blocked", which
// is not a pass.
const (
	itLabel = "b24-logstore-it"
	itHost  = "b24_it_host"
	itUser  = logstoretest.User
)

type itStore struct{ *logstoretest.Store }

var shared struct {
	once    sync.Once
	store   *itStore
	blocked string
	err     error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if s := shared.store; s != nil {
		s.Remove()
	}
	os.Exit(code)
}

// docker drives the CLI for logstoretest; tests are the only place the CLI may run (Rule C).
func docker(timeout time.Duration, args ...string) (string, error) {
	if _, err := exec.LookPath("docker"); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: a fixed docker argv in a test (Rule C exempts tests)
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out.String(), nil
}

func randomHex(n int) string { return logstoretest.RandomHex(n) }

func store(t *testing.T) *itStore {
	t.Helper()
	shared.once.Do(func() {
		var st *logstoretest.Store
		st, shared.blocked, shared.err = logstoretest.Start(docker, itLabel)
		if st != nil {
			shared.store = &itStore{st}
		}
	})
	switch {
	case shared.blocked != "":
		t.Skip("blocked: " + shared.blocked)
	case shared.err != nil:
		t.Fatalf("starting the store: %v", shared.err)
	}
	return shared.store
}

func (s *itStore) config(t *testing.T, passFile string) Config {
	t.Helper()
	cfg, err := FromEnv(s.Env(passFile))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func (s *itStore) reader(t *testing.T, o readerOptions) *reader {
	t.Helper()
	r, err := newReader(s.config(t, s.PassFile), o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// write stores rows, force-flushes them (test only, gotcha 6) and waits until the container holds
// want rows in all.
func (s *itStore) write(t *testing.T, scope Scope, rows []Row, want int) {
	t.Helper()
	w, err := NewWriter(s.config(t, s.PassFile))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(rows); i += 200 {
		if err := w.Write(t.Context(), rows[i:min(i+200, len(rows))]); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if err := s.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	c := s.reader(t, readerOptions{}).c
	got := ""
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		err := c.query(t.Context(), scopeExpr(scope)+" | stats count() as n", func(m map[string]string) error { got = m["n"]; return nil })
		if err == nil && got == strconv.Itoa(want) {
			return
		}
	}
	t.Fatalf("the store shows %s rows of %d", got, want)
}

// ---- the shared seed (I1, I2, I5, I6)

type seed struct {
	scope    Scope
	from     time.Time
	tie      int64
	keys     []Key // every stored row, ascending
	msg      map[Key]string
	level    map[Key]loglevel.Level
	original map[uint32]string // the over-limit lines by ordinal
}

var seedOnce struct {
	once sync.Once
	sd   *seed
}

func seeded(t *testing.T) (*itStore, *seed) {
	t.Helper()
	s := store(t)
	seedOnce.once.Do(func() { seedOnce.sd = makeSeed(t, s) })
	if seedOnce.sd == nil {
		t.Fatal("the seed failed in an earlier test")
	}
	return s, seedOnce.sd
}

// makeSeed writes ~1,200 rows over 6 days: a 150-row stdout tie group plus 20 stderr rows at one
// nanosecond, a 600 KB line and a 200 KB line of quotes (split into sub-rows that differ only in
// sub), and levels on most rows. The expected keys come from the Writer's own encoding.
func makeSeed(t *testing.T, s *itStore) *seed {
	now := time.Now().UTC()
	sd := &seed{scope: Scope{HostID: itHost, ContainerID: randomHex(32)}, from: now.Add(-6 * 24 * time.Hour),
		msg: map[Key]string{}, level: map[Key]loglevel.Level{}, original: map[uint32]string{}}
	sd.tie = sd.from.Add(3*24*time.Hour).UnixNano() + 12345
	row := func(t int64, stream string, ord uint32, msg string, l loglevel.Level) Row {
		return Row{HostID: itHost, ContainerID: sd.scope.ContainerID, TimeUnixNano: t, Stream: stream, Ordinal: ord, Message: msg, Level: l,
			Container: Container{Name: "b24-seed", Image: "busybox", ComposeProject: "it", ComposeService: "seed", ComposeNumber: 1}}
	}
	levels := []loglevel.Level{loglevel.None, loglevel.Info, loglevel.Warn, loglevel.Error, loglevel.Debug, loglevel.Trace}
	span := int64(6*24*time.Hour - time.Hour)
	var rows []Row
	for i := range 1000 {
		stream, ord := streamStdout, uint32(i)
		if i%3 == 0 {
			stream, ord = streamStderr, uint32(100_000+i)
		}
		rows = append(rows, row(sd.from.UnixNano()+int64(i)*span/1000, stream, ord, fmt.Sprintf("seed row %04d on %s", i, stream), levels[i%len(levels)]))
	}
	for i := range 150 {
		rows = append(rows, row(sd.tie, streamStdout, uint32(5000+i), fmt.Sprintf("tie stdout %03d", i), loglevel.Info))
	}
	for i := range 20 {
		rows = append(rows, row(sd.tie, streamStderr, uint32(6000+i), fmt.Sprintf("tie stderr %02d", i), loglevel.Error))
	}
	sd.original[7000] = "big line " + strings.Repeat("0123456789", 60_000)
	sd.original[9000] = strings.Repeat(`"`, 200_000)
	rows = append(rows, row(sd.from.Add(2*24*time.Hour).UnixNano(), streamStdout, 7000, sd.original[7000], loglevel.Warn),
		row(now.Add(-time.Minute).UnixNano(), streamStdout, 9000, sd.original[9000], loglevel.None))
	for i := range rows {
		lines, err := encodeRow(&rows[i])
		if err != nil {
			t.Fatal(err)
		}
		for j := range lines {
			k := Key{rows[i].TimeUnixNano, rows[i].Stream, OrdOf(rows[i].Ordinal, uint16(j))}
			sd.keys = append(sd.keys, k)
			sd.level[k] = rows[i].Level
		}
	}
	slices.SortFunc(sd.keys, Key.compare)
	s.write(t, sd.scope, rows, len(sd.keys))
	return sd
}

func entryKeys(es []Entry) []Key {
	out := make([]Key, len(es))
	for i, e := range es {
		out[i] = e.Key
	}
	return out
}

func sameKeys(t *testing.T, what string, got, want []Key) {
	t.Helper()
	if slices.Equal(got, want) {
		return
	}
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			t.Fatalf("%s: %d keys, want %d; first difference at %d: %+v, want %+v", what, len(got), len(want), i, got[i], want[i])
		}
	}
	t.Fatalf("%s: %d keys, want %d", what, len(got), len(want))
}

// pageAll follows one direction from the first request to its end and returns the keys ascending.
func pageAll(t *testing.T, r *reader, req PageRequest) ([]Entry, int) {
	t.Helper()
	var all []Entry
	for pages := 1; pages <= 200; pages++ {
		p, err := r.Page(t.Context(), req)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		for i := 1; i < len(p.Entries); i++ {
			if p.Entries[i-1].Key.compare(p.Entries[i].Key) >= 0 {
				t.Fatalf("page %d is not ascending at %d", pages, i)
			}
		}
		if req.Before != nil {
			all = append(append([]Entry{}, p.Entries...), all...)
			if p.ReachedStart {
				return all, pages
			}
			if p.Older == nil || p.Older.ContainerID != req.Scope.ContainerID {
				t.Fatalf("page %d: older cursor %+v", pages, p.Older)
			}
			req.Before = p.Older
		} else {
			all = append(all, p.Entries...)
			if p.ReachedEnd {
				return all, pages
			}
			if p.Newer == nil || p.Newer.ContainerID != req.Scope.ContainerID {
				t.Fatalf("page %d: newer cursor %+v", pages, p.Newer)
			}
			req.After = p.Newer
		}
	}
	t.Fatal("more than 200 pages")
	return nil, 0
}

// I1 (AC1, AC3) — paging the seed before from now to the start, and after from the start to the
// end, at limit 97, gives exactly the stored keys: none repeated or skipped inside the tie group
// or between sub-rows, with Reached* at the ends and the over-limit lines reassembled.
func TestPagesASeededContainerBothWays(t *testing.T) {
	s, sd := seeded(t)
	r := s.reader(t, readerOptions{})
	first, err := r.Page(t.Context(), PageRequest{Caller: "it", Scope: sd.scope, Limit: 97, Before: &Cursor{Key: Key{time.Now().Add(time.Hour).UnixNano(), streamStdout, OrdMax}}})
	if err != nil || !first.ReachedEnd || first.Newer != nil || first.ReachedStart {
		t.Fatalf("first before page: reachedEnd %v newer %v reachedStart %v, %v", first.ReachedEnd, first.Newer, first.ReachedStart, err)
	}
	down, pages := pageAll(t, r, PageRequest{Caller: "it", Scope: sd.scope, Limit: 97, Before: &Cursor{Key: Key{time.Now().Add(time.Hour).UnixNano(), streamStdout, OrdMax}}})
	sameKeys(t, "before", entryKeys(down), sd.keys)
	up, _ := pageAll(t, r, PageRequest{Caller: "it", Scope: sd.scope, Limit: 97, After: &Cursor{Key: Key{0, streamStderr, 0}}})
	sameKeys(t, "after", entryKeys(up), sd.keys)
	t.Logf("%d keys in %d pages each way", len(sd.keys), pages)
	for ord, want := range sd.original {
		var b strings.Builder
		n := 0
		for _, e := range up {
			if e.Key.Ordinal() == ord && e.Key.Stream == streamStdout {
				if !e.Split || int(e.Key.Sub()) != n {
					t.Errorf("ordinal %d piece %d: split %v sub %d", ord, n, e.Split, e.Key.Sub())
				}
				b.WriteString(e.Message)
				n++
			}
		}
		if n < 2 || b.String() != want {
			t.Errorf("ordinal %d: %d pieces rejoin to %d bytes, want %d", ord, n, b.Len(), len(want))
		}
	}
}

// I2 (AC4) — around a key in the tie group, at a time between rows, the seam cursor before
// {T, stdout, OrdMax}, and the stream and min-level filters each return exactly their keys.
func TestModesAndFiltersOnTheSeed(t *testing.T) {
	s, sd := seeded(t)
	r := s.reader(t, readerOptions{})
	page := func(req PageRequest) Page {
		t.Helper()
		req.Caller, req.Scope = "it", sd.scope
		p, err := r.Page(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	k := Key{sd.tie, streamStdout, OrdOf(5075, 0)}
	i := slices.Index(sd.keys, k)
	sameKeys(t, "around", entryKeys(page(PageRequest{Limit: 11, Around: &Cursor{Key: k}}).Entries), sd.keys[i-5:i+6])

	j := 400
	for sd.keys[j].TimeUnixNano == sd.keys[j-1].TimeUnixNano {
		j++
	}
	at := time.Unix(0, sd.keys[j-1].TimeUnixNano+(sd.keys[j].TimeUnixNano-sd.keys[j-1].TimeUnixNano)/2)
	p := page(PageRequest{Limit: 11, At: &at})
	sameKeys(t, "at", entryKeys(p.Entries), sd.keys[j-5:j+6])

	seam := Key{sd.tie, streamStdout, OrdMax}
	var below []Key
	for _, key := range sd.keys {
		if key.compare(seam) < 0 {
			below = append(below, key)
		}
	}
	got, _ := pageAll(t, r, PageRequest{Caller: "it", Scope: sd.scope, Limit: 1000, Before: &Cursor{Key: seam}})
	sameKeys(t, "seam", entryKeys(got), below)

	var stderr, warn []Key
	for _, key := range sd.keys {
		if key.Stream == streamStderr {
			stderr = append(stderr, key)
		}
		if sd.level[key] >= loglevel.Warn {
			warn = append(warn, key)
		}
	}
	got, _ = pageAll(t, r, PageRequest{Caller: "it", Scope: sd.scope, Limit: 1000, Filter: Filter{Stream: streamStderr}, After: &Cursor{Key: Key{0, streamStderr, 0}}})
	sameKeys(t, "stderr", entryKeys(got), stderr)
	got, _ = pageAll(t, r, PageRequest{Caller: "it", Scope: sd.scope, Limit: 1000, Filter: Filter{MinLevel: loglevel.Warn}, After: &Cursor{Key: Key{0, streamStderr, 0}}})
	sameKeys(t, "min level warn", entryKeys(got), warn)
	for _, e := range got {
		if e.Level < loglevel.Warn {
			t.Fatalf("min level warn returned %+v at level %q", e.Key, e.Level)
		}
	}
}

// I3 (AC1, AC5) — each hostile string planted in containers A and B: searching A for it, in both
// case modes, returns exactly A's rows that hold it literally, without error, and nothing from B.
func TestHostileQueriesMatchAsLiterals(t *testing.T) {
	s := store(t)
	a, b := Scope{itHost, randomHex(32)}, Scope{itHost, randomHex(32)}
	now := time.Now().Add(-time.Minute).UnixNano()
	plant := func(sc Scope, tag string) []Row {
		var rows []Row
		for i, h := range hostile {
			rows = append(rows, Row{HostID: itHost, ContainerID: sc.ContainerID, TimeUnixNano: now + int64(i), Stream: streamStdout,
				Ordinal: uint32(i), Message: fmt.Sprintf("%s-%02d [%s] tail", tag, i, h)})
		}
		return append(rows, Row{HostID: itHost, ContainerID: sc.ContainerID, TimeUnixNano: now + 100, Stream: streamStderr,
			Ordinal: 1, Message: tag + " plain control row"})
	}
	rowsA, rowsB := plant(a, "a"), plant(b, "b")
	s.write(t, a, rowsA, len(rowsA))
	s.write(t, b, rowsB, len(rowsB))
	r := s.reader(t, readerOptions{})
	for _, cs := range []bool{false, true} {
		for _, h := range hostile {
			fold := regexp.MustCompile("(?i)" + regexp.QuoteMeta(h)) // RE2's simple folding, as the store's
			var want []string
			for _, row := range rowsA {
				if (cs && strings.Contains(row.Message, h)) || (!cs && fold.MatchString(row.Message)) {
					want = append(want, row.Message)
				}
			}
			got, _ := pageAll(t, r, PageRequest{Caller: "it", Scope: a, Limit: 100, Filter: Filter{Q: h, CaseSensitive: cs},
				Before: &Cursor{Key: Key{time.Now().Add(time.Hour).UnixNano(), streamStdout, OrdMax}}})
			msgs := make([]string, len(got))
			for i, e := range got {
				msgs[i] = e.Message
			}
			if !slices.Equal(msgs, want) || len(want) == 0 {
				t.Errorf("q=%q cs=%v: got %q, want %q", h, cs, msgs, want)
			}
		}
	}
}

// I4 (AC1, AC6) — ~4 MB of non-matching text over 3 days with one match on day 1, at a 64 KiB
// budget: the first page stops early at a scannedTo boundary, and following the boundaries to the
// start finds the match exactly once, each boundary strictly older than the last.
func TestScanBudgetGivesPartialPagesThatMissNothing(t *testing.T) {
	s := store(t)
	sc := Scope{itHost, randomHex(32)}
	now := time.Now().UTC()
	from := now.Add(-3 * 24 * time.Hour).UnixNano()
	filler := strings.Repeat("lorem ipsum dolor sit amet ", 74) // ~2 KB
	var rows []Row
	for i := range 2000 {
		rows = append(rows, Row{HostID: itHost, ContainerID: sc.ContainerID, TimeUnixNano: from + int64(i)*int64(3*24*time.Hour-time.Hour)/2000,
			Stream: streamStdout, Ordinal: uint32(i), Message: fmt.Sprintf("%04d %s", i, filler)})
	}
	needle := Row{HostID: itHost, ContainerID: sc.ContainerID, TimeUnixNano: from + int64(5*time.Hour) + 7, Stream: streamStderr,
		Ordinal: 1, Message: "the one Needle-B24-x7q match"}
	s.write(t, sc, append(rows, needle), len(rows)+1)
	r := s.reader(t, readerOptions{scanBudget: 64 << 10})
	req := PageRequest{Caller: "it", Scope: sc, Limit: 10, Filter: Filter{Q: "needle-b24-X7Q"}, Before: &Cursor{Key: Key{now.Add(time.Hour).UnixNano(), streamStdout, OrdMax}}}
	var found []Key
	last := req.Before.TimeUnixNano
	pages := 0
	for ; ; pages++ {
		p, err := r.Page(t.Context(), req)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		if pages == 0 && (!p.ScannedOlder || len(p.Entries) != 0) {
			t.Fatalf("first page: scanned %v with %d entries; want a partial page at a boundary", p.ScannedOlder, len(p.Entries))
		}
		found = append(found, entryKeys(p.Entries)...)
		if p.ReachedStart {
			break
		}
		if !p.ScannedOlder || p.Older == nil || p.Older.TimeUnixNano >= last || p.Older.Stream != streamStderr || p.Older.Ord != 0 || pages > 500 {
			t.Fatalf("page %d: older %+v scanned %v after %d; want a strictly older boundary", pages, p.Older, p.ScannedOlder, last)
		}
		last, req.Before = p.Older.TimeUnixNano, p.Older
	}
	want := Key{needle.TimeUnixNano, streamStderr, OrdOf(1, 0)}
	if len(found) != 1 || found[0] != want {
		t.Fatalf("found %+v over %d pages; want exactly %+v once", found, pages+1, want)
	}
	t.Logf("the match found once over %d budget-bounded pages", pages+1)
}

// I5 (AC4) — the histogram's per-stream counts, per bucket, and its total equal the seed's, with
// From aligned down to the step; export is oldest first, stops at its cap with truncated, and
// without a cap in reach returns every key.
func TestHistogramAndExport(t *testing.T) {
	s, sd := seeded(t)
	r := s.reader(t, readerOptions{})
	from, to := sd.from.Add(-time.Hour), time.Now().Add(time.Hour)
	h, err := r.Histogram(t.Context(), HistogramRequest{Caller: "it", Scope: sd.scope, From: from, To: to, Buckets: 10})
	if err != nil {
		t.Fatal(err)
	}
	step, start := int64(h.Step), h.Buckets[0].Start.UnixNano()
	if len(h.Buckets) != 10 || step%int64(time.Second) != 0 || start%step != 0 || start > from.UnixNano() || start+step <= from.UnixNano() ||
		h.Buckets[9].Start.UnixNano()+step < to.UnixNano() || h.ScannedTo != nil {
		t.Fatalf("buckets %d, step %v, start %v: not 10 aligned buckets covering [%v, %v)", len(h.Buckets), h.Step, h.Buckets[0].Start, from, to)
	}
	want := make([]Bucket, 10)
	for _, k := range sd.keys {
		b := &want[(k.TimeUnixNano-start)/step]
		if k.Stream == streamStdout {
			b.Stdout++
		} else {
			b.Stderr++
		}
	}
	for i := range want {
		if h.Buckets[i].Stdout != want[i].Stdout || h.Buckets[i].Stderr != want[i].Stderr {
			t.Errorf("bucket %d: %d/%d, want %d/%d", i, h.Buckets[i].Stdout, h.Buckets[i].Stderr, want[i].Stdout, want[i].Stderr)
		}
	}
	if h.Total != uint64(len(sd.keys)) {
		t.Errorf("total %d, want %d", h.Total, len(sd.keys))
	}

	for _, c := range []struct {
		cap       int
		want      []Key
		truncated bool
	}{{500, sd.keys[:500], true}, {0, sd.keys, false}} {
		var got []Key
		n, truncated, err := s.reader(t, readerOptions{exportMax: c.cap}).Export(t.Context(),
			ExportRequest{Caller: "it", Scope: sd.scope, From: from, To: to}, func(e Entry) error { got = append(got, e.Key); return nil })
		if err != nil || n != len(c.want) || truncated != c.truncated {
			t.Fatalf("export cap %d: n %d truncated %v, %v; want %d, %v", c.cap, n, truncated, err, len(c.want), c.truncated)
		}
		sameKeys(t, fmt.Sprintf("export cap %d", c.cap), got, c.want)
	}
}

// I6 (AC4) — Newest is each stream's maximum key, Sub included; a fresh container has none.
func TestNewestKeyPerStream(t *testing.T) {
	s, sd := seeded(t)
	r := s.reader(t, readerOptions{})
	for _, stream := range []string{streamStdout, streamStderr} {
		var want Key
		for _, k := range sd.keys {
			if k.Stream == stream {
				want = k
			}
		}
		got, ok, err := r.Newest(t.Context(), "it", sd.scope, stream)
		if err != nil || !ok || got != want {
			t.Errorf("%s: %+v %v %v; want %+v", stream, got, ok, err, want)
		}
	}
	if want := (Key{sd.keys[len(sd.keys)-1].TimeUnixNano, streamStdout, OrdOf(9000, 1)}); sd.keys[len(sd.keys)-1] != want {
		t.Errorf("the seed's newest stdout key is %+v, want the quote line's second sub-row", sd.keys[len(sd.keys)-1])
	}
	if k, ok, err := r.Newest(t.Context(), "it", Scope{itHost, randomHex(32)}, streamStdout); ok || err != nil {
		t.Errorf("fresh container: %+v %v %v; want ok=false", k, ok, err)
	}
}

// I7 (AC6) — a wrong password is ErrAuth for the Reader and the Writer, and no error carries the
// query or q; a closed loopback port is ErrUnavailable.
func TestFailureMapping(t *testing.T) {
	s := store(t)
	wrong := filepath.Join(t.TempDir(), "wrong")
	if err := os.WriteFile(wrong, []byte("not-the-password"), 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := "http://" + ln.Addr().String()
	_ = ln.Close()
	sc := Scope{itHost, randomHex(32)}
	const q = "secret-needle-i7"
	for _, c := range []struct {
		name string
		cfg  Config
		want error
	}{
		{"wrong password", s.config(t, wrong), ErrAuth},
		{"closed port", testConfig(t, closed, "pw"), ErrUnavailable},
	} {
		r, err := NewReader(c.cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, err = r.Page(t.Context(), PageRequest{Caller: "it", Scope: sc, Limit: 5, Filter: Filter{Q: q}, At: new(time.Now())})
		if !errors.Is(err, c.want) || strings.Contains(err.Error(), q) || strings.Contains(err.Error(), "container_id") {
			t.Errorf("%s: Page error %v; want %v without the query", c.name, err, c.want)
		}
		w, err := NewWriter(c.cfg)
		if err != nil {
			t.Fatal(err)
		}
		err = w.Write(t.Context(), []Row{{HostID: itHost, ContainerID: sc.ContainerID, TimeUnixNano: time.Now().UnixNano(), Stream: streamStdout, Message: q}})
		if !errors.Is(err, c.want) || strings.Contains(err.Error(), q) {
			t.Errorf("%s: Write error %v; want %v without the message", c.name, err, c.want)
		}
	}
}

// I2 (L1-M8-B25 AC2; D6, F9, R3) — the pinned store's /metrics carries the start epoch the
// archiver's ack rule compares, under Basic Auth: present, not read-only, and changed by a kill
// and restart. Runs on its own store, because it restarts it.
func TestStatusEpochChangesAcrossRestart(t *testing.T) {
	store(t) // skips as blocked like the rest
	own, blocked, err := logstoretest.Start(docker, itLabel+"-epoch")
	switch {
	case blocked != "":
		t.Skip("blocked: " + blocked)
	case err != nil:
		t.Fatal(err)
	}
	defer own.Remove()
	cfg, err := FromEnv(own.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewProber(cfg)
	if err != nil {
		t.Fatal(err)
	}
	before, err := p.Status(t.Context())
	if err != nil || before.StartUnix <= 0 || before.ReadOnly {
		t.Fatalf("status before: %+v, %v; want a start epoch and writable", before, err)
	}
	time.Sleep(1100 * time.Millisecond) // the epoch has whole-second resolution (gotcha 2)
	if err := own.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := own.Restart(); err != nil {
		t.Fatal(err)
	}
	after, err := p.Status(t.Context())
	if err != nil || after.StartUnix == before.StartUnix || after.ReadOnly {
		t.Fatalf("status after a restart: %+v, %v; want a new epoch than %d", after, err, before.StartUnix)
	}
	t.Logf("store epoch %d -> %d across kill and restart", before.StartUnix, after.StartUnix)
}

// T5 (L1-M9-W21 AC5; D5, D7, D8; §7 F1–F6) — on the pinned store, Summary returns each host's
// rows, last-24 h rows and exact oldest time, and Usage reads the size, disk and flag samples by
// their measured names. Rows sit at −3 d and −1 h, clear of the store-clock 24 h edge (gotcha 5).
func TestUsageAndSummaryOnThePinnedStore(t *testing.T) {
	store(t) // skips as blocked like the rest
	own, blocked, err := logstoretest.Start(docker, itLabel+"-usage", "-retention.maxDiskSpaceUsageBytes=1073741824")
	switch {
	case blocked != "":
		t.Skip("blocked: " + blocked)
	case err != nil:
		t.Fatal(err)
	}
	defer own.Remove()
	cfg, err := FromEnv(own.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	old, recent := time.Now().Add(-72*time.Hour).UnixNano(), time.Now().Add(-time.Hour).UnixNano()
	w, err := NewWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var rows []Row
	for i, h := range []string{"w21_host_a", "w21_host_b"} {
		c := randomHex(32)
		for j, at := range []int64{old + int64(i), recent, recent + 1} {
			rows = append(rows, Row{HostID: h, ContainerID: c, TimeUnixNano: at, Stream: streamStdout, Ordinal: uint32(j), Message: "w21 row"})
		}
	}
	if err := w.Write(t.Context(), rows); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := own.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sum, err := SummarizerOf(r)
	if err != nil {
		t.Fatal(err)
	}
	want := []HostSummary{{"w21_host_a", old, 3, 2}, {"w21_host_b", old + 1, 3, 2}}
	var got []HostSummary
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		got, err = sum.Summary(t.Context(), "w21-admin")
		slices.SortFunc(got, func(a, b HostSummary) int { return strings.Compare(a.HostID, b.HostID) })
		if err == nil && slices.Equal(got, want) {
			break
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Summary = %+v, %v; want %+v", got, err, want)
	}
	u, err := NewUsageReader(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var use Usage
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if use, err = u.Usage(t.Context()); err == nil && use.DataBytes > 0 {
			break
		}
	}
	if err != nil || use.DataBytes == 0 || use.MaxDiskBytes != 1073741824 || use.MaxDiskPercent != 0 ||
		use.FreeBytes == 0 || use.TotalBytes <= use.FreeBytes || use.Retention != "100y" || use.ReadOnly {
		t.Fatalf("Usage = %+v, %v; want size > 0, the 1 GiB limit in bytes mode, total > free > 0, 100y, writable", use, err)
	}
	t.Logf("pinned store: %d data bytes, %d of %d bytes free, memory %d%% (%d of %d)", use.DataBytes, use.FreeBytes, use.TotalBytes,
		use.MemoryPercent, use.AllowedMemory, use.MemoryLimit)
}
