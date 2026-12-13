//go:build integration

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore/logstoretest"
)

// The history routes against the pinned VictoriaLogs (spec L1-M9-B26 §10 T20–T25): rows go in
// through logstore.Writer, the archive document is the in-memory fake (T10 covers the NATS read),
// and every request runs through the real route table. A missing Docker or image skips as blocked,
// which is not a pass.

var itStore struct {
	once    sync.Once
	s       *logstoretest.Store
	blocked string
	err     error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if itStore.s != nil {
		itStore.s.Remove()
	}
	if itMetrics.tiers != nil { // statshistory_integration_test.go's metric tiers (spec L2-M2-B05 gotcha 6)
		itMetrics.tiers.Remove()
	}
	os.Exit(code)
}

// docker drives the CLI for logstoretest from a test file (docker-sdk-only Rule C).
func docker(timeout time.Duration, args ...string) (string, error) {
	if _, err := exec.LookPath("docker"); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: a fixed docker argv in a test
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out.String(), nil
}

type rig struct {
	*resourceFixture
	w     logstore.Writer
	r     logstore.Reader
	state *historytest.State
	h     http.Handler
}

func newRig(t *testing.T) *rig {
	t.Helper()
	itStore.once.Do(func() { itStore.s, itStore.blocked, itStore.err = logstoretest.Start(docker, "b26-history-it") })
	switch {
	case itStore.blocked != "":
		t.Skip("blocked: " + itStore.blocked)
	case itStore.err != nil:
		t.Fatalf("starting the store: %v", itStore.err)
	}
	cfg, err := logstore.FromEnv(itStore.s.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	g := &rig{resourceFixture: newResourceFixture(t), state: historytest.NewState()}
	if g.w, err = logstore.NewWriter(cfg); err != nil {
		t.Fatal(err)
	}
	if g.r, err = logstore.NewReader(cfg); err != nil {
		t.Fatal(err)
	}
	svc, err := history.New(history.Config{Reader: g.r, State: g.state, Authorizer: g.authz,
		QueryTimeout: cfg.QueryTimeout, ExportMaxLines: cfg.ExportMaxLines})
	if err != nil {
		t.Fatal(err)
	}
	g.deps.History = svc
	g.h = newHandler(g.deps, protectedRoutes(g.deps))
	return g
}

// write stores rows and waits until the container shows them all.
func (g *rig) write(t *testing.T, id string, rows []logstore.Row) {
	t.Helper()
	if err := g.w.Write(t.Context(), rows); err != nil {
		t.Fatal(err)
	}
	if err := itStore.s.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	var total uint64
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		h, err := g.r.Histogram(t.Context(), logstore.HistogramRequest{Caller: "it", Scope: logstore.Scope{HostID: "host_01", ContainerID: id},
			From: time.Unix(0, 0), To: time.Now().Add(time.Hour), Buckets: 1})
		if total = h.Total; err == nil && int(total) == len(rows) {
			return
		}
	}
	t.Fatalf("the store shows %d rows of %d", total, len(rows))
}

func row(id string, t time.Time, stream string, ord uint32, msg string, l loglevel.Level) logstore.Row {
	return logstore.Row{HostID: "host_01", ContainerID: id, TimeUnixNano: t.UnixNano(), Stream: stream, Ordinal: ord, Message: msg, Level: l,
		Container: logstore.Container{Name: "web", Image: "img", ComposeProject: "p", ComposeService: "web", ComposeNumber: 1}}
}

func keyOf(r logstore.Row) logstore.Key {
	return logstore.Key{TimeUnixNano: r.TimeUnixNano, Stream: r.Stream, Ord: logstore.OrdOf(r.Ordinal, 0)}
}

// itPage is a page body with each entry's cursor decoded.
type itPage struct {
	Entries []struct {
		Kind      string `json:"kind"`
		Timestamp string `json:"timestamp"`
		Stream    string `json:"stream"`
		Message   string `json:"message"`
		Cursor    string `json:"cursor"`
		Container struct {
			ID string `json:"id"`
		} `json:"container"`
	} `json:"entries"`
	Older, Newer *string
	ReachedStart bool    `json:"reachedStart"`
	StartReason  *string `json:"startReason"`
	Container    struct {
		RemovedAt *string `json:"removedAt"`
	} `json:"container"`
}

// get fetches one page; keys are its lines' keys, or "D" for a divider.
func (g *rig) get(t *testing.T, id, query string) (itPage, []string) {
	t.Helper()
	res, body := serve(g.h, http.MethodGet, "/api/v1/hosts/host_01/containers/"+id+"/logs?"+query, "", "", g.cookie)
	var p itPage
	if err := json.Unmarshal([]byte(body), &p); err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %s (%v)", query, res.StatusCode, body, err)
	}
	var keys []string
	for _, e := range p.Entries {
		if e.Kind == "divider" {
			keys = append(keys, "D")
			continue
		}
		c, err := logstore.DecodeCursor(e.Cursor)
		if err != nil {
			t.Fatalf("%s: cursor %q: %v", query, e.Cursor, err)
		}
		keys = append(keys, fmt.Sprintf("%s/%v", c.ContainerID[:4], c.Key))
	}
	return p, keys
}

func showKeys(id string, ks ...logstore.Key) []string {
	out := make([]string, 0, len(ks))
	for _, k := range ks {
		out = append(out, fmt.Sprintf("%s/%v", id[:4], k))
	}
	return out
}

func cursorQ(mode string, k logstore.Key, id string) string {
	return mode + "=" + url.QueryEscape(logstore.Cursor{Key: k, ContainerID: id}.Encode())
}

var theEnd = logstore.Key{TimeUnixNano: math.MaxInt64, Stream: "stdout", Ord: logstore.OrdMax}

// seedOne is T20/T21's container: 38 rows over 36 s, both streams, a 3-row tie group across both
// streams at one nanosecond, a split piece, a gap row, levels, and search targets.
func seedOne(t *testing.T, g *rig) (string, []logstore.Row) {
	id := logstoretest.RandomHex(32)
	b := time.Now().Add(-time.Hour).Truncate(time.Second)
	levels := []loglevel.Level{loglevel.None, loglevel.Info, loglevel.Warn, loglevel.Error, loglevel.Debug}
	var rows []logstore.Row
	for i := range 30 {
		stream := "stdout"
		if i%3 == 0 {
			stream = "stderr"
		}
		rows = append(rows, row(id, b.Add(time.Duration(i)*time.Second), stream, uint32(i), fmt.Sprintf("line %02d on %s", i, stream), levels[i%5]))
	}
	tie := b.Add(15*time.Second + 500)
	rows = append(rows, row(id, tie, "stdout", 100, "tie out a", loglevel.Info), row(id, tie, "stdout", 101, "tie out b", loglevel.Info),
		row(id, tie, "stderr", 200, "tie err", loglevel.Error))
	split := row(id, b.Add(31*time.Second), "stdout", 300, "a split piece", loglevel.None)
	split.Split = true
	gap := row(id, b.Add(32*time.Second), "stderr", math.MaxUint32, "--- archive gap ---", loglevel.None)
	gap.Kind = "gap"
	rows = append(rows, split, gap,
		row(id, b.Add(33*time.Second), "stdout", 400, `he said "DROP" | stats count() 'x' \ OR *`, loglevel.Warn),
		row(id, b.Add(34*time.Second), "stdout", 401, "the Needle here", loglevel.None),
		row(id, b.Add(35*time.Second), "stdout", 402, "the needle there", loglevel.None))
	g.write(t, id, rows)
	slices.SortFunc(rows, func(a, b logstore.Row) int { return historytest.Compare(keyOf(a), keyOf(b)) })
	g.state.Put("host_01", historytest.Record(id, historytest.Container("web", "p", "solo", 1, false, b.UnixNano()-1),
		rows[0].TimeUnixNano, rows[len(rows)-1].TimeUnixNano, 0))
	return id, rows
}

func keysWhere(rows []logstore.Row, keep func(logstore.Row) bool) []logstore.Key {
	var out []logstore.Key
	for _, r := range rows {
		if keep(r) {
			out = append(out, keyOf(r))
		}
	}
	return out
}

// T20 (AC1, AC2) — the page against a seeded store: before, after, around and at return exactly the
// seeded keys, and stream, level and a hostile search, folded and exact, select exactly their rows.
func TestHistoryPageSeeded(t *testing.T) {
	g := newRig(t)
	id, rows := seedOne(t, g)
	all := keysWhere(rows, func(logstore.Row) bool { return true })
	for _, r := range []struct {
		name, query string
		want        []logstore.Key
	}{
		{"before_end", cursorQ("before", theEnd, "") + "&limit=10", all[len(all)-10:]},
		{"after_k", cursorQ("after", all[4], id) + "&limit=7", all[5:12]},
		{"around_k", cursorQ("around", all[20], id) + "&limit=6", all[17:23]},
		{"at_tie", "at=" + url.QueryEscape(time.Unix(0, all[17].TimeUnixNano).UTC().Format(time.RFC3339Nano)) + "&limit=4", all[14:18]},
		{"stderr", cursorQ("before", theEnd, "") + "&limit=1000&stream=stderr", keysWhere(rows, func(r logstore.Row) bool { return r.Stream == "stderr" })},
		{"warn_up", cursorQ("before", theEnd, "") + "&limit=1000&level=warn", keysWhere(rows, func(r logstore.Row) bool { return r.Level >= loglevel.Warn })},
		{"hostile_q", cursorQ("before", theEnd, "") + "&q=" + url.QueryEscape(`"drop" | STATS count() 'x' \ or *`), keysWhere(rows, func(r logstore.Row) bool { return r.Ordinal == 400 })},
		{"q_folded", cursorQ("before", theEnd, "") + "&q=NEEDLE", keysWhere(rows, func(r logstore.Row) bool { return r.Ordinal == 401 || r.Ordinal == 402 })},
		{"q_exact", cursorQ("before", theEnd, "") + "&q=Needle&case=sensitive", keysWhere(rows, func(r logstore.Row) bool { return r.Ordinal == 401 })},
	} {
		if _, got := g.get(t, id, r.query); !slices.Equal(got, showKeys(id, r.want...)) {
			t.Errorf("%s: keys\n%v\nwant\n%v", r.name, got, showKeys(id, r.want...))
		}
	}
	if all[16].TimeUnixNano != all[17].TimeUnixNano || all[17].Stream != "stdout" || all[16].Stream != "stderr" {
		t.Fatalf("the seed's tie group is not at all[16:19]: %v", all[15:20])
	}
}

// T21 (AC1, AC4) — the histogram's per-stream counts and total equal the seed's, and the NDJSON
// export is the seed oldest first, over the record's default range.
func TestHistoryHistogramAndExportSeeded(t *testing.T) {
	g := newRig(t)
	id, rows := seedOne(t, g)
	path := "/api/v1/hosts/host_01/containers/" + id + "/logs"
	res, body := serve(g.h, http.MethodGet, path+"/histogram?buckets=7", "", "", g.cookie)
	var h struct {
		Buckets []struct{ Stdout, Stderr uint64 } `json:"buckets"`
		Total   uint64                            `json:"total"`
	}
	if err := json.Unmarshal([]byte(body), &h); err != nil || res.StatusCode != http.StatusOK || len(h.Buckets) != 7 {
		t.Fatalf("histogram: %d %s (%v)", res.StatusCode, body, err)
	}
	var out, errs uint64
	for _, b := range h.Buckets {
		out, errs = out+b.Stdout, errs+b.Stderr
	}
	wantErr := uint64(len(keysWhere(rows, func(r logstore.Row) bool { return r.Stream == "stderr" })))
	if h.Total != uint64(len(rows)) || errs != wantErr || out+errs != h.Total {
		t.Errorf("histogram: stdout %d stderr %d total %d; want stderr %d of %d", out, errs, h.Total, wantErr, len(rows))
	}
	res, body = serve(g.h, http.MethodGet, path+"/export?format=ndjson", "", "", g.cookie)
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	if res.StatusCode != http.StatusOK || len(lines) != len(rows) {
		t.Fatalf("export: %d, %d lines, want %d\n%s", res.StatusCode, len(lines), len(rows), body)
	}
	for i, l := range lines {
		var v struct{ Timestamp, Stream, Message string }
		_ = json.Unmarshal([]byte(l), &v)
		want := rows[i]
		if v.Timestamp != time.Unix(0, want.TimeUnixNano).UTC().Format(time.RFC3339Nano) || v.Stream != want.Stream || v.Message != want.Message {
			t.Errorf("export row %d: %s, want %v %s %q", i, l, time.Unix(0, want.TimeUnixNano).UTC(), want.Stream, want.Message)
		}
	}
}

// seedChain is T22/T23/T25's two members of one service: C1 (removed) and its successor C0, five
// rows each a second apart; C1's third row carries a search target only it holds.
func seedChain(t *testing.T, g *rig) (c0, c1 string, k0, k1 []logstore.Key) {
	c0, c1 = logstoretest.RandomHex(32), logstoretest.RandomHex(32)
	b := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	var r0, r1 []logstore.Row
	for i := range 5 {
		msg := fmt.Sprintf("C1 line %d", i)
		if i == 2 {
			msg = "C1 holds the unique-needle"
		}
		r1 = append(r1, row(c1, b.Add(time.Duration(1+i)*time.Second), "stdout", uint32(i), msg, loglevel.Info))
		r0 = append(r0, row(c0, b.Add(time.Duration(11+i)*time.Second), "stdout", uint32(i), fmt.Sprintf("C0 line %d", i), loglevel.Info))
	}
	g.write(t, c1, r1)
	g.write(t, c0, r0)
	g.state.Put("host_01",
		historytest.Record(c0, historytest.Container("web", "p", "web", 1, false, b.Add(10*time.Second).UnixNano()), r0[0].TimeUnixNano, r0[4].TimeUnixNano, 0),
		historytest.Record(c1, historytest.Container("web", "p", "web", 1, false, b.UnixNano()), r1[0].TimeUnixNano, r1[4].TimeUnixNano, b.Add(6*time.Second).UnixNano()))
	return c0, c1, keysWhere(r0, func(logstore.Row) bool { return true }), keysWhere(r1, func(logstore.Row) bool { return true })
}

// T22 (AC3, AC5) — paging before from C0's end, three rows a page, reaches the chain's start with
// every row once and in order and one divider between C1 and C0, then container-start; chain=false
// stops at C0's start; the removed C1 serves its own history, removedAt set.
func TestHistoryCrossingBefore(t *testing.T) {
	g := newRig(t)
	c0, c1, k0, k1 := seedChain(t, g)
	var got []string
	query := cursorQ("before", theEnd, "") + "&limit=3"
	var p itPage
	for range 10 {
		var keys []string
		p, keys = g.get(t, c0, query)
		got = append(keys, got...)
		if p.Older == nil {
			break
		}
		query = "before=" + url.QueryEscape(*p.Older) + "&limit=3"
	}
	want := append(append(showKeys(c1, k1...), "D"), showKeys(c0, k0...)...)
	if !slices.Equal(got, want) || !p.ReachedStart || p.StartReason == nil || *p.StartReason != "container-start" {
		t.Errorf("crossing before:\n%v\nwant\n%v\nending reachedStart %v reason %v", got, want, p.ReachedStart, p.StartReason)
	}
	if p, keys := g.get(t, c0, cursorQ("before", theEnd, "")+"&chain=false"); !slices.Equal(keys, showKeys(c0, k0...)) || !p.ReachedStart {
		t.Errorf("chain=false: %v reachedStart %v, want C0's rows only and its start", keys, p.ReachedStart)
	}
	if p, keys := g.get(t, c1, cursorQ("before", theEnd, "")); !slices.Equal(keys, showKeys(c1, k1...)) || p.Container.RemovedAt == nil {
		t.Errorf("removed C1: %v removedAt %v, want its rows and removedAt", keys, p.Container.RemovedAt)
	}
}

// T23 (AC3) — paging after from C1's first row, three rows a page, collects C1's later rows, one
// divider, then every row of C0, each once, ending at newer = null.
func TestHistoryCrossingAfter(t *testing.T) {
	g := newRig(t)
	c0, c1, k0, k1 := seedChain(t, g)
	var got []string
	query := cursorQ("after", k1[0], c1) + "&limit=3"
	var p itPage
	for range 10 {
		var keys []string
		p, keys = g.get(t, c0, query)
		got = append(got, keys...)
		if p.Newer == nil {
			break
		}
		query = "after=" + url.QueryEscape(*p.Newer) + "&limit=3"
	}
	want := append(append(showKeys(c1, k1[1:]...), "D"), showKeys(c0, k0...)...)
	if !slices.Equal(got, want) || p.Newer != nil {
		t.Errorf("crossing after:\n%v\nwant\n%v", got, want)
	}
}

// T24 (D1; AC7) — the seam: before (T, stdout, OrdMax) returns nothing after T and the whole tie
// group at T; before (T, stderr, OrdMax) leaves out the stdout rows at T.
func TestHistorySeam(t *testing.T) {
	g := newRig(t)
	id := logstoretest.RandomHex(32)
	tt := time.Now().Add(-3 * time.Hour).Truncate(time.Second).Add(777)
	rows := []logstore.Row{row(id, tt.Add(-1), "stdout", 0, "T-1", loglevel.None), row(id, tt, "stderr", 0, "T err", loglevel.None),
		row(id, tt, "stdout", 0, "T out 0", loglevel.None), row(id, tt, "stdout", 1, "T out 1", loglevel.None), row(id, tt.Add(1), "stdout", 0, "T+1", loglevel.None)}
	g.write(t, id, rows)
	g.state.Put("host_01", historytest.Record(id, historytest.Container("seam", "", "", 0, false, tt.Add(-time.Second).UnixNano()), rows[0].TimeUnixNano, rows[4].TimeUnixNano, 0))
	k := func(i int) logstore.Key { return keyOf(rows[i]) }
	for _, r := range []struct {
		stream string
		want   []logstore.Key
	}{
		{"stdout", []logstore.Key{k(0), k(1), k(2), k(3)}},
		{"stderr", []logstore.Key{k(0), k(1)}},
	} {
		seam := logstore.Key{TimeUnixNano: tt.UnixNano(), Stream: r.stream, Ord: logstore.OrdMax}
		if _, got := g.get(t, id, cursorQ("before", seam, id)); !slices.Equal(got, showKeys(id, r.want...)) {
			t.Errorf("before (T, %s, OrdMax): %v, want %v", r.stream, got, showKeys(id, r.want...))
		}
	}
}

// T25 (D7; AC4) — a search follows the chain: a term only C1 holds is found paging before from C0
// across the divider and counted by the histogram; with chain=false neither finds it.
func TestHistorySearchFollowsTheChain(t *testing.T) {
	g := newRig(t)
	c0, c1, _, k1 := seedChain(t, g)
	q := "&q=unique-needle"
	if p, keys := g.get(t, c0, cursorQ("before", theEnd, "")+q); !slices.Equal(keys, append(showKeys(c1, k1[2]), "D")) || !p.ReachedStart {
		t.Errorf("chained search: %v reachedStart %v, want C1's one row then the divider", keys, p.ReachedStart)
	}
	if _, keys := g.get(t, c0, cursorQ("before", theEnd, "")+q+"&chain=false"); len(keys) != 0 {
		t.Errorf("chain=false search: %v, want nothing", keys)
	}
	for chain, want := range map[string]string{"true": `"total":1`, "false": `"total":0`} {
		res, body := serve(g.h, http.MethodGet, "/api/v1/hosts/host_01/containers/"+c0+"/logs/histogram?chain="+chain+q, "", "", g.cookie)
		if res.StatusCode != http.StatusOK || !strings.Contains(body, want) {
			t.Errorf("histogram chain=%s: %d %s, want %s", chain, res.StatusCode, body, want)
		}
	}
}
