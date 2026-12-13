package logstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
)

// fakeStore is an httptest store that records insert bodies; hold, when set, runs before the reply.
type fakeStore struct {
	mu     sync.Mutex
	bodies [][]byte
	hold   func(body []byte, r *http.Request)
}

func newFakeStore(t *testing.T, f *fakeStore) Config {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if r.URL.Path != "/insert/jsonline" || r.URL.RawQuery != insertPath[len("/insert/jsonline?"):] ||
			r.Header.Get("Content-Type") != "application/stream+json" || !ok || user != "logstore" || pass != "pw" {
			http.Error(w, "unexpected request", http.StatusTeapot)
			return
		}
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.bodies = append(f.bodies, body)
		f.mu.Unlock()
		if f.hold != nil {
			f.hold(body, r)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	return testConfig(t, srv.URL, "pw\n")
}

func testConfig(t *testing.T, url, password string) Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(path, []byte(password), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := FromEnv(mapEnv(EnvURL, url, EnvPasswordFile, path))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func mapEnv(kv ...string) func(string) (string, bool) {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func (f *fakeStore) lines(t *testing.T) []string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, b := range f.bodies {
		if len(b) > maxBodyBytes || len(b) == 0 || b[len(b)-1] != '\n' {
			t.Fatalf("a body of %d bytes is over 4 MiB or does not end in a newline", len(b))
		}
		parts := bytes.SplitAfter(b, []byte("\n")) // each line keeps its newline; the last part is empty
		for _, l := range parts[:len(parts)-1] {
			out = append(out, string(l))
		}
	}
	return out
}

// U3 (AC3) — every line sent is within 262,144 B with its newline and decodes; an over-limit
// message comes back as consecutive split sub-rows that rejoin to its ToValidUTF8 form, cut on
// rune boundaries; bodies are ≤ 4 MiB and keep input order; oversized metadata sends nothing.
func TestWriterSplitsUnderTheLimit(t *testing.T) {
	var fs fakeStore
	w, err := NewWriter(newFakeStore(t, &fs))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ts := time.Date(2026, 11, 18, 10, 0, 0, 1, time.UTC)
	base := Row{HostID: "host_a", ContainerID: strings.Repeat("ab", 32), TimeUnixNano: ts.UnixNano(), Stream: streamStdout,
		Level: loglevel.Warn, Container: Container{Name: "web-1", Image: "nginx:1", ComposeProject: "p", ComposeService: "web", ComposeNumber: 1}}
	if err := w.Write(ctx, []Row{base}); err != nil {
		t.Fatal(err)
	}
	empty := len(fs.lines(t)[0]) // the row's size with an empty message, measured from the wire
	fs.bodies = nil
	cases := []struct {
		name, msg string
		split     bool // Row.Split
		lines     int
	}{
		{"limit-1", strings.Repeat("a", maxRowBytes-1-empty), false, 1},
		{"limit", strings.Repeat("a", maxRowBytes-empty), false, 1},
		{"limit+1", strings.Repeat("a", maxRowBytes+1-empty), false, 2},
		{"quotes", strings.Repeat(`"`, 200_000), false, 2},
		{"control bytes", strings.Repeat("\x01\x1f\t", 50_000), false, 3},
		{"4-byte runes", "ab" + strings.Repeat("😀", 70_000), false, 2},
		{"3-byte runes", "a" + strings.Repeat("€", 100_000), false, 2},
		{"invalid run", "a\xff\xfe\xfdb", false, 1},
		{"wire piece", "short", true, 1},
	}
	var rows []Row
	for i, c := range cases {
		r := base
		r.Ordinal, r.Message, r.Split = uint32(10+i), c.msg, c.split
		rows = append(rows, r)
	}
	for i := range 10 { // pushes the total past one 4 MiB body
		r := base
		r.Ordinal, r.Message = uint32(100+i), strings.Repeat("z", 250_000)
		rows = append(rows, r)
	}
	if err := w.Write(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if len(fs.bodies) < 2 {
		t.Errorf("%d bodies; want the rows packed into at least 2", len(fs.bodies))
	}
	type piece struct {
		msg, split string
		ord        uint64
	}
	got := map[uint32][]piece{}
	var order []uint64
	for _, l := range fs.lines(t) {
		var m map[string]string
		if len(l) > maxRowBytes || json.Unmarshal([]byte(l), &m) != nil {
			t.Fatalf("a line of %d bytes is over the limit or does not decode", len(l))
		}
		ord, err := strconv.ParseUint(m["ord"], 10, 64)
		if err != nil || len(m["ord"]) != 13 || m["_time"] != "2026-11-18T10:00:00.000000001Z" || m["host_id"] != "host_a" ||
			m["log_stream"] != "stdout" || m["level"] != "warn" || m["compose_number"] != "1" || m["image"] != "nginx:1" {
			t.Fatalf("line fields wrong: %v", map[string]string{"ord": m["ord"], "_time": m["_time"], "level": m["level"]})
		}
		order = append(order, ord)
		got[uint32(ord/1000)] = append(got[uint32(ord/1000)], piece{m["_msg"], m["split"], ord})
	}
	for i := 1; i < len(order); i++ {
		if order[i] <= order[i-1] {
			t.Fatalf("input order lost: ord %d after %d", order[i], order[i-1])
		}
	}
	for i, c := range cases {
		ps := got[uint32(10+i)]
		var joined strings.Builder
		for j, p := range ps {
			wantSplit := "true"
			if len(ps) == 1 && !c.split {
				wantSplit = ""
			}
			if p.ord != OrdOf(uint32(10+i), uint16(j)) || p.split != wantSplit || !utf8.ValidString(p.msg) {
				t.Errorf("%s piece %d: ord %d split %q valid %v", c.name, j, p.ord, p.split, utf8.ValidString(p.msg))
			}
			joined.WriteString(p.msg)
		}
		if len(ps) != c.lines || joined.String() != strings.ToValidUTF8(c.msg, "�") {
			t.Errorf("%s: %d lines rejoining to %d bytes; want %d lines rejoining to the message", c.name, len(ps), joined.Len(), c.lines)
		}
	}

	sent := len(fs.bodies)
	big := base
	big.Container.Image = strings.Repeat("i", maxRowBytes)
	if err := w.Write(ctx, []Row{base, big}); !errors.Is(err, ErrRowTooLarge) || len(fs.bodies) != sent {
		t.Errorf("oversized metadata: %v and %d new requests; want ErrRowTooLarge and none", err, len(fs.bodies)-sent)
	}
}

// U4 (AC3; invariant 9) — while the store holds host A's body, host B's Write completes: the
// Writer shares no lock, queue or connection cap across hosts.
func TestWriterSharesNothingAcrossHosts(t *testing.T) {
	release, arrived := make(chan struct{}), make(chan struct{}, 1)
	fs := fakeStore{hold: func(body []byte, r *http.Request) {
		if bytes.Contains(body, []byte(`"host_id":"host_a"`)) {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
	}}
	w, err := NewWriter(newFakeStore(t, &fs))
	if err != nil {
		t.Fatal(err)
	}
	row := func(host string) []Row {
		return []Row{{HostID: host, ContainerID: strings.Repeat("cd", 32), TimeUnixNano: 1, Stream: streamStderr, Message: "m"}}
	}
	errA := make(chan error, 1)
	go func() { errA <- w.Write(t.Context(), row("host_a")) }()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("host A's body never reached the store")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := w.Write(ctx, row("host_b")); err != nil {
		t.Fatalf("host B's Write waited on host A's: %v", err)
	}
	select {
	case err := <-errA:
		t.Fatalf("host A's Write finished before its body was released: %v", err)
	default:
	}
	close(release)
	select {
	case err := <-errA:
		if err != nil {
			t.Fatalf("host A's Write: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("host A's Write did not finish after release")
	}
}

// L1 (L1-M8-B25 AC5; D10) — FromSub skips a split line's stored prefix and sends nothing for a
// whole one; a row's pieces never straddle two bodies; a refused row is a *RowError naming its
// index, and nothing is sent.
func TestWriterArchiverDelta(t *testing.T) {
	var fs fakeStore
	w, err := NewWriter(newFakeStore(t, &fs))
	if err != nil {
		t.Fatal(err)
	}
	base := Row{HostID: "host_a", ContainerID: strings.Repeat("ef", 32), TimeUnixNano: 7, Stream: streamStdout}
	long := base
	long.Ordinal, long.Message = 1, strings.Repeat("x", 3*maxRowBytes) // 4 pieces
	ords := func() []uint64 {
		var out []uint64
		for _, l := range fs.lines(t) {
			var m map[string]string
			_ = json.Unmarshal([]byte(l), &m)
			o, _ := strconv.ParseUint(m["ord"], 10, 64)
			out = append(out, o)
		}
		fs.bodies = nil
		return out
	}
	for _, c := range []struct {
		name    string
		fromSub uint16
		want    []uint64
	}{
		{"whole", 0, []uint64{1000, 1001, 1002, 1003}},
		{"prefix stored", 2, []uint64{1002, 1003}},
		{"all stored", 4, nil},
		{"past the end", 999, nil},
	} {
		r := long
		r.FromSub = c.fromSub
		if err := w.Write(t.Context(), []Row{r}); err != nil {
			t.Fatal(err)
		}
		if got := ords(); !slices.Equal(got, c.want) {
			t.Errorf("%s: ords %v, want %v", c.name, got, c.want)
		}
	}

	// 15 one-line rows of 250 KiB leave room for the next row's first piece but not its second:
	// the 2-piece row must start a new body.
	var rows []Row
	for i := range 15 {
		r := base
		r.Ordinal, r.Message = uint32(10+i), strings.Repeat("y", 250<<10)
		rows = append(rows, r)
	}
	two := base
	two.Ordinal, two.Message = 99, strings.Repeat("z", maxRowBytes+150_000)
	if err := w.Write(t.Context(), append(rows, two)); err != nil {
		t.Fatal(err)
	}
	fs.mu.Lock()
	for i, b := range fs.bodies {
		if n := bytes.Count(b, []byte(`"ord":"0000000099`)); n != 0 && n != 2 {
			t.Errorf("body %d holds %d of the 2-piece row's pieces; want both or none", i, n)
		}
	}
	fs.bodies = nil
	fs.mu.Unlock()

	bad := base
	bad.Stream = "stdin"
	err = w.Write(t.Context(), []Row{base, base, bad})
	var re *RowError
	if !errors.As(err, &re) || re.Index != 2 || !errors.Is(err, ErrInvalidRequest) || len(fs.bodies) != 0 {
		t.Errorf("invalid third row: %v (%d bodies sent); want *RowError{Index: 2} wrapping ErrInvalidRequest and none", err, len(fs.bodies))
	}
	big := base
	big.Container.Image = strings.Repeat("i", maxRowBytes)
	if err := w.Write(t.Context(), []Row{big}); !errors.As(err, &re) || re.Index != 0 || !errors.Is(err, ErrRowTooLarge) {
		t.Errorf("oversized metadata: %v; want *RowError{Index: 0} wrapping ErrRowTooLarge", err)
	}
}
