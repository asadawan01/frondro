package hosts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// reloadHash is generated once per package: a cost-10 bcrypt costs tens of ms.
var reloadHash = sync.OnceValue(func() string {
	h, err := bcrypt.GenerateFromPassword([]byte("b14-reload-password"), persistence.MinBcryptCost)
	if err != nil {
		panic(err)
	}
	return string(h)
})

// registryDoc is a persistence file holding one user with hash and the given hosts, in order.
func registryDoc(hash string, hostIDs ...string) []byte {
	hs := make([]string, 0, len(hostIDs))
	for _, id := range hostIDs {
		hs = append(hs, fmt.Sprintf(`{"host_id":%q,"name":"Host %s","description":""}`, id, id))
	}
	return fmt.Appendf(nil, `{"users":[{"username":"admin","password_hash":%q}],"hosts":[%s]}`, hash, strings.Join(hs, ","))
}

// read is one scripted Read result.
type read struct {
	data []byte
	err  error
}

// reloadFixture drives a real Registry and Reloader over scripted reads and the real parser.
type reloadFixture struct {
	reg     *Registry
	rl      *Reloader
	logs    *bytes.Buffer
	reads   []read
	parses  int
	events  []string // "onchange +[..] -[..]" and "sweep keep=<bool> registered=<bool>" in call order
	now     time.Time
	watched string // the host the recording holder reports on
}

type recordingHolder struct{ f *reloadFixture }

// RetainHosts records keep(watched) and Registered(watched) at the moment it runs, which is what
// proves the flip happened before any holder (D5).
func (h recordingHolder) RetainHosts(keep func(string) bool) int {
	ok, _ := h.f.reg.Registered(context.Background(), h.f.watched)
	h.f.events = append(h.f.events, fmt.Sprintf("sweep keep=%t registered=%t", keep(h.f.watched), ok))
	return 0
}

func newReloadFixture(t *testing.T, loaded []byte) *reloadFixture {
	t.Helper()
	store, err := persistence.Parse("persistence.json", loaded)
	if err != nil {
		t.Fatalf("Parse(loaded): %v", err)
	}
	f := &reloadFixture{reg: NewRegistry(store), logs: &bytes.Buffer{}, now: time.Date(2026, 10, 11, 9, 0, 0, 0, time.UTC), watched: "host_x"}
	f.rl, err = NewReloader(ReloadConfig{
		Registry: f.reg, Path: "persistence.json", Loaded: loaded, Interval: 5 * time.Second,
		Read: func() ([]byte, error) {
			r := f.reads[0]
			f.reads = f.reads[1:]
			return r.data, r.err
		},
		Parse: func(data []byte) (persistence.Hosts, error) {
			f.parses++
			return persistence.Parse("persistence.json", data)
		},
		Holders: []NamedHolder{{"recorder", recordingHolder{f}}},
		OnChange: func(added, removed []string) {
			f.events = append(f.events, fmt.Sprintf("onchange +%v -%v", added, removed))
		},
		Logger: slog.New(slog.NewJSONHandler(f.logs, nil)),
		Now:    func() time.Time { return f.now },
	})
	if err != nil {
		t.Fatalf("NewReloader: %v", err)
	}
	return f
}

// lines counts the log lines whose msg is msg and returns the last one decoded.
func (f *reloadFixture) lines(msg string) (int, map[string]any) {
	n, last := 0, map[string]any(nil)
	for _, raw := range strings.Split(strings.TrimSpace(f.logs.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(raw), &m) == nil && m["msg"] == msg {
			n, last = n+1, m
		}
	}
	return n, last
}

func (f *reloadFixture) ids(t *testing.T) []string {
	t.Helper()
	list, err := f.reg.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	ids := make([]string, 0, len(list))
	for _, h := range list {
		ids = append(ids, h.ID)
	}
	return ids
}

// T3 (spec L1-M3-B14) — one pass at a time, through the real parser: an added host is visible in
// file order, a removed one is gone before any holder runs, unchanged bytes are never parsed, a
// malformed or users-only-invalid file is logged once and keeps the registry, and a read error is
// rate-limited and keeps it too. Every row sweeps the holders and never logs the hash (AC2, AC3,
// AC5; D2-D6, D13).
func TestReloaderPass(t *testing.T) {
	ctx := context.Background()
	hash := reloadHash()
	withA, withAX := registryDoc(hash, "host_a"), registryDoc(hash, "host_a", "host_x")
	unreadable := errors.New("open persistence.json: no such file or directory")
	for _, row := range []struct {
		name   string
		loaded []byte
		reads  []read
		check  func(t *testing.T, f *reloadFixture)
	}{
		{"add", withA, []read{{data: withAX}}, func(t *testing.T, f *reloadFixture) {
			if ok, err := f.reg.Registered(ctx, "host_x"); !ok || err != nil {
				t.Errorf("Registered(host_x) = %v, %v; want true", ok, err)
			}
			if h, err := f.reg.Get(ctx, "host_x"); err != nil || h.Name != "Host host_x" {
				t.Errorf("Get(host_x) = %v, %v", h, err)
			}
			if ids := f.ids(t); !slices.Equal(ids, []string{"host_a", "host_x"}) {
				t.Errorf("List = %v, want file order [host_a host_x]", ids)
			}
			if want := []string{"onchange +[host_x] -[]", "sweep keep=true registered=true"}; !slices.Equal(f.events, want) {
				t.Errorf("events %v, want %v", f.events, want)
			}
			if n, l := f.lines("host registry reloaded"); n != 1 || l["users"] != "not reloaded" || l["hosts"] != float64(2) {
				t.Errorf("%d reloaded lines, last %v; want one with hosts=2, users=not reloaded", n, l)
			}
		}},
		{"remove", withAX, []read{{data: withA}}, func(t *testing.T, f *reloadFixture) {
			if _, err := f.reg.Get(ctx, "host_x"); !errors.Is(err, ErrHostNotFound) {
				t.Errorf("Get(host_x) error %v, want ErrHostNotFound", err)
			}
			if want := []string{"onchange +[] -[host_x]", "sweep keep=false registered=false"}; !slices.Equal(f.events, want) {
				t.Errorf("events %v, want %v: membership flips before OnChange and every holder (D5)", f.events, want)
			}
		}},
		{"unchanged_bytes", withAX, []read{{data: bytes.Clone(withAX)}, {data: withAX}}, func(t *testing.T, f *reloadFixture) {
			if n, _ := f.lines("host registry reloaded"); f.parses != 0 || n != 0 {
				t.Errorf("%d parses and %d reloaded lines, want none for unchanged bytes", f.parses, n)
			}
			if len(f.events) != 2 {
				t.Errorf("events %v, want the holder swept on both ticks", f.events)
			}
		}},
		{"malformed_then_valid", withA, []read{{data: []byte(`{"users":[`)}, {data: []byte(`{"users":[`)}, {data: withAX}},
			func(t *testing.T, f *reloadFixture) {
				if n, _ := f.lines("host registry rejected, keeping the previous registry"); n != 1 || f.parses != 2 {
					t.Errorf("%d rejected lines after %d parses, want 1 line and 2 parses (bad once, then the valid file)", n, f.parses)
				}
				if ids := f.ids(t); !slices.Equal(ids, []string{"host_a", "host_x"}) {
					t.Errorf("List = %v, want the later valid file applied", ids)
				}
			}},
		{"users_only_fault", withA, []read{{data: registryDoc("not-a-bcrypt-hash", "host_a", "host_x")}}, func(t *testing.T, f *reloadFixture) {
			n, l := f.lines("host registry rejected, keeping the previous registry")
			if ids := f.ids(t); n != 1 || !slices.Equal(ids, []string{"host_a"}) || !strings.Contains(fmt.Sprint(l["error"]), "password_hash") {
				t.Errorf("%d rejected lines (%v), List = %v; want one naming password_hash and hosts unchanged", n, l, ids)
			}
		}},
		{"read_errors_rate_limited", withA, []read{{err: unreadable}, {err: unreadable}, {err: unreadable}}, func(t *testing.T, f *reloadFixture) {
			n, l := f.lines("host registry unreadable, keeping the previous registry")
			if n != 1 || l["read_errors"] != float64(1) {
				t.Errorf("%d unreadable lines, last %v; want exactly one within the minute", n, l)
			}
			if ids := f.ids(t); !slices.Equal(ids, []string{"host_a"}) || len(f.events) != 3 {
				t.Errorf("List = %v, events %v; want the previous registry kept and the holder swept on every tick", ids, f.events)
			}
			f.now = f.now.Add(readWarnEvery)
			f.reads = []read{{err: unreadable}}
			f.rl.Reload(ctx)
			if n, l := f.lines("host registry unreadable, keeping the previous registry"); n != 2 || l["read_errors"] != float64(3) {
				t.Errorf("%d unreadable lines, last %v; want a second a minute later counting the 3 errors since", n, l)
			}
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newReloadFixture(t, row.loaded)
			f.reads = row.reads
			for range len(row.reads) {
				f.rl.Reload(ctx)
			}
			row.check(t, f)
			if strings.Contains(f.logs.String(), hash) {
				t.Errorf("a log line carries the password hash:\n%s", f.logs)
			}
		})
	}
}

// T4 (spec L1-M3-B14) — the owned goroutine: Stop before Start is a no-op, a second Start errors,
// ticks at Interval run passes, and Stop joins, logs once and is idempotent (AC7; D14).
func TestReloaderLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, err := persistence.Parse("p", registryDoc(reloadHash(), "host_a"))
		if err != nil {
			t.Fatal(err)
		}
		logs := &bytes.Buffer{}
		var reads atomic.Int32
		loaded := registryDoc(reloadHash(), "host_a")
		rl, err := NewReloader(ReloadConfig{
			Registry: NewRegistry(store), Loaded: loaded, Interval: 5 * time.Second,
			Read:   func() ([]byte, error) { reads.Add(1); return loaded, nil },
			Parse:  func([]byte) (persistence.Hosts, error) { return store, nil },
			Logger: slog.New(slog.NewJSONHandler(logs, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rl.Stop(t.Context()); err != nil {
			t.Fatalf("Stop before Start = %v, want a no-op", err)
		}
		if err := rl.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if err := rl.Start(t.Context()); err == nil {
			t.Error("a second Start succeeded")
		}
		time.Sleep(15 * time.Second)
		synctest.Wait()
		if n := reads.Load(); n != 3 {
			t.Errorf("%d passes in 15s at a 5s interval, want 3", n)
		}
		for range 2 {
			if err := rl.Stop(t.Context()); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}
		if n := strings.Count(logs.String(), `"msg":"host registry reload stopped"`); n != 1 {
			t.Errorf("%d stopped lines, want 1:\n%s", n, logs)
		}
		time.Sleep(time.Minute)
		if n := reads.Load(); n != 3 {
			t.Errorf("%d passes after Stop, want none beyond 3", n)
		}
	})
}
