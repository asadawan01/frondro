package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/demand"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The host reload through the real proxy: a real hosts.Registry and Reloader over a scripted file
// and the real parser, and the real demand manager behind countingDemand. proxyHost (host_01) is
// the host that stays; removedHost is added and removed (spec L1-M3-B14 T10, T11).

const removedHost = "host_02"

// registryFile is a persistence file holding the fixture user and hostIDs.
func registryFile(hostIDs ...string) []byte {
	hs := make([]string, 0, len(hostIDs))
	for _, id := range hostIDs {
		hs = append(hs, fmt.Sprintf(`{"host_id":%q,"name":%q,"description":""}`, id, id))
	}
	return fmt.Appendf(nil, `{"users":[{"username":"admin","password_hash":%q}],"hosts":[%s]}`, fixtureHash(), strings.Join(hs, ","))
}

// hookAuthorizer allows everything and runs onContainer, once, inside the first CanViewContainer
// call: between the proxy's membership check and its Acquire.
type hookAuthorizer struct{ onContainer atomic.Pointer[func()] }

func (a *hookAuthorizer) CanViewHost(context.Context, auth.User, string) (bool, error) {
	return true, nil
}

func (a *hookAuthorizer) CanViewContainer(context.Context, auth.User, string, string) (bool, error) {
	if f := a.onContainer.Swap(nil); f != nil {
		(*f)()
	}
	return true, nil
}

// CanAdminister fails closed: no reload path asks it (spec L1-M7-B20 D14).
func (a *hookAuthorizer) CanAdminister(context.Context, auth.User) (bool, error) {
	return false, nil
}

// tally is a holder that counts what it dropped across passes.
type tally struct {
	hosts.Holder
	dropped atomic.Int64
}

func (c *tally) RetainHosts(keep func(string) bool) int {
	n := c.Holder.RetainHosts(keep)
	c.dropped.Add(int64(n))
	return n
}

type reloadProxy struct {
	handler, refresh http.Handler
	released         *tally // demand entries the sweeps dropped
	authorizer       *hookAuthorizer
	control          *proxyControl
	demand           *countingDemand
	manager          *demand.Manager
	registry         *hosts.Registry
	reloader         *hosts.Reloader
	file             atomic.Pointer[[]byte]
}

// newReloadProxy starts from a registry holding both hosts. holders follow demand in sweep order.
func newReloadProxy(t *testing.T, cfg demand.Config, log *slog.Logger, holders ...hosts.NamedHolder) *reloadProxy {
	t.Helper()
	f := &reloadProxy{authorizer: &hookAuthorizer{}, control: &proxyControl{}}
	cfg.Control, cfg.RenewInterval, cfg.LeaseDuration, cfg.EntryTTL, cfg.Logger = f.control, 20*time.Second, 45*time.Second, 150*time.Second, log
	var err error
	if f.manager, err = demand.New(cfg); err != nil {
		t.Fatalf("demand.New: %v", err)
	}
	f.demand = &countingDemand{inner: f.manager}
	loaded := registryFile(proxyHost, removedHost)
	f.file.Store(&loaded)
	store, err := persistence.Parse("persistence.json", loaded)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	f.registry, f.released = hosts.NewRegistry(store), &tally{Holder: f.manager}
	f.reloader, err = hosts.NewReloader(hosts.ReloadConfig{
		Registry: f.registry, Path: "persistence.json", Loaded: loaded, Interval: time.Second,
		Read:    func() ([]byte, error) { return *f.file.Load(), nil },
		Parse:   func(data []byte) (persistence.Hosts, error) { return persistence.Parse("persistence.json", data) },
		Holders: append([]hosts.NamedHolder{{Name: "demand", Holder: f.released}}, holders...), Logger: log,
	})
	if err != nil {
		t.Fatalf("NewReloader: %v", err)
	}
	p := &centrifugoProxy{log: log, authorizer: f.authorizer, demand: f.demand, hosts: f.registry,
		ttl: defaultSubscriptionTTL, now: func() time.Time { return fixtureNow }}
	f.handler = proxySecret(log, proxySecretValue, http.HandlerFunc(p.subscribe))
	f.refresh = proxySecret(log, proxySecretValue, http.HandlerFunc(p.subRefresh))
	return f
}

// reload rewrites the file to hold hostIDs and runs one pass.
func (f *reloadProxy) reload(hostIDs ...string) {
	data := registryFile(hostIDs...)
	f.file.Store(&data)
	f.reloader.Reload(context.Background())
}

func (f *reloadProxy) hook(h http.Handler, path, channel string) (int, string) {
	secret := proxySecretValue
	res, body := postHookTo(h, http.MethodPost, path, &secret, hookBody(proxyUser, channel), nil)
	return res.StatusCode, strings.TrimSpace(body)
}

func (f *reloadProxy) stops() []string {
	var out []string
	for _, c := range f.control.snapshot() {
		if strings.HasPrefix(c, "stop") {
			out = append(out, c)
		}
	}
	return out
}

// T10 (spec L1-M3-B14) — a removed host through the proxy: its refreshes expire with no demand
// call, its entries are gone with no Stop*, the kept host still refreshes, and an Acquire that
// lands after the flip (window a: membership passed before it) is released by the next pass
// (AC3, AC6; D5-D8).
func TestReloadReleasesRemovedHostThroughTheProxy(t *testing.T) {
	logsX := demand.Key{HostID: removedHost, ContainerID: containerID, StreamType: demand.StreamTypeLogs}
	t.Run("refresh_expires_and_demand_released", func(t *testing.T) {
		f := newReloadProxy(t, demand.Config{MaxEntries: 1024, MaxEntriesPerHost: 256, Now: func() time.Time { return fixtureNow }},
			logging.New(io.Discard, slog.LevelInfo))
		for _, ch := range []string{centrifugo.LogsChannel(removedHost, containerID), centrifugo.StatsChannel(removedHost, containerID),
			centrifugo.LogsChannel(proxyHost, containerID)} {
			if code, body := f.hook(f.handler, proxyPath, ch); code != http.StatusOK || body != allowJSON() {
				t.Fatalf("subscribe %s = %d %s, want 200 %s", ch, code, body, allowJSON())
			}
		}
		f.demand.reset(nil)
		f.reload(proxyHost)
		for _, ch := range []string{centrifugo.LogsChannel(removedHost, containerID), centrifugo.StatsChannel(removedHost, containerID)} {
			if code, body := f.hook(f.refresh, refreshPath, ch); code != http.StatusOK || body != expiredJSON {
				t.Errorf("refresh %s = %d %s, want 200 %s", ch, code, body, expiredJSON)
			}
		}
		if calls, _ := f.demand.snapshot(); len(calls) != 0 {
			t.Errorf("demand calls %v on the removed host's refreshes, want none (D8)", calls)
		}
		if err := f.manager.Renew(logsX); !errors.Is(err, demand.ErrNoDemand) || f.manager.HostLen(removedHost) != 0 || len(f.stops()) != 0 {
			t.Errorf("Renew = %v, HostLen = %d, stops %v; want ErrNoDemand, 0 and no Stop*", err, f.manager.HostLen(removedHost), f.stops())
		}
		if code, body := f.hook(f.refresh, refreshPath, centrifugo.LogsChannel(proxyHost, containerID)); code != http.StatusOK || body != allowJSON() {
			t.Errorf("the kept host's refresh = %d %s, want 200 %s", code, body, allowJSON())
		}
	})
	t.Run("window_a_released_by_the_next_pass", func(t *testing.T) {
		f := newReloadProxy(t, demand.Config{MaxEntries: 1024, MaxEntriesPerHost: 256, Now: func() time.Time { return fixtureNow }},
			logging.New(io.Discard, slog.LevelInfo))
		removeNow := func() { f.reload(proxyHost) }
		f.authorizer.onContainer.Store(&removeNow)
		if code, _ := f.hook(f.handler, proxyPath, centrifugo.LogsChannel(removedHost, containerID)); code != http.StatusOK {
			t.Fatalf("subscribe racing the removal = %d, want 200: membership passed before the flip", code)
		}
		if n, starts := f.manager.HostLen(removedHost), f.control.snapshot(); n != 1 || !slices.Equal(starts, []string{"start logs"}) {
			t.Fatalf("HostLen = %d, control %v; want the late Acquire's one entry and one start", n, starts)
		}
		f.reloader.Reload(context.Background())
		if n := f.manager.HostLen(removedHost); n != 0 || len(f.stops()) != 0 {
			t.Errorf("after the next pass HostLen = %d, stops %v; want 0 and no Stop*", n, f.stops())
		}
	})
}

// T11 (spec L1-M3-B14) — the M3 risk: 101 remove/add flips of host_02 race live subscribe, refresh
// and Release traffic on both hosts, admitted log batches, and the started demand manager's
// renewal passes. Nothing panics or deadlocks; after quiesce and one more pass host_02 holds no
// demand and no dedupe partition, every host_01 reference still renews, and host_02's per-host
// count is exact: re-added, it takes its whole cap. `-race` is not run (CGO_ENABLED=0, D16); this
// is the substitute, read with the §6.4 lock graph (AC6, AC8; invariants 5, 9).
func TestReloadRacingLiveDemand(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	const perHostCap, flips, workers = 16, 101, 8 // odd, so the flips start and end on a removal
	ctx := context.Background()
	log := logging.New(io.Discard, slog.LevelInfo)
	delivered := func(context.Context, subjects.Telemetry, *messagingv1.LogBatch, *natsjs.MsgMetadata) error {
		return nil
	}
	guard, err := jetstream.NewDedupe(jetstream.DedupeConfig{Next: delivered, MaxEntries: 64, Window: time.Minute})
	if err != nil {
		t.Fatalf("NewDedupe: %v", err)
	}
	tick := make(chan time.Time)
	f := newReloadProxy(t, demand.Config{MaxEntries: 1024, MaxEntriesPerHost: perHostCap, Tick: tick}, log,
		hosts.NamedHolder{Name: "logs_dedupe", Holder: guard})
	if err := f.manager.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = f.manager.Close(ctx) }()
	cids := []string{strings.Repeat("a1", 32), strings.Repeat("b2", 32), strings.Repeat("c3", 32), strings.Repeat("d4", 32)}

	stop, done := make(chan struct{}), make(chan struct{})
	var ops atomic.Int64
	var wg, traffic sync.WaitGroup
	held := make([]map[demand.Key]int, workers) // host_01 references each worker still holds
	for w := range workers {
		held[w] = map[demand.Key]int{}
		traffic.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				host := []string{proxyHost, removedHost}[(w+i)%2]
				kind, st := centrifugo.LogsChannel, demand.StreamTypeLogs
				if i%3 == 0 {
					kind, st = centrifugo.StatsChannel, demand.StreamTypeStats
				}
				cid := cids[(w*5+i)%len(cids)]
				k := demand.Key{HostID: host, ContainerID: cid, StreamType: st}
				switch code, _ := f.hook(f.handler, proxyPath, kind(host, cid)); {
				case code == http.StatusOK && host == proxyHost:
					held[w][k]++
				case code != http.StatusOK && code != http.StatusForbidden:
					t.Errorf("subscribe %s = %d, want 200 or the unregistered 403", kind(host, cid), code)
				}
				f.hook(f.refresh, refreshPath, kind(host, cid))
				if host == proxyHost && held[w][k] > 1 { // hand one of two back, keep the other
					f.demand.Release(ctx, k)
					held[w][k]--
				}
				ops.Add(1)
			}
		})
	}
	traffic.Go(func() { // a lane admitting batches: membership first, as the consumers check it
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for _, h := range []string{proxyHost, removedHost} {
				if ok, _ := f.registry.Registered(ctx, h); ok {
					_ = guard.Handle(ctx, subjects.Telemetry{HostID: h}, &messagingv1.LogBatch{BatchId: fmt.Sprint(i),
						ContainerId: cids[i%len(cids)], StreamGeneration: "g", FirstSequence: uint64(i), LastSequence: uint64(i)}, nil)
				}
			}
		}
	})
	traffic.Go(func() { // the demand manager's renewal passes, driven as fast as it takes them
		for {
			select {
			case tick <- time.Now():
				time.Sleep(time.Millisecond)
			case <-stop:
				return
			}
		}
	})
	wg.Go(func() {
		defer close(done)
		for i := range flips {
			for want := ops.Load() + workers; ops.Load() < want; {
				runtime.Gosched()
			}
			if i%2 == 0 {
				f.reload(proxyHost)
			} else {
				f.reload(proxyHost, removedHost)
			}
		}
		close(stop)
		traffic.Wait()
	})
	start := time.Now()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the flips and the traffic did not finish within 10s: a deadlock or a stall")
	}
	wg.Wait()
	t.Logf("%d flips under %d traffic ops in %v; the sweeps released %d host_02 demand entries mid-run",
		flips, ops.Load(), time.Since(start).Round(time.Millisecond), f.released.dropped.Load())
	if f.released.dropped.Load() == 0 {
		t.Error("no sweep released any host_02 demand during the flips: the race was not exercised")
	}

	f.reloader.Reload(ctx) // flips ended on {host_01}; one more pass releases window (a) and (b)
	if n, s, m := f.manager.HostLen(removedHost), guard.HostSeenLen(removedHost), guard.HostMarkLen(removedHost); n != 0 || s != 0 || m != 0 {
		t.Errorf("after quiesce host_02 holds %d demand entries, %d batch ids and %d marks; want none", n, s, m)
	}
	for w := range workers {
		for k, refs := range held[w] {
			if err := f.manager.Renew(k); refs > 0 && err != nil {
				t.Errorf("host_01's %v (held %d) renews %v, want nil", k, refs, err)
			}
		}
	}
	f.reload(proxyHost, removedHost)
	for i := range perHostCap {
		k := demand.Key{HostID: removedHost, ContainerID: fmt.Sprintf("%064x", i), StreamType: demand.StreamTypeLogs}
		if err := f.manager.Acquire(ctx, k); err != nil {
			t.Fatalf("re-added host_02's key %d of %d = %v, want its whole cap: perHost is exact", i+1, perHostCap, err)
		}
	}
}
