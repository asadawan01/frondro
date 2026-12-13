//go:build integration

package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
)

// I1–I3 (spec §10): the writer against the pinned raw tier, run from the local image (--pull
// never, loopback). A missing Docker or image skips as "blocked", which is not a pass.

const itLabel = "b02-metrics-writer-it"

var shared struct {
	once    sync.Once
	tiers   *metricstoretest.Tiers
	blocked string
	err     error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if t := shared.tiers; t != nil {
		t.Remove()
	}
	os.Exit(code)
}

// docker drives the CLI for metricstoretest; tests are the only place the CLI may run (Rule C).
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

// recording is the real client with each raw import's 2xx time and each successful rollup
// import's series recorded.
type recording struct {
	*metricstore.Client
	mu     sync.Mutex
	ok     []time.Time
	all    int
	rolled [][]metricstore.Series
}

func (r *recording) Import(ctx context.Context, tier metricstore.Tier, series []metricstore.Series) error {
	err := r.Client.Import(ctx, tier, series)
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case tier == metricstore.Rollup && err == nil:
		r.rolled = append(r.rolled, series)
	case tier == metricstore.Raw:
		r.all++
		if err == nil {
			r.ok = append(r.ok, time.Now())
		}
	}
	return err
}

func (r *recording) rollups() [][]metricstore.Series {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.rolled)
}

func (r *recording) imports() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.ok)
}

func rawTier(t *testing.T) (*metricstoretest.Tiers, *recording) {
	t.Helper()
	shared.once.Do(func() { shared.tiers, shared.blocked, shared.err = metricstoretest.Start(docker, itLabel) })
	switch {
	case shared.blocked != "":
		t.Skip("blocked: " + shared.blocked)
	case shared.err != nil:
		t.Fatalf("starting the stores: %v", shared.err)
	}
	return shared.tiers, newRecording(t, shared.tiers)
}

// newRecording is a fresh client of tiers, recorded.
func newRecording(t *testing.T, tiers *metricstoretest.Tiers) *recording {
	t.Helper()
	cfg, err := metricstore.FromEnv(tiers.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	c, err := metricstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &recording{Client: c}
}

// itTuning is the shipped W (defaultTuning: 20 s against the pinned 5 s flush, L2-M1-B07), with
// the unit harness's short cadences; the rollup's steps are 4 minutes, with half the production
// visibility wait (L2-M1-B03 §6.2).
func itTuning() tuning {
	tn := testTuning()
	tn.DurableWait, tn.AckWait, tn.ProgressEvery, tn.StopGrace = defaultTuning().DurableWait, 30*time.Second, 10*time.Second, time.Second
	tn.RollupChunk, tn.RollupJobContainers, tn.RollupJobBudget, tn.RollupSearchSlots = 4*time.Minute, 64, 2*time.Second, 4
	tn.RollupVisibleWait, tn.RollupRetentionGuard, tn.RollupImportBytes = 15*time.Second, time.Minute, 4<<20
	return tn
}

func exportAll(t *testing.T, tiers *metricstoretest.Tiers, c *metricstore.Client, host string, ids ...string) []metricstore.Series {
	t.Helper()
	if err := tiers.Raw.ForceFlush(t.Context()); err != nil { // visibility only, never durability (gotcha 6)
		t.Fatal(err)
	}
	var out []metricstore.Series
	for _, id := range ids {
		s, err := c.Export(t.Context(), metricstore.Raw, metricstore.Scope{HostID: host, ContainerID: id}, time.Now().Add(-time.Hour), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, s...)
	}
	slices.SortFunc(out, func(a, b metricstore.Series) int {
		return strings.Compare(a.Scope.ContainerID+a.Name, b.Scope.ContainerID+b.Name)
	})
	return out
}

// I1 (AC4, AC1 no duplicate) — a two-container batch 10 minutes old reaches the real raw tier as
// exactly its §6.5 series, values bit for bit, ms timestamps and labels; the same batch again,
// as a new stream message, leaves the export unchanged.
func TestIntegrationImportIntoRawTier(t *testing.T) {
	tiers, store := rawTier(t)
	h := newHarness(t, nil)
	tn := itTuning()
	r := h.start(tn, store, nil)
	ids := []string{metricstoretest.RandomHex(32), metricstoretest.RandomHex(32)}
	b := batchOf("host_a", partOf(1, time.Now().Add(-10*time.Minute), 3), partOf(2, time.Now().Add(-10*time.Minute), 2))
	b.Containers[0].ContainerId, b.Containers[1].ContainerId = ids[0], ids[1]
	b.Containers[1].Identity.ComposeProject = ""
	h.send(b)
	await(t, tn.DurableWait+15*time.Second, "the batch acked", func() bool { return r.written("host_a") == 1 })
	want := convert("host_a", b).series
	for i := range want {
		if len(want[i].Labels) == 0 {
			want[i].Labels = nil
		}
	}
	slices.SortFunc(want, func(a, b metricstore.Series) int {
		return strings.Compare(a.Scope.ContainerID+a.Name, b.Scope.ContainerID+b.Name)
	})
	got := exportAll(t, tiers, store.Client, "host_a", ids...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("export:\n%+v\nwant:\n%+v", got, want)
	}
	h.send(b)
	await(t, tn.DurableWait+15*time.Second, "the replay acked", func() bool { return r.written("host_a") == 2 })
	if again := exportAll(t, tiers, store.Client, "host_a", ids...); !reflect.DeepEqual(again, want) {
		t.Errorf("export after the replay:\n%+v\nwant it unchanged", again)
	}
}

// I2 (AC1 backlog, AC5) — with the raw tier stopped nothing is acked and readiness says so; once
// it starts, every held batch is acked within W + 15 s, exported with strictly increasing
// timestamps and exactly the samples published.
func TestIntegrationRawTierStopHoldsBacklog(t *testing.T) {
	tiers, store := rawTier(t)
	h := newHarness(t, nil)
	tn := itTuning()
	r := h.start(tn, store, nil)
	r.awaitProbe(t)
	if err := tiers.Raw.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tiers.Raw.Start(context.Background()) })
	id := metricstoretest.RandomHex(32)
	t0 := time.Now().Add(-time.Minute).Truncate(time.Second)
	for i := range 6 {
		b := batchOf("host_a", partOf(1, t0.Add(time.Duration(i)*time.Second), 1))
		b.Containers[0].ContainerId = id
		h.send(b)
		time.Sleep(time.Second)
	}
	_, checks := r.w.Ready()
	if info := h.consumerInfo(); info.NumAckPending != 6 || r.written("host_a") != 0 || checks["store"] == checkOK {
		t.Fatalf("raw tier stopped: pending %d, written %d, store %q; want 6, 0, not ok", info.NumAckPending, r.written("host_a"), checks["store"])
	}
	if err := tiers.Raw.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	await(t, tn.DurableWait+15*time.Second, "the backlog acked", func() bool { return r.written("host_a") == 6 })
	for _, s := range exportAll(t, tiers, store.Client, "host_a", id) {
		if len(s.Samples) != 6 || !slices.IsSortedFunc(s.Samples, func(a, b metricstore.Sample) int { return int(a.UnixMilli - b.UnixMilli) }) ||
			s.Samples[0].UnixMilli == s.Samples[1].UnixMilli {
			t.Errorf("%s: %d samples %+v; want the 6 published, strictly increasing", s.Name, len(s.Samples), s.Samples)
		}
	}
}

// I3 (AC2; D2) — a new series set's batch whose raw tier is killed inside W is not acked before
// the restart; the new epoch re-imports it, it is acked, and its samples are stored.
func TestIntegrationKillWithinDurableWait(t *testing.T) {
	tiers, store := rawTier(t)
	h := newHarness(t, nil)
	tn := itTuning()
	r := h.start(tn, store, nil)
	r.awaitProbe(t)
	id := metricstoretest.RandomHex(32)
	b := batchOf("host_a", partOf(1, time.Now().Add(-time.Minute), 3))
	b.Containers[0].ContainerId = id
	h.send(b)
	await(t, 10*time.Second, "the import", func() bool { return len(store.imports()) == 1 })
	sleepUntil(store.imports()[0].Add(1500 * time.Millisecond))
	if err := tiers.Raw.Kill(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tiers.Raw.Start(context.Background()) })
	if err := tiers.Raw.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r.written("host_a") != 0 {
		t.Fatal("acked a batch whose raw tier was killed inside W")
	}
	await(t, tn.DurableWait+20*time.Second, "the re-imported batch acked", func() bool { return r.written("host_a") == 1 })
	if n, restarted := len(store.imports()), r.m.StoreErrorsTotal.With(errRestarted).Value(); n < 2 || restarted < 1 {
		t.Errorf("%d imports, store_errors{restarted} %d; want a re-import and the restart counted", n, restarted)
	}
	got := exportAll(t, tiers, store.Client, "host_a", id)
	if len(got) != pointsPer || len(got[0].Samples) != 3 {
		t.Errorf("after the restart: %d series %+v; want %d series of 3 samples", len(got), got, pointsPer)
	}
}
