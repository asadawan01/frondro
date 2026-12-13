package metricstorefake_test

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	ms "github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
)

const cid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

var (
	hostA, hostB = ms.Scope{HostID: "h_a", ContainerID: cid}, ms.Scope{HostID: "h_b", ContainerID: cid}
	t0           = time.Unix(1795507500, 0)
)

type api interface {
	ms.Importer
	ms.Exporter
	ms.Querier
	ms.UsageReader
	ms.Deleter
}

// both joins the Client and the Deleter behind one value, for the parity table.
type both struct {
	*ms.Client
	d ms.Deleter
}

func (r both) Delete(ctx context.Context, tier ms.Tier, s ms.Scope) error {
	return r.d.Delete(ctx, tier, s)
}
func (r both) ForceMerge(ctx context.Context, tier ms.Tier, m time.Time) error {
	return r.d.ForceMerge(ctx, tier, m)
}

func series(scope ms.Scope, values ...float64) ms.Series {
	s := ms.Series{Name: "container_cpu_usage_seconds_total", Scope: scope, Labels: map[string]string{"compose_project": ""}}
	for i, v := range values {
		s.Samples = append(s.Samples, ms.Sample{UnixMilli: t0.UnixMilli() + int64(i)*1000, Value: v})
	}
	return s
}

// U11 (AC5) — the fake refuses exactly what the real client refuses, through the same validators,
// and round-trips import, export and delete per tier.
func TestFakeParity(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("an invalid call reached the store")
	}))
	defer srv.Close()
	dir := t.TempDir()
	for _, f := range []string{"pw", "key"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte(f+"-"+rand.Text()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env := map[string]string{ms.EnvRawURL: srv.URL, ms.EnvRollupURL: "http://rollup.invalid:8428", ms.EnvPasswordFile: filepath.Join(dir, "pw")}
	cfg, err := ms.FromEnv(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	c, err := ms.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	d, err := ms.NewDeleter(cfg, filepath.Join(dir, "key"))
	if err != nil {
		t.Fatal(err)
	}
	q := ms.RangeQuery{Func: ms.Rate, Name: "container_cpu_usage_seconds_total", Scope: hostA, Window: time.Minute, Start: t0, End: t0, Step: time.Minute}
	badQuery := q
	badQuery.Start = t0.Add(time.Second)
	badScope := ms.Scope{HostID: "h_a", ContainerID: "abc"}
	nan := series(hostA, math.NaN())
	calls := map[string]func(context.Context, api) error{
		"import tier": func(ctx context.Context, a api) error { return a.Import(ctx, 0, []ms.Series{series(hostA, 1)}) },
		"import series": func(ctx context.Context, a api) error {
			return a.Import(ctx, ms.Raw, []ms.Series{series(hostA, 1), nan})
		},
		"export scope": func(ctx context.Context, a api) error { _, err := a.Export(ctx, ms.Raw, badScope, t0, t0); return err },
		"export window": func(ctx context.Context, a api) error {
			_, err := a.Export(ctx, ms.Raw, hostA, t0.Add(time.Second), t0)
			return err
		},
		"query":        func(ctx context.Context, a api) error { _, err := a.QueryRange(ctx, "c", ms.Raw, badQuery); return err },
		"query caller": func(ctx context.Context, a api) error { _, err := a.QueryRange(ctx, "", ms.Raw, q); return err },
		"usage tier":   func(ctx context.Context, a api) error { _, err := a.Usage(ctx, 3); return err },
		"delete scope": func(ctx context.Context, a api) error { return a.Delete(ctx, ms.Raw, badScope) },
		"merge month": func(ctx context.Context, a api) error {
			return a.ForceMerge(ctx, ms.Raw, time.Date(1969, 1, 1, 0, 0, 0, 0, time.UTC))
		},
	}
	fake := metricstorefake.New()
	for name, call := range calls {
		for impl, a := range map[string]api{"fake": fake, "real": both{c, d}} {
			if err := call(t.Context(), a); !errors.Is(err, ms.ErrInvalidRequest) {
				t.Errorf("%s on %s: %v; want ErrInvalidRequest", name, impl, err)
			}
		}
	}
	if n := len(fake.Calls()); n != 0 {
		t.Errorf("the fake recorded %d invalid calls; want 0", n)
	}

	ctx := t.Context()
	if err := fake.Import(ctx, ms.Raw, []ms.Series{series(hostA, 1, 2, 3, 4), series(hostB, 10, 20, 30, 40)}); err != nil {
		t.Fatal(err)
	}
	if err := fake.Import(ctx, ms.Rollup, []ms.Series{series(hostA, 7)}); err != nil {
		t.Fatal(err)
	}
	if err := fake.Import(ctx, ms.Raw, []ms.Series{series(hostA, 0, 5)}); err != nil { // a redelivery: the larger wins
		t.Fatal(err)
	}
	got, err := fake.Export(ctx, ms.Raw, hostA, t0.Add(time.Second), t0.Add(3*time.Second))
	want := []ms.Series{{Name: "container_cpu_usage_seconds_total", Scope: hostA,
		Samples: []ms.Sample{{UnixMilli: t0.UnixMilli() + 1000, Value: 5}, {UnixMilli: t0.UnixMilli() + 2000, Value: 3}, {UnixMilli: t0.UnixMilli() + 3000, Value: 4}}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("export A [t1, t3] = %+v, %v; want %+v", got, err, want)
	}
	if err := fake.Delete(ctx, ms.Raw, hostA); err != nil {
		t.Fatal(err)
	}
	if raw, rollup := fake.Stored(ms.Raw), fake.Stored(ms.Rollup); len(raw) != 1 || raw[0].Scope != hostB || len(rollup) != 1 || rollup[0].Scope != hostA {
		t.Errorf("after Delete(raw, A): raw %+v, rollup %+v; want only B on raw and A untouched on rollup", raw, rollup)
	}

	busy := errors.New("injected")
	fake.Fail = func(op string, tier ms.Tier) error {
		if op == "usage" && tier == ms.Rollup {
			return busy
		}
		return nil
	}
	fake.Range = func(_ ms.Tier, q ms.RangeQuery) ([]ms.Series, error) {
		return []ms.Series{{Scope: q.Scope, Samples: []ms.Sample{{UnixMilli: q.Start.UnixMilli(), Value: 1}}}}, nil
	}
	if _, err := fake.Usage(ctx, ms.Rollup); err != busy {
		t.Errorf("Fail: %v; want the injected error as is", err)
	}
	if got, err := fake.QueryRange(ctx, "c", ms.Raw, q); err != nil || len(got) != 1 || got[0].Scope != hostA {
		t.Errorf("Range: %+v, %v", got, err)
	}
	if err := fake.ForceMerge(ctx, ms.Rollup, t0); err != nil {
		t.Fatal(err)
	}
	var ops []string
	for _, call := range fake.Calls() {
		ops = append(ops, call.Op)
	}
	if wantOps := []string{"import", "import", "import", "export", "delete", "usage", "query", "merge"}; !reflect.DeepEqual(ops, wantOps) ||
		fake.Calls()[7].Prefix != "2026_11" {
		t.Errorf("Calls = %v; want %v with merge prefix 2026_11", ops, wantOps)
	}
}
