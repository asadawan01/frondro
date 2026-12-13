package metricstore

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// U4 (AC5) — the importer refuses, all or nothing and before any request, every series the pin
// would silently skip or change (D19, D17), and names the field, never the value.
func TestImportValidation(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	cfg, _ := testConfig(t, srv.URL, "http://rollup.invalid:8428", 5*time.Second)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	with := func(f func(*Series)) []Series { s := cpuSeries(); f(&s); return []Series{s} }
	extras := func(n int, value string) map[string]string {
		m := map[string]string{}
		for i := range n {
			m[fmt.Sprintf("l%02d", i)] = value
		}
		return m
	}
	big := make([]Series, 60) // 60 × 37 × 4000 bytes of label values: over 8 MiB of lines
	for i := range big {
		big[i] = cpuSeries()
		big[i].Labels = extras(37, strings.Repeat("v", 4000))
	}
	for _, row := range []struct {
		name, leak string
		tier       Tier
		series     []Series
	}{
		{"tier 0", "", 0, []Series{cpuSeries()}},
		{"tier 3", "", 3, []Series{cpuSeries()}},
		{"empty host", "", Raw, with(func(s *Series) { s.Scope.HostID = "" })},
		{"quoted host", `h"q`, Raw, with(func(s *Series) { s.Scope.HostID = `h"q` })},
		{"63 hex", cid[:63], Raw, with(func(s *Series) { s.Scope.ContainerID = cid[:63] })},
		{"uppercase hex", "0123456789ABCDEF", Raw, with(func(s *Series) { s.Scope.ContainerID = strings.ToUpper(cid) })},
		{"empty name", "", Raw, with(func(s *Series) { s.Name = "" })},
		{"name 1abc", "1abc", Raw, with(func(s *Series) { s.Name = "1abc" })},
		{"name a-b", "a-b", Raw, with(func(s *Series) { s.Name = "a-b" })},
		{"name a{b}", "a{b}", Raw, with(func(s *Series) { s.Name = "a{b}" })},
		{"name 257", "nnnn", Raw, with(func(s *Series) { s.Name = strings.Repeat("n", 257) })},
		{"label __x", "__x", Raw, with(func(s *Series) { s.Labels["__x"] = "v" })},
		{"label host_id", "", Raw, with(func(s *Series) { s.Labels["host_id"] = "h_b" })},
		{"label container_id", "", Raw, with(func(s *Series) { s.Labels["container_id"] = cid })},
		{"label 1a", "1a", Raw, with(func(s *Series) { s.Labels["1a"] = "v" })},
		{"label name 257", "kkkk", Raw, with(func(s *Series) { s.Labels[strings.Repeat("k", 257)] = "v" })},
		{"invalid utf-8", "", Raw, with(func(s *Series) { s.Labels["container_name"] = "bad\xff" })},
		{"value 4097", "vvvv", Raw, with(func(s *Series) { s.Labels["container_name"] = strings.Repeat("v", 4097) })},
		{"41 labels", "", Raw, with(func(s *Series) { s.Labels = extras(38, "x") })},
		{"no samples", "", Raw, with(func(s *Series) { s.Samples = nil })},
		{"timestamp 0", "", Raw, with(func(s *Series) { s.Samples[0].UnixMilli = 0 })},
		{"timestamp -1", "", Raw, with(func(s *Series) { s.Samples[0].UnixMilli = -1 })},
		{"NaN", "", Raw, with(func(s *Series) { s.Samples[0].Value = math.NaN() })},
		{"+Inf", "", Raw, with(func(s *Series) { s.Samples[0].Value = math.Inf(1) })},
		{"-Inf", "", Raw, with(func(s *Series) { s.Samples[0].Value = math.Inf(-1) })},
		{"over 8 MiB", "", Raw, big},
		{"one bad among good", "", Raw, append([]Series{cpuSeries(), cpuSeries()}, with(func(s *Series) { s.Samples = nil })...)},
	} {
		err := c.Import(t.Context(), row.tier, row.series)
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v; want ErrInvalidRequest", row.name, err)
		} else if row.leak != "" && strings.Contains(err.Error(), row.leak) {
			t.Errorf("%s: the error echoes the input: %v", row.name, err)
		}
	}
	if n := requests.Load(); n != 0 {
		t.Fatalf("%d requests for refused imports; want 0", n)
	}
	if err := c.Import(t.Context(), Raw, nil); err != nil || requests.Load() != 0 {
		t.Errorf("an empty import: %v, %d requests; want nil and none", err, requests.Load())
	}
	if err := c.Import(t.Context(), Raw, with(func(s *Series) { s.Labels = extras(37, "x") })); err != nil || requests.Load() != 1 {
		t.Errorf("40 labels: %v, %d requests; want accepted", err, requests.Load())
	}
}
