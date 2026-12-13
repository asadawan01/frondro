package metricstore

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// usageFixture is built from the lines the pin printed on 2026-11-24 (spec §7 F11).
const usageFixture = `# HELP vm_data_size_bytes Size of data in bytes
# TYPE vm_data_size_bytes gauge
vm_data_size_bytes{type="indexdb/file"} 1000
vm_data_size_bytes{type="indexdb/inmemory"} 200
vm_data_size_bytes{type="indexdb/metaindex"} 30
vm_data_size_bytes{type="storage/big"} 4000
vm_data_size_bytes{type="storage/inmemory"} 500
vm_data_size_bytes{type="storage/metaindex"} 60
vm_data_size_bytes{type="storage/small"} 7000
vm_free_disk_space_bytes{path="/vmdata"} 1.073741824e+09
vm_free_disk_space_limit_bytes{path="/vmdata"} 100000000
vm_storage_is_read_only{path="/vmdata"} 0
vm_rows_ignored_total{reason="big_timestamp"} 3
vm_rows_ignored_total{reason="invalid_raw_metric_name"} 0
vm_rows_ignored_total{reason="small_timestamp"} 2
vm_rows_ignored_total{reason="too_many_labels"} 0
vm_rows_invalid_total{type="vmimport"} 1
vm_app_version{version="victoria-metrics-20251118-tags-v1.156.0-0-g0c1bf87a0c", short_version="v1.156.0"} 1
vm_app_start_timestamp 1795512188
flag{name="retentionPeriod", value="30d", is_set="true"} 1
`

// U8 (AC3) — Usage reads exactly the record's families; a required sample absent, repeated,
// negative or non-finite is ErrUnavailable naming the family, never a zero; an over-cap reply is
// refused; no error holds the path or the body.
func TestUsage(t *testing.T) {
	got, err := parseUsage([]byte(usageFixture))
	want := Usage{DataBytes: 12790, FreeBytes: 1 << 30, FloorBytes: 100000000, ReadOnly: false, IgnoredSmallTimestamp: 2, IgnoredBigTimestamp: 3,
		StartUnix: 1795512188, Retention: "30d"}
	if err != nil || got != want {
		t.Fatalf("parseUsage = %+v, %v; want %+v", got, err, want)
	}
	// E2 (L2-M2-B05 §6.2) — retention is display only: absent, repeated or malformed is "", and an
	// odd flag line (a NaN value, a value that is not a number) never fails Usage.
	const retentionLine = `flag{name="retentionPeriod", value="30d", is_set="true"} 1`
	for name, c := range map[string]struct{ body, want string }{
		"absent":    {strings.Replace(usageFixture, retentionLine, "", 1), ""},
		"repeated":  {usageFixture + retentionLine + "\n", ""},
		"malformed": {strings.Replace(usageFixture, `value="30d"`, `value="30 days"`, 1), ""},
		"odd flags": {usageFixture + `flag{name="httpAuth.password", value="secret", is_set="true"} NaN` + "\nflag{name=\"x\"} -5\nflag{broken\n", "30d"},
	} {
		if u, err := parseUsage([]byte(c.body)); err != nil || u.Retention != c.want {
			t.Errorf("retention %s: %q, %v; want %q and no error", name, u.Retention, err, c.want)
		}
	}
	if ro, err := parseUsage([]byte(strings.Replace(usageFixture, `vm_storage_is_read_only{path="/vmdata"} 0`, `vm_storage_is_read_only{path="/vmdata"} 1`, 1))); err != nil || !ro.ReadOnly {
		t.Errorf("read-only: %+v, %v", ro, err)
	}
	drop := func(prefix string) string {
		var keep []string
		for _, l := range strings.Split(usageFixture, "\n") {
			if !strings.HasPrefix(l, prefix) {
				keep = append(keep, l)
			}
		}
		return strings.Join(keep, "\n")
	}
	for name, c := range map[string]struct{ body, family string }{
		"no storage":       {drop(`vm_data_size_bytes{type="storage/`), "vm_data_size_bytes"},
		"no indexdb":       {drop(`vm_data_size_bytes{type="indexdb/`), "vm_data_size_bytes"},
		"no free":          {drop("vm_free_disk_space_bytes"), "vm_free_disk_space_bytes"},
		"no floor":         {drop("vm_free_disk_space_limit_bytes"), "vm_free_disk_space_limit_bytes"},
		"no read-only":     {drop("vm_storage_is_read_only"), "vm_storage_is_read_only"},
		"no small":         {drop(`vm_rows_ignored_total{reason="small_timestamp"}`), "small_timestamp"},
		"no big":           {drop(`vm_rows_ignored_total{reason="big_timestamp"}`), "big_timestamp"},
		"free twice":       {usageFixture + `vm_free_disk_space_bytes{path="/other"} 5` + "\n", "vm_free_disk_space_bytes"},
		"negative floor":   {strings.Replace(usageFixture, "} 100000000", "} -1", 1), "vm_free_disk_space_limit_bytes"},
		"NaN data":         {strings.Replace(usageFixture, `"storage/big"} 4000`, `"storage/big"} NaN`, 1), "vm_data_size_bytes"},
		"NaN big":          {strings.Replace(usageFixture, `"big_timestamp"} 3`, `"big_timestamp"} NaN`, 1), "vm_rows_ignored_total"},
		"empty":            {"", "vm_data_size_bytes"},
		"comments only":    {"# HELP vm_free_disk_space_bytes x\n# TYPE vm_free_disk_space_bytes gauge\n", "vm_data_size_bytes"},
		"read-only is Inf": {strings.Replace(usageFixture, `vm_storage_is_read_only{path="/vmdata"} 0`, `vm_storage_is_read_only{path="/vmdata"} +Inf`, 1), "vm_storage_is_read_only"},
		// S1 (L2-M1-B02 D2): the store epoch is required once and > 0.
		"no start":       {drop("vm_app_start_timestamp"), "vm_app_start_timestamp"},
		"start twice":    {usageFixture + "vm_app_start_timestamp 1795512203\n", "vm_app_start_timestamp"},
		"start 0":        {strings.Replace(usageFixture, "vm_app_start_timestamp 1795512188", "vm_app_start_timestamp 0", 1), "vm_app_start_timestamp"},
		"start negative": {strings.Replace(usageFixture, "vm_app_start_timestamp 1795512188", "vm_app_start_timestamp -5", 1), "vm_app_start_timestamp"},
	} {
		_, err := parseUsage([]byte(c.body))
		if !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), c.family) || strings.Contains(err.Error(), "/vmdata") {
			t.Errorf("%s: %v; want ErrUnavailable naming %s and no path", name, err, c.family)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(usageFixture + strings.Repeat("# "+marker+" padding\n", (maxMetricsReply/20)+1)))
	}))
	defer srv.Close()
	cfg, _ := testConfig(t, srv.URL, "http://rollup.invalid:8428", 5*time.Second)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Usage(t.Context(), Raw); !errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), marker) {
		t.Errorf("a reply over 4 MiB: %v; want ErrUnavailable without the body", err)
	}
}
