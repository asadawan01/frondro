package metricstore

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// U9 (AC3, AC5) — query and export replies decode to scoped Series; a series outside the requested
// scope, a malformed shape or an over-cap reply is refused, never truncated (D16, D22).
func TestReplyDecoding(t *testing.T) {
	var reply atomic.Value
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(reply.Load().(string)))
	}))
	defer srv.Close()
	cfg, _ := testConfig(t, srv.URL, "http://rollup.invalid:8428", 10*time.Second)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	labels := func(name, host, container, extra string) string {
		s := fmt.Sprintf(`"host_id":%q,"container_id":%q%s`, host, container, extra)
		if name != "" {
			s = fmt.Sprintf(`"__name__":%q,`, name) + s
		}
		return "{" + s + "}"
	}
	matrix := func(series ...string) string {
		return `{"status":"success","data":{"resultType":"matrix","result":[` + strings.Join(series, ",") + `]},"stats":{"seriesFetched":"1"}}`
	}
	other := strings.Repeat("f", 64)

	reply.Store(matrix(
		`{"metric":`+labels("", "h_a", cid, `,"container_name":"web"`)+`,"values":[[1795507501.5,"1"],[1795507561,"1e21"]]}`,
		`{"metric":`+labels("container_cpu_usage_seconds_total", "h_a", cid, `,"container_name":"web-renamed"`)+`,"values":[[1795507501,"0.25"]]}`))
	got, err := c.QueryRange(t.Context(), "u9", Raw, rateQuery())
	want := []Series{ // sorted by label set: __name__ first
		{Name: "container_cpu_usage_seconds_total", Scope: scopeA, Labels: map[string]string{"container_name": "web-renamed"}, Samples: []Sample{{1795507501000, 0.25}}},
		{Name: "", Scope: scopeA, Labels: map[string]string{"container_name": "web"}, Samples: []Sample{{1795507501500, 1}, {1795507561000, 1e21}}},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("query = %+v, %v; want %+v", got, err, want)
	}
	for name, c2 := range map[string]struct {
		body string
		want error
	}{
		"foreign host":      {matrix(`{"metric":` + labels("", "h_b", cid, "") + `,"values":[[1,"1"]]}`), ErrUnavailable},
		"foreign container": {matrix(`{"metric":` + labels("", "h_a", other, "") + `,"values":[[1,"1"]]}`), ErrUnavailable},
		"no host_id":        {matrix(`{"metric":{"container_id":"` + cid + `"},"values":[[1,"1"]]}`), ErrUnavailable},
		"status error":      {`{"status":"error","errorType":"422","error":"` + marker + `"}`, ErrUnavailable},
		"vector":            {`{"status":"success","data":{"resultType":"vector","result":[]}}`, ErrUnavailable},
		"bad json":          {`{"status":"success",` + marker, ErrUnavailable},
		"bad point":         {matrix(`{"metric":` + labels("", "h_a", cid, "") + `,"values":[["1","1"]]}`), ErrUnavailable},
		"over 16 MiB":       {matrix() + strings.Repeat(" ", maxQueryReply), ErrInvalidRequest},
	} {
		reply.Store(c2.body)
		if got, err := c.QueryRange(t.Context(), "u9", Raw, rateQuery()); !errors.Is(err, c2.want) || got != nil || strings.Contains(err.Error(), marker) {
			t.Errorf("query %s: %v, %v; want %v and no body", name, got, err, c2.want)
		}
	}
	reply.Store(matrix())
	if got, err := c.QueryRange(t.Context(), "u9", Raw, rateQuery()); err != nil || got == nil || len(got) != 0 {
		t.Errorf("an empty result: %#v, %v; want [], nil", got, err)
	}

	line := func(name, host string, values, stamps string) string {
		return `{"metric":` + labels(name, host, cid, "") + `,"values":[` + values + `],"timestamps":[` + stamps + "]}\n"
	}
	reply.Store(line("mem", "h_a", "3,4", "1795507502000,1795507503000") + line("cpu", "h_a", "1", "1795507500000") +
		line("mem", "h_a", "1,2,9", "1795507500000,1795507501000,1795507502000"))
	got, err = c.Export(t.Context(), Raw, scopeA, t0, t0.Add(3*time.Second))
	want = []Series{
		{Name: "cpu", Scope: scopeA, Samples: []Sample{{1795507500000, 1}}},
		{Name: "mem", Scope: scopeA, Samples: []Sample{{1795507500000, 1}, {1795507501000, 2}, {1795507502000, 9}, {1795507503000, 4}}},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("export = %+v, %v; want split lines merged, sorted, the larger of a tie kept: %+v", got, err, want)
	}
	samples := strings.TrimSuffix(strings.Repeat("1,", 10000), ",")
	stamps := make([]string, 10000)
	for i := range stamps {
		stamps[i] = fmt.Sprint(1795507500000 + i)
	}
	tooMany := strings.Repeat(line("cpu", "h_a", samples, strings.Join(stamps, ",")), 101)
	for name, c2 := range map[string]struct {
		body string
		want error
	}{
		"foreign scope":   {line("cpu", "h_b", "1", "1795507500000"), ErrUnavailable},
		"null value":      {line("cpu", "h_a", "null", "1795507500000"), ErrUnavailable},
		"string value":    {line("cpu", "h_a", `"NaN"`, "1795507500000"), ErrUnavailable},
		"length mismatch": {line("cpu", "h_a", "1,2", "1795507500000"), ErrUnavailable},
		"line over 2 MiB": {line("cpu", "h_a", "1", "1795507500000"+strings.Repeat(" ", maxExportLine)), ErrUnavailable},
		"over 1M samples": {tooMany, ErrInvalidRequest},
	} {
		reply.Store(c2.body)
		if got, err := c.Export(t.Context(), Raw, scopeA, t0, t0.Add(time.Hour)); !errors.Is(err, c2.want) || got != nil {
			t.Errorf("export %s: %v, %v; want %v", name, got, err, c2.want)
		}
	}
	reply.Store("")
	if got, err := c.Export(t.Context(), Raw, scopeA, t0, t0); err != nil || got == nil || len(got) != 0 {
		t.Errorf("an empty export: %#v, %v; want [], nil", got, err)
	}
	before := requests.Load()
	for _, w := range [][2]time.Time{{t0.Add(time.Second), t0}, {time.Unix(-1, 0), t0}} {
		if _, err := c.Export(t.Context(), Raw, scopeA, w[0], w[1]); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("window %v: %v; want ErrInvalidRequest", w, err)
		}
	}
	if requests.Load() != before {
		t.Errorf("a refused window sent a request")
	}
}
