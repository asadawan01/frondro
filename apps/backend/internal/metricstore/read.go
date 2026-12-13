package metricstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	queryPath  = "/api/v1/query_range"
	exportPath = "/api/v1/export"

	maxQueryReply     = 16 << 20  // one query_range reply; over it is ErrInvalidRequest (a request-sized reply)
	maxExportLine     = 2 << 20   // one export line; over it is ErrUnavailable
	maxExportSamples  = 1_000_000 // one Export call; over it is ErrInvalidRequest: narrow the window (D16)
	exportRowsPerLine = "10000"   // a longer series spans consecutive lines, merged here (F10)
)

// QueryRange runs q on tier holding one slot of the tier's read pool for the call: taken at once or
// ErrBusy at once, and no request either way (D8). It always sends nocache=1 (D21), and
// latency_offset only when q.PinLatencyOffset (B08 D9); every reply series must carry q.Scope (D22).
func (c *Client) QueryRange(ctx context.Context, caller string, tier Tier, q RangeQuery) ([]Series, error) {
	if err := tier.Validate(); err != nil {
		return nil, err
	}
	text, err := expr(q)
	if err != nil {
		return nil, err
	}
	release, err := c.pools[tier].acquire(caller)
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", tier, err)
	}
	defer release()
	form := url.Values{
		"query":   {text},
		"start":   {storeTime(q.Start)},
		"end":     {storeTime(q.End)},
		"step":    {strconv.FormatInt(int64(q.Step/time.Second), 10) + "s"},
		"nocache": {"1"},
	}
	if q.PinLatencyOffset {
		form.Set("latency_offset", strconv.FormatInt(int64(SettleLag/time.Second), 10)+"s") // "30s" (B08 D9)
	}
	r := request{op: "query", tier: tier, search: true, method: http.MethodPost, path: queryPath,
		contentType: formContentType, body: []byte(form.Encode())}
	var out []Series
	err = c.send(ctx, r, func(body io.Reader) error {
		b, err := readCapped(body, maxQueryReply, fmt.Errorf("%w: query %s: the reply is over 16 MiB", ErrInvalidRequest, tier))
		if err != nil {
			return err
		}
		out, err = decodeMatrix(b, q.Scope)
		if err != nil {
			return fmt.Errorf("query %s: %w", tier, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// decodeMatrix reads a query_range reply: status success, a matrix, and each point
// [<unix seconds number>, "<float string>"] (F9). Any other shape is ErrUnavailable.
func decodeMatrix(b []byte, scope Scope) ([]Series, error) {
	var reply struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string   `json:"metric"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(b, &reply) != nil || reply.Status != "success" || reply.Data.ResultType != "matrix" {
		return nil, fmt.Errorf("%w: a malformed reply", ErrUnavailable)
	}
	out := make([]Series, 0, len(reply.Data.Result))
	for _, r := range reply.Data.Result {
		s, err := split(r.Metric, scope)
		if err != nil {
			return nil, err
		}
		s.Samples = make([]Sample, 0, len(r.Values))
		for _, v := range r.Values {
			var sec float64
			var val string
			if len(v) != 2 || json.Unmarshal(v[0], &sec) != nil || json.Unmarshal(v[1], &val) != nil {
				return nil, fmt.Errorf("%w: a malformed point", ErrUnavailable)
			}
			f, err := strconv.ParseFloat(val, 64)
			if err != nil {
				return nil, fmt.Errorf("%w: a malformed point", ErrUnavailable)
			}
			s.Samples = append(s.Samples, Sample{UnixMilli: int64(math.Round(sec * 1000)), Value: f})
		}
		out = append(out, s)
	}
	sortSeries(out)
	return out, nil
}

// Export reads tier's samples for scope in [from, to], inclusive at both ends in milliseconds (F10).
// It takes no read slot. Lines of one label set are merged and sorted by time, an equal timestamp
// keeping the larger value (the store's tie rule); over 1,000,000 samples is refused, never
// truncated (D16). It never sends reduce_mem_usage, which turns the store's dedup off.
func (c *Client) Export(ctx context.Context, tier Tier, scope Scope, from, to time.Time) ([]Series, error) {
	if err := tier.Validate(); err != nil {
		return nil, err
	}
	sel, err := selector(scope)
	if err != nil {
		return nil, err
	}
	if err := ValidateWindow(from, to); err != nil {
		return nil, err
	}
	form := url.Values{"match[]": {sel}, "start": {storeTime(from)}, "end": {storeTime(to)}, "max_rows_per_line": {exportRowsPerLine}}
	r := request{op: "export", tier: tier, search: true, method: http.MethodPost, path: exportPath,
		contentType: formContentType, body: []byte(form.Encode())}
	var out []Series
	err = c.send(ctx, r, func(body io.Reader) error {
		var err error
		if out, err = decodeExport(body, scope); err != nil {
			return fmt.Errorf("export %s: %w", tier, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func decodeExport(body io.Reader, scope Scope) ([]Series, error) {
	byKey := map[string]*Series{}
	total := 0
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64<<10), maxExportLine)
	for sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var row struct {
			Metric     map[string]string `json:"metric"`
			Values     []json.RawMessage `json:"values"`
			Timestamps []int64           `json:"timestamps"`
		}
		if json.Unmarshal(line, &row) != nil || len(row.Values) == 0 || len(row.Values) != len(row.Timestamps) {
			return nil, fmt.Errorf("%w: a malformed line", ErrUnavailable)
		}
		if total += len(row.Values); total > maxExportSamples {
			return nil, fmt.Errorf("%w: over 1000000 samples: narrow the window", ErrInvalidRequest)
		}
		k := labelKey(row.Metric)
		s := byKey[k]
		if s == nil {
			got, err := split(row.Metric, scope)
			if err != nil {
				return nil, err
			}
			s = &got
			byKey[k] = s
		}
		for i, raw := range row.Values {
			if len(raw) == 0 || raw[0] == 'n' || raw[0] == '"' { // null or a string: not a stored number
				return nil, fmt.Errorf("%w: a malformed value", ErrUnavailable)
			}
			f, err := strconv.ParseFloat(string(raw), 64)
			if err != nil {
				return nil, fmt.Errorf("%w: a malformed value", ErrUnavailable)
			}
			s.Samples = append(s.Samples, Sample{UnixMilli: row.Timestamps[i], Value: f})
		}
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return nil, fmt.Errorf("%w: a reply line is over 2 MiB", ErrUnavailable)
		}
		return nil, fmt.Errorf("%w: reading the reply", ErrUnavailable)
	}
	out := make([]Series, 0, len(byKey))
	for _, s := range byKey {
		s.Samples = MergeSamples(s.Samples)
		out = append(out, *s)
	}
	sortSeries(out)
	return out, nil
}

// MergeSamples sorts samples by time and collapses an equal timestamp to the larger value, the
// store's tie rule. It reuses the slice.
func MergeSamples(ps []Sample) []Sample {
	slices.SortStableFunc(ps, func(a, b Sample) int {
		switch {
		case a.UnixMilli < b.UnixMilli:
			return -1
		case a.UnixMilli > b.UnixMilli:
			return 1
		}
		return 0
	})
	out := ps[:0]
	for _, p := range ps {
		if n := len(out); n > 0 && out[n-1].UnixMilli == p.UnixMilli {
			out[n-1].Value = max(out[n-1].Value, p.Value)
			continue
		}
		out = append(out, p)
	}
	return out
}

// split turns a reply's label set into a Series, refusing one that does not name scope (D22).
func split(metric map[string]string, scope Scope) (Series, error) {
	h, hok := metric["host_id"]
	c, cok := metric["container_id"]
	if !hok || !cok || h != scope.HostID || c != scope.ContainerID {
		return Series{}, fmt.Errorf("%w: a reply series outside the requested scope", ErrUnavailable)
	}
	s := Series{Name: metric["__name__"], Scope: scope}
	for k, v := range metric {
		if k == "__name__" || k == "host_id" || k == "container_id" {
			continue
		}
		if s.Labels == nil {
			s.Labels = map[string]string{}
		}
		s.Labels[k] = v
	}
	return s, nil
}

// SeriesKey is a series' canonical label set: __name__, host_id, container_id and every non-empty
// label, sorted. Reads are ordered by it.
func SeriesKey(s Series) string {
	m := make(map[string]string, len(s.Labels)+3)
	for k, v := range s.Labels {
		if v != "" {
			m[k] = v
		}
	}
	m["host_id"], m["container_id"] = s.Scope.HostID, s.Scope.ContainerID
	if s.Name != "" {
		m["__name__"] = s.Name
	}
	return labelKey(m)
}

func labelKey(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(0)
		b.WriteString(m[k])
		b.WriteByte(0)
	}
	return b.String()
}

func sortSeries(ss []Series) {
	slices.SortFunc(ss, func(a, b Series) int { return strings.Compare(SeriesKey(a), SeriesKey(b)) })
}
