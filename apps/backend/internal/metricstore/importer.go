package metricstore

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Store limits the importer mirrors, each named by its flag (D23). The pin ignores a series over
// one of them, and skips a bad line, with a 204 (F6, F7): validation here is the only guard.
const (
	importPath       = "/api/v1/import"
	maxLabels        = 40      // -maxLabelsPerTimeseries, __name__, host_id and container_id included
	maxLabelNameLen  = 256     // -maxLabelNameLen
	maxLabelValueLen = 4096    // -maxLabelValueLen
	maxImportBody    = 8 << 20 // uncompressed JSON lines per call, under -import.maxLineLen 10485760 (D17)
)

var labelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// Validate is D19's import rule: it refuses everything the pin would silently skip or change. An
// empty extra label value is not an error: it is omitted, as the store would drop it.
func (s Series) Validate() error {
	if err := s.Scope.Validate(); err != nil {
		return err
	}
	if !validName(s.Name) {
		return invalid("series name")
	}
	n := 3
	for k, v := range s.Labels {
		switch {
		case len(k) > maxLabelNameLen || !labelName.MatchString(k) || strings.HasPrefix(k, "__"):
			return invalid("series label name")
		case k == "host_id" || k == "container_id":
			return invalid("series label name is a scope label")
		case len(v) > maxLabelValueLen || !utf8.ValidString(v):
			return invalid("series label value")
		case v != "":
			n++
		}
	}
	if n > maxLabels {
		return invalid("series has more than 40 labels")
	}
	if len(s.Samples) == 0 {
		return invalid("series has no samples")
	}
	for _, p := range s.Samples {
		switch {
		case p.UnixMilli <= 0:
			return invalid("series sample timestamp")
		case math.IsNaN(p.Value) || math.IsInf(p.Value, 0):
			return invalid("series sample value")
		}
	}
	return nil
}

// Import posts series to tier as gzip JSON lines, all or nothing: one invalid series, or lines over
// 8 MiB, refuses the call and nothing is sent. An empty slice sends nothing.
func (c *Client) Import(ctx context.Context, tier Tier, series []Series) error {
	if err := tier.Validate(); err != nil {
		return err
	}
	if len(series) == 0 {
		return nil
	}
	lines, err := encodeLines(series)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	_, _ = zw.Write(lines)
	if err := zw.Close(); err != nil {
		return fmt.Errorf("%w: import %s: compressing", ErrUnavailable, tier)
	}
	r := request{op: "import", tier: tier, method: http.MethodPost, path: importPath, gzip: true, body: buf.Bytes()}
	return c.send(ctx, r, func(io.Reader) error { return nil })
}

// encodeLines writes one line per series, each
// {"metric":{sorted labels},"values":[…],"timestamps":[…]}, checking the cap as it builds.
func encodeLines(series []Series) ([]byte, error) {
	var b []byte
	for i, s := range series {
		if err := s.Validate(); err != nil {
			return nil, fmt.Errorf("series %d: %w", i, err)
		}
		metric := make(map[string]string, len(s.Labels)+3)
		for k, v := range s.Labels {
			if v != "" {
				metric[k] = v
			}
		}
		metric["__name__"], metric["host_id"], metric["container_id"] = s.Name, s.Scope.HostID, s.Scope.ContainerID
		m, err := json.Marshal(metric) // keys sorted
		if err != nil {
			return nil, fmt.Errorf("series %d: %w", i, invalid("series labels"))
		}
		b = append(append(append(b, `{"metric":`...), m...), `,"values":[`...)
		for j, p := range s.Samples {
			if j > 0 {
				b = append(b, ',')
			}
			b = strconv.AppendFloat(b, p.Value, 'f', -1, 64)
		}
		b = append(b, `],"timestamps":[`...)
		for j, p := range s.Samples {
			if j > 0 {
				b = append(b, ',')
			}
			b = strconv.AppendInt(b, p.UnixMilli, 10)
		}
		b = append(b, "]}\n"...)
		if len(b) > maxImportBody {
			return nil, invalid("import is over 8 MiB of JSON lines: split the batch")
		}
	}
	return b, nil
}
