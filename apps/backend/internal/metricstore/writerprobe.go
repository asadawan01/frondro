package metricstore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/asadawan01/frondro/packages/subjects"
)

// The writer's two families the Metrics status card reads (spec L2-M2-B05 D7c; B03 D13, B04 H1):
// skipped rollup windows are known only to the writer, and so is the budget's last word.
const (
	familyWriterBudget = "metrics_writer_rollup_budget_exceeded"
	familyWriterGaps   = "metrics_writer_rollup_gap_windows_total"
)

// WriterStatus is the writer's rollup budget gauge and gap counters, as its /metrics prints them.
type WriterStatus struct {
	BudgetExceeded bool              // metrics_writer_rollup_budget_exceeded == 1 (B04)
	GapWindows     map[string]uint64 // metrics_writer_rollup_gap_windows_total by host_id; absent host = 0 (counts since the writer's start)
}

// WriterProbe scrapes the metrics-writer's /metrics (D31's URL). It sends no credential: the
// writer's listener has none.
type WriterProbe struct {
	url string
	hc  *http.Client
}

// NewWriterProbe is a probe over its own client: a fresh transport, no proxy from the environment
// (the writer is a compose peer), no auth.
func NewWriterProbe(url string) *WriterProbe {
	return &WriterProbe{url: url, hc: &http.Client{Transport: &http.Transport{
		DialContext:     (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		IdleConnTimeout: idleConnTimeout,
	}}}
}

// Status reads GET <url>/metrics under the 4 MiB cap. A non-2xx status, a body over the cap, or an
// absent, repeated or non-finite budget gauge is ErrUnavailable; a gap line whose host_id is not a
// valid host id is skipped. No reply text reaches an error. The caller bounds it.
func (p *WriterProbe) Status(ctx context.Context) (WriterStatus, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+metricsPath, nil)
	if err != nil {
		return WriterStatus{}, fmt.Errorf("%w: writer probe: the URL does not parse", ErrUnavailable)
	}
	resp, err := p.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return WriterStatus{}, fmt.Errorf("metricstore: writer probe: %w", ctx.Err())
		}
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // the URL is configuration; keep the cause only
		}
		return WriterStatus{}, fmt.Errorf("%w: writer probe: %v", ErrUnavailable, err)
	}
	defer discard(resp)
	if resp.StatusCode/100 != 2 {
		return WriterStatus{}, fmt.Errorf("%w: writer probe: status %d", ErrUnavailable, resp.StatusCode)
	}
	b, err := readCapped(resp.Body, maxMetricsReply, fmt.Errorf("%w: writer probe: the reply is over 4 MiB", ErrUnavailable))
	if err != nil {
		return WriterStatus{}, err
	}
	return parseWriterStatus(b)
}

func parseWriterStatus(body []byte) (WriterStatus, error) {
	st := WriterStatus{GapWindows: map[string]uint64{}}
	budgets := 0
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 0, 64<<10), maxMetricsReply)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		name, labels, v, ok := labeledSample(line)
		switch {
		case name == familyWriterBudget:
			budgets++
			if !ok {
				budgets++ // a non-finite gauge is refused as a repeated one is
			}
			st.BudgetExceeded = v == 1
		case name == familyWriterGaps && ok && v >= 0:
			if host := labelValue(labels, "host_id"); subjects.ValidateHostID(host) == nil {
				st.GapWindows[host] = uint64(v)
			}
		}
	}
	if sc.Err() != nil {
		return WriterStatus{}, fmt.Errorf("%w: writer probe: reading the reply", ErrUnavailable)
	}
	if budgets != 1 {
		return WriterStatus{}, fmt.Errorf("%w: writer probe: %s is absent, repeated or not finite", ErrUnavailable, familyWriterBudget)
	}
	return st, nil
}
