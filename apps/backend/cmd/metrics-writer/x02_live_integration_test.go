//go:build integration && exclusive

package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// L2-M1-X02 §6.11 (AC3; G4's real-host tool): the stack's own finished rollup windows against the Go
// reference over its raw tier, strictly at D-207's store level (D8); a CPU point beyond storeRelTol
// on a series with a reset is attributed r13, never admitted. The running writer must be the one
// built (D18's guard). The stores are read through a probe container on their internal network; the
// Basic Auth value reaches it as `-e MSAUTH`, a name only (invariant 2). Blocked, never passed,
// unless some host has a finished window over raw samples (carry-forward item 3).

const (
	x02Project   = "docker-observability"
	x02StoreNet  = "docker-observability_metricstore"
	x02Default   = "docker-observability_default"
	x02LiveTag   = "x02-drill" // undotted: not subject-shaped
	x02Window    = 2 * time.Hour
	x02ResetSpan = 7 * 24 * time.Hour // one rollup block at 1-minute points: where an R13 reset is looked for (D8)
	x02MaxConts  = 8
)

// x02Compose is the id of service's running compose container, "" when none.
func x02Compose(t *testing.T, service string) string {
	t.Helper()
	out, err := docker(30*time.Second, "ps", "-q", "--no-trunc", "--filter", "label=com.docker.compose.project="+x02Project,
		"--filter", "label=com.docker.compose.service="+service, "--filter", "label=com.docker.compose.oneoff=False")
	if id := strings.TrimSpace(out); err == nil && id != "" && !strings.ContainsAny(id, " \n") {
		return id
	}
	return ""
}

// x02Probe runs script in a throwaway container of image on network, $0.. = args; MSAUTH is set in
// the process env by the caller (t.Setenv), so argv carries its name only.
func x02Probe(image, network, script string, args ...string) (string, error) {
	return docker(2*time.Minute, append([]string{"run", "--rm", "--pull", "never", "--network", network, "--label", x02LiveTag + "=true",
		"-e", "MSAUTH", image, "sh", "-c", script}, args...)...)
}

// x02Get is the body of an authenticated GET of each url, one section per url after a "#" line.
const x02Get = `for u in "$0" "$@"; do echo '#'; wget -q -T 20 -O - --header "Authorization: Basic $MSAUTH" "$u" || exit 1; echo; done`

// x02Exports force-flushes both tiers (visibility only), then POSTs each form to /api/v1/export:
// $0 raw, $1 rollup, $2 the rollup CPU envelope; one section each after a "#" line.
const x02Exports = `h="Authorization: Basic $MSAUTH"; u=http://metricstore:8428; r=http://metricstore_rollup:8428
wget -q -T 5 -O /dev/null --header "$h" "$u/internal/force_flush" || exit 1
wget -q -T 5 -O /dev/null --header "$h" "$r/internal/force_flush" || exit 1
echo '#'; wget -q -T 30 -O - --header "$h" --post-data "$0" "$u/api/v1/export" || exit 1
echo '#'; wget -q -T 30 -O - --header "$h" --post-data "$1" "$r/api/v1/export" || exit 1
echo '#'; wget -q -T 30 -O - --header "$h" --post-data "$2" "$r/api/v1/export" || exit 1`

// x02Sections splits a probe's output at its "#" lines.
func x02Sections(out string) []string {
	parts := strings.Split(out, "#\n")
	return parts[min(1, len(parts)):]
}

// x02Form is one export exactly as Client.Export sends it (read.go): match[], start and end as
// <s>.<ms>, max_rows_per_line, never reduce_mem_usage (B01 gotcha 5).
func x02Form(sel string, from, to time.Time) string {
	st := func(t time.Time) string { ms := t.UnixMilli(); return fmt.Sprintf("%d.%03d", ms/1000, ms%1000) }
	return url.Values{"match[]": {sel}, "start": {st(from)}, "end": {st(to)}, "max_rows_per_line": {"10000"}}.Encode()
}

// x02Decode mirrors metricstore's decodeExport (read.go): a 2 MiB line cap, values parsed as
// float64 with null or a string refused, lines merged per label set, the scope checked.
func x02Decode(body string, scope metricstore.Scope) ([]metricstore.Series, error) {
	byKey := map[string]*metricstore.Series{}
	var order []string
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(make([]byte, 0, 64<<10), 2<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var row struct {
			Metric     map[string]string `json:"metric"`
			Values     []json.RawMessage `json:"values"`
			Timestamps []int64           `json:"timestamps"`
		}
		if json.Unmarshal(line, &row) != nil || len(row.Values) == 0 || len(row.Values) != len(row.Timestamps) {
			return nil, errors.New("a malformed export line")
		}
		if row.Metric["host_id"] != scope.HostID || row.Metric["container_id"] != scope.ContainerID {
			return nil, errors.New("an export series outside the requested scope")
		}
		s := metricstore.Series{Name: row.Metric["__name__"], Scope: scope}
		for k, v := range row.Metric {
			if k != "__name__" && k != "host_id" && k != "container_id" {
				if s.Labels == nil {
					s.Labels = map[string]string{}
				}
				s.Labels[k] = v
			}
		}
		key := metricstore.SeriesKey(s)
		if byKey[key] == nil {
			byKey[key], order = &s, append(order, key)
		}
		for i, raw := range row.Values {
			if len(raw) == 0 || raw[0] == 'n' || raw[0] == '"' {
				return nil, errors.New("a malformed export value")
			}
			f, err := strconv.ParseFloat(string(raw), 64)
			if err != nil {
				return nil, errors.New("a malformed export value")
			}
			byKey[key].Samples = append(byKey[key].Samples, metricstore.Sample{UnixMilli: row.Timestamps[i], Value: f})
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("reading the export: %w", err)
	}
	out := make([]metricstore.Series, 0, len(order))
	for _, k := range order {
		byKey[k].Samples = metricstore.MergeSamples(byKey[k].Samples)
		out = append(out, *byKey[k])
	}
	return out, nil
}

// x02Watermark is host's rollup watermark by the backend identity's exact direct get; 0 when the
// host has no document (404).
func x02Watermark(nc *nats.Conn, host string) (int64, error) {
	key, err := subjects.MetricsStateSubject(host)
	if err != nil {
		return 0, err
	}
	body, err := json.Marshal(map[string]string{"last_by_subj": key})
	if err != nil {
		return 0, err
	}
	reply, err := nc.Request(subjects.MetricsStateDirectGetAll, body, 5*time.Second)
	if err != nil {
		return 0, fmt.Errorf("state direct get: %w", err)
	}
	switch status := reply.Header.Get("Status"); status {
	case "":
	case "404":
		return 0, nil
	default:
		return 0, fmt.Errorf("state direct get: status %s", status)
	}
	var st messagingv1.MetricsState
	if err := proto.Unmarshal(reply.Data, &st); err != nil {
		return 0, fmt.Errorf("state: %d bytes do not decode", len(reply.Data))
	}
	return st.GetRollupWatermarkUnixNano(), nil
}

// x02LabelValues is /api/v1/label/<name>/values of the raw tier, decoded.
func x02LabelValues(body string) ([]string, error) {
	var r struct {
		Status string   `json:"status"`
		Data   []string `json:"data"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(body)), &r); err != nil || r.Status != "success" {
		return nil, fmt.Errorf("label values: status %q, %v", r.Status, err)
	}
	slices.Sort(r.Data)
	return r.Data, nil
}

// x02StartLine returns durable_wait and ack_wait from the newest line of logs whose JSON msg is
// "metrics-writer starting" (main.go:101-105); ok is false when there is none. Non-JSON lines are skipped.
func x02StartLine(logs string) (durable, ack string, ok bool) {
	for _, line := range strings.Split(logs, "\n") {
		var l struct {
			Msg     string `json:"msg"`
			Durable string `json:"durable_wait"`
			Ack     string `json:"ack_wait"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(line)), &l) == nil && l.Msg == "metrics-writer starting" {
			durable, ack, ok = l.Durable, l.Ack, true
		}
	}
	return durable, ack, ok
}

// x02Resets marks each rollup CPU series (by refLabels) whose values ever fall: a counter reset.
func x02Resets(series []metricstore.Series) map[string]bool {
	out := map[string]bool{}
	for _, s := range series {
		for i := 1; i < len(s.Samples); i++ {
			if s.Samples[i].Value < s.Samples[i-1].Value {
				out[refLabels(s)] = true
			}
		}
	}
	return out
}

// x02WriterCounter is one series' value in the writer's /metrics text, 0 when absent.
func x02WriterCounter(text, series string) float64 {
	for _, line := range strings.Split(text, "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			f, _ := strconv.ParseFloat(strings.TrimSpace(v), 64)
			return f
		}
	}
	return 0
}

// TestX02RollupLive (spec §10 case 12): every host with a watermark has its finished windows of the
// last two hours, for up to eight containers, equal to the reference over the raw tier at D-207's
// store level, strictly (D8), one point per window on the R grid.
func TestX02RollupLive(t *testing.T) {
	ids := map[string]string{}
	for _, svc := range []string{"metricstore", "metricstore_rollup", "nats", "metrics-writer"} {
		if ids[svc] = x02Compose(t, svc); ids[svc] == "" {
			t.Skipf("blocked: no running %s container of the %s project — make up", svc, x02Project)
		}
	}
	// D18's guard: the rollups judged here are written by the running writer, so it must be the one built.
	logs, err := exec.Command("docker", "logs", ids["metrics-writer"]).CombinedOutput() //nolint:gosec // G204: the docker CLI with a test-built argv (Rule C)
	if err != nil {
		t.Fatalf("docker logs metrics-writer: %v", err)
	}
	tn := defaultTuning()
	durable, ackWait, found := x02StartLine(string(logs))
	switch {
	case !found:
		t.Skipf("blocked: no metrics-writer starting line in the writer's log: make up")
	case durable != tn.DurableWait.String() || ackWait != tn.AckWait.String():
		t.Skipf("blocked: the running writer predates the code: make up (durable_wait %q, ack_wait %q; the drill assumes %q, %q)",
			durable, ackWait, tn.DurableWait.String(), tn.AckWait.String())
	}
	times, err := docker(30*time.Second, "inspect", "-f", "{{.State.StartedAt}}", ids["metrics-writer"])
	started, perr := time.Parse(time.RFC3339Nano, strings.TrimSpace(times))
	daemon, _ := docker(30*time.Second, "info", "--format", "{{.SystemTime}}")
	now, derr := time.Parse(time.RFC3339Nano, strings.TrimSpace(daemon))
	if err != nil || perr != nil || derr != nil {
		t.Fatalf("the writer's StartedAt or the daemon's clock: %v %v %v", err, perr, derr)
	}
	writerAge := now.Sub(started)
	ca, creds := natstest.LiveCA(t), natstest.LiveCreds(t, "backend")
	password, err := os.ReadFile(filepath.Join(filepath.Dir(filepath.Dir(ca)), "secrets", "metricstore_password")) //nolint:gosec // G304: the dev state's own file
	if err != nil {
		t.Skip("blocked: no secrets/metricstore_password in the state directory — make up")
	}
	user := natstest.LiveEnv(t, "METRICSTORE_USERNAME")
	if user == "" {
		user = "metricstore"
	}
	t.Setenv("MSAUTH", base64.StdEncoding.EncodeToString([]byte(user+":"+string(bytes.TrimRightFunc(password, unicode.IsSpace)))))
	image, err := docker(30*time.Second, "inspect", "-f", "{{.Config.Image}}", ids["nats"])
	if image = strings.TrimSpace(image); err != nil || image == "" {
		t.Fatalf("the nats container's image: %v", err)
	}
	wenv, err := docker(30*time.Second, "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", ids["metrics-writer"])
	if err != nil {
		t.Fatalf("the writer's env: %v", err)
	}
	r, delay := time.Minute, DefaultRollupDelay
	for _, kv := range strings.Split(wenv, "\n") {
		k, v, _ := strings.Cut(strings.TrimSpace(kv), "=")
		if d, perr := time.ParseDuration(v); perr == nil && d > 0 && k == EnvRollupResolution {
			r = d
		} else if perr == nil && d > 0 && k == EnvRollupDelay {
			delay = d
		}
	}
	nc, err := nats.Connect(natstest.LivePublishURL(t), nats.UserCredentials(creds), nats.RootCAs(ca), nats.CustomInboxPrefix("_INBOX_backend"))
	if err != nil {
		t.Fatalf("backend connect: %v", err)
	}
	defer nc.Close()

	out, err := x02Probe(image, x02StoreNet, x02Get, "http://metricstore:8428/api/v1/label/host_id/values")
	sections := x02Sections(out)
	if err != nil || len(sections) != 1 {
		t.Fatalf("raw tier host_id values: %v (%d sections)", err, len(sections))
	}
	hosts, err := x02LabelValues(sections[0])
	if err != nil {
		t.Fatal(err)
	}
	writer, err := x02Probe(image, x02Default, `wget -q -T 5 -O - "$0"`, "http://metrics-writer:8082/metrics")
	if err != nil {
		t.Fatalf("writer /metrics: %v", err)
	}
	judged := 0
	for _, h := range hosts {
		w, err := x02Watermark(nc, h)
		if err != nil {
			t.Fatalf("%s's watermark: %v", h, err)
		}
		late := x02WriterCounter(writer, fmt.Sprintf(`metrics_writer_rollup_late_samples_total{host_id=%q}`, h))
		gaps := x02WriterCounter(writer, fmt.Sprintf(`metrics_writer_rollup_gap_windows_total{host_id=%q}`, h))
		if w == 0 {
			t.Logf("record: x02 rollup_live durable_wait=%s writer_age_s=%.0f host=%s watermark_lag_s=- containers=0 windows=0 points=0 r13_points=0 late=%.0f gap_windows=%.0f verdict=pending",
				durable, writerAge.Seconds(), h, late, gaps)
			continue
		}
		to := time.Unix(0, w)
		from := to.Add(-x02Window)
		q := url.Values{"match[]": {fmt.Sprintf(`{host_id=%q}`, h)}, "start": {strconv.FormatInt(from.Unix(), 10)}, "end": {strconv.FormatInt(to.Unix(), 10)}}
		out, err := x02Probe(image, x02StoreNet, x02Get, "http://metricstore:8428/api/v1/label/container_id/values?"+q.Encode())
		if sections = x02Sections(out); err != nil || len(sections) != 1 {
			t.Fatalf("%s's container ids: %v", h, err)
		}
		conts, err := x02LabelValues(sections[0])
		if err != nil {
			t.Fatal(err)
		}
		conts = conts[:min(len(conts), x02MaxConts)]
		want, got, resets := map[refKey]float64{}, map[refKey]float64{}, map[string]bool{}
		var errs []string
		for _, c := range conts {
			scope := metricstore.Scope{HostID: h, ContainerID: c}
			sel := fmt.Sprintf(`{host_id=%q,container_id=%q}`, h, c)
			out, err := x02Probe(image, x02StoreNet, x02Exports, x02Form(sel, from.Add(-2*r+time.Millisecond), to),
				x02Form(sel, from.Add(time.Millisecond), to), x02Form(rollupCPU+sel, to.Add(-x02ResetSpan), to))
			parts := x02Sections(out)
			if err != nil || len(parts) != 3 {
				t.Fatalf("%s %.12s exports: %v (%d sections)", h, c, err, len(parts))
			}
			var tiers [3][]metricstore.Series
			for i, p := range parts {
				if tiers[i], err = x02Decode(p, scope); err != nil {
					t.Fatalf("%s %.12s export %d: %v", h, c, i, err)
				}
			}
			for _, s := range tiers[1] {
				for _, p := range s.Samples {
					if p.UnixMilli%r.Milliseconds() != 0 {
						errs = append(errs, fmt.Sprintf("%s@%d off the %v grid", s.Name, p.UnixMilli, r))
					}
				}
			}
			pts, dups := rollupPoints(tiers[1])
			errs = append(errs, dups...)
			ref := referenceRollup(tiers[0], from.UnixMilli(), to.UnixMilli(), r.Milliseconds())
			for k, v := range ref {
				want[k] = v
			}
			for k, v := range pts {
				got[k] = v
			}
			for k := range x02Resets(tiers[2]) {
				resets[k] = true
			}
		}
		errs = append(errs, diffRollup(got, want, lvlStored)...)
		r13 := 0 // attribution only: such a point has already failed in diffRollup (D8)
		for k, w := range want {
			if g, ok := got[k]; ok && k.name == rollupCPU && math.Abs(g-w) > storeRelTol*math.Abs(w) && resets[k.labels] {
				r13++
			}
		}
		windows := map[int64]bool{}
		for k := range want {
			windows[k.t] = true
		}
		verdict := "PASS"
		if len(want) > 0 {
			judged++
		}
		switch {
		case len(want) == 0:
			verdict = "no-input"
		case len(errs) > 0:
			verdict = "FAIL"
			for _, e := range errs[:min(len(errs), 8)] {
				t.Errorf("%s: %s", h, e)
			}
			if r13 > 0 {
				t.Errorf("%s: r13: %d CPU points beyond storeRelTol on a series with a reset (owner ruling needed)", h, r13)
			}
		}
		t.Logf("record: x02 rollup_live durable_wait=%s writer_age_s=%.0f host=%s watermark_lag_s=%.0f containers=%d windows=%d points=%d r13_points=%d late=%.0f gap_windows=%.0f verdict=%s",
			durable, writerAge.Seconds(), h, math.Round(now.Sub(to).Seconds()), len(conts), len(windows), len(got), r13, late, gaps, verdict)
	}
	if judged == 0 { // W > 0 over windows with no raw samples (no-input) judges nothing: blocked, never a pass (carry-forward item 3)
		t.Skipf("blocked: no host has a finished rollup window over raw samples yet (%d hosts); the stack needs its raw tier up for METRICS_ROLLUP_DELAY (%v) + 2 h before one is final",
			len(hosts), delay)
	}
}
