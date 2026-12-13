//go:build integration && exclusive

package skeleton

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// L2-M1-B02 L1–L3 (AC1, AC8; invariant 8): on a default `make up` stack the metrics-writer is
// created with no profile and healthy, the agent's batches land in the raw tier and are counted
// written; a spoofed batch is terminated and counted; a stopped raw tier holds the backlog and
// resumes with no gap, the writer never restarting. The store's Basic Auth reaches the probe as
// `-e MSAUTH`, a name only (invariant 2). Stopping the raw tier takes about a minute (D30).

const b02Writer = "metrics-writer"

// b02Get prints the body of GET url from a probe on network (wget's HTTP errors included).
func b02Get(network, auth, url string) (string, int) {
	return i01Probe(network, auth, `wget -q -T 5 -O - --header "Authorization: Basic $MSAUTH" "$0" 2>&1`, url)
}

// b02Ready is the writer's /health/ready response, status line and body, whatever the status (wget
// prints no body on a 503).
func b02Ready() string {
	out, _ := i01Probe(i01Default, "", `printf 'GET /health/ready HTTP/1.0\r\nHost: w\r\n\r\n' | nc -w 5 "$0" 8082`, b02Writer)
	return out
}

// b02Counter is a writer counter's value from /metrics, 0 when the series is absent.
func b02Counter(t *testing.T, series string) float64 {
	t.Helper()
	out, code := b02Get(i01Default, "", "http://"+b02Writer+":8082/metrics")
	if code != 0 {
		t.Fatalf("writer /metrics: exit %d, %.300q", code, out)
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, series+" ") {
			v, _ := strconv.ParseFloat(strings.TrimSpace(strings.TrimPrefix(line, series)), 64)
			return v
		}
	}
	return 0
}

// b02Export is the raw tier's samples of match (a series selector) in [from, to], after a
// force_flush (visibility only), as timestamp lists per series.
func b02Export(t *testing.T, auth, match string, from, to time.Time) [][]int64 {
	t.Helper()
	script := fmt.Sprintf(`u=http://metricstore:8428
wget -q -T 5 -O /dev/null --header "Authorization: Basic $MSAUTH" "$u/internal/force_flush"
wget -q -T 10 -O - --header "Authorization: Basic $MSAUTH" --post-data "match[]=$0&start=%d&end=%d" "$u/api/v1/export"`,
		from.Unix(), to.Unix())
	out, code := i01Probe(i01Network, auth, script, match)
	if code != 0 {
		t.Fatalf("raw tier export: exit %d, %.300q", code, out)
	}
	var series [][]int64
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		var row struct {
			Timestamps []int64 `json:"timestamps"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("export line %.200q: %v", line, err)
		}
		series = append(series, row.Timestamps)
	}
	return series
}

func TestB02MetricsWriterLive(t *testing.T) {
	requireTool(t, "docker")
	for _, svc := range []string{b02Writer, "metricstore", "nats"} {
		out, _ := dockerCLI("inspect", "-f", "{{.State.Running}}", composeID(svc))
		if composeID(svc) == "" || strings.TrimSpace(out) != "true" {
			t.Skipf("blocked: no running %s container of the docker-observability project — make up", svc)
		}
	}
	if _, code := dockerCLI("image", "inspect", x07GenImage); code != 0 {
		t.Skipf("blocked: %s is not local (tests run --pull never)", x07GenImage)
	}
	state := filepath.Dir(filepath.Dir(natstest.LiveCA(t)))
	password, err := os.ReadFile(filepath.Join(state, "secrets", "metricstore_password")) //nolint:gosec // G304: the dev state's own file
	if err != nil {
		t.Skip("blocked: no secrets/metricstore_password in the state directory — make up")
	}
	user := natstest.LiveEnv(t, "METRICSTORE_USERNAME")
	if user == "" {
		user = "metricstore"
	}
	auth := base64.StdEncoding.EncodeToString([]byte(user + ":" + string(bytes.TrimRightFunc(password, unicode.IsSpace))))
	writerID, natsID := composeID(b02Writer), composeID("nats")
	written := `metrics_writer_batches_written_total{host_id="host_01"}`

	t.Run("ingest", func(t *testing.T) {
		cmd := exec.Command("docker", "compose", "-f", filepath.Join(repoRoot(t), "deploy", "docker-compose", "docker-compose.yml"), //nolint:gosec // G204: the docker CLI with test-built args
			"config", "--services", "--no-interpolate")
		cmd.Env = append(os.Environ(), "COMPOSE_PROFILES=")
		if out, code := x09Exec(cmd); code != 0 || !slices.Contains(strings.Fields(out), b02Writer) {
			t.Errorf("compose services with no profile: exit %d, %.300q; want %s among them", code, out, b02Writer)
		}
		if out, _ := dockerCLI("inspect", "-f", "{{.State.Health.Status}}", writerID); strings.TrimSpace(out) != "healthy" {
			t.Errorf("%s health %q, want healthy", b02Writer, strings.TrimSpace(out))
		}
		var ready string
		for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
			if ready = b02Ready(); strings.Contains(ready, " 200 ") && strings.Contains(ready, `"status":"ready"`) {
				break
			}
		}
		if !strings.Contains(ready, `"status":"ready"`) {
			t.Errorf("/health/ready: %.300q; want ready", ready)
		}
		since := time.Now().Add(-2 * time.Minute)
		var got [][]int64
		for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Second) {
			got = b02Export(t, auth, fmt.Sprintf(`container_cpu_usage_seconds_total{host_id="host_01",container_id="%s"}`, natsID), since, time.Now())
			if len(got) == 1 && len(got[0]) > 0 {
				break
			}
		}
		if len(got) != 1 || len(got[0]) == 0 || got[0][len(got[0])-1] < since.UnixMilli() {
			t.Errorf("the nats container's CPU series in the raw tier: %v; want samples from the last 2 minutes", got)
		}
		if v := b02Counter(t, written); v <= 0 {
			t.Errorf("%s = %v; want > 0", written, v)
		}
		t.Logf("record: b02 writer healthy, ready, nats CPU samples %d, %s", len(got[0]), written)
	})

	t.Run("spoof", func(t *testing.T) {
		const sender, claimed = "host_01", "host_02"
		inbox, err := subjects.InboxPrefix(sender)
		if err != nil {
			t.Fatal(err)
		}
		subj, err := subjects.MetricsStats(sender)
		if err != nil {
			t.Fatal(err)
		}
		nc, err := nats.Connect(natstest.LiveURL, nats.Name("b02-spoof"), nats.UserCredentials(natstest.LiveCreds(t, "agent-"+sender)),
			nats.RootCAs(natstest.LiveCA(t)), nats.CustomInboxPrefix(inbox), nats.Timeout(5*time.Second))
		if err != nil {
			t.Fatalf("connecting as agent-%s: %v", sender, err)
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		fake := randomHex(t, 32)
		data, _ := proto.Marshal(&messagingv1.ContainerMetricsBatch{SchemaVersion: 1, HostId: claimed, ResolutionMs: 1000,
			Containers: []*messagingv1.ContainerMetrics{{ContainerId: fake, Identity: &messagingv1.ContainerMetrics_Identity{Name: "b02-spoof"},
				Samples: []*messagingv1.ContainerMetrics_Sample{{TimestampUnixNano: time.Now().UnixNano(), CpuUsageNanosecondsTotal: 1}}}}})
		rejected := `metrics_writer_batches_rejected_total{host_id="host_01",reason="host_mismatch"}`
		before := b02Counter(t, rejected)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := js.Publish(ctx, subj, data); err != nil {
			t.Fatalf("publishing on %s's own metrics subject: %v; want a PubAck", sender, err)
		}
		var after float64
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
			if after = b02Counter(t, rejected); after > before {
				break
			}
		}
		if after != before+1 {
			t.Errorf("%s went %v → %v; want exactly +1", rejected, before, after)
		}
		if got := b02Export(t, auth, fmt.Sprintf(`{container_id="%s"}`, fake), time.Now().Add(-time.Hour), time.Now()); len(got) != 0 {
			t.Errorf("the spoofed container has %d series in the raw tier; want none", len(got))
		}
	})

	t.Run("raw_tier_stop", func(t *testing.T) {
		storeID := composeID("metricstore")
		startedAt := func() string {
			out, _ := dockerCLI("inspect", "-f", "{{.State.StartedAt}}", writerID)
			return strings.TrimSpace(out)
		}
		writerStart := startedAt()
		t.Cleanup(func() { dockerCLI("start", storeID) })
		stop := time.Now()
		if out, code := dockerCLI("stop", storeID); code != 0 {
			t.Fatalf("docker stop metricstore: %d %.200q", code, out)
		}
		time.Sleep(5 * time.Second)
		held := b02Counter(t, written)
		ready := b02Ready()
		time.Sleep(time.Until(stop.Add(35 * time.Second)))
		if v := b02Counter(t, written); v != held {
			t.Errorf("%s moved %v → %v while the raw tier was stopped; want nothing acked", written, held, v)
		}
		if !strings.Contains(ready, " 503 ") || !regexp.MustCompile(`"store":"(unavailable|stale)"`).MatchString(ready) {
			t.Errorf("/health/ready with the raw tier stopped: %.300q; want the store check failing", ready)
		}
		time.Sleep(time.Until(stop.Add(40 * time.Second)))
		if out, code := dockerCLI("start", storeID); code != 0 {
			t.Fatalf("docker start metricstore: %d %.200q", code, out)
		}
		start := time.Now()
		var resumed bool
		for deadline := start.Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(3 * time.Second) {
			if b02Counter(t, written) > held {
				resumed = true
				break
			}
		}
		if !resumed {
			t.Fatalf("%s did not rise within 90 s of the raw tier's start", written)
		}
		time.Sleep(time.Until(start.Add(75 * time.Second))) // the flush (10 s) and W (20 s, D-214) after start + 30 s, plus 15 s
		got := b02Export(t, auth, fmt.Sprintf(`container_cpu_usage_seconds_total{host_id="host_01",container_id="%s"}`, natsID),
			stop.Add(-30*time.Second), start.Add(30*time.Second))
		resolution := time.Second
		if v := natstest.LiveEnv(t, "METRICS_RESOLUTION"); v != "" {
			if d, err := time.ParseDuration(v); err == nil && d > 0 {
				resolution = d
			}
		}
		if len(got) != 1 || len(got[0]) < 2 {
			t.Fatalf("the nats container's CPU series over the outage: %v; want one series", got)
		}
		maxGap := int64(0)
		for i := 1; i < len(got[0]); i++ {
			if got[0][i] <= got[0][i-1] {
				t.Errorf("timestamps not strictly increasing at %d: %d then %d", i, got[0][i-1], got[0][i])
			}
			maxGap = max(maxGap, got[0][i]-got[0][i-1])
		}
		if maxGap > 3*resolution.Milliseconds() {
			t.Errorf("largest gap %d ms over the outage; want at most 3 × the resolution (%v)", maxGap, resolution)
		}
		if now := startedAt(); now != writerStart {
			t.Errorf("%s restarted (%s → %s); want it to ride the outage", b02Writer, writerStart, now)
		}
		t.Logf("record: b02 raw tier stopped 40 s, %d samples over the outage, largest gap %d ms", len(got[0]), maxGap)
	})
}
