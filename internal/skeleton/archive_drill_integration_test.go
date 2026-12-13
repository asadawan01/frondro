//go:build integration && exclusive

package skeleton

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// L1-M8-X16 T3–T10 (AC2): the lossless drill (spec §6.2–§6.5). Known lines from test containers;
// the agent, the archiver, the store and NATS killed in turn; a container restarted, removed and
// recreated. Each container's store rows are compared, per compared host, with its
// `docker logs --timestamps`. Killed services come back with `docker start`, never compose (D10).
// The store password reaches the reader container as `-e LSAUTH`, a name only (D16, invariant 2).

const (
	x16Label       = "x16-drill"       // undotted: not subject-shaped
	x16Rate        = 50                // stdout lines a second; every 4th n also on stderr (§6.3)
	x16KillAt      = 12 * time.Second  // after the generators start: acked batches are 8–12 s old (D4)
	x16Down        = 20 * time.Second  // how long a killed service stays down
	x16Converge    = 180 * time.Second // the count poll's bound; a timeout still compares
	x16Settle      = 10 * time.Second  // after convergence, before the rows are fetched
	x16ReadyWithin = 90 * time.Second  // a restarted service's readiness bound
	x16StateWithin = 30 * time.Second  // the state document's lag (ARCHIVER_STATE_INTERVAL, 2s)
	x16MarkWithin  = 60 * time.Second  // the removal marker's bound (D15)
	x16MaxDaemon   = 56                // D17: keeps 8 of the collector's 64 slots
	x16Query       = "http://logstore:9428/select/logsql/query?query="
	x16Metrics     = "http://archiver:8081/metrics"
	x16Health      = "http://archiver:8081/health/ready"
	x16Collector   = "archive collector" // the agent's once-a-minute counter line (collector.go)
	x16TTYTail     = "run 2 first"
	x16TTYLongLine = 20480
)

var (
	x16CollectorKeys = []string{"out_of_order_total", "skipped_total", "removed_behind_total"}
	x16EmbeddedTS    = regexp.MustCompile(`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z `)
)

type x16Drill struct {
	helper   string                       // the reader container (D16)
	open     string                       // the daemon's clock at open
	services map[string]string            // compose service → container id, running at open
	hosts    []string                     // host_01, and host_02 when agent_02 runs (D18)
	agents   map[string]string            // compared host → its agent's compose service
	baseline map[string]map[string]uint64 // host → the last collector totals before open
	snaps    []x16Snap                    // legs none … container, re-compared by sweep
}

type x16Snap struct {
	leg, id string
	want    []x16Line
}

// x16Open skips blocked without the archive's services, the image, the secret, the backend's
// .creds or the daemon headroom; records the running services; heals before and after.
func x16Open(t *testing.T) *x16Drill {
	t.Helper()
	requireTool(t, "docker")
	for _, svc := range []string{"nats", "logstore", "archiver", "agent"} {
		if id := composeID(svc); id == "" || !strings.HasPrefix(x16Status(id), "running|") {
			t.Skipf("blocked: no running %s container of the docker-observability project — make up", svc)
		}
	}
	if _, code := dockerCLI("image", "inspect", x07GenImage); code != 0 {
		t.Skipf("blocked: %s is not local (the drill runs --pull never)", x07GenImage)
	}
	if out, _ := dockerCLI("ps", "-aq"); len(strings.Fields(out)) >= x16MaxDaemon {
		t.Skipf("blocked: %d containers on this daemon; the drill needs fewer than %d (D17)", len(strings.Fields(out)), x16MaxDaemon)
	}
	stateDir := filepath.Dir(filepath.Dir(natstest.LiveCA(t)))
	natstest.LiveCreds(t, "backend")
	password, err := os.ReadFile(filepath.Join(stateDir, "secrets", "logstore_password")) //nolint:gosec // G304: the dev state's own file
	if err != nil {
		t.Skip("blocked: no secrets/logstore_password in the state directory — make up")
	}
	user := natstest.LiveEnv(t, "LOGSTORE_USERNAME")
	if user == "" {
		user = "logstore"
	}
	auth := base64.StdEncoding.EncodeToString([]byte(user + ":" + string(bytes.TrimRightFunc(password, unicode.IsSpace))))

	d := &x16Drill{services: map[string]string{}, hosts: []string{"host_01"}, agents: map[string]string{"host_01": "agent"},
		baseline: map[string]map[string]uint64{}}
	out, code := dockerCLI("ps", "--no-trunc", "--filter", "label=com.docker.compose.project="+x07Project,
		"--filter", "label=com.docker.compose.oneoff=False", "--format", `{{.ID}} {{.Label "com.docker.compose.service"}}`)
	if code != 0 {
		t.Fatalf("docker ps exited %d", code)
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if id, svc, ok := strings.Cut(strings.TrimSpace(line), " "); ok && len(id) == 64 && svc != "" {
			d.services[svc] = id
		}
	}
	if d.services["agent"] == "" || d.services["archiver"] == "" {
		t.Fatalf("docker ps listed no agent or archiver service container (%d services)", len(d.services))
	}
	if d.services["agent_02"] != "" {
		d.hosts, d.agents["host_02"] = append(d.hosts, "host_02"), "agent_02"
	}
	d.open = daemonNow(t)
	x16Heal(t, d)
	t.Cleanup(func() { x16Heal(t, d) })

	cmd := exec.Command("docker", "run", "-d", "--pull", "never", "--network", i12Network, "--label", x16Label+"=true", //nolint:gosec // G204: the docker CLI with test-built args
		"-e", "LSAUTH", "--name", "x16-helper-"+x16Nonce(t), x07GenImage, "sleep", "3600")
	cmd.Env = append(os.Environ(), "LSAUTH="+auth)
	stdout, stderr, code := x16Exec(cmd)
	if d.helper = strings.TrimSpace(string(stdout)); code != 0 || len(d.helper) != 64 {
		t.Fatalf("docker run the reader exited %d: %.200s", code, stderr)
	}
	for _, h := range d.hosts {
		lines, err := x16AgentLog(d.services[d.agents[h]], "--until", d.open)
		if err != nil {
			t.Fatalf("%s's agent log: %v", h, err)
		}
		d.baseline[h] = map[string]uint64{}
		for _, l := range lines {
			if v, ok := x16CollectorValues(l); ok {
				d.baseline[h] = v
			}
		}
	}
	t.Logf("record: x16 open hosts=%d services=%d", len(d.hosts), len(d.services))
	return d
}

// x16Heal restarts every service that ran at open and is down (D10), then removes every drill
// container. It never fails the test: sweep's own check does (AC2).
func x16Heal(t *testing.T, d *x16Drill) {
	t.Helper()
	for svc, id := range d.services {
		if strings.HasPrefix(x16Status(id), "running|") {
			continue
		}
		if _, code := dockerCLI("start", id); code != 0 {
			t.Logf("x16 heal: docker start %s exited %d", svc, code)
		} else if !d.ready(svc, id) {
			t.Logf("x16 heal: %s not ready within %v", svc, x16ReadyWithin)
		}
	}
	if out, code := dockerCLI("ps", "-aq", "--filter", "label="+x16Label); code == 0 {
		for _, id := range strings.Fields(out) {
			if _, code := dockerCLI("rm", "-f", id); code != 0 {
				t.Logf("x16 heal: docker rm -f %.12s exited %d", id, code)
			}
		}
	}
	d.helper = ""
}

func x16Status(id string) string {
	out, _ := dockerCLI("inspect", "-f", "{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}", id)
	return strings.TrimSpace(out)
}

// ready is running and healthy (or no healthcheck); the archiver also answers /health/ready.
func (d *x16Drill) ready(svc, id string) bool {
	for start := time.Now(); time.Since(start) < x16ReadyWithin; time.Sleep(time.Second) {
		if s := x16Status(id); s != "running|healthy" && s != "running|" {
			continue
		}
		if svc == "archiver" && d.helper != "" {
			if _, err := d.get(x16Health, false); err != nil {
				continue
			}
		}
		return true
	}
	return false
}

// x16Exec runs cmd with stdout and stderr apart (§7 G2); a start failure is code -1.
func x16Exec(cmd *exec.Cmd) (stdout, stderr []byte, code int) {
	var o, e bytes.Buffer
	cmd.Stdout, cmd.Stderr = &o, &e
	err := cmd.Run()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &exitErr):
		code = exitErr.ExitCode()
	default:
		return nil, []byte(err.Error()), -1
	}
	return o.Bytes(), e.Bytes(), code
}

// get is one read through the reader container: the store with Basic Auth from its LSAUTH, or the
// archiver without. An error carries the exit code and ≤ 200 bytes of wget's stderr (§7 G4).
func (d *x16Drill) get(u string, auth bool) ([]byte, error) {
	script := `wget -qO- "$0"`
	if auth {
		script = `wget -qO- --header "Authorization: Basic $LSAUTH" "$0"`
	}
	out, errOut, code := x16Exec(exec.Command("docker", "exec", d.helper, "sh", "-c", script, u)) //nolint:gosec // G204: the docker CLI with test-built args
	if code != 0 {
		return nil, fmt.Errorf("read exited %d: %.200s", code, errOut)
	}
	return out, nil
}

// counts is one `stats count()` over the ids, keyed "<host>/<id>" (§7 F3: n is a JSON string).
func (d *x16Drill) counts(ids []string) (map[string]int, error) {
	q := make([]string, len(ids))
	for i, id := range ids {
		q[i] = strconv.Quote(id)
	}
	body, err := d.get(x16Query+url.QueryEscape(fmt.Sprintf(`{container_id in (%s)} | stats by (host_id, container_id) count() as n`,
		strings.Join(q, ","))), true)
	if err != nil {
		return nil, err
	}
	n := map[string]int{}
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var row struct {
			Host string `json:"host_id"`
			ID   string `json:"container_id"`
			N    string `json:"n"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return nil, fmt.Errorf("count row: %w", err)
		}
		if n[row.Host+"/"+row.ID], err = strconv.Atoi(row.N); err != nil {
			return nil, fmt.Errorf("count n: %w", err)
		}
	}
	return n, nil
}

// rows is every store row of one (host, container), with no limit (§7 F1).
func (d *x16Drill) rows(host, id string) ([]byte, error) {
	return d.get(x16Query+url.QueryEscape(fmt.Sprintf(`{host_id=%q,container_id=%q} | fields _time, log_stream, ord, _msg, kind`, host, id)), true)
}

// archiver reads /metrics, records it and gates rejected and expired at 0 (AC2; invariant 8).
func (d *x16Drill) archiver(t *testing.T, at string) x16Archiver {
	t.Helper()
	body, err := d.get(x16Metrics, false)
	if err != nil {
		t.Errorf("archiver /metrics at %s: %v", at, err)
		return x16Archiver{}
	}
	a, err := x16ArchiverRead(body)
	if err != nil {
		t.Errorf("archiver /metrics at %s: %v", at, err)
		return a
	}
	t.Logf("record: x16 archiver at=%s rejected=%.0f expired=%.0f duplicates_dropped=%.0f store_errors=%.0f lines_written=%.0f",
		at, a.Rejected, a.Expired, a.DuplicatesDropped, a.StoreErrors, a.LinesWritten)
	if a.Rejected != 0 || a.Expired != 0 {
		t.Errorf("archiver at %s: archive_rejected_total %.0f, archive_expired_unarchived_total %.0f; want 0 and 0", at, a.Rejected, a.Expired)
	}
	return a
}

func x16Nonce(t *testing.T) string {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// x16Generator runs the §6.3 burst for secs seconds: x16Rate "<nonce> o <n>" lines to stdout a
// second and "<nonce> e <n>" to stderr when n%4 == 0; then it exits, or idles when !exit.
func x16Generator(t *testing.T, name, nonce string, secs int, exit bool) string {
	t.Helper()
	script := fmt.Sprintf(`n=0; s=0; while [ $s -lt %d ]; do s=$((s+1)); i=0; while [ $i -lt %d ]; do i=$((i+1)); n=$((n+1)); `+
		`echo "%s o $n"; if [ $((n%%4)) -eq 0 ]; then echo "%s e $n" >&2; fi; done; sleep 1; done`, secs, x16Rate, nonce, nonce)
	if !exit {
		script += "; exec sleep 3600"
	}
	out, errOut, code := x16Exec(exec.Command("docker", "run", "-d", "--pull", "never", "--network", "none", //nolint:gosec // G204: the docker CLI with test-built args
		"--label", x16Label+"=true", "--name", name, x07GenImage, "sh", "-c", script))
	id := strings.TrimSpace(string(out))
	if code != 0 || len(id) != 64 {
		t.Fatalf("docker run %s exited %d: %.200s", name, code, errOut)
	}
	return id
}

// x16GenLines is what x16Generator writes in secs seconds, both streams.
func x16GenLines(secs int) int { return secs*x16Rate + secs*x16Rate/4 }

// x16Expected is the container's `docker logs --timestamps`, its streams in separate buffers (§7 F6).
func x16Expected(id string) ([]x16Line, error) {
	out, errOut, code := x16Exec(exec.Command("docker", "logs", "--timestamps", id)) //nolint:gosec // G204: the docker CLI with test-built args
	if code != 0 {
		return nil, fmt.Errorf("docker logs exited %d", code)
	}
	o, err := x16FromDockerLogs("stdout", out)
	if err != nil {
		return nil, err
	}
	e, err := x16FromDockerLogs("stderr", errOut)
	return append(o, e...), err
}

// x16Snapshot waits until the container has written all n lines, then returns them (§7 F7: a
// snapshot is taken only after the writing ends, and before any removal).
func x16Snapshot(t *testing.T, id string, n int, within time.Duration) []x16Line {
	t.Helper()
	var lines []x16Line
	var err error
	for start := time.Now(); time.Since(start) < within; time.Sleep(2 * time.Second) {
		if lines, err = x16Expected(id); err == nil && len(lines) >= n {
			break
		}
	}
	if err != nil || len(lines) != n {
		t.Fatalf("%.12s wrote %d lines within %v (err %v); want %d", id, len(lines), within, err, n)
	}
	return lines
}

// x16AwaitExit waits for the container to exit with a FinishedAt other than after.
func x16AwaitExit(t *testing.T, id, after string, within time.Duration) string {
	t.Helper()
	for start := time.Now(); time.Since(start) < within; time.Sleep(time.Second) {
		out, _ := dockerCLI("inspect", "-f", "{{.State.Status}}|{{.State.FinishedAt}}", id)
		if status, finished, _ := strings.Cut(strings.TrimSpace(out), "|"); status == "exited" && finished != after {
			return finished
		}
	}
	t.Fatalf("%.12s did not exit within %v", id, within)
	return ""
}

// kill SIGKILLs a stack service, keeps it down x16Down, then `docker start`s it and waits (D10).
func (d *x16Drill) kill(t *testing.T, svc string) {
	t.Helper()
	id := d.services[svc]
	if _, code := dockerCLI("kill", id); code != 0 {
		t.Fatalf("docker kill %s exited %d", svc, code)
	}
	time.Sleep(x16Down)
	if _, code := dockerCLI("start", id); code != 0 {
		t.Fatalf("docker start %s exited %d", svc, code)
	}
	if !d.ready(svc, id) {
		t.Fatalf("%s not ready within %v of docker start", svc, x16ReadyWithin)
	}
	if svc == "nats" && !d.ready("archiver", d.services["archiver"]) {
		t.Fatalf("the archiver is not ready within %v of NATS' start", x16ReadyWithin)
	}
}

// converge polls the counts every 3 s until every (host, container) holds at least its expected
// lines, or x16Converge passes, then settles; it returns the polling time.
func (d *x16Drill) converge(snaps []x16Snap, within time.Duration) time.Duration {
	ids := make([]string, len(snaps))
	for i, s := range snaps {
		ids[i] = s.id
	}
	start := time.Now()
	for ; time.Since(start) < within; time.Sleep(3 * time.Second) {
		n, err := d.counts(ids)
		done := err == nil
		for _, s := range snaps {
			for _, h := range d.hosts {
				done = done && n[h+"/"+s.id] >= len(s.want)
			}
		}
		if done {
			break
		}
	}
	took := time.Since(start)
	time.Sleep(x16Settle)
	return took
}

// compare fetches and compares every snapshot on every compared host, prints the §6.5 leg record
// per host and fails the leg on any unclean (host, container), naming keys only (never a message).
func (d *x16Drill) compare(t *testing.T, leg string, snaps []x16Snap, took time.Duration) {
	t.Helper()
	for _, h := range d.hosts {
		var sum x16Diff
		for _, s := range snaps {
			body, err := d.rows(h, s.id)
			var got []x16Line
			if err == nil {
				got, err = x16FromStore(body)
			}
			if err != nil {
				t.Errorf("%s %s %.12s: %v", leg, h, s.id, err)
				continue
			}
			diff := x16Compare(s.want, got)
			if !diff.Clean() {
				t.Errorf("%s %s %.12s (leg %s): %v", leg, h, s.id, s.leg, diff)
			}
			sum.Expected, sum.Rows, sum.Gaps, sum.Dups = sum.Expected+diff.Expected, sum.Rows+diff.Rows, sum.Gaps+diff.Gaps, sum.Dups+diff.Dups
			sum.Extras, sum.Mismatched, sum.GapRows = sum.Extras+diff.Extras, sum.Mismatched+diff.Mismatched, sum.GapRows+diff.GapRows
		}
		verdict := "PASS"
		if !sum.Clean() || sum.Expected == 0 {
			verdict = "FAIL"
		}
		t.Logf("record: x16 leg=%s host=%s containers=%d expected=%d rows=%d gaps=%d dups=%d extras=%d mismatched=%d gap_rows=%d converge_ms=%d verdict=%s",
			leg, h, len(snaps), sum.Expected, sum.Rows, sum.Gaps, sum.Dups, sum.Extras, sum.Mismatched, sum.GapRows, took.Milliseconds(), verdict)
	}
}

// killLeg is legs 1–5 (§6.3): Ga (20 s, exits) and Gb (50 s, idles) start; svc is SIGKILLed at
// +12 s and started after 20 s; both converge and compare; both are removed, their snapshots kept.
func (d *x16Drill) killLeg(t *testing.T, leg, svc string) {
	nonce := x16Nonce(t)
	ga := x16Generator(t, "x16-"+leg+"-a-"+nonce, nonce, 20, true)
	gb := x16Generator(t, "x16-"+leg+"-b-"+nonce, nonce, 50, false)
	started := time.Now()
	if svc != "" {
		time.Sleep(time.Until(started.Add(x16KillAt)))
		if svc == "archiver" {
			d.archiver(t, leg+"_before_kill") // its counters restart with the process
		}
		d.kill(t, svc)
	}
	snaps := []x16Snap{
		{leg, ga, x16Snapshot(t, ga, x16GenLines(20), 20*time.Second+x16ReadyWithin)},
		{leg, gb, x16Snapshot(t, gb, x16GenLines(50), 50*time.Second+x16ReadyWithin)},
	}
	d.snaps = append(d.snaps, snaps...)
	d.compare(t, leg, snaps, d.converge(snaps, x16Converge))
	d.archiver(t, leg)
	for _, id := range []string{ga, gb} {
		if _, code := dockerCLI("rm", "-f", id); code != 0 {
			t.Errorf("docker rm -f %.12s exited %d", id, code)
		}
	}
}

// x16StateConn is the backend identity's connection: tls:// + CA + .creds (invariants 7, 10).
func x16StateConn(t *testing.T) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(natstest.LivePublishURL(t), nats.UserCredentials(natstest.LiveCreds(t, "backend")),
		nats.RootCAs(natstest.LiveCA(t)), nats.CustomInboxPrefix("_INBOX_backend"))
	if err != nil {
		t.Fatalf("backend connect: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// x16Record is id's record in host's archive document, read by the exact direct get the backend
// identity already holds (D-146; state.go's loadDocument); nil when absent.
func x16Record(nc *nats.Conn, host, id string) (*messagingv1.ArchiveState_ContainerRecord, error) {
	key, err := subjects.ArchiveStateSubject(host)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]string{"last_by_subj": key})
	if err != nil {
		return nil, err
	}
	reply, err := nc.Request(subjects.ArchiveStateDirectGetAll, body, 2*time.Second)
	if err != nil {
		return nil, fmt.Errorf("state direct get: %w", err)
	}
	switch status := reply.Header.Get("Status"); status {
	case "":
	case "404":
		return nil, nil
	default:
		return nil, fmt.Errorf("state direct get: status %s", status)
	}
	var st messagingv1.ArchiveState
	if err := proto.Unmarshal(reply.Data, &st); err != nil {
		return nil, fmt.Errorf("state: %d bytes do not decode", len(reply.Data))
	}
	for _, r := range st.GetContainers() {
		if r.GetContainerId() == id {
			return r, nil
		}
	}
	return nil, nil
}

// x16Newest is the store's newest key per stream, as a cursor (D-149: ordinal = ord/1000).
func x16Newest(rows []x16Line) map[string][2]int64 {
	n := map[string][2]int64{}
	for _, r := range rows {
		c := [2]int64{r.Key.T, int64(r.Key.Ord / 1000)} //nolint:gosec // G115: ord ≤ 13 digits
		if p, ok := n[r.Key.Stream]; !r.GapRow && (!ok || c[0] > p[0] || (c[0] == p[0] && c[1] > p[1])) {
			n[r.Key.Stream] = c
		}
	}
	return n
}

func x16Cursor(c *messagingv1.ArchiveState_Cursor) [2]int64 {
	return [2]int64{c.GetTimestampUnixNano(), int64(c.GetOrdinal())}
}

// x16AgentLog is the "archive collector" lines of an agent's `docker logs` in the window args
// gives; only those lines are kept, so a long agent log costs no memory.
func x16AgentLog(id string, args ...string) ([][]byte, error) {
	pr, pw := io.Pipe()
	defer func() { _ = pr.Close() }()                                               // an early stop fails the CLI's writes, so its goroutine ends
	cmd := exec.Command("docker", append(append([]string{"logs"}, args...), id)...) //nolint:gosec // G204: the docker CLI with test-built args
	cmd.Stdout, cmd.Stderr = pw, pw
	go func() { pw.CloseWithError(cmd.Run()) }()
	var lines [][]byte
	sc := bufio.NewScanner(pr)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		if bytes.Contains(sc.Bytes(), []byte(`"msg":"`+x16Collector+`"`)) {
			lines = append(lines, bytes.Clone(sc.Bytes()))
		}
	}
	return lines, sc.Err()
}

// x16CollectorValues reads the D14 counters of one "archive collector" line.
func x16CollectorValues(line []byte) (map[string]uint64, bool) {
	var m map[string]any
	if json.Unmarshal(line, &m) != nil || m["msg"] != x16Collector {
		return nil, false
	}
	v := map[string]uint64{}
	for _, k := range x16CollectorKeys {
		f, _ := m[k].(float64)
		v[k] = uint64(f)
	}
	return v, true
}

// x16CollectorTotals sums each counter's increase across the agent's processes after baseline: a
// value below its predecessor starts a new process, whose totals restart at 0 (D14). Record-only.
func x16CollectorTotals(agentLog [][]byte, baseline map[string]uint64) map[string]uint64 {
	sum, prev := map[string]uint64{}, map[string]uint64{}
	for k, v := range baseline {
		prev[k] = v
	}
	for _, line := range agentLog {
		v, ok := x16CollectorValues(line)
		if !ok {
			continue
		}
		reset := false
		for _, k := range x16CollectorKeys {
			reset = reset || v[k] < prev[k]
		}
		for _, k := range x16CollectorKeys {
			if reset {
				sum[k] += v[k]
			} else {
				sum[k] += v[k] - prev[k]
			}
		}
		prev = v
	}
	return sum
}

func TestX16ArchiveDrill(t *testing.T) {
	d := x16Open(t)
	d.archiver(t, "open")

	t.Run("none", func(t *testing.T) { d.killLeg(t, "none", "") })                 // T3: the control
	t.Run("agent", func(t *testing.T) { d.killLeg(t, "agent", "agent") })          // T4: host_02 is undisturbed
	t.Run("archiver", func(t *testing.T) { d.killLeg(t, "archiver", "archiver") }) // T5
	t.Run("store", func(t *testing.T) { d.killLeg(t, "store", "logstore") })       // T6: the 8 s ack, end to end
	t.Run("nats", func(t *testing.T) { d.killLeg(t, "nats", "nats") })             // T7

	// T8: restart, remove and recreate under one name (D15, D19).
	t.Run("container", func(t *testing.T) {
		nonce := x16Nonce(t)
		name := "x16-container-c-" + nonce
		gc := x16Generator(t, name, nonce, 10, true)
		first := x16AwaitExit(t, gc, "", 10*time.Second+x16ReadyWithin)
		if _, code := dockerCLI("start", gc); code != 0 {
			t.Fatalf("docker start %.12s exited %d", gc, code)
		}
		x16AwaitExit(t, gc, first, 10*time.Second+x16ReadyWithin)
		snapC := x16Snap{"container", gc, x16Snapshot(t, gc, 2*x16GenLines(10), 10*time.Second)}
		d.snaps = append(d.snaps, snapC)
		d.compare(t, "container", []x16Snap{snapC}, d.converge([]x16Snap{snapC}, x16Converge))

		nc := x16StateConn(t)
		cursors := map[string]string{}
		for _, h := range d.hosts {
			body, err := d.rows(h, gc)
			var rows []x16Line
			if err == nil {
				rows, err = x16FromStore(body)
			}
			if err != nil {
				t.Fatalf("%s rows: %v", h, err)
			}
			want := x16Newest(rows)
			cursors[h] = "mismatch"
			for start := time.Now(); time.Since(start) < x16StateWithin; time.Sleep(time.Second) {
				rec, err := x16Record(nc, h, gc)
				if err == nil && rec != nil && x16Cursor(rec.GetStdout()) == want["stdout"] && x16Cursor(rec.GetStderr()) == want["stderr"] {
					cursors[h] = "match"
					break
				}
			}
			if cursors[h] != "match" {
				t.Errorf("%s: %.12s's state cursors do not equal the store's newest keys within %v", h, gc, x16StateWithin)
			}
		}

		if _, code := dockerCLI("rm", gc); code != 0 {
			t.Fatalf("docker rm %.12s exited %d", gc, code)
		}
		removed, seen := time.Now(), map[string]int64{}
		for time.Since(removed) < x16MarkWithin && len(seen) < len(d.hosts) {
			for _, h := range d.hosts {
				if _, ok := seen[h]; ok {
					continue
				}
				if rec, err := x16Record(nc, h, gc); err == nil && rec.GetRemovedUnixNano() > 0 {
					seen[h] = time.Since(removed).Milliseconds()
				}
			}
			time.Sleep(time.Second)
		}

		gd := x16Generator(t, name, nonce, 10, true)
		x16AwaitExit(t, gd, "", 10*time.Second+x16ReadyWithin)
		snapD := x16Snap{"container", gd, x16Snapshot(t, gd, x16GenLines(10), 10*time.Second)}
		d.snaps = append(d.snaps, snapD)
		d.compare(t, "container", []x16Snap{snapD}, d.converge([]x16Snap{snapD}, x16Converge))
		for _, h := range d.hosts {
			var rec *messagingv1.ArchiveState_ContainerRecord
			var err error
			for start := time.Now(); time.Since(start) < x16StateWithin && rec == nil; time.Sleep(time.Second) {
				rec, err = x16Record(nc, h, gd)
			}
			ms, ok := seen[h]
			if !ok {
				ms = -1
				t.Errorf("%s: %.12s's record shows no removed_unix_nano within %v of docker rm", h, gc, x16MarkWithin)
			}
			t.Logf("record: x16 marker host=%s cursors=%s removed_seen_ms=%d recreated_removed=%d", h, cursors[h], ms, rec.GetRemovedUnixNano())
			if rec == nil || rec.GetRemovedUnixNano() != 0 {
				t.Errorf("%s: the recreated %.12s's record is %v (err %v); want present with removed_unix_nano 0", h, gd, rec != nil, err)
			}
		}
		if _, code := dockerCLI("rm", "-f", gd); code != 0 {
			t.Errorf("docker rm -f %.12s exited %d", gd, code)
		}
	})

	// T9 — L1-M9-A09 AC1, D4: the TTY verdict (was record-only, X16 D11). The rows in key order
	// must be the script's six lines, carry no Docker timestamp, and join to `docker logs` without
	// its line ends; the CLI's own TTY segmentation (docker_lines) is recorded, not judged.
	t.Run("tty", func(t *testing.T) {
		script := `c=$(cat /c 2>/dev/null || echo 0); c=$((c+1)); echo $c > /c; echo "run $c first"; ` +
			fmt.Sprintf(`head -c %d /dev/zero | tr '\0' a; echo; printf "run $c done"`, x16TTYLongLine)
		out, errOut, code := x16Exec(exec.Command("docker", "run", "-d", "-t", "--pull", "never", "--network", "none", //nolint:gosec // G204: the docker CLI with test-built args
			"--label", x16Label+"=true", "--name", "x16-tty-"+x16Nonce(t), x07GenImage, "sh", "-c", script))
		id := strings.TrimSpace(string(out))
		if code != 0 || len(id) != 64 {
			t.Fatalf("docker run -t exited %d: %.200s", code, errOut)
		}
		first := x16AwaitExit(t, id, "", x16ReadyWithin)
		if _, code := dockerCLI("start", id); code != 0 {
			t.Fatalf("docker start %.12s exited %d", id, code)
		}
		x16AwaitExit(t, id, first, x16ReadyWithin)
		logs, _, code := x16Exec(exec.Command("docker", "logs", id)) //nolint:gosec // G204: the docker CLI with test-built args
		if code != 0 {
			t.Fatalf("docker logs %.12s exited %d", id, code)
		}
		lines := len(strings.Split(strings.TrimRight(string(logs), "\n"), "\n"))
		cli := strings.NewReplacer("\r", "", "\n", "").Replace(string(logs))
		long := strings.Repeat("a", x16TTYLongLine)
		want := []string{"run 1 first", long, "run 1 done", x16TTYTail, long, "run 2 done"} // the script, in key order
		took := d.converge([]x16Snap{{"tty", id, make([]x16Line, len(want))}}, 60*time.Second)
		for _, h := range d.hosts {
			body, err := d.rows(h, id)
			var rows []x16Line
			if err == nil {
				rows, err = x16FromStore(body)
			}
			if err != nil {
				t.Fatalf("%s tty rows: %v", h, err)
			}
			sort.Slice(rows, func(i, j int) bool {
				a, b := rows[i].Key, rows[j].Key
				return a.T < b.T || (a.T == b.T && a.Ord < b.Ord)
			})
			msgs, run2, longRows, embedded := make([]string, len(rows)), "absent", 0, 0
			for i, r := range rows { // the record's counts are X16's, so measurements.md rows compare
				msgs[i] = r.Msg
				msg := strings.TrimRight(r.Msg, "\r\n")
				if msg == x16TTYTail {
					run2 = "present"
				}
				if msg != "" && strings.Trim(msg, "a") == "" {
					longRows++
				}
				if x16EmbeddedTS.MatchString(r.Msg) {
					embedded++
				}
			}
			t.Logf("record: x16 tty host=%s docker_lines=%d rows=%d run2_first=%s long_line_rows=%d embedded_ts=%d converge_ms=%d",
				h, lines, len(rows), run2, longRows, embedded, took.Milliseconds())
			if len(msgs) != len(want) || embedded != 0 {
				t.Errorf("%s tty: %d rows with %d embedded timestamps; want %d rows and none", h, len(msgs), embedded, len(want))
			}
			for i := range min(len(msgs), len(want)) {
				if msgs[i] != want[i] {
					t.Errorf("%s tty row %d (key %v): %d bytes, not the script's line %d of %d bytes", h, i, rows[i].Key, len(msgs[i]), i, len(want[i]))
				}
			}
			if joined := strings.Join(msgs, ""); joined != cli {
				t.Errorf("%s tty: the rows join to %d bytes, docker logs without line ends to %d; want them equal", h, len(joined), len(cli))
			}
		}
	})

	// T10: late duplicates, the archiver's gate, the agents' totals, and every service running.
	t.Run("sweep", func(t *testing.T) {
		d.compare(t, "sweep", d.snaps, 0)
		d.archiver(t, "sweep")
		for _, h := range d.hosts {
			lines, err := x16AgentLog(d.services[d.agents[h]], "--since", d.open)
			if err != nil {
				t.Errorf("%s's agent log: %v", h, err)
				continue
			}
			v := x16CollectorTotals(lines, d.baseline[h])
			t.Logf("record: x16 agent host=%s out_of_order_total=%d skipped_total=%d removed_behind_total=%d",
				h, v["out_of_order_total"], v["skipped_total"], v["removed_behind_total"])
		}
		for svc, id := range d.services {
			if s := x16Status(id); !strings.HasPrefix(s, "running|") {
				t.Errorf("%s is %q at the end of the drill; want running", svc, s)
			}
		}
	})
}
