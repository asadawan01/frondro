//go:build integration && exclusive

package skeleton

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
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

	"github.com/asadawan01/frondro/internal/natstest"
)

// L1-M8-I12 T6, T7 (AC5): on a default `make up` stack, a probe container's lines reach the log store
// under host_01 (the central agent) and under host_04 (a bundle unit on this daemon). The store is read
// from a throwaway container on its internal network; the Basic Auth value reaches it as `-e LSAUTH`,
// a name only, and is never in argv or a log line (invariant 2).

const (
	i12Host    = "host_04"
	i12Project = "i12-agent"                     // the bundle unit's compose project
	i12Label   = "i12-probe"                     // marks the probe containers heal removes (undotted: not subject-shaped)
	i12Network = "docker-observability_logstore" // the store's internal network (D6)
	i12Lines   = 50
)

// i12Open skips blocked unless the archive's services run, then heals before and after.
func i12Open(t *testing.T) (*liveStack, string, string) {
	t.Helper()
	requireTool(t, "docker")
	for _, svc := range []string{"nats", "logstore", "archiver", "agent"} {
		id := composeID(svc)
		out, _ := dockerCLI("inspect", "-f", "{{.State.Running}}", id)
		if id == "" || strings.TrimSpace(out) != "true" {
			t.Skipf("blocked: no running %s container of the docker-observability project — make up", svc)
		}
	}
	if _, code := dockerCLI("image", "inspect", x07GenImage); code != 0 {
		t.Skipf("blocked: %s is not local (tests run --pull never)", x07GenImage)
	}
	if out, _ := dockerCLI("ps", "-aq"); len(strings.Fields(out)) >= 64 {
		t.Skipf("blocked: %d containers on this daemon; the collector's 64 slots may not reach the probe (R10)", len(strings.Fields(out)))
	}
	s := &liveStack{stateDir: filepath.Dir(filepath.Dir(natstest.LiveCA(t)))}
	password, err := os.ReadFile(filepath.Join(s.stateDir, "secrets", "logstore_password")) //nolint:gosec // G304: the dev state's own file
	if err != nil {
		t.Skip("blocked: no secrets/logstore_password in the state directory — make up")
	}
	user := natstest.LiveEnv(t, "LOGSTORE_USERNAME")
	if user == "" {
		user = "logstore"
	}
	auth := base64.StdEncoding.EncodeToString([]byte(user + ":" + string(bytes.TrimRightFunc(password, unicode.IsSpace))))
	bin := buildHostctl(t)
	i12Heal(t, s, bin)
	t.Cleanup(func() { i12Heal(t, s, bin) })
	return s, bin, auth
}

// i12Heal removes the probes, the bundle unit, host_04 and its bundle directory (the x09Heal pattern).
// The rows already archived under host_04 stay: the store has no delete in L1 (L1-M9-B28).
func i12Heal(t *testing.T, s *liveStack, bin string) {
	t.Helper()
	for _, filter := range []string{"label=" + i12Label, "label=com.docker.compose.project=" + i12Project} {
		if out, code := dockerCLI("ps", "-aq", "--filter", filter); code == 0 {
			for _, id := range strings.Fields(out) {
				if _, code := dockerCLI("rm", "-f", id); code != 0 {
					t.Errorf("i12 heal: docker rm -f %.12s exited %d", id, code)
				}
			}
		}
	}
	if _, err := os.Stat(filepath.Join(s.stateDir, "creds", "agent-"+i12Host+".creds")); err == nil {
		if out, code := s.hostctl(t, bin, "remove", i12Host); code != 0 {
			t.Errorf("i12 heal: hostctl remove %s exited %d:\n%s", i12Host, code, out)
		}
	}
	if err := os.RemoveAll(filepath.Join(s.stateDir, "bundles", i12Host)); err != nil {
		t.Errorf("i12 heal: %v", err)
	}
	_ = os.Remove(filepath.Join(s.stateDir, "bundles")) // only when empty
}

// i12Probe starts a container that prints i12Lines lines carrying nonce, then idles.
func i12Probe(t *testing.T, nonce string) string {
	t.Helper()
	script := fmt.Sprintf(`i=0; while [ $i -lt %d ]; do i=$((i+1)); echo "%s line $i"; done; exec sleep 600`, i12Lines, nonce)
	out, code := dockerCLI("run", "-d", "--pull", "never", "--network", "none", "--label", i12Label+"=true",
		"--name", "i12-probe-"+nonce[:12], x07GenImage, "sh", "-c", script)
	id := strings.TrimSpace(out)
	if code != 0 || len(id) != 64 {
		t.Fatalf("docker run the probe exited %d:\n%s", code, out)
	}
	return id
}

// i12Count is `stats count()` of the rows on host's stream of container id that carry nonce.
func i12Count(auth, host, id, nonce string) (int, error) {
	q := fmt.Sprintf(`{host_id=%q,container_id=%q} _msg:~%q | stats count() as n`, host, id, nonce)
	cmd := exec.Command("docker", "run", "--rm", "--pull", "never", "--network", i12Network, "-e", "LSAUTH", x07GenImage, //nolint:gosec // G204: the docker CLI with test-built args
		"sh", "-c", `wget -qO- --header "Authorization: Basic $LSAUTH" "$0"`,
		"http://logstore:9428/select/logsql/query?query="+url.QueryEscape(q))
	cmd.Env = append(os.Environ(), "LSAUTH="+auth)
	out, code := x09Exec(cmd)
	var row struct{ N string }
	if code != 0 || json.Unmarshal([]byte(strings.TrimSpace(out)), &row) != nil {
		return 0, fmt.Errorf("store query exited %d: %.200s", code, out) // a count or wget's status line, never a secret
	}
	return strconv.Atoi(row.N)
}

// i12Await polls until the probe's lines are all on host's stream, then requires exactly i12Lines.
func i12Await(t *testing.T, auth, host, id, nonce string, within time.Duration) {
	t.Helper()
	start, n, err := time.Now(), 0, error(nil)
	for time.Since(start) < within {
		if n, err = i12Count(auth, host, id, nonce); err == nil && n >= i12Lines {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil || n != i12Lines {
		t.Fatalf("%s holds %d of the probe's %d lines after %v (err %v); want exactly %d", host, n, i12Lines,
			time.Since(start).Round(time.Second), err, i12Lines)
	}
	t.Logf("record: i12 %s rows=%d in %v", host, n, time.Since(start).Round(time.Second))
}

func i12Nonce(t *testing.T) string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return "i12" + hex.EncodeToString(b)
}

func TestI12ArchiveLive(t *testing.T) {
	s, bin, auth := i12Open(t)

	// T6: the central agent archives a new container under host_01.
	t.Run("central", func(t *testing.T) {
		nonce := i12Nonce(t)
		i12Await(t, auth, "host_01", i12Probe(t, nonce), nonce, 60*time.Second)
	})

	// T7: a bundle agent (hostctl bundle, the agent image `make agent-bundle` ships) archives its host.
	t.Run("bundle", func(t *testing.T) {
		if out, code := s.hostctl(t, bin, "add", i12Host); code != 0 {
			t.Fatalf("hostctl add %s exited %d:\n%s", i12Host, code, out)
		}
		out, code := s.hostctl(t, bin, append(append([]string{"bundle"}, x09Route(t)...), i12Host)...)
		if code != 0 {
			t.Fatalf("hostctl bundle %s exited %d:\n%s", i12Host, code, out)
		}
		dir := ""
		for _, line := range strings.Split(out, "\n") {
			if d, ok := strings.CutPrefix(strings.TrimSpace(line), "hostctl bundle: bundle directory "); ok {
				dir = d
			}
		}
		if dir == "" {
			t.Fatal("hostctl bundle printed no bundle directory")
		}
		cmd := exec.Command("docker", "compose", "-p", i12Project, "--env-file", "agent.env", "up", "-d") //nolint:gosec // G204: the docker CLI with fixed args
		cmd.Dir = dir
		cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool {
			k, _, _ := strings.Cut(kv, "=")
			return slices.ContainsFunc(x09Scrubbed, func(s string) bool { return strings.EqualFold(k, s) })
		})
		if out, code := x09Exec(cmd); code != 0 {
			t.Fatalf("docker compose -p %s up -d exited %d:\n%s", i12Project, code, out)
		}
		if projectID(i12Project, "agent") == "" {
			t.Fatalf("no agent container of project %s", i12Project)
		}
		nonce := i12Nonce(t)
		i12Await(t, auth, i12Host, i12Probe(t, nonce), nonce, 90*time.Second) // + the unit's NATS connect
	})
}
