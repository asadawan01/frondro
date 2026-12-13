//go:build integration && exclusive

package skeleton

import (
	"bytes"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/asadawan01/frondro/internal/natstest"
)

// L2-M1-I01 T6 (AC5; AC1's tiers leg): on a default `make up` stack both metric stores are healthy on the
// internal network metricstore, answer /health without credentials, refuse /metrics without them and,
// with the minted password, report the floor in bytes; the default network cannot reach them. The Basic
// Auth value reaches the probe as `-e MSAUTH`, a name only, never in argv or a log line (invariant 2).

const (
	i01Label   = "i01-probe" // undotted: not subject-shaped
	i01Network = "docker-observability_metricstore"
	i01Default = "docker-observability_default"
	i01Floor   = 1073741824 // METRICSTORE_MIN_FREE_DISK's default 1GB in binary bytes, never 10^9 (D6)
)

// i01Probe runs script in a throwaway container of the stack's nats image on network, with $0 = arg.
func i01Probe(network, auth, script, arg string) (string, int) {
	cmd := exec.Command("docker", "run", "--rm", "--pull", "never", "--network", network, "--label", i01Label+"=true", //nolint:gosec // G204: the docker CLI with test-built args
		"-e", "MSAUTH", x07GenImage, "sh", "-c", script, arg)
	cmd.Env = append(os.Environ(), "MSAUTH="+auth)
	return x09Exec(cmd)
}

// i01StoreScript prints health=, noauth= (wget's HTTP status, or ok) and the authenticated floor line.
const i01StoreScript = `u="http://$0:8428"
if wget -q -T 5 -O /dev/null "$u/health"; then echo health=ok; else echo health=fail; fi
if wget -q -T 5 -O /dev/null "$u/metrics" 2>/tmp/e; then echo noauth=ok; else echo "noauth=$(grep -o 'HTTP/1.[01] [0-9]*' /tmp/e | cut -d' ' -f2)"; fi
wget -q -T 5 -O - --header "Authorization: Basic $MSAUTH" "$u/metrics" | grep '^vm_free_disk_space_limit_bytes' || echo auth=fail`

func TestI01MetricstoreLive(t *testing.T) {
	requireTool(t, "docker")
	stores := []string{"metricstore", "metricstore_rollup"}
	for _, svc := range stores {
		id := composeID(svc)
		out, _ := dockerCLI("inspect", "-f", "{{.State.Running}}", id)
		if id == "" || strings.TrimSpace(out) != "true" {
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

	for _, svc := range stores {
		if out, _ := dockerCLI("inspect", "-f", "{{.State.Health.Status}}", composeID(svc)); strings.TrimSpace(out) != "healthy" {
			t.Errorf("%s health %q, want healthy", svc, strings.TrimSpace(out))
		}
	}
	if out, code := dockerCLI("network", "inspect", "-f", "{{.Internal}}", i01Network); code != 0 || strings.TrimSpace(out) != "true" {
		t.Errorf("%s internal %q (exit %d), want true (D8)", i01Network, strings.TrimSpace(out), code)
	}

	for _, svc := range stores { // metricstore_rollup also proves the underscored host name resolves and is served (D16)
		var out string
		var code int
		for attempt := 0; attempt < 2; attempt++ { // a 401 just after a store start is retried once (D-178, G8)
			if out, code = i01Probe(i01Network, auth, i01StoreScript, svc); !strings.Contains(out, "auth=fail") {
				break
			}
			time.Sleep(2 * time.Second)
		}
		if code != 0 || !strings.Contains(out, "health=ok") || !strings.Contains(out, "noauth=401") {
			t.Errorf("%s probe exit %d, output %.300q; want /health open and /metrics 401 without credentials", svc, code, out)
		}
		limit := -1.0
		for _, line := range strings.Split(out, "\n") {
			if f := strings.Fields(line); len(f) >= 2 && strings.HasPrefix(f[0], "vm_free_disk_space_limit_bytes") {
				limit, _ = strconv.ParseFloat(f[len(f)-1], 64) // 1073741824 or 1.073741824e+09 (G10)
			}
		}
		if limit != i01Floor {
			t.Errorf("%s vm_free_disk_space_limit_bytes %v with Basic Auth, want %d (output %.300q)", svc, limit, i01Floor, out)
		}
		t.Logf("record: i01 %s healthy, /metrics 401 without credentials, floor %.0f bytes", svc, limit)
	}

	out, code := i01Probe(i01Default, auth, `if wget -q -T 3 -O /dev/null "http://$0:8428/health"; then echo reach=yes; else echo reach=no; fi`,
		"metricstore")
	if code != 0 || !strings.Contains(out, "reach=no") {
		t.Errorf("from %s: exit %d, output %.200q; want the store unreachable (reach=no, D8)", i01Default, code, out)
	}
}
