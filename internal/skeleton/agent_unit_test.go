package skeleton

import (
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// T4 (L1-M3-I10 AC3): the remote agent unit, rendered as `hostctl bundle` lays it out (the unit
// beside the example as agent.env), is one agent in project obs-agent with no inbound surface, the
// socket once, read-only single-file CA and .creds binds on the env paths, and a tls:// URL
// (invariants 1, 2, 3, 7, 10; spec D4, D9, D12). It reuses the central model's guards.
func TestAgentUnitContract(t *testing.T) {
	requireTool(t, "docker")
	dir := t.TempDir()
	example := readRepoFile(t, "deploy/agent/agent.env.example")
	for name, data := range map[string]string{"docker-compose.yml": readRepoFile(t, "deploy/agent/docker-compose.yml"), "agent.env": example} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Gotcha G2 (F3, F10): the process env beats --env-file and COMPOSE_PROJECT_NAME beats name:, so
	// every key the example assigns and every COMPOSE_* key is dropped from the inherited env.
	drop := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^#?([A-Z][A-Z0-9_]*)=`).FindAllStringSubmatch(example, -1) {
		drop[m[1]] = true
	}
	var env []string
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		if !drop[strings.ToUpper(key)] && !strings.HasPrefix(strings.ToUpper(key), "COMPOSE_") {
			env = append(env, kv)
		}
	}
	render := func(extra ...string) (string, map[string]composeService) {
		t.Helper()
		cmd := exec.Command("docker", append([]string{"compose", "-f", "docker-compose.yml", "--env-file", "agent.env", "config", "--format", "json"}, extra...)...) //nolint:gosec // fixed binary and literal args
		cmd.Dir, cmd.Env = dir, env
		out, err := cmd.CombinedOutput()
		start := strings.Index(string(out), "{")
		if err != nil || start < 0 {
			t.Fatalf("`docker compose config %v` in a bundle-shaped directory: %v\n%s", extra, err, out)
		}
		var model struct {
			Name     string                    `json:"name"`
			Services map[string]composeService `json:"services"`
		}
		if err := json.NewDecoder(strings.NewReader(string(out[start:]))).Decode(&model); err != nil {
			t.Fatalf("decoding the unit's model: %v\n%s", err, out)
		}
		return model.Name, model.Services
	}

	name, services := render()
	if name != "obs-agent" || !slices.Equal(slices.Sorted(maps.Keys(services)), []string{"agent"}) {
		t.Fatalf("project %q services %v; want project obs-agent with exactly one service, agent (D12)", name, slices.Sorted(maps.Keys(services)))
	}
	for _, finding := range append(socketMountViolations(services), agentServiceViolations(services)...) {
		t.Error(finding)
	}
	agent := services["agent"]
	str := func(key string) string {
		if v := agent.Environment[key]; v != nil {
			return *v
		}
		return ""
	}
	if agent.Restart != "unless-stopped" || agent.Image != "docker-observability-agent" || agent.PullPolicy != "never" ||
		agent.Build.Context != "" || len(agent.DependsOn) != 0 || len(agent.Healthcheck.Test) != 0 {
		t.Errorf("restart %q, image %q, pull_policy %q, build %q, depends_on %v, healthcheck %v; want unless-stopped, "+
			"docker-observability-agent, never, and no build, depends_on or healthcheck", agent.Restart, agent.Image,
			agent.PullPolicy, agent.Build.Context, agent.DependsOn, agent.Healthcheck.Test)
	}
	if !slices.Equal(agent.GroupAdd, []string{"999"}) {
		t.Errorf("group_add %q; want the env file's DOCKER_SOCKET_GID [999]", agent.GroupAdd)
	}
	if !strings.HasPrefix(str("NATS_URL"), "tls://") || str("HOST_ID") != "host_03" {
		t.Errorf("merged NATS_URL %q, HOST_ID %q; want a tls:// URL and the env file's host_03 (invariant 10)", str("NATS_URL"), str("HOST_ID"))
	}
	binds := map[string]string{"ca.crt": str("NATS_TLS_CA"), "agent-host_03.creds": str("NATS_CREDS_FILE")}
	if len(agent.Volumes) != 3 {
		t.Errorf("%d volumes; want the socket, ca.crt and agent-<HOST_ID>.creds", len(agent.Volumes))
	}
	for _, v := range agent.Volumes {
		target, ok := binds[filepath.Base(v.Source)]
		if !ok {
			continue
		}
		delete(binds, filepath.Base(v.Source))
		if !strings.EqualFold(filepath.Dir(v.Source), dir) || v.Target != target || target == "" || !v.ReadOnly ||
			v.Bind == nil || v.Bind.CreateHostPath == nil || *v.Bind.CreateHostPath {
			t.Errorf("bind %s -> %s (read_only %v, bind %+v); want a read-only bind from the bundle directory to %q with create_host_path false",
				v.Source, v.Target, v.ReadOnly, v.Bind, target)
		}
	}
	if len(binds) != 0 {
		t.Errorf("no bind of %v from the bundle directory", slices.Sorted(maps.Keys(binds)))
	}

	// Rendered as the gate does, the unit's own environment is the two fixed paths: every per-host
	// key, credentials included, comes from the env file (invariant 2; D9).
	if _, own := render("--no-env-resolution"); !slices.Equal(slices.Sorted(maps.Keys(own["agent"].Environment)), []string{"NATS_CREDS_FILE", "NATS_TLS_CA"}) {
		t.Errorf("the unit's own environment is %v; want exactly NATS_CREDS_FILE and NATS_TLS_CA", slices.Sorted(maps.Keys(own["agent"].Environment)))
	}
}
