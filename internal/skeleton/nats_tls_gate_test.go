package skeleton

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// T2 — the one negative control for nats-tls-required (spec L1-M1-X03 §6.6, AC4): every rule fires
// on a planted fixture through `make gates`, comment lines and a nested tls block do not count, and
// no finding echoes a URL value. L1-M3-I10 T5 widens it to the deploy/agent unit and env file, whose
// compose rule has no no-nats-url (spec I10 D3, D17).
func TestNATSTLSGateFires(t *testing.T) {
	requireTool(t, "make")
	requireTool(t, "git")
	conf := []string{"port: 4222", `# tls { cert_file: "a" }`, "leafnodes {", `  tls { cert_file: "x" }`, "}", "allow_non_tls: false"}
	compose := []string{
		"services:", "  a:", "    environment:", "      NATS_URL: nats://nats:4222",
		"  b:", "    environment:", "      NATS_URL: ${NATS_URL}",
		"  c:", `    command: ["x", "--url", "nats://nats:4222"]`, "# NATS_URL: nats://x",
	}
	// Commented, so it is checked as documentation and no uncommented NATS_URL= remains (no-nats-url).
	env := []string{"#NATS_URL=tls://127.0.0.1:4222,nats://b:4222  # mixed", "#NATS_TLS_CA=  # a nats:// URL is refused"}
	agentEnv := []string{"# the remote host's env", "HOST_ID=host_03", "NATS_URL=nats://a:4222"}
	agentUnit := []string{"name: obs-agent", "services:", "  agent:", "    environment:", "      NATS_TLS_CA: /etc/nats-tls/ca.crt", "      NATS_URL: ${NATS_URL}"}

	root := t.TempDir()
	for rel, lines := range map[string][]string{"deploy/nats/nats-server.conf": conf, "deploy/docker-compose/docker-compose.yml": compose, ".env.example": env,
		"deploy/agent/agent.env.example": agentEnv, "deploy/agent/docker-compose.yml": agentUnit} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	line := func(lines []string, prefix string) int {
		return slices.IndexFunc(lines, func(l string) bool { return strings.HasPrefix(l, prefix) }) + 1
	}

	out, code := runMake(t, "gates", "NATS_TLS_ROOT="+filepath.ToSlash(root))
	if code == 0 {
		t.Errorf("`make gates` on a plaintext fixture exited 0, want non-zero\n%s", out)
	}
	if !strings.Contains(out, "==> go run ./scripts/check-nats-tls") {
		t.Errorf("`make gates` did not run check-nats-tls\n%s", out)
	}
	want := []string{
		"deploy/nats/nats-server.conf: tls-block-missing",
		fmt.Sprintf("deploy/nats/nats-server.conf:%d: allow-non-tls", line(conf, "allow_non_tls")),
		fmt.Sprintf("deploy/docker-compose/docker-compose.yml:%d: plaintext-nats-url", line(compose, "      NATS_URL: nats")),
		fmt.Sprintf("deploy/docker-compose/docker-compose.yml:%d: plaintext-nats-url", line(compose, "      NATS_URL: $")),
		fmt.Sprintf("deploy/docker-compose/docker-compose.yml:%d: plaintext-nats-url", line(compose, "    command")),
		"\n.env.example:1: plaintext-nats-url",
		"\n.env.example: no-nats-url",
		fmt.Sprintf("deploy/agent/agent.env.example:%d: plaintext-nats-url", line(agentEnv, "NATS_URL=")),
		fmt.Sprintf("deploy/agent/docker-compose.yml:%d: plaintext-nats-url", line(agentUnit, "      NATS_URL: $")),
		"check-nats-tls: 9 finding(s)", // so nothing fired at the comment lines, and no no-nats-url for the remote unit
	}
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("no output line holds %q\n%s", w, out)
		}
	}
	for _, leak := range []string{"nats://nats:4222", "nats://b:4222", "nats://a:4222", "make gates: all standing gates passed"} {
		if strings.Contains(out, leak) {
			t.Errorf("`make gates` output holds %q (a URL value is never echoed; no success past a failed step)\n%s", leak, out)
		}
	}
}
