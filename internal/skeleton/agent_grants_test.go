package skeleton

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/packages/subjects"
)

// T3 — the one negative control for agent-grants-host-scoped (spec L1-M1-P02 §6.3, AC3): five
// violations planted in a copy of the real permissions.json fail `make gates` at its third step,
// each named with its rule, for the hosts that expose it.
func TestAgentGrantsGateFires(t *testing.T) {
	requireTool(t, "make")
	requireTool(t, "git")
	var doc map[string]any
	if err := json.Unmarshal([]byte(readRepoFile(t, natsgrants.Path)), &doc); err != nil {
		t.Fatalf("decoding %s: %v", natsgrants.Path, err)
	}
	list := func(path ...string) []any {
		t.Helper()
		var node any = doc
		for _, key := range path {
			m, ok := node.(map[string]any)
			if !ok {
				t.Fatalf("%s has no %s: the file changed; update the control", natsgrants.Path, strings.Join(path, "."))
			}
			node = m[key]
		}
		l, ok := node.([]any)
		if !ok {
			t.Fatalf("%s has no list %s: the file changed; update the control", natsgrants.Path, strings.Join(path, "."))
		}
		return l
	}
	set := func(v []any, path ...string) {
		list(path...) // the target must exist
		m := doc
		for _, key := range path[:len(path)-1] {
			m = m[key].(map[string]any)
		}
		m[path[len(path)-1]] = v
	}

	prefix, err := subjects.InboxPrefix("host_01")
	if err != nil {
		t.Fatal(err)
	}
	inboxTemplate := strings.Replace(prefix, "host_01", natsgrants.HostTag, 1) + ".>"
	inboxAll := strings.TrimSuffix(prefix, ".host_01") + ".>" // v1: every host's inbox
	heartbeat1, err := subjects.AgentHeartbeat("host_01")     // v2: a literal host
	if err != nil {
		t.Fatal(err)
	}
	sub := list("agent_template", "subscribe")
	replaced := false
	for i, g := range sub {
		if g == inboxTemplate {
			sub[i], replaced = inboxAll, true
		}
	}
	if !replaced {
		t.Fatalf("agent_template.subscribe has no %q: the file changed; update the control", inboxTemplate)
	}
	set(append(list("agent_template", "publish"), heartbeat1), "agent_template", "publish")
	set(append(list("users", "backend", "subscribe"), "$JS.API.>"), "users", "backend", "subscribe") // v3
	set(append(list("users", "provisioner", "publish"), ">"), "users", "provisioner", "publish")     // v4
	set(append(list("users", "backend", "publish"), "$SYS.>"), "users", "backend", "publish")        // v5

	root := t.TempDir()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, filepath.FromSlash(natsgrants.Path))
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	out, code := runMake(t, "gates", "AGENT_GRANTS_ROOT="+filepath.ToSlash(root))
	if code == 0 {
		t.Errorf("`make gates` on planted grants exited 0, want non-zero\n%s", out)
	}
	if !strings.Contains(out, "==> go run ./scripts/check-agent-grants") {
		t.Errorf("`make gates` did not run check-agent-grants\n%s", out)
	}
	for _, want := range [][]string{
		{`"` + inboxAll + `" rendered for host_01: host-scope`},
		{`"` + inboxAll + `" rendered for host_02: host-scope`},
		{`"` + heartbeat1 + `" rendered for host_02: host-scope`},
		{`users.backend.subscribe[`, `"$JS.API.>": jetstream-api-wildcard`},
		{`users.provisioner.publish[`, `">": broad-wildcard`},
		{`users.backend.publish[`, `"$SYS.>": system-account`},
	} {
		found := false
		for _, line := range strings.Split(out, "\n") {
			found = found || strings.Contains(line, want[0]) && strings.Contains(line, want[len(want)-1])
		}
		if !found {
			t.Errorf("no finding line holds %q\n%s", want, out)
		}
	}
	if strings.Contains(out, "make gates: all standing gates passed") {
		t.Errorf("`make gates` printed its success line past the failed agent-grants step\n%s", out)
	}
}
