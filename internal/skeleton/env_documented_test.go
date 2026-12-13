package skeleton

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// T1 — the one negative control for env-documented (MVP-M1-X03 D4–D6, AC3): an undescribed key,
// an unread Env const, a Getenv literal, a compose-only interpolation and the undescribed stream
// override keys (_MAX_BYTES, _MAX_MSGS_PER_SUBJECT) each fail `make gates` at their path:line, while described and commented keys, an escaped
// $${KEY}, a non-Env const, a _test.go file and a testdata copy are not reported. Rule P (L2-M3-I02 D6, the
// same control): an undocumented Python os.environ read fails too, while a test_*.py file and a comment line do not.
func TestEnvDocumentedGateFires(t *testing.T) {
	requireTool(t, "make")
	config := "package planted\n\nimport \"os\"\n\nconst (\n" +
		"\tEnvDocumented = \"DOCUMENTED_KEY\"\n\tEnvCommented = \"COMMENTED_KEY\"\n\tEnvBare = \"BARE_KEY\"\n" +
		"\tmissingEnv = \"MISSING_CONST_KEY\"\n\tStreamName = \"NOT_A_KEY\"\n)\n\n" +
		"func f() { _ = os.Getenv(\"MISSING_CALL_KEY\") }\n"
	root := t.TempDir()
	for rel, content := range map[string]string{
		".env.example":                    "DOCUMENTED_KEY=1   # d\n#COMMENTED_KEY=   # d\nBARE_KEY=1\n#PLANTED_MAX_AGE=   # d\n",
		"apps/planted/config.go":          config,
		"apps/planted/testdata/config.go": config,
		"apps/planted/config_test.go":     "package planted\n\nconst EnvTestOnly = \"TEST_ONLY_KEY\"\n",
		"apps/planted/agent.py": "import os\nA = os.environ.get(\"MISSING_PY_KEY\")\nB = os.environ[\"DOCUMENTED_KEY\"]\n" +
			"# C = os.getenv(\"COMMENTED_PY_KEY\")\n",
		"apps/planted/test_agent.py": "import os\nD = os.getenv(\"TEST_ONLY_PY_KEY\")\n",
		"deploy/docker-compose/docker-compose.yml": "services:\n  x:\n    environment:\n" +
			"      A: ${COMPOSE_ONLY_KEY:?set it}\n      B: $${ESCAPED_KEY}\n      C: ${DOCUMENTED_KEY}\n",
		"deploy/nats/streams/PLANTED.json": "{}\n",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir for %s: %v", rel, err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}

	out, code := runMake(t, "gates", "ENV_DOCUMENTED_ROOT="+filepath.ToSlash(root))
	if code == 0 {
		t.Errorf("`make gates` on planted undocumented keys exited 0, want non-zero\n%s", out)
	}
	want := [][]string{
		{"apps/planted/agent.py:2:", "MISSING_PY_KEY"},
		{"apps/planted/config.go:8:", "BARE_KEY", "no description"},
		{"apps/planted/config.go:9:", "MISSING_CONST_KEY"},
		{"apps/planted/config.go:13:", "MISSING_CALL_KEY"},
		{"deploy/docker-compose/docker-compose.yml:4:", "COMPOSE_ONLY_KEY"},
		{"deploy/nats/streams/PLANTED.json:1:", "PLANTED_MAX_BYTES"},
		{"deploy/nats/streams/PLANTED.json:1:", "PLANTED_MAX_MSGS_PER_SUBJECT"}, // L1-M2-I08: same path:line sorts by key
	}
	finding := regexp.MustCompile(`^(\S+:\d+:)`)
	var got, lines []string
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		for _, quiet := range []string{"NOT_A_KEY", "TEST_ONLY_KEY", "ESCAPED_KEY", "PLANTED_MAX_AGE", "TEST_ONLY_PY_KEY", "COMMENTED_PY_KEY"} {
			if strings.Contains(line, quiet) {
				t.Errorf("%s must not be reported: %q", quiet, line)
			}
		}
		if strings.HasPrefix(line, "apps/planted/testdata/") {
			t.Errorf("a testdata copy is reported: %q", line)
		}
		if m := finding.FindStringSubmatch(line); m != nil {
			got, lines = append(got, m[1]), append(lines, line)
		}
	}
	var prefixes []string
	for _, w := range want {
		prefixes = append(prefixes, w[0])
	}
	if strings.Join(got, " ") != strings.Join(prefixes, " ") {
		t.Fatalf("findings %q, want exactly %q\n%s", got, prefixes, out)
	}
	for i, w := range want {
		for _, word := range w[1:] {
			if !strings.Contains(lines[i], word) {
				t.Errorf("finding %q does not name %q", lines[i], word)
			}
		}
	}
}
