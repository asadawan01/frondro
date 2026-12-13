package skeleton

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// T9 — the one negative control for docker-sdk-only (MVP-M1-A02 D2, AC5): a planted Docker CLI
// call and a planted out-of-package SDK import each fail `make gates` at their path:line, while
// the SDK import inside apps/agent/internal/docker, the CLI call in a _test.go file and the
// testdata copy are not reported.
func TestDockerSDKOnlyGateFires(t *testing.T) {
	requireTool(t, "make")
	cli := "package planted\n\nimport \"os/exec\"\n\nfunc f() { _ = exec.Command(\"docker\", \"ps\") }\n"
	sdk := "package planted\n\nimport \"github.com/moby/moby/client\"\n\nvar _ = client.New\n"
	root := t.TempDir()
	for rel, content := range map[string]string{
		"apps/planted/cli.go":               cli,
		"apps/planted/sdk.go":               sdk,
		"apps/agent/internal/docker/sdk.go": sdk,
		"apps/planted/cli_test.go":          cli,
		"apps/planted/testdata/cli.go":      cli,
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir for %s: %v", rel, err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}

	out, code := runMake(t, "gates", "DOCKER_SDK_ONLY_ROOT="+filepath.ToSlash(root))
	if code == 0 {
		t.Errorf("`make gates` on a planted Docker CLI call and SDK import exited 0, want non-zero\n%s", out)
	}
	finding := regexp.MustCompile(`^(\S+\.go:\d+:)`)
	var got []string
	for _, line := range strings.Split(out, "\n") {
		if m := finding.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			got = append(got, m[1])
		}
	}
	if want := []string{"apps/planted/cli.go:5:", "apps/planted/sdk.go:3:"}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("findings %q, want exactly %q\n%s", got, want, out)
	}
}
