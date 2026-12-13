package skeleton

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// T8 — the one negative control for no-log-content-in-logs (MVP-M1-X01 D10): a planted
// logging call carrying log content fails `make gates` at its path:line, while a content
// name inside a string literal, and the same file under every skipped path, is not reported.
func TestLogHygieneGateFires(t *testing.T) {
	requireTool(t, "make")
	planted := []byte("package planted\n\nfunc f() {\n" +
		"\tlog.Info(\"line\", entry." + "Data)\n" +
		"\tlogger.Info(\"dropped Log" + "Entry\", logging.BatchID(b.BatchId))\n}\n")
	root := t.TempDir()
	for _, rel := range []string{
		"apps/planted/planted.go",
		"apps/planted/planted_test.go", "apps/planted/testdata/p.go", "packages/generated-proto/p.go",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir for %s: %v", rel, err)
		}
		if err := os.WriteFile(path, planted, 0o600); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}

	out, code := runMake(t, "gates", "LOG_HYGIENE_ROOT="+filepath.ToSlash(root))
	if code == 0 {
		t.Errorf("`make gates` on a planted logging call exited 0, want non-zero\n%s", out)
	}
	finding := regexp.MustCompile(`^\S+\.go:\d+:`)
	reported := 0
	for _, line := range strings.Split(out, "\n") {
		if !finding.MatchString(line) {
			continue
		}
		if !strings.HasPrefix(line, "apps/planted/planted.go:4:") {
			t.Errorf("unexpected finding %q (string literals and skipped paths must not be reported)\n%s", line, out)
			continue
		}
		reported++
	}
	if reported != 1 {
		t.Errorf("want the finding apps/planted/planted.go:4: reported once, got %d\n%s", reported, out)
	}
}
