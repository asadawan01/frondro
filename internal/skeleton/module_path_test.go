package skeleton

import (
	"bufio"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// L2-M4-I03 D13: every go_package must name the go.mod module plus packages/generated-proto/<proto dir>
// (buf.gen.yaml uses paths=source_relative), so a later module rename cannot leave a stub path behind.

var (
	moduleLineRe = regexp.MustCompile(`^module\s+(\S+)`)
	goPackageRe  = regexp.MustCompile(`^\s*option\s+go_package\s*=\s*"([^";]+)(?:;[^"]*)?"\s*;`)
)

// goPackageFindings returns one finding per .proto under root/proto whose go_package path is
// not <module>/packages/generated-proto/<proto dir>; checked is the number of go_package lines seen.
func goPackageFindings(root string) (findings []string, checked int, err error) {
	mod, err := readModulePath(filepath.Join(root, "go.mod"))
	if err != nil {
		return nil, 0, err
	}
	protoRoot := filepath.Join(root, "proto")
	err = filepath.WalkDir(protoRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || filepath.Ext(p) != ".proto" {
			return nil
		}
		b, readErr := os.ReadFile(p) //nolint:gosec // p comes from walking root/proto
		if readErr != nil {
			return fmt.Errorf("read %s: %w", p, readErr)
		}
		relToRoot, _ := filepath.Rel(root, p)
		relToProto, _ := filepath.Rel(protoRoot, p)
		want := mod + "/packages/generated-proto/" + path.Dir(filepath.ToSlash(relToProto))
		for _, line := range strings.Split(string(b), "\n") {
			m := goPackageRe.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			checked++
			if m[1] != want {
				findings = append(findings, fmt.Sprintf("%s: go_package %s, want %s", filepath.ToSlash(relToRoot), m[1], want))
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, fmt.Errorf("walk %s: %w", protoRoot, err)
	}
	return findings, checked, nil
}

func readModulePath(goMod string) (string, error) {
	f, err := os.Open(goMod) //nolint:gosec // goMod is root/go.mod
	if err != nil {
		return "", fmt.Errorf("open %s: %w", goMod, err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if m := moduleLineRe.FindStringSubmatch(sc.Text()); m != nil {
			return m[1], nil
		}
	}
	if err := sc.Err(); err != nil {
		return "", fmt.Errorf("scan %s: %w", goMod, err)
	}
	return "", fmt.Errorf("%s: no module line", goMod)
}

func TestGoPackageMatchesModule(t *testing.T) {
	const goPkg = "/packages/generated-proto/observability/messaging/v1;messagingv1"
	fixture := func(t *testing.T) string {
		dir := t.TempDir()
		files := map[string]string{
			"go.mod": "module example.com/m\n\ngo 1.26.0\n",
			"proto/observability/messaging/v1/a.proto": "syntax = \"proto3\";\noption go_package = \"example.com/m" + goPkg + "\";\n",
			"proto/observability/messaging/v1/b.proto": "syntax = \"proto3\";\noption go_package = \"example.com/other" + goPkg + "\";\n",
			"proto/observability/sre/v1/c.proto":       "syntax = \"proto3\";\npackage observability.sre.v1;\n",
		}
		for rel, body := range files {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	cases := []struct {
		name         string
		root         func(t *testing.T) string
		wantFindings []string // substrings, one per expected finding
		wantChecked  int      // -1: any count above zero
	}{
		{name: "repository", root: repoRoot, wantChecked: -1},
		{name: "mismatch_fires", root: fixture, wantFindings: []string{"proto/observability/messaging/v1/b.proto: go_package example.com/other/"}, wantChecked: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			findings, checked, err := goPackageFindings(tc.root(t))
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantChecked < 0 && checked == 0 || tc.wantChecked >= 0 && checked != tc.wantChecked {
				t.Fatalf("checked %d go_package lines, want %d (-1 = any above zero)", checked, tc.wantChecked)
			}
			if len(findings) != len(tc.wantFindings) {
				t.Fatalf("got %d findings, want %d:\n%s", len(findings), len(tc.wantFindings), strings.Join(findings, "\n"))
			}
			for i, want := range tc.wantFindings {
				if !strings.Contains(findings[i], want) {
					t.Errorf("finding %q does not contain %q", findings[i], want)
				}
			}
		})
	}
}
