package skeleton

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// T1 — the one negative control for no-committed-credentials (L1-M1-X02 AC1, AC2). A throwaway
// repo (index only, never a commit: spec D1) under the project's real .gitignore: a seed, a .creds
// file and a PEM key each fail `make gates` tracked and untracked, beside NATS armour and a JWT;
// root and nested .hostctl/ and a deleted index entry stay silent; no planted byte is echoed.
// Values are assembled from pieces so this file never trips the gate it proves.
func TestCommittedCredentialsGateFires(t *testing.T) {
	requireTool(t, "make")
	requireTool(t, "git")
	seed := "S" + "U" + strings.Repeat("A", 56)
	pem := strings.Repeat("-", 5) + "BEGIN " + "PRIVATE KEY" + strings.Repeat("-", 5)
	armour := strings.Repeat("-", 5) + "BEGIN NATS " + "USER JWT" + strings.Repeat("-", 5)
	tok := "eyJ" + "hbGciOiJub25lIn0" + "." + "eyJ" + "zdWIiOiJ4In0" + "." + "c2ln"

	root := t.TempDir()
	excludes := filepath.Join(t.TempDir(), "excludes")
	tracked := map[string]string{
		"tracked/seed.txt":    "note\n" + seed + "\n",
		"tracked/agent.creds": "placeholder\n",
		"tracked/key.pem":     pem + "\r\nx\r\n",
		"tracked/gone.txt":    seed,
	}
	untracked := map[string]string{
		".gitignore":              readRepoFile(t, ".gitignore"),
		"loose/seed.bin":          "\x00\x01\n" + seed,
		"loose/app.creds":         "placeholder\n",
		"loose/key.txt":           "x\r\n" + pem + "\r\n",
		"loose/user.txt":          armour + "\n" + tok + "\n",
		".hostctl/seed.txt":       seed,
		"deploy/.hostctl/key.pem": pem,
	}
	plant := func(path, content string) {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir for %s: %v", path, err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("writing %s: %v", path, err)
		}
	}
	git := func(args ...string) {
		if out, code := runCmd(t, root, nil, "git", args...); code != 0 {
			t.Fatalf("`git %s` exited %d\n%s", strings.Join(args, " "), code, out)
		}
	}
	plant(excludes, "")
	git("init", "-q")
	git("config", "core.excludesFile", filepath.ToSlash(excludes))
	git("config", "core.autocrlf", "false")
	git("config", "core.safecrlf", "false")
	add := []string{"add", "--"}
	for rel, content := range tracked {
		plant(filepath.Join(root, filepath.FromSlash(rel)), content)
		add = append(add, rel)
	}
	for rel, content := range untracked {
		plant(filepath.Join(root, filepath.FromSlash(rel)), content)
	}
	git(add...)
	if err := os.Remove(filepath.Join(root, "tracked", "gone.txt")); err != nil {
		t.Fatalf("deleting the indexed tracked/gone.txt: %v", err)
	}

	out, code := runMake(t, "gates", "COMMITTED_CREDENTIALS_ROOT="+filepath.ToSlash(root))
	if code == 0 {
		t.Errorf("`make gates` on planted credentials exited 0, want non-zero\n%s", out)
	}
	finding := regexp.MustCompile(`^\S+:\d+: [a-z-]+$`)
	var got []string
	for _, line := range strings.Split(out, "\n") {
		if line = strings.TrimSpace(line); finding.MatchString(line) {
			got = append(got, line)
		}
	}
	want := []string{
		"loose/app.creds:0: creds-file", "loose/key.txt:2: pem-private-key", "loose/seed.bin:2: nkey-seed",
		"loose/user.txt:1: nats-jwt-block", "loose/user.txt:2: jwt",
		"tracked/agent.creds:0: creds-file", "tracked/key.pem:1: pem-private-key", "tracked/seed.txt:2: nkey-seed",
	}
	sort.Strings(want)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("findings (in output order)\n%s\nwant exactly\n%s\n--- output ---\n%s",
			strings.Join(got, "\n"), strings.Join(want, "\n"), out)
	}
	for _, s := range []string{seed, pem, armour, tok, ".hostctl", "check-committed-credentials: clean", "make gates: all standing gates passed"} {
		if strings.Contains(out, s) {
			t.Errorf("the output holds %q: a finding must name path, line and class only, and an ignored path never\n%s", s, out)
		}
	}
}
