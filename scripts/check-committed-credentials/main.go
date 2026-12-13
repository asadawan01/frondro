// Command check-committed-credentials is the no-committed-credentials standing gate
// (L1_DESIGN.md §7 item 13; §2 invariant 2): no credential material sits in any file that
// `git add -A` would stage.
//
// Usage: go run ./scripts/check-committed-credentials [ROOT]    (ROOT defaults to .; run via `make gates`)
//
// ROOT must be the top of a git work tree. The scan set is what
// `git ls-files --cached --others --exclude-standard` lists there: tracked files, plus untracked
// files no ignore rule excludes. Each file is read whole, binary and CRLF files included, and
// fails on five classes (spec L1-M1-X02 §6): nkey-seed; creds-file (a basename ending in .creds,
// any case); nats-jwt-block (NATS JWT armour of any kind); jwt (three base64url segments, the
// first two opening a JSON object); and pem-private-key (PEM armour of any private key). There
// is no path exemption: tests mint credentials at run time, and prose writes a format with a
// placeholder for its dashes. Skipped: index entries missing from the work tree (the deletion
// is what gets staged) and non-regular files. A finding prints its path, line and class only,
// never the matched bytes (spec D5).
//
// Exit 0 = clean, 1 = findings (one sorted "path:line: class" per finding on stdout),
// 2 = usage, git, stat or read error. It fails closed: no git on PATH, or a ROOT that is not
// the top of a work tree, exits 2.
package main

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
)

// contentClasses are matched over whole files. Dash runs are written as -{5}, so no pattern
// matches its own source text.
var contentClasses = []struct {
	name string
	re   *regexp.Regexp
}{
	{"nkey-seed", regexp.MustCompile(`\bS[OAUNCX][A-Z2-7]{56}\b`)},
	{"nats-jwt-block", regexp.MustCompile(`-{5}BEGIN NATS [A-Z]+ JWT-{5}`)},
	{"jwt", regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*`)},
	{"pem-private-key", regexp.MustCompile(`-{5}BEGIN [A-Z0-9 ]*PRIVATE KEY-{5}`)},
}

type finding struct {
	path  string
	line  int
	class string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "usage: check-committed-credentials [ROOT]")
		return 2
	}
	root := "."
	if len(args) == 1 {
		root = args[0]
	}

	paths, err := stageable(root)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-committed-credentials: %v\n", err)
		return 2
	}
	var findings []finding
	scanned := 0
	for _, p := range paths {
		full := filepath.Join(root, filepath.FromSlash(p))
		info, err := os.Lstat(full) //nolint:gosec // G703: path listed by git ls-files under ROOT, stat only
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			continue
		}
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "check-committed-credentials: %v\n", err)
			return 2
		}
		if !info.Mode().IsRegular() {
			continue
		}
		data, err := os.ReadFile(full) //nolint:gosec // G304: path listed by git ls-files, read-only
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "check-committed-credentials: %v\n", err)
			return 2
		}
		scanned++
		findings = append(findings, scan(p, data)...)
	}

	if len(findings) == 0 {
		_, _ = fmt.Fprintf(stdout, "check-committed-credentials: clean (%d files)\n", scanned)
		return 0
	}
	slices.SortFunc(findings, func(a, b finding) int {
		return cmp.Or(cmp.Compare(a.path, b.path), cmp.Compare(a.line, b.line), cmp.Compare(a.class, b.class))
	})
	findings = slices.Compact(findings)
	for _, f := range findings {
		_, _ = fmt.Fprintf(stdout, "%s:%d: %s\n", f.path, f.line, f.class)
	}
	_, _ = fmt.Fprintf(stderr, "check-committed-credentials: %d finding(s): credential material belongs under "+
		"HOSTCTL_STATE_DIR (git-ignored), never in a file git add -A would stage (invariant 2)\n", len(findings))
	return 1
}

// stageable returns the slash-separated, ROOT-relative paths `git add -A` would stage, after
// checking that ROOT is the top of a work tree: a subdirectory scan would understate the set.
func stageable(root string) ([]string, error) {
	cdup, err := git(root, "rev-parse", "--show-cdup")
	if errors.Is(err, exec.ErrNotFound) {
		return nil, errors.New("git not found on PATH")
	}
	if err != nil || len(bytes.TrimSpace(cdup)) > 0 {
		return nil, fmt.Errorf("%s is not the top of a git work tree", root)
	}
	out, err := git(root, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return nil, fmt.Errorf("git ls-files: %w", err)
	}
	var paths []string
	for _, p := range strings.Split(string(out), "\x00") {
		if p != "" {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	return slices.Compact(paths), nil // an unmerged entry is listed once per stage
}

func git(root string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"-C", root}, args...)...) //nolint:gosec // G204: fixed git binary; ROOT is the make seam
	return cmd.Output()
}

// scan reports every class p matches; a content match's line is 1 + the newlines before it.
func scan(p string, data []byte) []finding {
	var found []finding
	if strings.HasSuffix(strings.ToLower(path.Base(p)), ".creds") {
		found = append(found, finding{p, 0, "creds-file"})
	}
	for _, c := range contentClasses {
		line, last := 1, 0
		for _, m := range c.re.FindAllIndex(data, -1) {
			line += bytes.Count(data[last:m[0]], []byte{'\n'})
			last = m[0]
			found = append(found, finding{p, line, c.name})
		}
	}
	return found
}
