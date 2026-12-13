// Command check-subject-literals is the no-subject-literals standing gate
// (MVP_DESIGN.md §2 invariant 4): NATS subjects are built by packages/subjects, never
// written as string literals anywhere else.
//
// Usage: go run ./scripts/check-subject-literals [ROOT]    (ROOT defaults to .; run via `make gates`)
//
// It walks ROOT and reports every line on which a double quote, single quote or backtick
// is directly followed by the subject prefix and a dot. Skipped (spec MVP-M1-P04 D7, D8):
// Markdown files; every directory whose name starts with a dot; every node_modules; the
// root-relative directories packages/subjects and deploy/nats (server declarations that
// cannot import Go); non-regular files; and binary files (a NUL byte in the first 8000
// bytes). There is no inline allow comment: rename the value or build it with the package.
//
// Exit 0 = clean, 1 = findings (one "path:line: text" per finding on stdout),
// 2 = usage, walk or read error.
package main

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// literal matches a quote character (double, single or backtick) directly followed by the
// prefix and a dot.
var literal = regexp.MustCompile("[\"'`]obs\\.")

// exemptDirs are root-relative, slash-separated directories the gate does not enter.
var exemptDirs = []string{"packages/subjects", "deploy/nats"}

const (
	binarySniffBytes = 8000
	maxEchoBytes     = 200
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "usage: check-subject-literals [ROOT]")
		return 2
	}
	root := "."
	if len(args) == 1 {
		root = args[0]
	}

	findings := 0
	//nolint:gosec // G703: ROOT is the operator's own checkout (default .), walked read-only
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			name := d.Name()
			if rel != "." && (strings.HasPrefix(name, ".") || name == "node_modules" || slices.Contains(exemptDirs, rel)) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || strings.EqualFold(filepath.Ext(path), ".md") {
			return nil
		}
		data, err := os.ReadFile(path) //nolint:gosec // G304: path comes from walking ROOT, read-only
		if err != nil {
			return err
		}
		if bytes.IndexByte(data[:min(len(data), binarySniffBytes)], 0) >= 0 {
			return nil
		}
		for i, line := range bytes.Split(data, []byte("\n")) {
			if !literal.Match(line) {
				continue
			}
			findings++
			text := bytes.TrimSpace(line)
			if len(text) > maxEchoBytes {
				text = text[:maxEchoBytes]
			}
			_, _ = fmt.Fprintf(stdout, "%s:%d: %s\n", rel, i+1, text)
		}
		return nil
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-subject-literals: %v\n", err)
		return 2
	}
	if findings > 0 {
		_, _ = fmt.Fprintf(stderr, "check-subject-literals: %d finding(s): build subjects with packages/subjects (invariant 4)\n", findings)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "check-subject-literals: clean")
	return 0
}
