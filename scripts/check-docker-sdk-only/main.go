// Command check-docker-sdk-only is the docker-sdk-only standing gate (MVP_DESIGN.md §2
// invariant 1): only apps/agent/internal/docker touches Docker, and only through the SDK.
//
// Usage: go run ./scripts/check-docker-sdk-only [ROOT]    (ROOT defaults to .; run via `make gates`)
//
// It parses every .go file under ROOT and applies two rules (spec MVP-M1-A02 D2). Rule I: no
// file outside apps/agent/internal/docker/, test files included, imports github.com/docker/docker,
// github.com/moby/moby or github.com/docker/cli, or a package beneath them. Rule C: in a
// non-test file importing os/exec, no string literal outside the import block may have a first
// word whose base name, lower-cased and without a trailing .exe, is docker or docker-compose.
// *_test.go files are exempt from Rule C only, because internal/skeleton drives the CLI as a
// dev tool. Rule C matches literals, not data flow (spec R2). Skipped: every directory whose
// name starts with a dot, and every node_modules and testdata directory.
//
// Exit 0 = clean, 1 = findings (one sorted "path:line: text" per finding on stdout),
// 2 = usage, walk, read or parse error.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const dockerPackageDir = "apps/agent/internal/docker/"

var sdkModules = []string{"github.com/docker/docker", "github.com/moby/moby", "github.com/docker/cli"}

type finding struct {
	path string
	line int
	text string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "usage: check-docker-sdk-only [ROOT]")
		return 2
	}
	root := "."
	if len(args) == 1 {
		root = args[0]
	}

	var findings []finding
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
			if rel != "." && (strings.HasPrefix(name, ".") || name == "node_modules" || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || filepath.Ext(path) != ".go" {
			return nil
		}
		src, err := os.ReadFile(path) //nolint:gosec // G304: path comes from walking ROOT, read-only
		if err != nil {
			return err
		}
		found, err := fileFindings(rel, src)
		if err != nil {
			return err
		}
		findings = append(findings, found...)
		return nil
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-docker-sdk-only: %v\n", err)
		return 2
	}
	if len(findings) > 0 {
		sort.Slice(findings, func(i, j int) bool {
			if findings[i].path != findings[j].path {
				return findings[i].path < findings[j].path
			}
			return findings[i].line < findings[j].line
		})
		for _, f := range findings {
			_, _ = fmt.Fprintf(stdout, "%s:%d: %s\n", f.path, f.line, f.text)
		}
		_, _ = fmt.Fprintf(stderr, "check-docker-sdk-only: %d finding(s): only apps/agent/internal/docker imports the "+
			"Docker SDK, and nothing runs the Docker CLI (MVP_DESIGN.md §2 invariant 1)\n", len(findings))
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "check-docker-sdk-only: clean")
	return 0
}

// fileFindings applies Rule I and Rule C to one file, identified by its root-relative slash path.
func fileFindings(rel string, src []byte) ([]finding, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var out []finding
	importsExec := false
	for _, imp := range file.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			return nil, fmt.Errorf("%s: import path %s: %w", rel, imp.Path.Value, err)
		}
		if p == "os/exec" {
			importsExec = true
		}
		if isSDKImport(p) && !strings.HasPrefix(rel, dockerPackageDir) {
			out = append(out, finding{rel, fset.Position(imp.Path.Pos()).Line,
				fmt.Sprintf("imports %s outside apps/agent/internal/docker (invariant 1)", p)})
		}
	}
	if !importsExec || strings.HasSuffix(rel, "_test.go") {
		return out, nil
	}
	for _, decl := range file.Decls {
		if g, ok := decl.(*ast.GenDecl); ok && g.Tok == token.IMPORT {
			continue // import paths such as …/internal/docker are not CLI references
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			v, err := strconv.Unquote(lit.Value)
			if err != nil {
				return true
			}
			if words := strings.Fields(v); len(words) > 0 && isDockerCLI(words[0]) {
				out = append(out, finding{rel, fset.Position(lit.Pos()).Line,
					fmt.Sprintf("references the Docker CLI %q in a file importing os/exec (invariant 1)", v)})
			}
			return true
		})
	}
	return out, nil
}

func isSDKImport(p string) bool {
	for _, m := range sdkModules {
		if p == m || strings.HasPrefix(p, m+"/") {
			return true
		}
	}
	return false
}

func isDockerCLI(word string) bool {
	if i := strings.LastIndexAny(word, `/\`); i >= 0 {
		word = word[i+1:]
	}
	word = strings.TrimSuffix(strings.ToLower(word), ".exe")
	return word == "docker" || word == "docker-compose"
}
