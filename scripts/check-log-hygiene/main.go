// Command check-log-hygiene is the no-log-content-in-logs standing gate (MVP_DESIGN.md
// §6.6): container log content is never passed to the platform's own operational logs.
//
// Usage: go run ./scripts/check-log-hygiene [ROOT]    (ROOT defaults to .; run via `make gates`)
//
// It parses every .go file under ROOT and reports a logging call whose arguments name log
// content (spec MVP-M1-X01 D8). A logging call has a callee selector Debug, Info, Warn or
// Error (or its …Context form), Log, LogAttrs, With, Print*, Fatal* or Panic*, or is any
// slog.<Func>. Log content is a selector Data, GetData, Entries, GetEntries, LogEntry or
// LogBatch, or an identifier LogEntry or LogBatch. It is a name check, not data flow:
// string literals and comments never match. Skipped (D9): *_test.go files, every directory
// whose name starts with a dot, every node_modules and testdata directory, and the
// root-relative packages/generated-proto. There is no inline allow comment: rename the
// value or stop logging it.
//
// Exit 0 = clean, 1 = findings (one "path:line: text" per finding on stdout),
// 2 = usage, walk, read or parse error.
package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

var (
	logMethods = map[string]bool{
		"Debug": true, "Info": true, "Warn": true, "Error": true,
		"DebugContext": true, "InfoContext": true, "WarnContext": true, "ErrorContext": true,
		"Log": true, "LogAttrs": true, "With": true,
	}
	logMethodPrefixes = []string{"Print", "Fatal", "Panic"}
	contentSelectors  = map[string]bool{
		"Data": true, "GetData": true, "Entries": true, "GetEntries": true, "LogEntry": true, "LogBatch": true,
		// Payload is the synonym a log reader or batcher reaches for once it holds raw
		// container bytes (MVP-M1-X01 H4, widened by MVP-M2-A05 D14). Line and Frame are
		// deliberately absent: .Line already appears under scripts/** as token.Position.Line.
		"Payload": true, "GetPayload": true,
	}
	contentIdents = map[string]bool{"LogEntry": true, "LogBatch": true}
)

const (
	generatedDir = "packages/generated-proto"
	maxEchoBytes = 200
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "usage: check-log-hygiene [ROOT]")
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
			if rel != "." && (strings.HasPrefix(name, ".") || name == "node_modules" || name == "testdata" || rel == generatedDir) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path) //nolint:gosec // G304: path comes from walking ROOT, read-only
		if err != nil {
			return err
		}
		lines, err := contentLines(path, src)
		if err != nil {
			return err
		}
		srcLines := bytes.Split(src, []byte("\n"))
		for _, n := range lines {
			findings++
			text := bytes.TrimSpace(srcLines[n-1])
			if len(text) > maxEchoBytes {
				text = text[:maxEchoBytes]
			}
			_, _ = fmt.Fprintf(stdout, "%s:%d: %s\n", rel, n, text)
		}
		return nil
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-log-hygiene: %v\n", err)
		return 2
	}
	if findings > 0 {
		_, _ = fmt.Fprintf(stderr, "check-log-hygiene: %d finding(s): never pass container log content to a logger (MVP_DESIGN.md §6.6)\n", findings)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "check-log-hygiene: clean")
	return 0
}

// contentLines parses one file and returns, sorted and deduplicated, the lines holding a
// content reference inside a logging call's arguments.
func contentLines(path string, src []byte) ([]int, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	seen := map[int]bool{}
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || !isLoggingCall(call) {
			return true
		}
		for _, arg := range call.Args {
			ast.Inspect(arg, func(m ast.Node) bool {
				switch x := m.(type) {
				case *ast.SelectorExpr:
					if contentSelectors[x.Sel.Name] {
						seen[fset.Position(x.Sel.Pos()).Line] = true
					}
				case *ast.Ident:
					if contentIdents[x.Name] {
						seen[fset.Position(x.Pos()).Line] = true
					}
				}
				return true
			})
		}
		return true
	})
	lines := make([]int, 0, len(seen))
	for l := range seen {
		lines = append(lines, l)
	}
	sort.Ints(lines)
	return lines, nil
}

func isLoggingCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "slog" {
		return true
	}
	name := sel.Sel.Name
	if logMethods[name] {
		return true
	}
	for _, p := range logMethodPrefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}
