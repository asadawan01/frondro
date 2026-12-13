// Command check-env-documented is the env-documented standing gate (MVP_DESIGN.md §6.5, §7
// item 5): every environment variable the tree reads has a described line in .env.example.
//
// Usage: go run ./scripts/check-env-documented [ROOT]    (ROOT defaults to .; run via `make gates`)
//
// Keys read come from five surfaces (spec MVP-M1-X03 D4). G-const: a Go const whose name
// carries the word Env (EnvHostID, LevelEnv) and whose string value is key-shaped. G-call: a
// key-shaped string literal passed to Getenv, LookupEnv, getenv or lookupEnv. C: ${KEY…}
// interpolation in compose*.yml / docker-compose*.yml ($${KEY} is a literal). S: the
// NAME_MAX_AGE, NAME_MAX_BYTES and NAME_MAX_MSGS_PER_SUBJECT overrides each
// deploy/nats/streams/NAME.json implies (the third since L1-M2-I08). P (L2-M3-I02 D6): a
// key-shaped string literal read through os.getenv(…), os.environ.get(…) or os.environ[…], the
// `os.` prefix optional, in a non-test .py file; lexical, so a key passed through a variable is
// not seen. A key is documented (D5) only by a same-line description, `KEY=value  # description`;
// a commented `#KEY=` counts. Skipped: *_test.go; test_*.py, *_test.py and conftest.py; Python
// lines whose first non-blank character is #; every directory whose name starts with a dot (a
// .venv too), and every node_modules and testdata directory. The check is one-directional: a
// documented key that nothing reads is not a finding.
//
// Exit 0 = clean, 1 = findings (one sorted "path:line: text" per finding on stdout),
// 2 = usage, walk, read or parse error, or no ROOT/.env.example.
package main

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const streamsDir = "deploy/nats/streams"

var (
	keyShape     = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	describedKey = regexp.MustCompile(`^#?([A-Z][A-Z0-9_]*)=[^\s#]*\s+#\s*\S`)
	presentKey   = regexp.MustCompile(`^#?([A-Z][A-Z0-9_]*)=`)
	envConstName = regexp.MustCompile(`^[Ee]nv[A-Z0-9_]|[a-z0-9]Env$`)
	composeName  = regexp.MustCompile(`^(docker-)?compose[^/]*\.ya?ml$`)
	composeRef   = regexp.MustCompile(`(^|[^$])\$\{([A-Z_][A-Z0-9_]*)`)
	getenvNames  = map[string]bool{"Getenv": true, "LookupEnv": true, "getenv": true, "lookupEnv": true}
	// pyEnvRead is rule P: getenv(, environ.get( or environ[ with an optional os. prefix, not
	// preceded by an identifier character or a dot, then a quoted key-shaped literal.
	pyEnvRead = regexp.MustCompile(`(?:^|[^\w.])(?:os\.)?(?:getenv\(|environ\.get\(|environ\[)\s*["']([A-Z][A-Z0-9_]*)["']`)
)

// ref is one site in the tree that reads an environment key.
type ref struct {
	path string
	line int
	key  string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "usage: check-env-documented [ROOT]")
		return 2
	}
	root := "."
	if len(args) == 1 {
		root = args[0]
	}

	documented, err := readEnvExample(root)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-env-documented: %v\n", err)
		return 2
	}
	refs, err := collectRefs(root)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-env-documented: %v\n", err)
		return 2
	}

	seen := map[ref]bool{}
	var findings []ref
	for _, r := range refs {
		if described, present := documented[r.key]; (present && described) || seen[r] {
			continue
		}
		seen[r] = true
		findings = append(findings, r)
	}
	if len(findings) == 0 {
		_, _ = fmt.Fprintln(stdout, "check-env-documented: clean")
		return 0
	}
	sort.Slice(findings, func(i, j int) bool {
		a, b := findings[i], findings[j]
		if a.path != b.path {
			return a.path < b.path
		}
		if a.line != b.line {
			return a.line < b.line
		}
		return a.key < b.key
	})
	for _, f := range findings {
		if _, present := documented[f.key]; present {
			_, _ = fmt.Fprintf(stdout, "%s:%d: %s has no description in .env.example (want KEY=value  # description)\n",
				f.path, f.line, f.key)
		} else {
			_, _ = fmt.Fprintf(stdout, "%s:%d: %s is not in .env.example\n", f.path, f.line, f.key)
		}
	}
	_, _ = fmt.Fprintf(stderr, "check-env-documented: %d finding(s): every environment variable the tree reads needs "+
		"a described KEY= line in .env.example (MVP_DESIGN.md §6.5)\n", len(findings))
	return 1
}

// readEnvExample maps every key in ROOT/.env.example to whether a line describes it (D5).
func readEnvExample(root string) (map[string]bool, error) {
	src, err := os.ReadFile(filepath.Join(root, ".env.example")) //nolint:gosec // G304: the operator's own ROOT, read-only
	if err != nil {
		return nil, err
	}
	keys := map[string]bool{}
	for _, line := range strings.Split(string(src), "\n") {
		line = strings.TrimRight(line, "\r")
		if m := describedKey.FindStringSubmatch(line); m != nil {
			keys[m[1]] = true
		} else if m := presentKey.FindStringSubmatch(line); m != nil && !keys[m[1]] {
			keys[m[1]] = false
		}
	}
	return keys, nil
}

// collectRefs walks ROOT for the G-const, G-call and C surfaces, then adds the S surface.
func collectRefs(root string) ([]ref, error) {
	var refs []ref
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
		name := d.Name()
		if d.IsDir() {
			if rel != "." && (strings.HasPrefix(name, ".") || name == "node_modules" || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		isGo := strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")
		isPy := strings.HasSuffix(name, ".py") && !isPyTest(name)
		if !d.Type().IsRegular() || (!isGo && !isPy && !composeName.MatchString(name)) {
			return nil
		}
		src, err := os.ReadFile(path) //nolint:gosec // G304: path comes from walking ROOT, read-only
		if err != nil {
			return err
		}
		if isPy {
			refs = append(refs, pyRefs(rel, src)...)
			return nil
		}
		if !isGo {
			refs = append(refs, composeRefs(rel, src)...)
			return nil
		}
		found, err := goRefs(rel, src)
		if err != nil {
			return err
		}
		refs = append(refs, found...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	streams, err := streamRefs(root)
	if err != nil {
		return nil, err
	}
	return append(refs, streams...), nil
}

// goRefs returns the G-const and G-call sites in one non-test Go file.
func goRefs(rel string, src []byte) ([]ref, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var out []ref
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.GenDecl:
			if node.Tok != token.CONST {
				return true
			}
			for _, spec := range node.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, ident := range vs.Names {
					if i >= len(vs.Values) || !envConstName.MatchString(ident.Name) {
						continue
					}
					if key, ok := keyLiteral(vs.Values[i]); ok {
						out = append(out, ref{rel, fset.Position(ident.Pos()).Line, key})
					}
				}
			}
		case *ast.CallExpr:
			var callee string
			switch fn := node.Fun.(type) {
			case *ast.Ident:
				callee = fn.Name
			case *ast.SelectorExpr:
				callee = fn.Sel.Name
			}
			if getenvNames[callee] && len(node.Args) > 0 {
				if key, ok := keyLiteral(node.Args[0]); ok {
					out = append(out, ref{rel, fset.Position(node.Pos()).Line, key})
				}
			}
		}
		return true
	})
	return out, nil
}

// keyLiteral reports the value of a string literal that is shaped like an environment key.
func keyLiteral(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	v, err := strconv.Unquote(lit.Value)
	if err != nil || !keyShape.MatchString(v) {
		return "", false
	}
	return v, true
}

// composeRefs returns every ${KEY…} interpolation in a compose file, line by line.
func composeRefs(rel string, src []byte) []ref {
	var out []ref
	for i, line := range strings.Split(string(src), "\n") {
		for _, m := range composeRef.FindAllStringSubmatch(line, -1) {
			out = append(out, ref{rel, i + 1, m[2]})
		}
	}
	return out
}

// isPyTest reports a pytest file name: test_*.py, *_test.py or conftest.py (rule P skips them).
func isPyTest(name string) bool {
	return name == "conftest.py" || strings.HasPrefix(name, "test_") || strings.HasSuffix(name, "_test.py")
}

// pyRefs returns every rule P read in one non-test Python file, skipping comment lines.
func pyRefs(rel string, src []byte) []ref {
	var out []ref
	for i, line := range strings.Split(string(src), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		for _, m := range pyEnvRead.FindAllStringSubmatch(line, -1) {
			out = append(out, ref{rel, i + 1, m[1]})
		}
	}
	return out
}

// streamRefs returns the three override keys each ROOT/deploy/nats/streams/NAME.json implies (D-22;
// L1-M2-I08 D12).
func streamRefs(root string) ([]ref, error) {
	entries, err := os.ReadDir(filepath.Join(root, filepath.FromSlash(streamsDir)))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []ref
	for _, e := range entries {
		if !e.Type().IsRegular() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		name := strings.TrimSuffix(e.Name(), ".json")
		rel := streamsDir + "/" + e.Name()
		out = append(out, ref{rel, 1, name + "_MAX_AGE"}, ref{rel, 1, name + "_MAX_BYTES"}, ref{rel, 1, name + "_MAX_MSGS_PER_SUBJECT"})
	}
	return out, nil
}
