package skeleton

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

var (
	netListeners = map[string]bool{
		"Listen": true, "ListenTCP": true, "ListenUDP": true, "ListenIP": true, "ListenUnix": true,
		"ListenUnixgram": true, "ListenPacket": true, "FileListener": true,
	}
	httpServers = map[string]bool{"ListenAndServe": true, "ListenAndServeTLS": true, "Serve": true, "ServeTLS": true}
)

// agentListenerFindings is the agent-no-listener guard (MVP-M1-A01 D14; invariant 3,
// MVP_SCOPE.md §6.1): it parses every non-test .go file under root and reports each call
// or import that would open an inbound listener, as "file:line: reason".
func agentListenerFindings(root string) ([]string, error) {
	var findings []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != root && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		report := func(pos token.Pos, reason string) {
			findings = append(findings, fmt.Sprintf("%s:%d: %s", filepath.ToSlash(rel), fset.Position(pos).Line, reason))
		}
		imports := map[string]string{} // local name -> import path
		for _, imp := range f.Imports {
			ipath, _ := strconv.Unquote(imp.Path.Value)
			if ipath == "net/http/httptest" || strings.HasPrefix(ipath+"/", "github.com/nats-io/nats-server/v2/") {
				report(imp.Pos(), "imports "+ipath)
			}
			local := path.Base(ipath)
			if imp.Name != nil {
				local = imp.Name.Name
			}
			imports[local] = ipath
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				sel, ok := x.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg := ""
				if id, ok := sel.X.(*ast.Ident); ok {
					pkg = imports[id.Name]
				}
				switch name := sel.Sel.Name; {
				case pkg == "net" && netListeners[name]:
					report(x.Pos(), "net."+name+" opens a listener")
				case httpServers[name]:
					report(x.Pos(), name+" serves inbound connections")
				}
			case *ast.SelectorExpr:
				if id, ok := x.X.(*ast.Ident); ok && imports[id.Name] == "net" && x.Sel.Name == "ListenConfig" {
					report(x.Pos(), "net.ListenConfig opens a listener")
				}
			}
			return true
		})
		return nil
	})
	return findings, err
}

// TestAgentOpensNoListener is the agent-no-listener gate and its one negative control.
func TestAgentOpensNoListener(t *testing.T) {
	t.Run("fires_on_fixture", func(t *testing.T) {
		const planted = "package planted\n\nimport (\n\t\"net\"\n\t\"net/http\"\n)\n\n" +
			"func open() {\n\t_ = http.ListenAndServe(\":0\", nil)\n\t_, _ = net.Listen(\"tcp\", \":0\")\n}\n"
		root := t.TempDir()
		for _, rel := range []string{"cmd/planted.go", "cmd/planted_test.go", "testdata/planted.go"} {
			p := filepath.Join(root, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if err := os.WriteFile(p, []byte(planted), 0o600); err != nil {
				t.Fatalf("writing %s: %v", rel, err)
			}
		}
		findings, err := agentListenerFindings(root)
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		if len(findings) != 2 || !strings.HasPrefix(findings[0], "cmd/planted.go:9: ") ||
			!strings.HasPrefix(findings[1], "cmd/planted.go:10: ") {
			t.Errorf("findings %q, want exactly cmd/planted.go:9 and :10 (test files and testdata skipped)", findings)
		}
	})

	t.Run("apps_agent_opens_no_listener", func(t *testing.T) {
		findings, err := agentListenerFindings(filepath.Join(repoRoot(t), "apps", "agent"))
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		if len(findings) > 0 {
			t.Errorf("apps/agent opens an inbound listener (invariant 3):\n%s", strings.Join(findings, "\n"))
		}
	})
}
