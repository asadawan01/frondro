package agents

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// bannedSelectors are the nats.go calls that would make the heartbeat path durable or
// queue-grouped (spec D3). Identifiers are not banned: field 13's getter,
// GetJetstreamPublishErrorsTotal, must stay readable.
var bannedSelectors = map[string]bool{
	"JetStream": true, "PullSubscribe": true, "QueueSubscribe": true, "QueueSubscribeSync": true,
	"ChanQueueSubscribe": true, "QueueSubscribeSyncWithChan": true,
}

// transportFindings applies D3 to one parsed file: no import path containing "jetstream" and no
// banned selector.
func transportFindings(fset *token.FileSet, file *ast.File) []string {
	var out []string
	for _, imp := range file.Imports {
		if strings.Contains(strings.ToLower(imp.Path.Value), "jetstream") {
			out = append(out, fmt.Sprintf("%s: imports %s", fset.Position(imp.Pos()), imp.Path.Value))
		}
	}
	ast.Inspect(file, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok && bannedSelectors[sel.Sel.Name] {
			out = append(out, fmt.Sprintf("%s: calls .%s", fset.Position(sel.Pos()), sel.Sel.Name))
		}
		return true
	})
	return out
}

// T11 — invariant 6 in internal/agents (L1_DESIGN.md:66, spec D3): heartbeats stay plain Core
// NATS — no JetStream, no durable, no queue group — so a replayed or load-split heartbeat
// cannot reach the registry. The negative control proves the checker fires on both rules.
func TestHeartbeatPathIsPlainCoreNATS(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading the package directory: %v", err)
	}
	var scanned int
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		scanned++
		for _, f := range transportFindings(fset, file) {
			t.Errorf("%s: the heartbeat path is plain Core NATS (invariant 6)", f)
		}
	}
	if scanned == 0 {
		t.Fatal("no non-test Go file scanned: the guard would pass vacuously")
	}

	const planted = `package agents
import (
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)
func f(nc *nats.Conn) { _, _ = jetstream.New(nc); _, _ = nc.QueueSubscribe("s", "q", nil) }
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "planted.go", planted, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parsing the planted source: %v", err)
	}
	got := strings.Join(transportFindings(fset, file), "\n")
	if !strings.Contains(got, "imports \"github.com/nats-io/nats.go/jetstream\"") || !strings.Contains(got, "calls .QueueSubscribe") {
		t.Errorf("planted violation findings:\n%s\nwant the jetstream import and the QueueSubscribe call", got)
	}
}
