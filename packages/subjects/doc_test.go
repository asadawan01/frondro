package subjects

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

// docs/nats-subjects.md is hand-written and checked here, against catalogue, the constructor doc
// comments and permissions.json's grants (spec MVP-M5-X09 D1-D3; L1-M1-P02 §6.5). go test runs
// in this directory.
const (
	subjectsDocPath = "../../docs/nats-subjects.md"
	permissionsPath = "../../" + natsgrants.Path
)

// docHosts are the hosts every table is derived for: two, so a grant pinned to one host drifts.
var docHosts = []string{host, "host_02"}

// docWildcards is every exported pattern constant; TestNATSSubjectsDocMatchesPackage fails on an
// exported const missing from it, so a new wildcard cannot skip the doc.
var docWildcards = map[string]string{
	"TelemetryStatsAll":        TelemetryStatsAll,
	"TelemetryLogsAll":         TelemetryLogsAll,
	"TelemetryEventsAll":       TelemetryEventsAll,
	"TelemetryStreamStatusAll": TelemetryStreamStatusAll,
	"AgentHeartbeatAll":        AgentHeartbeatAll,
	"ArchiveLogsAll":           ArchiveLogsAll,
	"ArchiveStateAll":          ArchiveStateAll,
	"ArchiveStateDirectGetAll": ArchiveStateDirectGetAll,
	"MetricsStatsAll":          MetricsStatsAll,
	"MetricsStateAll":          MetricsStateAll,
	"MetricsStateDirectGetAll": MetricsStateDirectGetAll,
}

// inboxes is every reply-inbox prefix the package builds: one row each in the doc's inbox
// table. A prefix is not a subject, so it is not in catalogue (spec L1-M1-P01 D6).
var inboxes = []struct {
	name  string
	build func(hostID string) (string, error)
}{{"InboxPrefix", InboxPrefix}}

type docSubjectRow struct {
	Name, Subject, Transport, Payload string
	Publishers, Subscribers           []string
}

type docWildcardRow struct{ Name, Pattern string }

type docInboxRow struct {
	Name, Prefix string
	Subscribers  []string
}

type grantSet struct{ Pub, Sub []string }

var (
	backticked   = regexp.MustCompile("`([^`]*)`")
	commentShape = regexp.MustCompile(`builds\s+(\S+)`)
	commentTrans = regexp.MustCompile(`Transport:\s*([^.]+)\.`)
	commentPay   = regexp.MustCompile(`Payload:\s*([^.]+)\.`)
	jsStream     = regexp.MustCompile(`^JetStream, stream (\S+)$`)
	tableRule    = regexp.MustCompile(`^:?-+:?$`)
)

// parseSubjectsDoc reads both marker-delimited tables; error if a marker pair is missing or a
// table has no rows.
func parseSubjectsDoc(md string) ([]docSubjectRow, []docWildcardRow, error) {
	subj, err := markedTable(md, "subjects", []string{"Constructor", "Subject", "Transport", "Payload", "Publisher", "Subscriber"})
	if err != nil {
		return nil, nil, err
	}
	wild, err := markedTable(md, "wildcards", []string{"Constant", "Pattern", "Transport", "Used by"})
	if err != nil {
		return nil, nil, err
	}
	rows := make([]docSubjectRow, 0, len(subj))
	for _, c := range subj {
		rows = append(rows, docSubjectRow{Name: plain(c[0]), Subject: plain(c[1]), Transport: plain(c[2]),
			Payload: plain(c[3]), Publishers: identities(c[4]), Subscribers: identities(c[5])})
	}
	wildcards := make([]docWildcardRow, 0, len(wild))
	for _, c := range wild {
		wildcards = append(wildcards, docWildcardRow{Name: plain(c[0]), Pattern: plain(c[1])})
	}
	return rows, wildcards, nil
}

// parseInboxDoc reads the inbox marker table.
func parseInboxDoc(md string) ([]docInboxRow, error) {
	cells, err := markedTable(md, "inbox", []string{"Constructor", "Prefix", "Subscriber"})
	if err != nil {
		return nil, err
	}
	rows := make([]docInboxRow, 0, len(cells))
	for _, c := range cells {
		rows = append(rows, docInboxRow{Name: plain(c[0]), Prefix: plain(c[1]), Subscribers: identities(c[2])})
	}
	return rows, nil
}

// markedTable returns the raw cells of each body row of the table between <!-- name:begin -->
// and <!-- name:end -->, after checking its header and rule rows.
func markedTable(md, name string, header []string) ([][]string, error) {
	begin, end := "<!-- "+name+":begin -->", "<!-- "+name+":end -->"
	i, j := strings.Index(md, begin), strings.Index(md, end)
	if i < 0 || j < i {
		return nil, fmt.Errorf("%s table: marker pair %q ... %q not found in that order", name, begin, end)
	}
	var rows [][]string
	for _, line := range strings.Split(md[i+len(begin):j], "\n") {
		if line = strings.TrimSpace(line); strings.HasPrefix(line, "|") {
			cells := strings.Split(strings.Trim(line, "|"), "|")
			for k := range cells {
				cells[k] = strings.TrimSpace(cells[k])
			}
			rows = append(rows, cells)
		}
	}
	if len(rows) < 3 {
		return nil, fmt.Errorf("%s table: want a header, a rule and at least one row, found %d table lines", name, len(rows))
	}
	if !slices.Equal(rows[0], header) || !tableRule.MatchString(rows[1][0]) {
		return nil, fmt.Errorf("%s table: header %q, want %q followed by a |---| rule", name, rows[0], header)
	}
	for _, r := range rows[2:] {
		if len(r) != len(header) {
			return nil, fmt.Errorf("%s table: row %q has %d cells, want %d (a | inside a cell splits it)", name, r, len(r), len(header))
		}
	}
	return rows[2:], nil
}

// plain drops backticks and collapses whitespace; identities keeps only the backticked names.
func plain(cell string) string {
	return strings.Join(strings.Fields(strings.ReplaceAll(cell, "`", "")), " ")
}

func identities(cell string) []string {
	var ids []string
	for _, m := range backticked.FindAllStringSubmatch(cell, -1) {
		ids = append(ids, m[1])
	}
	sort.Strings(ids)
	return ids
}

// permittedIdentities derives the Publisher and Subscriber cells (D3): publish and subscribe
// allow-list matches, plus, for a JetStream subject, whoever may pull from that stream's durable.
func permittedIdentities(grants map[string]grantSet, subject, transport string) (pub, sub []string) {
	pull := ""
	if m := jsStream.FindStringSubmatch(transport); m != nil {
		pull = "$JS.API.CONSUMER.MSG.NEXT." + m[1] + "."
	}
	for id, g := range grants {
		if slices.ContainsFunc(g.Pub, func(p string) bool { return natsMatch(p, subject) }) {
			pub = append(pub, id)
		}
		if slices.ContainsFunc(g.Sub, func(p string) bool { return natsMatch(p, subject) }) ||
			(pull != "" && slices.ContainsFunc(g.Pub, func(p string) bool { return strings.HasPrefix(p, pull) })) {
			sub = append(sub, id)
		}
	}
	sort.Strings(pub)
	sort.Strings(sub)
	return pub, sub
}

// subjectsDocDrift returns one human-readable finding per difference, each naming the row; empty
// means no drift.
func subjectsDocDrift(got, want []docSubjectRow) []string {
	var findings []string
	wantBy := make(map[string]docSubjectRow, len(want))
	for _, w := range want {
		wantBy[w.Name] = w
	}
	seen := map[string]bool{}
	for _, g := range got {
		w, known := wantBy[g.Name]
		switch {
		case seen[g.Name]:
			findings = append(findings, fmt.Sprintf("subject row %s appears more than once", g.Name))
			continue
		case !known:
			findings = append(findings, fmt.Sprintf("subject row %s names no packages/subjects constructor", g.Name))
			continue
		}
		seen[g.Name] = true
		for _, f := range [][3]string{
			{"Subject", g.Subject, w.Subject},
			{"Transport", g.Transport, w.Transport},
			{"Payload", g.Payload, w.Payload},
			{"Publisher", strings.Join(g.Publishers, ", "), strings.Join(w.Publishers, ", ")},
			{"Subscriber", strings.Join(g.Subscribers, ", "), strings.Join(w.Subscribers, ", ")},
		} {
			if f[1] != f[2] {
				findings = append(findings, fmt.Sprintf("subject row %s: %s is %q, want %q", g.Name, f[0], f[1], f[2]))
			}
		}
	}
	for _, w := range want {
		if !seen[w.Name] {
			findings = append(findings, fmt.Sprintf("subject row %s is missing (it builds %s)", w.Name, w.Subject))
		}
	}
	if len(findings) == 0 {
		for i := range got {
			if got[i].Name != want[i].Name {
				findings = append(findings, fmt.Sprintf("subject row %s is row %d; catalogue order puts %s there", got[i].Name, i+1, want[i].Name))
			}
		}
	}
	return findings
}

// wildcardsDocDrift is subjectsDocDrift's sibling for the wildcard table, which is host-free.
func wildcardsDocDrift(gotW, wantW []docWildcardRow) []string {
	var findings []string
	gotPattern := map[string]string{}
	for _, g := range gotW {
		if _, dup := gotPattern[g.Name]; dup {
			findings = append(findings, fmt.Sprintf("wildcard row %s appears more than once", g.Name))
		}
		gotPattern[g.Name] = g.Pattern
	}
	wantPattern := map[string]string{}
	for _, w := range wantW {
		wantPattern[w.Name] = w.Pattern
		switch p, ok := gotPattern[w.Name]; {
		case !ok:
			findings = append(findings, fmt.Sprintf("wildcard row %s is missing (pattern %s)", w.Name, w.Pattern))
		case p != w.Pattern:
			findings = append(findings, fmt.Sprintf("wildcard row %s: Pattern is %q, want %q", w.Name, p, w.Pattern))
		}
	}
	for _, g := range gotW {
		if _, ok := wantPattern[g.Name]; !ok {
			findings = append(findings, fmt.Sprintf("wildcard row %s names no exported packages/subjects constant", g.Name))
		}
	}
	return findings
}

// inboxDocDrift is subjectsDocDrift's sibling for the inbox table.
func inboxDocDrift(got, want []docInboxRow) []string {
	var findings []string
	wantBy := make(map[string]docInboxRow, len(want))
	for _, w := range want {
		wantBy[w.Name] = w
	}
	seen := map[string]bool{}
	for _, g := range got {
		w, known := wantBy[g.Name]
		switch {
		case seen[g.Name]:
			findings = append(findings, fmt.Sprintf("inbox row %s appears more than once", g.Name))
			continue
		case !known:
			findings = append(findings, fmt.Sprintf("inbox row %s names no packages/subjects inbox constructor", g.Name))
			continue
		}
		seen[g.Name] = true
		for _, f := range [][3]string{
			{"Prefix", g.Prefix, w.Prefix},
			{"Subscriber", strings.Join(g.Subscribers, ", "), strings.Join(w.Subscribers, ", ")},
		} {
			if f[1] != f[2] {
				findings = append(findings, fmt.Sprintf("inbox row %s: %s is %q, want %q", g.Name, f[0], f[1], f[2]))
			}
		}
	}
	for _, w := range want {
		if !seen[w.Name] {
			findings = append(findings, fmt.Sprintf("inbox row %s is missing (prefix %s)", w.Name, w.Prefix))
		}
	}
	return findings
}

// packageDocs returns each exported function's doc comment and every exported const name from
// the package's non-test sources, parsed as TestExportedSurfaceIsClosed does.
func packageDocs(t *testing.T) (funcs map[string]string, consts []string) {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	funcs = map[string]string{}
	fset := token.NewFileSet()
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, file, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Name.IsExported() {
					funcs[d.Name.Name] = d.Doc.Text()
				}
			case *ast.GenDecl:
				if d.Tok != token.CONST {
					continue
				}
				for _, spec := range d.Specs {
					vs := spec.(*ast.ValueSpec)
					if typ, ok := vs.Type.(*ast.Ident); ok && typ.Name == "Kind" {
						continue // a Kind is a parse result, not a pattern (spec L1-M1-P01 D7)
					}
					for _, n := range vs.Names {
						if n.IsExported() {
							consts = append(consts, n.Name)
						}
					}
				}
			}
		}
	}
	return funcs, consts
}

// commentFacts reads a constructor comment's `builds <shape>`, `Transport:` and `Payload:` texts.
func commentFacts(doc string) (shape, transport, payload string) {
	field := func(re *regexp.Regexp) string {
		if m := re.FindStringSubmatch(doc); m != nil {
			return strings.Join(strings.Fields(m[1]), " ")
		}
		return ""
	}
	return strings.TrimSuffix(field(commentShape), "."), field(commentTrans), field(commentPay)
}

const fixTheParser = " — fix the parser, do not delete the check"

// loadPermissions reads the one grant source (invariant 4) through its only reader.
func loadPermissions(t *testing.T) natsgrants.File {
	t.Helper()
	f, err := natsgrants.Load(permissionsPath)
	if err != nil {
		t.Fatal(err.Error() + fixTheParser)
	}
	return f
}

// docGrants is every identity's allow-lists for host h, which the expected tables derive the
// Publisher and Subscriber cells from: the agent template rendered for h, and the plain users.
func docGrants(t *testing.T, f natsgrants.File, h string) map[string]grantSet {
	t.Helper()
	agent, err := f.RenderAgent(h)
	if err != nil {
		t.Fatalf("rendering the agent template for %q: %v", h, err)
	}
	grants := map[string]grantSet{"agent": {Pub: agent.Publish, Sub: agent.Subscribe}}
	for name, g := range f.Users {
		grants[name] = grantSet{Pub: g.Publish, Sub: g.Subscribe}
	}
	return grants
}

// expectedInboxDoc derives each inbox row for host h: the Subscriber is whoever may subscribe to
// a reply under the prefix, <prefix>.<nuid>.<token>, so a grant that disagrees with the
// constructor leaves it empty.
func expectedInboxDoc(t *testing.T, grants map[string]grantSet, h string) []docInboxRow {
	t.Helper()
	var rows []docInboxRow
	for _, in := range inboxes {
		p, err := in.build(h)
		if err != nil {
			t.Fatalf("%s(%q): %v", in.name, h, err)
		}
		_, sub := permittedIdentities(grants, p+".x.y", "Core NATS")
		rows = append(rows, docInboxRow{Name: in.name, Prefix: strings.ReplaceAll(p, h, "<host_id>"), Subscribers: sub})
	}
	return rows
}

// expectedSubjectsDoc builds the subject rows the doc must hold for host h from catalogue, the
// comments and the grants.
func expectedSubjectsDoc(t *testing.T, grants map[string]grantSet, h string) []docSubjectRow {
	t.Helper()
	funcs, _ := packageDocs(t)
	var rows []docSubjectRow
	for _, s := range catalogue {
		_, transport, payload := commentFacts(funcs[s.name])
		if transport == "" || payload == "" {
			t.Fatalf("%s: no Transport: or Payload: text in its doc comment%s", s.name, fixTheParser)
		}
		subject, err := s.build(h, cid)
		if err != nil {
			t.Fatalf("%s(%q, %q): %v", s.name, h, cid, err)
		}
		pub, sub := permittedIdentities(grants, subject, transport)
		rows = append(rows, docSubjectRow{
			Name:      s.name,
			Subject:   strings.ReplaceAll(strings.ReplaceAll(subject, cid, "<container_id>"), h, "<host_id>"),
			Transport: transport, Payload: payload, Publishers: pub, Subscribers: sub,
		})
	}
	return rows
}

// expectedWildcards is the wildcard table: every exported pattern constant. It is host-free.
func expectedWildcards(t *testing.T) []docWildcardRow {
	t.Helper()
	_, consts := packageDocs(t)
	var wildcards []docWildcardRow
	for _, name := range consts {
		pattern, ok := docWildcards[name]
		if !ok {
			t.Errorf("exported const %s is not in docWildcards: add it here and to docs/nats-subjects.md", name)
			continue
		}
		wildcards = append(wildcards, docWildcardRow{Name: name, Pattern: pattern})
	}
	if len(wildcards) != len(docWildcards) {
		t.Errorf("docWildcards has %d entries but the package exports %d of them as constants", len(docWildcards), len(wildcards))
	}
	return wildcards
}

func readSubjectsDoc(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(subjectsDocPath)
	if err != nil {
		t.Fatalf("reading %s: %v", subjectsDocPath, err)
	}
	return string(b)
}

// TestNATSSubjectsDocMatchesPackage is the drift guard: every subject, wildcard and inbox row
// in docs/nats-subjects.md equals what packages/subjects and permissions.json derive, for each
// of docHosts (L1-M1-P02 AC5).
func TestNATSSubjectsDocMatchesPackage(t *testing.T) {
	md := readSubjectsDoc(t)
	got, gotW, err := parseSubjectsDoc(md)
	if err != nil {
		t.Fatalf("%v — fix the parser or the doc, do not delete the check", err)
	}
	gotI, err := parseInboxDoc(md)
	if err != nil {
		t.Fatalf("%v — fix the parser or the doc, do not delete the check", err)
	}
	file := loadPermissions(t)
	findings := wildcardsDocDrift(gotW, expectedWildcards(t))
	for _, h := range docHosts {
		grants := docGrants(t, file, h)
		for _, f := range slices.Concat(subjectsDocDrift(got, expectedSubjectsDoc(t, grants, h)),
			inboxDocDrift(gotI, expectedInboxDoc(t, grants, h))) {
			findings = append(findings, "rendered for "+h+": "+f)
		}
	}
	for _, f := range findings {
		t.Errorf("docs/nats-subjects.md drifted: %s", f)
	}

	// The doc copies its Transport and Payload text from the comments, so a stale comment would
	// make a stale doc look right: pin each comment to catalogue too.
	funcs, _ := packageDocs(t)
	for _, s := range catalogue {
		shape, transport, _ := commentFacts(funcs[s.name])
		if r := strings.NewReplacer("<host_id>", host, "<container_id>", cid).Replace(shape); r != s.want {
			t.Errorf("%s's comment says it builds %q, which renders to %q; it builds %q", s.name, shape, r, s.want)
		}
		if want := map[string]string{"core": "Core NATS ", "jetstream": "JetStream,"}[s.transport]; !strings.HasPrefix(transport, want) {
			t.Errorf("%s's comment says Transport: %q, but catalogue says %s", s.name, transport, s.transport)
		}
	}
}

// TestNATSSubjectsDocDriftIsReported is the guard's one negative control: each row mutates the
// real parsed doc, or the real permissions file, once, and the drift check must name the row.
func TestNATSSubjectsDocDriftIsReported(t *testing.T) {
	md := readSubjectsDoc(t)
	got, gotW, err := parseSubjectsDoc(md)
	if err != nil {
		t.Fatal(err)
	}
	gotI, err := parseInboxDoc(md)
	if err != nil {
		t.Fatal(err)
	}
	file := loadPermissions(t)
	grants := docGrants(t, file, host)
	want, wantW, wantI := expectedSubjectsDoc(t, grants, host), expectedWildcards(t), expectedInboxDoc(t, grants, host)
	edit := func(name string, f func(*docSubjectRow)) func([]docSubjectRow) []docSubjectRow {
		return func(rows []docSubjectRow) []docSubjectRow {
			for i := range rows {
				if rows[i].Name == name {
					f(&rows[i])
				}
			}
			return rows
		}
	}
	for _, tc := range []struct {
		name, needle string
		rows         func([]docSubjectRow) []docSubjectRow
		wildcards    func([]docWildcardRow) []docWildcardRow
		inboxes      func([]docInboxRow) []docInboxRow
		file         func(natsgrants.File) natsgrants.File // the want side, derived for host_02
	}{
		{name: "dropped_subject_row", needle: "AgentRPCLogsTail", rows: func(r []docSubjectRow) []docSubjectRow {
			return slices.DeleteFunc(r, func(x docSubjectRow) bool { return x.Name == "AgentRPCLogsTail" })
		}},
		{name: "unknown_subject_row", needle: "AgentRPCLogsFollow", rows: func(r []docSubjectRow) []docSubjectRow {
			return append(r, docSubjectRow{Name: "AgentRPCLogsFollow", Publishers: []string{"backend"}})
		}},
		{name: "wrong_shape", needle: "TelemetryEvents", rows: edit("TelemetryEvents", func(x *docSubjectRow) { x.Subject += ".>" })},
		{name: "wrong_publisher", needle: "TelemetryStats", rows: edit("TelemetryStats", func(x *docSubjectRow) { x.Publishers = []string{"backend"} })},
		{name: "wrong_payload", needle: "AgentRPCContainerGet", rows: edit("AgentRPCContainerGet", func(x *docSubjectRow) {
			x.Payload = "GetContainerRequest → ContainerSummary"
		})},
		{name: "dropped_wildcard_row", needle: "TelemetryStatsAll", wildcards: func(w []docWildcardRow) []docWildcardRow {
			return slices.DeleteFunc(w, func(x docWildcardRow) bool { return x.Name == "TelemetryStatsAll" })
		}},
		{name: "wrong_inbox_prefix", needle: "InboxPrefix", inboxes: func(r []docInboxRow) []docInboxRow {
			for i := range r {
				r[i].Prefix = "_INBOX_agent_<host_id>" // the MVP shape
			}
			return r
		}},
		// The template's publish grants written for host_01 literally: right for host_01 alone.
		{name: "template_pinned_to_one_host", needle: "TelemetryLogs", file: func(f natsgrants.File) natsgrants.File {
			pub := slices.Clone(f.AgentTemplate.Publish)
			for i := range pub {
				pub[i] = strings.ReplaceAll(pub[i], natsgrants.HostTag, host)
			}
			f.AgentTemplate.Publish = pub
			return f
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, wantI := want, wantI
			if tc.file != nil {
				g := docGrants(t, tc.file(file), "host_02")
				want, wantI = expectedSubjectsDoc(t, g, "host_02"), expectedInboxDoc(t, g, "host_02")
			}
			rows, wildcards, inboxRows := slices.Clone(got), slices.Clone(gotW), slices.Clone(gotI)
			if tc.rows != nil {
				rows = tc.rows(rows)
			}
			if tc.wildcards != nil {
				wildcards = tc.wildcards(wildcards)
			}
			if tc.inboxes != nil {
				inboxRows = tc.inboxes(inboxRows)
			}
			findings := slices.Concat(subjectsDocDrift(rows, want), wildcardsDocDrift(wildcards, wantW), inboxDocDrift(inboxRows, wantI))
			if !slices.ContainsFunc(findings, func(f string) bool { return strings.Contains(f, tc.needle) }) {
				t.Errorf("no finding names %s; findings: %q", tc.needle, findings)
			}
		})
	}

	t.Run("missing_begin_marker_is_a_parse_error", func(t *testing.T) {
		if _, _, err := parseSubjectsDoc(strings.Replace(md, "<!-- subjects:begin -->", "", 1)); err == nil {
			t.Error("parseSubjectsDoc accepted a doc with no subjects:begin marker")
		}
	})
}
