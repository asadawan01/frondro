package subjects

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

// catalogue is the byte-exact ARCHITECTURE.md §6.1 contract plus scope §3.3's rpc.logs.tail
// (spec MVP-M1-P04 §6.2; MVP-M5-A14 D16), L1 scope §3.3.5's rpc.stats.window (L1-M5-A05) and
// the archive's three subjects (L1-M8-I11 §6.2) and the durable metrics' two (L2-M1-P01 §6.2).
// TestExportedSurfaceIsClosed ties it to the exported API, so a subject cannot be added or
// removed without editing this table.
var catalogue = []struct {
	name      string
	build     func(hostID, containerID string) (string, error)
	container bool
	transport string // "core" or "jetstream", per the arch §6.1 headings
	kind      Kind   // what ParseTelemetry returns; "" for the subjects rejected by ParseTelemetry
	want      string
}{
	{"AgentRPCHostInfo", hostOnly(AgentRPCHostInfo), false, "core", "", "obs.agent.host_01.rpc.host_info"},
	{"AgentRPCContainersList", hostOnly(AgentRPCContainersList), false, "core", "", "obs.agent.host_01.rpc.containers.list"},
	{"AgentRPCContainerGet", hostOnly(AgentRPCContainerGet), false, "core", "", "obs.agent.host_01.rpc.container.get"},
	{"AgentRPCLogsStart", hostOnly(AgentRPCLogsStart), false, "core", "", "obs.agent.host_01.rpc.logs.start"},
	{"AgentRPCLogsRenew", hostOnly(AgentRPCLogsRenew), false, "core", "", "obs.agent.host_01.rpc.logs.renew"},
	{"AgentRPCLogsStop", hostOnly(AgentRPCLogsStop), false, "core", "", "obs.agent.host_01.rpc.logs.stop"},
	{"AgentRPCLogsTail", hostOnly(AgentRPCLogsTail), false, "core", "", "obs.agent.host_01.rpc.logs.tail"},
	{"AgentRPCStatsStart", hostOnly(AgentRPCStatsStart), false, "core", "", "obs.agent.host_01.rpc.stats.start"},
	{"AgentRPCStatsRenew", hostOnly(AgentRPCStatsRenew), false, "core", "", "obs.agent.host_01.rpc.stats.renew"},
	{"AgentRPCStatsStop", hostOnly(AgentRPCStatsStop), false, "core", "", "obs.agent.host_01.rpc.stats.stop"},
	{"AgentRPCStatsWindow", hostOnly(AgentRPCStatsWindow), false, "core", "", "obs.agent.host_01.rpc.stats.window"},
	{"TelemetryStats", TelemetryStats, true, "core", KindStats, "obs.telemetry.stats.host_01." + cid},
	{"AgentHeartbeat", hostOnly(AgentHeartbeat), false, "core", KindHeartbeat, "obs.agent.host_01.heartbeat"},
	{"TelemetryLogs", TelemetryLogs, true, "jetstream", KindLogs, "obs.telemetry.logs.host_01." + cid},
	{"TelemetryEvents", hostOnly(TelemetryEvents), false, "jetstream", KindEvents, "obs.telemetry.events.host_01"},
	{"TelemetryStreamStatus", TelemetryStreamStatus, true, "jetstream", KindStreamStatus, "obs.telemetry.stream_status.host_01." + cid},
	{"ArchiveLogs", ArchiveLogs, true, "jetstream", "", "obs.archive.logs.host_01." + cid},
	{"ArchiveStateSubject", hostOnly(ArchiveStateSubject), false, "jetstream", "", "$KV.OBS_ARCHIVE_STATE.host_01"},
	{"ArchiveStateDirectGet", hostOnly(ArchiveStateDirectGet), false, "core", "", "$JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE.$KV.OBS_ARCHIVE_STATE.host_01"},
	{"MetricsStats", hostOnly(MetricsStats), false, "jetstream", "", "obs.metrics.stats.host_01"},
	{"MetricsStateSubject", hostOnly(MetricsStateSubject), false, "jetstream", "", "$KV.OBS_METRICS_STATE.host_01"},
}

const host = "host_01"

var cid = strings.Repeat("0123456789abcdef", 4) // Docker's full 64-hex container ID (D-18)

func hostOnly(f func(string) (string, error)) func(string, string) (string, error) {
	return func(hostID, _ string) (string, error) { return f(hostID) }
}

func TestConstructors(t *testing.T) {
	t.Run("builds_every_arch_6_1_subject", func(t *testing.T) {
		for _, s := range catalogue {
			if got, err := s.build(host, cid); got != s.want || err != nil {
				t.Errorf("%s(%q, %q) = %q, %v; want %q, nil", s.name, host, cid, got, err, s.want)
			}
		}
	})

	t.Run("rejects_invalid_ids_without_building", func(t *testing.T) {
		type input struct {
			hostID, containerID string
			want                error
		}
		const badHost, badContainer = "host.01", "c*"
		for _, s := range catalogue {
			rows := []input{{badHost, cid, ErrInvalidHostID}}
			if s.container {
				rows = append(rows,
					input{host, badContainer, ErrInvalidContainerID},
					input{badHost, badContainer, ErrInvalidHostID}, // the host is checked first
				)
			}
			for _, r := range rows {
				if got, err := s.build(r.hostID, r.containerID); got != "" || !errors.Is(err, r.want) {
					t.Errorf("%s(%q, %q) = %q, %v; want \"\" and an error wrapping %v",
						s.name, r.hostID, r.containerID, got, err, r.want)
				}
			}
		}
	})
}

// TestValidateIDs runs every row through both validators: one alphabet and one bound for
// both identities (spec D2), each rejection wrapping that validator's own sentinel.
func TestValidateIDs(t *testing.T) {
	validators := []struct {
		name     string
		validate func(string) error
		sentinel error
	}{
		{"ValidateHostID", ValidateHostID, ErrInvalidHostID},
		{"ValidateContainerID", ValidateContainerID, ErrInvalidContainerID},
	}
	cases := []struct {
		name   string
		ids    []string
		accept bool
	}{
		{"accepts_subject_safe_ids", []string{"host_01", "production-01", "A", cid, strings.Repeat("a", 64)}, true},
		{"rejects_empty", []string{""}, false},
		{"rejects_separator_and_wildcards", []string{".", "a.b", "*", "h*", ">", "h>"}, false},
		{"rejects_whitespace_control_and_other_bytes", []string{" ", "a b", "\t", "\r\n", "\x00", "\x7f", ":", "$", "/", "é"}, false},
		{"rejects_over_length", []string{strings.Repeat("a", 65)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, v := range validators {
				for _, id := range tc.ids {
					err := v.validate(id)
					if tc.accept && err != nil {
						t.Errorf("%s(%q) = %v, want nil", v.name, id, err)
					}
					if !tc.accept && !errors.Is(err, v.sentinel) {
						t.Errorf("%s(%q) = %v, want an error wrapping %v", v.name, id, err, v.sentinel)
					}
				}
			}
		})
	}
}

// TestWildcardsKeepTransportSplit guards invariant 6: a JetStream filter that captured a
// Core subject would silently make stats or heartbeats durable.
func TestWildcardsKeepTransportSplit(t *testing.T) {
	filters := []string{TelemetryLogsAll, TelemetryEventsAll, TelemetryStreamStatusAll, ArchiveLogsAll, ArchiveStateAll, MetricsStatsAll, MetricsStateAll}
	filterHits := make([]int, len(filters))
	for _, s := range catalogue {
		subject, err := s.build(host, cid)
		if err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
		if got, want := natsMatch(TelemetryStatsAll, subject), s.name == "TelemetryStats"; got != want {
			t.Errorf("natsMatch(TelemetryStatsAll, %s) = %v, want %v", subject, got, want)
		}
		if got, want := natsMatch(AgentHeartbeatAll, subject), s.name == "AgentHeartbeat"; got != want {
			t.Errorf("natsMatch(AgentHeartbeatAll, %s) = %v, want %v", subject, got, want)
		}
		hits := 0
		for i, filter := range filters {
			if natsMatch(filter, subject) {
				hits++
				filterHits[i]++
			}
		}
		if want := map[string]int{"core": 0, "jetstream": 1}[s.transport]; hits != want {
			t.Errorf("%s (%s) is matched by %d JetStream filters, want %d", subject, s.transport, hits, want)
		}
	}
	for i, filter := range filters {
		if filterHits[i] != 1 {
			t.Errorf("JetStream filter %s matches %d subjects, want exactly 1", filter, filterHits[i])
		}
	}
}

// natsMatch applies NATS token matching: `*` matches exactly one token, and a trailing `>`
// matches one or more tokens.
func natsMatch(pattern, subject string) bool {
	p, s := strings.Split(pattern, "."), strings.Split(subject, ".")
	for i, tok := range p {
		if tok == ">" {
			return len(s) > i
		}
		if i >= len(s) || (tok != "*" && tok != s[i]) {
			return false
		}
	}
	return len(p) == len(s)
}

// TestInboxPrefix pins the agent's reply-inbox prefix to two tokens, the second the host id,
// so the grant <prefix>.> names exactly one host (spec L1-M1-P01 D1, D8; invariant 7).
func TestInboxPrefix(t *testing.T) {
	if got, err := InboxPrefix(host); err != nil || !slices.Equal(strings.Split(got, "."), []string{"_INBOX_agent", host}) {
		t.Errorf("InboxPrefix(%q) = %q, %v; want _INBOX_agent.%s, nil", host, got, err, host)
	}
	for _, bad := range []string{"host.01", "*", ""} {
		if got, err := InboxPrefix(bad); got != "" || !errors.Is(err, ErrInvalidHostID) {
			t.Errorf("InboxPrefix(%q) = %q, %v; want \"\" and an error wrapping ErrInvalidHostID", bad, got, err)
		}
	}
}

// namedFuncs are the exported functions that are not subject constructors, with their
// signatures; namedTypes the only exported types (spec L1-M1-P01 D7).
var (
	namedFuncs = map[string]string{
		"ValidateHostID":      "(hostID string) (error)",
		"ValidateContainerID": "(containerID string) (error)",
		"InboxPrefix":         "(hostID string) (string, error)",
		"ParseTelemetry":      "(subject string) (Telemetry, error)",
		"ParseArchive":        "(subject string) (Telemetry, error)",
		"ParseMetrics":        "(subject string) (Telemetry, error)",
	}
	namedTypes = []string{"Kind", "Telemetry"}
)

// TestExportedSurfaceIsClosed guards invariants 3 and 4 at the API: no exported format
// string, method, unnamed type or free-token constructor through which a caller could write
// a subject.
func TestExportedSurfaceIsClosed(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var constructors []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				where := fset.Position(d.Pos())
				switch name := d.Name.Name; {
				case d.Recv != nil:
					t.Errorf("%s: exported method %s; the package's types carry no methods", where, name)
				case namedFuncs[name] != "":
					if sig := signature(d.Type, true); sig != namedFuncs[name] {
						t.Errorf("%s: %s%s, want %s", where, name, sig, namedFuncs[name])
					}
				default:
					constructors = append(constructors, name)
					sig := signature(d.Type, true)
					if sig != "(hostID string) (string, error)" && sig != "(hostID string, containerID string) (string, error)" {
						t.Errorf("%s: exported %s%s; a constructor takes only hostID[, containerID] and returns (string, error)",
							where, name, sig)
					}
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					closedSpec(t, fset, d.Tok, spec)
				}
			}
		}
	}

	var want []string
	for _, s := range catalogue {
		want = append(want, s.name)
	}
	sort.Strings(constructors)
	sort.Strings(want)
	if strings.Join(constructors, ",") != strings.Join(want, ",") {
		t.Errorf("exported constructors = %v\nwant the catalogue = %v", constructors, want)
	}
}

func closedSpec(t *testing.T, fset *token.FileSet, tok token.Token, spec ast.Spec) {
	t.Helper()
	switch s := spec.(type) {
	case *ast.TypeSpec:
		if s.Name.IsExported() && !slices.Contains(namedTypes, s.Name.Name) {
			t.Errorf("%s: exported type %s; subjects are plain strings, and only %v may be exported",
				fset.Position(s.Pos()), s.Name.Name, namedTypes)
		}
	case *ast.ValueSpec:
		for _, n := range s.Names {
			if !n.IsExported() {
				continue
			}
			if tok == token.VAR && !strings.HasPrefix(n.Name, "Err") {
				t.Errorf("%s: exported var %s; only Err* sentinels may be exported vars", fset.Position(n.Pos()), n.Name)
			}
			for _, v := range s.Values {
				ast.Inspect(v, func(node ast.Node) bool {
					if lit, ok := node.(*ast.BasicLit); ok && strings.ContainsAny(lit.Value, "%<{") {
						t.Errorf("%s: exported %s %s holds placeholder text %s", fset.Position(lit.Pos()), tok, n.Name, lit.Value)
					}
					return true
				})
			}
		}
	}
}

// signature renders a function type as "(params) (results)", with parameter names when
// withNames is set; any non-identifier type renders as "?".
func signature(ft *ast.FuncType, withNames bool) string {
	render := func(fields *ast.FieldList, names bool) string {
		var parts []string
		if fields == nil {
			return "()"
		}
		for _, f := range fields.List {
			typ := "?"
			if id, ok := f.Type.(*ast.Ident); ok {
				typ = id.Name
			}
			if len(f.Names) == 0 {
				parts = append(parts, typ)
			}
			for _, n := range f.Names {
				if names {
					parts = append(parts, n.Name+" "+typ)
				} else {
					parts = append(parts, typ)
				}
			}
		}
		return "(" + strings.Join(parts, ", ") + ")"
	}
	return render(ft.Params, withNames) + " " + render(ft.Results, false)
}
