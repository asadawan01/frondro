// Command check-agent-grants is the agent-grants-host-scoped standing gate (L1_DESIGN.md §7
// item 11; §2 invariant 7): an agent identity's grants name its own host only, and no plain
// user holds a grant that reaches every subject, the JetStream API or the system account.
//
// Usage: go run ./scripts/check-agent-grants [ROOT]    (ROOT defaults to .; run via `make gates`)
//
// It loads ROOT/deploy/nats/permissions.json with internal/natsgrants (spec L1-M1-P02 §6.3):
//   - Rule A, host-scope: the agent template rendered for host_01 and host_02. Every grant must
//     be a packages/subjects constructor output for that host with its last k tokens replaced
//     by ">" (k = 0 up to, never including, the host token), or InboxPrefix(host)+".>". The
//     constructor list is explicit, so a grant for an unlisted constructor is a finding (D9).
//   - Rule B1, broad-wildcard: no users grant whose first token is * or >.
//   - Rule B2, jetstream-api-wildcard: no users grant under $JS.API, $JS.* or $JS.> that holds
//     a wildcard token. $JS.ACK.<stream>.<durable>.> is not under the API.
//   - Rule B3, system-account: no users grant under $SYS.
//
// Findings name the JSON path, not a line (D16). Exit 0 = clean, 1 = findings (one per line on
// stdout), 2 = usage, load, render or constructor error.
package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/packages/subjects"
)

// gateHosts are the host ids the template is rendered for; two, so a literal host fails.
var gateHosts = []string{"host_01", "host_02"}

// cid is any valid container id: a grant naming one container is still host-scoped.
var cid = strings.Repeat("0123456789abcdef", 4)

func hostOnly(f func(string) (string, error)) func(string, string) (string, error) {
	return func(hostID, _ string) (string, error) { return f(hostID) }
}

// constructors is every per-host constructor an agent grant may name; ArchiveStateSubject and
// MetricsStateSubject are excluded: only the archiver and the metrics-writer write state (spec
// L1-M8-I11 D10, L2-M1-P01 D11).
var constructors = []struct {
	name  string
	build func(hostID, containerID string) (string, error)
}{
	{"TelemetryLogs", subjects.TelemetryLogs},
	{"TelemetryStats", subjects.TelemetryStats},
	{"TelemetryStreamStatus", subjects.TelemetryStreamStatus},
	{"TelemetryEvents", hostOnly(subjects.TelemetryEvents)},
	{"AgentHeartbeat", hostOnly(subjects.AgentHeartbeat)},
	{"AgentRPCHostInfo", hostOnly(subjects.AgentRPCHostInfo)},
	{"AgentRPCContainersList", hostOnly(subjects.AgentRPCContainersList)},
	{"AgentRPCContainerGet", hostOnly(subjects.AgentRPCContainerGet)},
	{"AgentRPCLogsStart", hostOnly(subjects.AgentRPCLogsStart)},
	{"AgentRPCLogsRenew", hostOnly(subjects.AgentRPCLogsRenew)},
	{"AgentRPCLogsStop", hostOnly(subjects.AgentRPCLogsStop)},
	{"AgentRPCLogsTail", hostOnly(subjects.AgentRPCLogsTail)},
	{"AgentRPCStatsStart", hostOnly(subjects.AgentRPCStatsStart)},
	{"AgentRPCStatsRenew", hostOnly(subjects.AgentRPCStatsRenew)},
	{"AgentRPCStatsStop", hostOnly(subjects.AgentRPCStatsStop)},
	{"AgentRPCStatsWindow", hostOnly(subjects.AgentRPCStatsWindow)},
	{"ArchiveLogs", subjects.ArchiveLogs},
	{"ArchiveStateDirectGet", hostOnly(subjects.ArchiveStateDirectGet)},
	{"MetricsStats", hostOnly(subjects.MetricsStats)},
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "usage: check-agent-grants [ROOT]")
		return 2
	}
	root := "."
	if len(args) == 1 {
		root = args[0]
	}
	f, err := natsgrants.Load(filepath.Join(root, filepath.FromSlash(natsgrants.Path)))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-agent-grants: %v\n", err)
		return 2
	}

	var findings []string
	for _, h := range gateHosts {
		allowed, err := allowedFor(h)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "check-agent-grants: %v\n", err)
			return 2
		}
		g, err := f.RenderAgent(h)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "check-agent-grants: %v\n", err)
			return 2
		}
		for _, l := range []struct {
			name   string
			grants []string
		}{{"publish", g.Publish}, {"subscribe", g.Subscribe}} {
			for i, grant := range l.grants {
				if !allowed[grant] {
					findings = append(findings, fmt.Sprintf("%s: agent_template.%s[%d] %q rendered for %s: host-scope: "+
						"not a packages/subjects constructor output for %s", natsgrants.Path, l.name, i, grant, h, h))
				}
			}
		}
	}
	for _, name := range f.UserNames() {
		u := f.Users[name]
		for _, l := range []struct {
			name   string
			grants []string
		}{{"publish", u.Publish}, {"subscribe", u.Subscribe}} {
			for i, grant := range l.grants {
				if rule, why := broadRule(grant); rule != "" {
					findings = append(findings, fmt.Sprintf("%s: users.%s.%s[%d] %q: %s: %s",
						natsgrants.Path, name, l.name, i, grant, rule, why))
				}
			}
		}
	}

	for _, line := range findings {
		_, _ = fmt.Fprintln(stdout, line)
	}
	if len(findings) > 0 {
		_, _ = fmt.Fprintf(stderr, "check-agent-grants: %d finding(s): grants stay host-scoped and narrow (invariant 7)\n", len(findings))
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "check-agent-grants: clean")
	return 0
}

// allowedFor is Rule A's set for host h: each constructor's subject for h, and that subject with
// its last k tokens folded into ">" while the host token survives, plus the agent inbox grant.
func allowedFor(h string) (map[string]bool, error) {
	set := map[string]bool{}
	for _, c := range constructors {
		s, err := c.build(h, cid)
		if err != nil {
			return nil, fmt.Errorf("%s(%q): %w", c.name, h, err)
		}
		tokens := strings.Split(s, ".")
		hostIndex := slices.Index(tokens, h)
		if hostIndex < 0 {
			return nil, fmt.Errorf("%s(%q) = %q has no host token", c.name, h, s)
		}
		set[s] = true
		for k := 1; k <= len(tokens)-1-hostIndex; k++ {
			set[strings.Join(tokens[:len(tokens)-k], ".")+".>"] = true
		}
	}
	inbox, err := subjects.InboxPrefix(h)
	if err != nil {
		return nil, fmt.Errorf("InboxPrefix(%q): %w", h, err)
	}
	set[inbox+".>"] = true
	return set, nil
}

// broadRule applies Rules B1–B3 to one plain-user grant; "" means none fires.
func broadRule(grant string) (rule, why string) {
	t := strings.Split(grant, ".")
	wildcard := slices.ContainsFunc(t, func(tok string) bool { return tok == "*" || tok == ">" })
	switch {
	case t[0] == "*" || t[0] == ">":
		return "broad-wildcard", "the first token is a wildcard, so it reaches every subject"
	case t[0] == "$JS" && len(t) > 1 && (t[1] == "API" || t[1] == "*" || t[1] == ">") && wildcard:
		return "jetstream-api-wildcard", "a wildcard over the JetStream API; grant exact API subjects"
	case t[0] == "$SYS":
		return "system-account", "a system-account subject"
	}
	return "", ""
}
