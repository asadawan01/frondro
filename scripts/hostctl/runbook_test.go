package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
)

// The runbook is held to hostctl's own help, read in process (spec L1-M3-X08 D2, §6.2, §6.3): each
// command in a sh fence must name a listed subcommand with known single-dash flags, values and
// operands as the synopsis has them, and each make target must be declared.

const hostctlInvocation = "go run ./scripts/hostctl"

// helpSpec is one subcommand as its -h output describes it.
type helpSpec struct {
	flags    map[string]bool // name -> takes a value (a type word follows it in PrintDefaults)
	operands int             // 1 if the -h "Usage:" line ends with <host_id>, else 0
}

var (
	helpFlagLine = regexp.MustCompile(`(?m)^  -([a-z][a-z0-9-]*)(?: (\S+))?$`)
	makePhony    = regexp.MustCompile(`(?m)^\.PHONY:[ \t]*(.+)$`)
	assignment   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*=`)
)

// runbookInputs reads the runbook and the Makefile's .PHONY targets before setup chdirs away (G6).
func runbookInputs(t *testing.T) (doc string, phony map[string]bool) {
	t.Helper()
	read := func(parts ...string) string {
		data, err := os.ReadFile(filepath.Join(append([]string{"..", ".."}, parts...)...)) //nolint:gosec // G304: fixed repository paths
		if err != nil {
			t.Fatalf("reading %s: %v", filepath.Join(parts...), err)
		}
		return string(data)
	}
	doc = read("docs", "operator-runbook.md")
	m := makePhony.FindStringSubmatch(read("Makefile"))
	if m == nil {
		t.Fatal("the Makefile has no .PHONY line")
	}
	phony = map[string]bool{}
	for _, target := range strings.Fields(m[1]) {
		phony[target] = true
	}
	return doc, phony
}

// loadHelp runs `help`, then `<sub> -h` for each subcommand it lists.
func loadHelp(t *testing.T) map[string]helpSpec {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := run([]string{"help"}, &out, &errOut); code != 0 {
		t.Fatalf("hostctl help: exit %d: %s", code, errOut.String())
	}
	_, list, ok := strings.Cut(out.String(), "Subcommands:\n")
	if !ok {
		t.Fatalf("hostctl help lists no Subcommands:\n%s", out.String())
	}
	list, _, _ = strings.Cut(list, "\n\n")
	help := map[string]helpSpec{}
	for _, row := range strings.Split(list, "\n") {
		fields := strings.Fields(row)
		if len(fields) == 0 {
			continue
		}
		var subOut, subErr bytes.Buffer
		if code := run([]string{fields[0], "-h"}, &subOut, &subErr); code != 0 {
			t.Fatalf("hostctl %s -h: exit %d: %s", fields[0], code, subErr.String())
		}
		text := subOut.String() + subErr.String()
		usage, _, _ := strings.Cut(text, "\n")
		spec := helpSpec{flags: map[string]bool{}}
		if strings.HasSuffix(strings.TrimSpace(usage), "<host_id>") {
			spec.operands = 1
		}
		for _, m := range helpFlagLine.FindAllStringSubmatch(text, -1) {
			spec.flags[m[1]] = m[2] != ""
		}
		help[fields[0]] = spec
	}
	if len(help) == 0 {
		t.Fatalf("parsed no subcommand from hostctl help:\n%s", out.String())
	}
	return help
}

// runbookViolations applies R-a to R-h to every command in doc's sh fences: "line N: <rule>: <detail>".
func runbookViolations(doc string, help map[string]helpSpec, phony map[string]bool) (violations []string, commands [][]string) {
	for _, cmd := range shellCommands(doc) {
		report := func(v string) { violations = append(violations, fmt.Sprintf("line %d: %s", cmd.line, v)) }
		tokens := shellFields(cmd.text)
		word := 0
		for word < len(tokens) && assignment.MatchString(tokens[word]) {
			word++
		}
		switch {
		case word == len(tokens):
		case tokens[word] == "hostctl":
			report("R-h: bare hostctl; write " + hostctlInvocation)
		case tokens[word] == "make":
			for _, tok := range tokens[word+1:] {
				key, value, isAssign := strings.Cut(tok, "=")
				switch {
				case !isAssign && !phony[tok]:
					report(fmt.Sprintf("R-f: make %s is not a .PHONY target", tok))
				case key == "BUNDLE_ARGS":
					bundle := help["bundle"]
					bundle.operands = 0
					for _, v := range argViolations(bundle, strings.Fields(value)) {
						report("R-g: BUNDLE_ARGS as bundle flags: " + v)
					}
				}
			}
		}
		at := strings.Index(cmd.text, hostctlInvocation)
		if at < 0 {
			continue
		}
		args := shellFields(cmd.text[at+len(hostctlInvocation):])
		if end := slices.IndexFunc(args, func(a string) bool { return slices.Contains([]string{"&&", "||", ";", "|"}, a) }); end >= 0 {
			args = args[:end]
		}
		commands = append(commands, args)
		if len(args) == 0 {
			report("R-a: no subcommand")
			continue
		}
		spec, listed := help[args[0]]
		if !listed {
			report(fmt.Sprintf("R-a: subcommand %q is not in hostctl help", args[0]))
			continue
		}
		for _, v := range argViolations(spec, args[1:]) {
			report(v)
		}
	}
	return violations, commands
}

// argViolations is R-b to R-e for one argument list, parsed as the flag package parses it.
func argViolations(spec helpSpec, args []string) []string {
	var found []string
	operands := 0
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			operands++
			continue
		}
		if operands > 0 {
			found = append(found, fmt.Sprintf("R-d: flag %s after the operand", arg))
			continue
		}
		name, _, inline := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		takesValue, known := spec.flags[name]
		switch {
		case !known:
			found = append(found, fmt.Sprintf("R-b: unknown flag %s", arg))
			continue
		case strings.HasPrefix(arg, "--"):
			found = append(found, fmt.Sprintf("R-b: %s is not single-dashed", arg))
		}
		if takesValue && !inline {
			if i+1 == len(args) {
				found = append(found, fmt.Sprintf("R-c: %s has no value", arg))
			}
			i++
		}
	}
	if operands != spec.operands {
		found = append(found, fmt.Sprintf("R-e: %d operands, the synopsis takes %d", operands, spec.operands))
	}
	return found
}

type shellCommand struct {
	line int // the 1-based line the command starts on
	text string
}

// shellCommands returns the commands in doc's sh fences: a trailing ` \` joins lines, and blank and
// # lines are skipped.
func shellCommands(doc string) []shellCommand {
	var cmds []shellCommand
	var pending *shellCommand
	inFence, inSh := false, false
	for n, raw := range strings.Split(doc, "\n") {
		line := strings.TrimSpace(raw)
		if strings.HasPrefix(line, "```") {
			if pending != nil {
				cmds, pending = append(cmds, *pending), nil
			}
			if inFence {
				inFence, inSh = false, false
			} else {
				inFence, inSh = true, strings.TrimSpace(strings.TrimPrefix(line, "```")) == "sh"
			}
			continue
		}
		if !inSh {
			continue
		}
		if pending == nil {
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			pending = &shellCommand{line: n + 1}
		}
		body, cont := strings.CutSuffix(line, `\`)
		pending.text += " " + body
		if !cont {
			cmds, pending = append(cmds, *pending), nil
		}
	}
	return cmds
}

// shellFields splits s on unquoted white space; single and double quotes group and are removed.
func shellFields(s string) []string {
	var fields []string
	var cur strings.Builder
	var quote rune
	inField := false
	for _, r := range s {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote != 0:
			cur.WriteRune(r)
		case r == '"' || r == '\'':
			quote, inField = r, true
		case unicode.IsSpace(r):
			if inField {
				fields, inField = append(fields, cur.String()), false
				cur.Reset()
			}
		default:
			cur.WriteRune(r)
			inField = true
		}
	}
	if inField {
		fields = append(fields, cur.String())
	}
	return fields
}

// TestRunbookMatchesHelp (C1–C3; AC1, AC2): the runbook's commands match hostctl's help, use every
// subcommand (rotate with and without -finish), and write no plaintext NATS URL (invariant 10).
func TestRunbookMatchesHelp(t *testing.T) {
	doc, phony := runbookInputs(t)
	setup(t)
	help := loadHelp(t)
	violations, commands := runbookViolations(doc, help, phony)

	t.Run("commands_match_help", func(t *testing.T) {
		if len(commands) == 0 {
			t.Fatal("parsed no hostctl command from the runbook's sh fences")
		}
		for _, v := range violations {
			t.Errorf("docs/operator-runbook.md %s", v)
		}
	})
	t.Run("covers_every_subcommand", func(t *testing.T) {
		used, finish := map[string]bool{}, map[bool]bool{}
		for _, c := range commands {
			if len(c) == 0 {
				continue
			}
			used[c[0]] = true
			if c[0] == "rotate" {
				finish[slices.ContainsFunc(c, func(a string) bool { return strings.HasPrefix(a, "-finish") })] = true
			}
		}
		for sub := range help {
			if !used[sub] {
				t.Errorf("no runbook command runs hostctl %s", sub)
			}
		}
		if !finish[false] || !finish[true] {
			t.Errorf("the runbook must run rotate both without and with -finish; got without=%v with=%v", finish[false], finish[true])
		}
	})
	t.Run("no_plaintext_nats", func(t *testing.T) {
		if i := strings.Index(strings.ToLower(doc), "nats://"); i >= 0 {
			t.Errorf("docs/operator-runbook.md line %d writes a plaintext NATS URL", strings.Count(doc[:i], "\n")+1)
		}
	})
}

// TestRunbookCheckFires (C4; AC2) is the checker's one negative control: one planted violation per
// rule R-a to R-h, each reported at its line, while a text fence and clean commands report nothing.
func TestRunbookCheckFires(t *testing.T) {
	setup(t)
	planted := strings.Join([]string{
		"```text",
		"hostctl check: 2 hosts, 0 inconsistencies",
		"```",
		"```sh",
		"# central host, repository root",
		"go run ./scripts/hostctl rotate -finish host_03",
		"go run ./scripts/hostctl bundle -docker-gid 999 \\",
		"  host_03",
		`make agent-bundle HOST=host_03 BUNDLE_ARGS="-docker-gid 999"`,
		"go run ./scripts/hostctl list",                                        // 10 R-a
		"go run ./scripts/hostctl check -verbose",                              // 11 R-b
		"go run ./scripts/hostctl check -env-file",                             // 12 R-c
		"go run ./scripts/hostctl add host_03 -exist-ok",                       // 13 R-d
		"go run ./scripts/hostctl remove",                                      // 14 R-e
		"make agent-bundel HOST=host_03",                                       // 15 R-f
		`make agent-bundle HOST=host_03 BUNDLE_ARGS="-docker-gid 999 host_03"`, // 16 R-g
		"hostctl check", // 17 R-h
		"```",
	}, "\n")
	violations, _ := runbookViolations(planted, loadHelp(t), map[string]bool{"agent-bundle": true})
	var got []string
	for _, v := range violations {
		parts := strings.SplitN(v, ": ", 3)
		got = append(got, strings.Join(parts[:min(2, len(parts))], ": "))
	}
	want := []string{
		"line 10: R-a", "line 11: R-b", "line 12: R-c", "line 13: R-d",
		"line 14: R-e", "line 15: R-f", "line 16: R-g", "line 17: R-h",
	}
	if !slices.Equal(got, want) {
		t.Errorf("violations:\n%s\nwant exactly the rules %q", strings.Join(violations, "\n"), want)
	}
}

// TestCleanupLinesPinned (spec L2-M5-X15 D21, T14): runbook §5 gives the clean-up of a removed host exactly as
// the dashboard shows it, from the one list both follow.
func TestCleanupLinesPinned(t *testing.T) {
	const list = "apps/backend/internal/install/command.txt"
	data, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(list)))
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, line := range strings.Split(string(data), "\n") {
		if text, ok := strings.CutPrefix(strings.TrimSuffix(line, "\r"), "cleanup: "); ok {
			want = append(want, text)
		}
	}
	if len(want) == 0 {
		t.Fatalf("%s has no cleanup line", list)
	}
	doc, _ := runbookInputs(t)
	_, section, _ := strings.Cut(doc, "\n## 5. ")
	section, _, _ = strings.Cut(section, "\n## ")
	_, fence, found := strings.Cut(section, "```sh\nH=")
	fence, _, _ = strings.Cut("H="+fence, "\n```")
	if got := strings.Split(fence, "\n"); !found || !slices.Equal(got, want) {
		t.Errorf("runbook §5's clean-up lines are\n%s\nwant those of %s:\n%s", fence, list, strings.Join(want, "\n"))
	}
}
