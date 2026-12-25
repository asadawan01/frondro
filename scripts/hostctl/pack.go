package main

import (
	"bytes"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/asadawan01/frondro/internal/identitystate"
)

const packSummary = "write <state>/upgrade/<version>/: the agent unit and README-upgrade.md of the upgrade pack every host shares (`make agent-upgrade-pack` adds the image)"

// The upgrade pack (spec L2-M4-I06 §6.1): one flat directory per version under <state>/upgrade/,
// holding no host's settings and no credential, so one pack upgrades every remote host (D5, D9).
// bundleUnitName and agentUnitPath are bundle.go's.
const (
	upgradeDirName = "upgrade"
	packReadmeName = "README-upgrade.md"
	packImageName  = "agent-image.tar" // written by make agent-upgrade-pack, never by hostctl
	maxCommandLen  = 79                // §9's paste-safe rule: one command per line under 80 characters (D14)
)

// upgradeStepsText is the one pinned list of upgrade command lines (D11): the pack README, runbook
// §9.2 and the web panel are each held to it by a test.
//
//go:embed upgrade_steps.txt
var upgradeStepsText string

// packVersionPattern repeats D-371's version rule, because the version becomes a path element (D18).
var packVersionPattern = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._+-]*$`)

// upgradeSteps is upgrade_steps.txt parsed (§6.3).
type upgradeSteps struct {
	central, remote []string // commands as written, placeholders intact
	note            string
}

// parseUpgradeSteps applies §6.3's rules: central:, then remote:, then one note:, each with text; no
// command holds # or runs past maxCommandLen. An error names the 1-based line.
func parseUpgradeSteps(text string) (upgradeSteps, error) {
	var s upgradeSteps
	lines := strings.Split(strings.ReplaceAll(text, "\r", ""), "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	rank := map[string]int{"central": 0, "remote": 1, "note": 2}
	last := 0
	for i, line := range lines {
		fail := func(format string, args ...any) (upgradeSteps, error) {
			return upgradeSteps{}, fmt.Errorf("upgrade steps line %d: "+format, append([]any{i + 1}, args...)...)
		}
		kind, body, ok := strings.Cut(line, ": ")
		r, known := rank[kind]
		switch {
		case !ok || !known || strings.TrimSpace(body) == "":
			return fail("want central: , remote: or note: followed by text, got %q", line)
		case r < last || (r == 2 && s.note != ""):
			return fail("%s: is out of order: central: lines, then remote: lines, then one note:", kind)
		case r < 2 && strings.Contains(body, "#"):
			return fail("a command holds #, which a paste would read as a comment")
		case r < 2 && len(body) > maxCommandLen:
			return fail("the command is %d characters; at most %d", len(body), maxCommandLen)
		}
		last = r
		switch kind {
		case "central":
			s.central = append(s.central, body)
		case "remote":
			if len(s.central) == 0 {
				return fail("remote: before any central: line")
			}
			s.remote = append(s.remote, body)
		default:
			if len(s.remote) == 0 {
				return fail("note: before any remote: line")
			}
			s.note = body
		}
	}
	if s.note == "" {
		return upgradeSteps{}, errors.New("upgrade steps: want central: lines, remote: lines and one note: line")
	}
	return s, nil
}

// render substitutes the placeholders (D13) as strings.NewReplacer(repl...) does, in every command
// and the note.
func (s upgradeSteps) render(repl ...string) upgradeSteps {
	r := strings.NewReplacer(repl...)
	each := func(in []string) []string {
		out := make([]string, len(in))
		for i, c := range in {
			out[i] = r.Replace(c)
		}
		return out
	}
	return upgradeSteps{central: each(s.central), remote: each(s.remote), note: r.Replace(s.note)}
}

// packReadme is §6.4: the files, the note and the two pinned fences, with <version> filled. It names
// no host, URL, subject or planning label, because every host receives the same pack (D10).
func packReadme(version string, steps upgradeSteps) []byte {
	steps = steps.render("<version>", version)
	lines := []string{
		"# Agent upgrade pack " + version,
		"",
		fmt.Sprintf("This directory upgrades the agent on any host to version `%s`. It holds no host's settings and no", version),
		"credential, so the same pack serves every host. Copying it into a host's bundle directory replaces only the",
		"three files below: the host keeps its `agent.env`, its `.creds`, `ca.crt` and `README.md`.",
		"",
		"| File | What it is |",
		"|---|---|",
		fmt.Sprintf("| `%s` | the agent image, stamped `%s` (`docker save`); it runs only on the platform `make agent-upgrade-pack` printed |", packImageName, version),
		fmt.Sprintf("| `%s` | the agent unit, the same file every bundle holds |", bundleUnitName),
		fmt.Sprintf("| `%s` | this file |", packReadmeName),
		"",
		steps.note,
		"",
		"## On the central host, from the repository root",
		"",
		"Build the pack, then copy it into the host's bundle directory. `<state>` is the state directory (default",
		"`.hostctl`), `<remote>` is the host as `user@host`, and `<host_id>` is the host's id, which names its bundle directory.",
		"",
		"```sh",
	}
	lines = append(lines, steps.central...)
	lines = append(lines, "```", "", "## On the remote host, in `~/<host_id>`", "", "```sh")
	lines = append(lines, steps.remote...)
	lines = append(lines, "```", "",
		fmt.Sprintf("The log shows `nats connected`. Reload the host's page in the dashboard to confirm its version badge has cleared: the host then reports version `%s`.", version),
		"")
	return []byte(strings.Join(lines, "\n"))
}

// runPack is `hostctl pack -version V` (spec §6.1): every input is checked (exit 2), then the
// embedded steps and an existing pack directory (exit 1), before anything is created. It reads no
// PKI, operator, registry or creds file and connects to nothing; the image is make's (D2, D16).
func runPack(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl pack", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env, for "+stateDirEnv+" only (empty: none)")
	unitPath := flags.String("unit", agentUnitPath, "the remote agent unit, copied byte for byte (never written)")
	version := flags.String("version", "", "the version that names the pack: make version's string, as make agent-upgrade-pack passes it")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl pack [-env-file F] [-unit FILE] -version V\n\n%s, in %s.\n\n", packSummary, stateDirEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl pack: %v\n", err)
		return code
	}
	if flags.NArg() != 0 {
		return fail(2, fmt.Errorf("takes no operand, got %q: one pack serves every host", flags.Args()))
	}
	v := *version
	switch {
	case v == "":
		return fail(2, errors.New("-version is required: make agent-upgrade-pack passes make version's string"))
	case len(v) > 64 || !packVersionPattern.MatchString(v):
		return fail(2, fmt.Errorf("-version %q: want letters, digits, . _ + -, at most 64 bytes, starting with a letter or digit", v))
	case v == "dev":
		return fail(2, errors.New("version dev names no build: run make agent-upgrade-pack from a git clone with its tags (operator runbook §12.1)"))
	}
	unit, err := os.ReadFile(*unitPath)
	if err == nil && len(bytes.TrimSpace(unit)) == 0 {
		err = fmt.Errorf("%s is empty", *unitPath)
	}
	if err != nil {
		return fail(2, fmt.Errorf("-unit: %w", err))
	}
	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	state, err := resolveStateDir(env)
	if err != nil {
		return fail(2, err)
	}

	// Every input is valid; nothing was created before this point.
	steps, err := parseUpgradeSteps(upgradeStepsText)
	if err != nil {
		return fail(1, err)
	}
	dir := filepath.Join(state, upgradeDirName, v)
	if err := checkPackDir(dir); err != nil {
		return fail(1, err)
	}
	out := &audit{w: stdout, sub: "pack"}
	out.line("state directory %s", state)
	out.line("pack directory %s", dir)
	for _, d := range []string{state, filepath.Dir(dir), dir} {
		if err := identitystate.EnsureDir(d); err != nil {
			return fail(1, err)
		}
	}
	for _, f := range []struct {
		name string
		data []byte
	}{{bundleUnitName, unit}, {packReadmeName, packReadme(v, steps)}} {
		if err := identitystate.WriteAtomic(dir, f.name, f.data, identitystate.PublicMode); err != nil {
			return fail(1, err)
		}
		out.line("%s written", f.name)
	}
	if strings.HasSuffix(v, "-dirty") {
		out.line("notice: version %s was built from uncommitted changes (-dirty): every host upgraded from this pack reports %s, which matches only a central stack built from the same tree", v, v)
	}
	out.line("pack %s written; make agent-upgrade-pack adds %s", v, packImageName)
	if err := out.failed(); err != nil {
		return fail(1, err)
	}
	return 0
}

// checkPackDir refuses a pack directory holding anything but the three pack files, each a regular
// file: hostctl never deletes what it did not write, so "exactly three files" holds after a run (D5).
func checkPackDir(dir string) error {
	info, err := os.Lstat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("reading %s: %w", dir, err)
	case !info.IsDir():
		return fmt.Errorf("%s is not a directory: remove it, then run again", dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("reading %s: %w", dir, err)
	}
	for _, e := range entries {
		if !slices.Contains([]string{bundleUnitName, packReadmeName, packImageName}, e.Name()) || !e.Type().IsRegular() {
			return fmt.Errorf("%s holds %s, which no pack holds: remove it, then run again", dir, e.Name())
		}
	}
	return nil
}
