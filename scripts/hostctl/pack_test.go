package main

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// planningLabel is a phase, task or decision ID: the pack README, handed to every host, carries none (D10).
var planningLabel = regexp.MustCompile(`\bL[0-9]\b|\b(?:MVP|L[0-9])-M[0-9]+-[A-Z][0-9]{2}\b|\bD-[0-9]{2,3}\b`)

func packArgs(rest ...string) []string {
	return append([]string{"pack", "-env-file=", "-unit=" + agentUnitFile}, rest...)
}

// TestPackWritesHostIndependentPack (T1): beside a real bundle, pack writes exactly the unit (byte
// for byte) and README-upgrade.md under upgrade/<version>/ and touches nothing else; the README
// holds the pinned lines and no host id, URL, subject or planning label (AC1, AC2; invariants 1, 2, 10).
func TestPackWritesHostIndependentPack(t *testing.T) {
	_, state, envFile := bundleHost(t)
	mustRun(t, bundleArgs(envFile, "host_03")...)
	outside := func() map[string]string {
		snap := snapshot(t, state)
		maps.DeleteFunc(snap, func(path, _ string) bool { return strings.HasPrefix(path, "upgrade/") })
		return snap
	}
	before := outside()

	out := mustRun(t, packArgs("-version", "v0.0.0-test")...)
	if !maps.Equal(before, outside()) {
		t.Error("pack changed the state directory outside upgrade/")
	}
	if names := listNames(t, filepath.Join(state, "upgrade")); !slices.Equal(names, []string{"v0.0.0-test"}) {
		t.Errorf("upgrade/ holds %q; want only v0.0.0-test", names)
	}
	dir := filepath.Join(state, "upgrade", "v0.0.0-test")
	if names := listNames(t, dir); !slices.Equal(names, []string{"README-upgrade.md", "docker-compose.yml"}) {
		t.Errorf("the pack holds %q; want exactly README-upgrade.md and docker-compose.yml", names)
	}
	if !bytes.Equal(readFile(t, filepath.Join(dir, "docker-compose.yml")), readFile(t, agentUnitFile)) {
		t.Error("the pack's docker-compose.yml is not a byte copy of deploy/agent/docker-compose.yml")
	}
	readme := string(readFile(t, filepath.Join(dir, "README-upgrade.md")))
	steps, err := parseUpgradeSteps(upgradeStepsText)
	if err != nil {
		t.Fatal(err)
	}
	rendered := steps.render("<version>", "v0.0.0-test")
	readmeLines := strings.Split(readme, "\n")
	for _, line := range append(slices.Clone(rendered.central), rendered.remote...) {
		if !slices.Contains(readmeLines, line) {
			t.Errorf("README-upgrade.md lacks the line %q", line)
		}
	}
	if !strings.Contains(readme, "v0.0.0-test") {
		t.Error("README-upgrade.md does not name its version")
	}
	// W21-G1 (D-375): the badge is confirmed after a reload, never promised within a heartbeat.
	if !strings.Contains(readme, "Reload the host's page") || strings.Contains(readme, "Within one heartbeat") {
		t.Error("README-upgrade.md must say to reload the host's page to confirm, and never \"Within one heartbeat\"")
	}
	for _, banned := range []string{"host_03", "://", "obs" + "."} { // assembled, so no-subject-literals passes it
		if strings.Contains(readme, banned) {
			t.Errorf("README-upgrade.md holds %q; the pack names no host, URL or subject", banned)
		}
	}
	if m := planningLabel.FindString(readme); m != "" {
		t.Errorf("README-upgrade.md holds the planning label %q", m)
	}
	_, printed, _ := strings.Cut(out, "hostctl pack: pack directory ") // make agent-upgrade-pack parses this line (D2)
	printed, _, _ = strings.Cut(printed, "\n")
	if a, errA := os.Stat(printed); errA != nil || !os.SameFile(a, statDir(t, dir)) {
		t.Errorf("stdout's pack directory line names %q (err %v); want %s", printed, errA, dir)
	}
}

// TestPackRefuses (T2-T6): a refusal changes nothing on disk, and each names its cause (AC2-AC4;
// D5, D7, D18).
func TestPackRefuses(t *testing.T) {
	for _, row := range []struct {
		name    string
		foreign bool
		args    []string
		code    int
		inErr   []string
	}{
		{"missing_version", false, packArgs(), 2, []string{"-version is required"}},
		{"path_like_version", false, packArgs("-version", "../escape"), 2, []string{`"../escape"`}},
		{"dev", false, packArgs("-version", "dev"), 2, []string{"version dev names no build", "§12.1"}},
		{"host_operand", false, packArgs("-version", "v1", "host_03"), 2, []string{"no operand"}},
		{"foreign_entry", true, packArgs("-version", "v1"), 1, []string{"holds agent.env, which no pack holds"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			root := setup(t)
			if row.foreign {
				dir := filepath.Join(root, ".hostctl", "upgrade", "v1")
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "agent.env"), []byte("HOST_ID=host_03\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			before := snapshot(t, root)
			code, out, errOut := runTool(t, row.args...)
			if code != row.code || out != "" {
				t.Errorf("exit %d, stdout %q; want exit %d and no stdout", code, out, row.code)
			}
			for _, s := range row.inErr {
				if !strings.Contains(errOut, s) {
					t.Errorf("stderr %q lacks %q", errOut, s)
				}
			}
			if !maps.Equal(before, snapshot(t, root)) {
				t.Error("a refused pack changed the disk")
			}
		})
	}
}

// TestPackVersions (T7-T9): a -dirty version is a notice, never a refusal; a re-run keeps the image
// make saved; a second version sits beside the first (AC3, AC4; D5, D6).
func TestPackVersions(t *testing.T) {
	t.Run("dirty_notice", func(t *testing.T) {
		setup(t)
		dirty := "v0.1.0-3-gabc1234-dirty"
		out := mustRun(t, packArgs("-version", dirty)...)
		var notices []string
		for _, line := range strings.Split(out, "\n") {
			if strings.HasPrefix(line, "hostctl pack: notice:") {
				notices = append(notices, line)
			}
		}
		if len(notices) != 1 || !strings.Contains(notices[0], "version "+dirty+" ") || !strings.Contains(notices[0], "(-dirty)") {
			t.Errorf("notice lines %q; want exactly one naming %s and -dirty", notices, dirty)
		}
		if clean := mustRun(t, packArgs("-version", "v0.1.0")...); strings.Contains(clean, "notice:") {
			t.Errorf("a clean version printed a notice\n%s", clean)
		}
	})
	t.Run("rerun_keeps_image", func(t *testing.T) {
		root := setup(t)
		dir := filepath.Join(root, ".hostctl", "upgrade", "v1")
		mustRun(t, packArgs("-version", "v1")...)
		image := []byte("saved image bytes")
		if err := os.WriteFile(filepath.Join(dir, "agent-image.tar"), image, 0o644); err != nil { //nolint:gosec // G306: the pack's files are 0644 (D17)
			t.Fatal(err)
		}
		mustRun(t, packArgs("-version", "v1")...)
		if !bytes.Equal(readFile(t, filepath.Join(dir, "agent-image.tar")), image) {
			t.Error("a re-run changed agent-image.tar; hostctl never touches it")
		}
		if names := listNames(t, dir); !slices.Equal(names, []string{"README-upgrade.md", "agent-image.tar", "docker-compose.yml"}) {
			t.Errorf("after a re-run the pack holds %q; want the three pack files", names)
		}
	})
	t.Run("second_version_beside_first", func(t *testing.T) {
		root := setup(t)
		upgrade := filepath.Join(root, ".hostctl", "upgrade")
		mustRun(t, packArgs("-version", "v1")...)
		first := snapshot(t, filepath.Join(upgrade, "v1"))
		mustRun(t, packArgs("-version", "v2")...)
		if names := listNames(t, upgrade); !slices.Equal(names, []string{"v1", "v2"}) {
			t.Errorf("upgrade/ holds %q; want v1 and v2", names)
		}
		if !maps.Equal(first, snapshot(t, filepath.Join(upgrade, "v1"))) {
			t.Error("packing v2 changed v1's directory")
		}
	})
}
