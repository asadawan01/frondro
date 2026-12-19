package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// The upgrade command lines are pinned to upgrade_steps.txt (spec L2-M4-I06 D11, D14): the first sh
// fence of a text holds exactly the central: lines, the second exactly the remote: lines, and the
// text holds the note.

// shBlocks is the commands of each sh fence in text, in order, joined and skipped as shellCommands does.
func shBlocks(text string) [][]string {
	var blocks [][]string
	var body []string
	inFence, inSh := false, false
	for _, raw := range strings.Split(strings.ReplaceAll(text, "\r", ""), "\n") {
		line := strings.TrimSpace(raw)
		if !strings.HasPrefix(line, "```") {
			if inSh {
				body = append(body, raw)
			}
			continue
		}
		if inFence {
			if inSh {
				var cmds []string
				for _, c := range shellCommands("```sh\n" + strings.Join(body, "\n") + "\n```") {
					cmds = append(cmds, strings.TrimSpace(c.text))
				}
				blocks = append(blocks, cmds)
			}
			inFence, inSh, body = false, false, nil
			continue
		}
		inFence, inSh = true, strings.TrimSpace(strings.TrimPrefix(line, "```")) == "sh"
	}
	return blocks
}

// runbookSection is doc from the `### <number> ` heading to the next ## or ### heading.
func runbookSection(doc, number string) string {
	lines := strings.Split(doc, "\n")
	start := slices.IndexFunc(lines, func(l string) bool { return strings.HasPrefix(l, "### "+number+" ") })
	if start < 0 {
		return ""
	}
	end := len(lines)
	for i := start + 1; i < len(lines); i++ {
		if strings.HasPrefix(lines[i], "## ") || strings.HasPrefix(lines[i], "### ") {
			end = i
			break
		}
	}
	return strings.Join(lines[start:end], "\n")
}

// upgradeStepsViolations is the D14 pin rule for one text: one finding per divergent fence and one
// for a missing note.
func upgradeStepsViolations(where, text string, s upgradeSteps) []string {
	var found []string
	blocks := shBlocks(text)
	for i, want := range [][]string{s.central, s.remote} {
		name := []string{"central", "remote"}[i]
		switch {
		case len(blocks) <= i:
			found = append(found, fmt.Sprintf("%s: no %s sh fence (sh fence %d); want %q", where, name, i+1, want))
		case !slices.Equal(blocks[i], want):
			found = append(found, fmt.Sprintf("%s: the %s sh fence holds %q; want exactly %q", where, name, blocks[i], want))
		}
	}
	if !strings.Contains(strings.Join(strings.Fields(text), " "), strings.Join(strings.Fields(s.note), " ")) {
		found = append(found, fmt.Sprintf("%s: lacks the note %q", where, s.note))
	}
	return found
}

// TestUpgradeStepsPinned (T10; AC1, AC6): runbook §9.2 and the pack README hold the pinned lines.
func TestUpgradeStepsPinned(t *testing.T) {
	doc, _ := runbookInputs(t)
	steps, err := parseUpgradeSteps(upgradeStepsText)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("runbook_9_2", func(t *testing.T) {
		for _, v := range upgradeStepsViolations("docs/operator-runbook.md §9.2", runbookSection(doc, "9.2"), steps.render("<host_id>", "host_03")) {
			t.Error(v)
		}
	})
	t.Run("pack_readme", func(t *testing.T) {
		for _, v := range upgradeStepsViolations("README-upgrade.md", string(packReadme("v0.1.0", steps)), steps.render("<version>", "v0.1.0")) {
			t.Error(v)
		}
	})
}

// TestUpgradeStepsCheckFires (T11; AC6) is the pin's one negative control: a changed remote command
// and a dropped note are each reported once, and the unaltered section reports nothing.
func TestUpgradeStepsCheckFires(t *testing.T) {
	doc, _ := runbookInputs(t)
	steps, err := parseUpgradeSteps(upgradeStepsText)
	if err != nil {
		t.Fatal(err)
	}
	pinned := steps.render("<host_id>", "host_03")
	section := runbookSection(doc, "9.2")
	if v := upgradeStepsViolations("§9.2", section, pinned); len(v) != 0 {
		t.Fatalf("the unaltered §9.2 reports %q", v)
	}
	planted := strings.Replace(strings.Replace(section, "--tail 20", "--tail 50", 1), "Upgrade the central host first", "Upgrade the central host", 1)
	got := upgradeStepsViolations("§9.2", planted, pinned)
	if len(got) != 2 || !strings.Contains(got[0], "the remote sh fence") || !strings.Contains(got[1], "lacks the note") {
		t.Errorf("violations %q; want one for the remote fence and one for the note", got)
	}
}
