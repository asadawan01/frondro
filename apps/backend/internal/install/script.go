// Package install is what an admin pastes on a server, and the script that those lines download and run
// (spec L2-M5-I09 §6.1, §6.6). Both are part of the backend, so the script always fits the listener's paths; the
// image and the unit it downloads are files that hostctl publishes (internal/installfiles).
package install

import (
	_ "embed"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"

	"github.com/asadawan01/frondro/internal/installfiles"
)

//go:embed install.sh
var scriptText string

// commandText is the one pinned list of the lines to paste. The dashboard mirrors this file, and the tests
// paste its lines.
//
//go:embed command.txt
var commandText string

// maxLineLen keeps every line to paste below 80 characters.
const maxLineLen = 79

// uses are the first words of command.txt's lines, in their order.
var uses = []string{"enroll", "rotate", "upgrade", "cleanup"}

var (
	pinForm     = regexp.MustCompile(`^sha256//[A-Za-z0-9+/]{43}=$`)
	sumForm     = regexp.MustCompile(`^[0-9a-f]{64}$`)
	placeholder = regexp.MustCompile(`@[A-Z0-9_]+@`)
)

// Values are what the listener fills into the script (D5).
type Values struct{ BaseURL, Pin, AgentVersion, ImageSHA256, UnitSHA256 string }

// check accepts closed forms only. Each value stands between single quotes in the script.
func (v Values) check() error {
	host, ok := strings.CutPrefix(v.BaseURL, "https://")
	addr, err := netip.ParseAddrPort(host)
	switch {
	case !ok || err != nil || !addr.Addr().Is4() || addr.Port() == 0 || addr.String() != host:
		return errors.New("install script: the address is not https://<IPv4>:<port>")
	case !pinForm.MatchString(v.Pin):
		return errors.New("install script: the pin is not sha256//<base64>")
	case !installfiles.ValidVersion(v.AgentVersion):
		return errors.New("install script: the agent's version has another form")
	case !sumForm.MatchString(v.ImageSHA256) || !sumForm.MatchString(v.UnitSHA256):
		return errors.New("install script: a checksum is not 64 hex digits")
	}
	return nil
}

// Script is install.sh with v filled in. It refuses a value that a shell could read as more than text.
func Script(v Values) ([]byte, error) {
	if err := v.check(); err != nil {
		return nil, err
	}
	text := strings.NewReplacer("@BASE@", v.BaseURL, "@PIN@", v.Pin, "@VERSION@", v.AgentVersion,
		"@IMAGE_SHA256@", v.ImageSHA256, "@UNIT_SHA256@", v.UnitSHA256).Replace(scriptText)
	if left := placeholder.FindString(text); left != "" {
		return nil, fmt.Errorf("install script: %s was not filled in", left)
	}
	return []byte(text), nil
}

// NotReady is a script that says why nothing can be installed, and exits 1. An error status would not do: the
// pasted curl drops the body of one.
func NotReady() []byte {
	return []byte("echo 'install: central has no install files yet. Run make up on central, then paste the command again.' >&2\nexit 1\n")
}

// Command is the block to paste for one use, with the placeholders filled in as strings.NewReplacer(repl...) does.
func Command(use string, repl ...string) (string, error) {
	lines, err := parseCommand(commandText)
	if err != nil {
		return "", err
	}
	if len(lines[use]) == 0 {
		return "", fmt.Errorf("install command: no use %q", use)
	}
	return strings.NewReplacer(repl...).Replace(strings.Join(lines[use], "\n") + "\n"), nil
}

// parseCommand reads "<use>: <line to paste>" for the four uses in their order. No line holds #, which an
// interactive zsh would not take as a comment, or is longer than maxLineLen. An error names the line.
func parseCommand(text string) (map[string][]string, error) {
	out := map[string][]string{}
	last := 0
	for i, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		use, body, ok := strings.Cut(line, ": ")
		rank := slices.Index(uses, use)
		switch {
		case !ok || rank < 0 || strings.TrimSpace(body) == "":
			return nil, fmt.Errorf("install command line %d: want enroll: , rotate: , upgrade: or cleanup: and a line to paste", i+1)
		case rank < last || rank > last+1 || rank > 0 && len(out[uses[rank-1]]) == 0:
			return nil, fmt.Errorf("install command line %d: %s: is out of order", i+1, use)
		case strings.ContainsAny(body, "#\r"):
			return nil, fmt.Errorf("install command line %d: a line to paste holds # or a carriage return", i+1)
		case len(body) > maxLineLen:
			return nil, fmt.Errorf("install command line %d: %d characters; at most %d", i+1, len(body), maxLineLen)
		}
		last = rank
		out[use] = append(out[use], body)
	}
	if len(out) != len(uses) {
		return nil, errors.New("install command: a use has no line")
	}
	return out, nil
}
