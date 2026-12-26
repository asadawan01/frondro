package install

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
)

const (
	testPin  = "sha256//AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	testBase = "https://198.51.100.7:8443"
)

func testValues() Values {
	return Values{BaseURL: testBase, Pin: testPin, AgentVersion: "v0.2.0-3-gabc1234",
		ImageSHA256: strings.Repeat("a", 64), UnitSHA256: strings.Repeat("b", 64)}
}

// mustScript is the script for v.
func mustScript(t *testing.T, v Values) string {
	t.Helper()
	script, err := Script(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(script)
}

// TestCommandLines is T7: the one list of lines to paste, and the values that go into the script.
func TestCommandLines(t *testing.T) {
	lines, err := parseCommand(commandText)
	if err != nil {
		t.Fatal(err)
	}
	for use, want := range map[string]int{"enroll": 6, "rotate": 5, "upgrade": 4, "cleanup": 4} {
		if len(lines[use]) != want {
			t.Errorf("%s has %d lines, want %d", use, len(lines[use]), want)
		}
		// The longest legal values: an address of 21 characters, a token of 54, an id of 64.
		block, err := Command(use, "<token>", "obs_enroll_"+strings.Repeat("k", 43), "<pin>", testPin,
			"<url>", "https://255.255.255.255:65535", "<host_id>", strings.Repeat("h", 64), "<limit>", "876000h")
		if err != nil {
			t.Fatal(err)
		}
		if strings.ContainsAny(block, "<>#") {
			t.Errorf("%s: a placeholder or a comment is left:\n%s", use, block)
		}
		for _, line := range strings.Split(strings.TrimSuffix(block, "\n"), "\n") {
			if len(line) > 79 {
				t.Errorf("%s: %d characters: %s", use, len(line), line)
			}
		}
	}
	if strings.Contains(strings.Join(lines["upgrade"], "\n"), "T=") {
		t.Error("the upgrade lines mention the token")
	}
	planted := strings.Replace(commandText, "upgrade: P=<pin>", "upgrade: P="+strings.Repeat("p", 78), 1)
	if _, err := parseCommand(planted); err == nil || !strings.Contains(err.Error(), "80 characters") {
		t.Errorf("a planted line of 80 characters: %v", err)
	}

	script := mustScript(t, testValues())
	for _, want := range []string{"base='" + testBase + "'", "pin='" + testPin + "'", "version='v0.2.0-3-gabc1234'"} {
		if !strings.Contains(script, want) {
			t.Errorf("the script lacks %s", want)
		}
	}
	for name, change := range map[string]func(*Values){
		"address":        func(v *Values) { v.BaseURL += "'" },
		"address's host": func(v *Values) { v.BaseURL = "https://central.example:8443" },
		"pin":            func(v *Values) { v.Pin = "sha256//'" + v.Pin[9:] },
		"version":        func(v *Values) { v.AgentVersion = "v1'" },
		"image checksum": func(v *Values) { v.ImageSHA256 = "'" + v.ImageSHA256[1:] },
		"unit checksum":  func(v *Values) { v.UnitSHA256 = "" },
	} {
		v := testValues()
		change(&v)
		if _, err := Script(v); err == nil {
			t.Errorf("a bad %s was accepted", name)
		}
	}
}

// TestCutScript is T8: a download that ends anywhere runs nothing and fails, with the fallback of the pasted lines.
func TestCutScript(t *testing.T) {
	sh := shell(t)
	lines, err := parseCommand(commandText)
	if err != nil {
		t.Fatal(err)
	}
	last := lines["upgrade"][len(lines["upgrade"])-1]
	fallback := regexp.MustCompile(`\|\| echo "([^"]+)"; \}`).FindStringSubmatch(last)
	if fallback == nil {
		t.Fatalf("no fallback in %q", last)
	}

	bin, called := t.TempDir(), filepath.Join(t.TempDir(), "called")
	for _, tool := range []string{"docker", "curl", "mktemp"} {
		writeTool(t, bin, tool, `echo "`+tool+` $*" >>"$CALLED"; exit 1`)
	}
	prologue := "PATH='" + posixPath(t, sh, bin) + "':/usr/bin:/bin; CALLED='" + posixPath(t, sh, filepath.Dir(called)) +
		"/called'; export PATH CALLED; H=host-1 sh"

	script := mustScript(t, testValues())
	var cuts []int
	for n := range len(script) {
		if n < 60 || n >= len(script)-60 || (n-60)%97 == 0 {
			cuts = append(cuts, n)
		}
	}
	var wg sync.WaitGroup
	next := make(chan int)
	for range max(4, runtime.NumCPU()) {
		wg.Go(func() {
			for n := range next {
				cmd := exec.Command(sh, "-c", prologue) //nolint:gosec // G204: the cut script is what is tested
				cmd.Env = cleanEnv()
				cmd.Stdin = strings.NewReader(script[:n] + fallback[1] + "\n")
				if out, err := cmd.CombinedOutput(); err == nil {
					t.Errorf("cut at byte %d (…%q): exit 0\n%s", n, script[max(0, n-20):n], out)
				}
			}
		})
	}
	for _, n := range cuts {
		next <- n
	}
	close(next)
	wg.Wait()
	if calls, err := os.ReadFile(called); err == nil { //nolint:gosec // G304: a file of this test
		t.Errorf("a cut script ran:\n%s", calls)
	}

	// The control: the whole script does call a tool, so an empty record means something.
	cmd := exec.Command(sh, "-c", prologue) //nolint:gosec // G204: the script is what is tested
	cmd.Env = cleanEnv()
	cmd.Stdin = strings.NewReader(script)
	out, _ := cmd.CombinedOutput()
	if calls, err := os.ReadFile(called); err != nil || !bytes.Contains(calls, []byte("docker version")) { //nolint:gosec // G304: a file of this test
		t.Fatalf("the whole script called nothing: %v\n%s", err, out)
	}
}
