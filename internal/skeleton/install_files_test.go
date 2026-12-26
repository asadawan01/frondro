package skeleton

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/internal/installfiles"
)

// fakeImageDocker logs its calls, describes the image FAKE_IMAGE and saves its name as the image; with
// FAKE_SAVE_FAILS it leaves a partial file and fails, as docker save does when the engine goes away.
const fakeImageDocker = `#!/bin/sh
printf '%s\n' "$*" >> "$FAKE_LOG"
case "$1 $2" in
"image inspect") printf 'sha256:%064d linux/amd64 dev\r\n' "$FAKE_IMAGE" ;;
"save -o")
  if [ -n "${FAKE_SAVE_FAILS-}" ]; then printf part > "$3"; exit 1; fi
  printf 'image %s' "$FAKE_IMAGE" > "$3" ;;
*) exit 3 ;;
esac
`

// TestMakeInstallFiles (L2-M5-I09 T3): the recipe inspects, saves and publishes in that order, saves nothing for
// the same image, and a failed save leaves the previous set in use (AC2). It runs in a copy of the tree, with a
// built hostctl, so nothing runs in the repository root.
func TestMakeInstallFiles(t *testing.T) {
	requireTool(t, "make")
	requireTool(t, "sh")
	tmp := filepath.ToSlash(t.TempDir())
	if strings.Contains(tmp, " ") {
		t.Fatalf("temp dir %q holds a space, which the unquoted $(DOCKER) splits: set TMP to a path without one", tmp)
	}
	for _, dir := range []string{"tree/deploy/agent", "bin"} {
		if err := os.MkdirAll(filepath.Join(tmp, dir), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	unit := readRepoFile(t, "deploy/agent/docker-compose.yml")
	for name, text := range map[string]string{"tree/Makefile": readRepoFile(t, "Makefile"), "tree/deploy/agent/docker-compose.yml": unit,
		"tree/stack.env": "", "fake-docker": fakeImageDocker} {
		if err := os.WriteFile(filepath.Join(tmp, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	hostctl := tmp + "/bin/hostctl"
	if runtime.GOOS == "windows" {
		hostctl += ".exe"
	}
	if out, code := runCmd(t, repoRoot(t), []string{"GOPROXY=off"}, "go", "build", "-o", hostctl, "./scripts/hostctl"); code != 0 {
		t.Fatalf("building hostctl: %s", out)
	}
	dir := filepath.Join(tmp, "state", "install")
	runs := 0
	install := func(env ...string) (out string, code int, calls []string) {
		t.Helper()
		runs++
		logPath := filepath.ToSlash(filepath.Join(tmp, "docker-"+strconv.Itoa(runs)+".log"))
		env = append([]string{"HOSTCTL_STATE_DIR=" + tmp + "/state", "FAKE_LOG=" + logPath}, env...)
		out, code = runCmd(t, filepath.Join(tmp, "tree"), env, "make", "install-files", "STACK_ENV_FILE=stack.env", "DOCKER=sh "+tmp+"/fake-docker", "HOSTCTL="+hostctl)
		for _, line := range strings.Split(strings.TrimSpace(string(readBytes(t, logPath))), "\n") {
			calls = append(calls, strings.Join(strings.Fields(line)[:2], " "))
		}
		return out, code, calls
	}

	out, code, calls := install("FAKE_IMAGE=1")
	set, err := installfiles.Load(dir)
	if code != 0 || !slices.Equal(calls, []string{"image inspect", "save -o"}) || err != nil || set.AgentVersion != "dev" || !strings.Contains(out, "install files written (agent dev") {
		t.Fatalf("the first run: exit %d, docker calls %q, set %+v (%v)\n%s", code, calls, set, err, out)
	}
	if !bytes.Equal(readBytes(t, filepath.Join(dir, set.ImageName())), []byte("image 1")) || string(readBytes(t, filepath.Join(dir, set.UnitName()))) != unit {
		t.Error("the set does not hold the saved image and the unit")
	}
	if out, code, calls := install("FAKE_IMAGE=1"); code != 0 || !slices.Equal(calls, []string{"image inspect"}) || !strings.Contains(out, "install files kept") {
		t.Errorf("the same image again: exit %d, docker calls %q; want no save\n%s", code, calls, out)
	}
	if out, code, _ := install("FAKE_IMAGE=2", "FAKE_SAVE_FAILS=1"); code == 0 || !strings.Contains(out, "docker save failed") {
		t.Errorf("a failed save: exit %d; want a failure that names it\n%s", code, out)
	}
	if after, err := installfiles.Load(dir); err != nil || after != set {
		t.Errorf("after a failed save the set is %+v (%v); want the previous one", after, err)
	}
	if out, code, _ := install("FAKE_IMAGE=2"); code != 0 {
		t.Errorf("the next run: exit %d\n%s", code, out)
	}
	if names := dirNames(t, dir); len(names) != 3 {
		t.Errorf("install/ holds %q; want one set", names)
	}
}

// TestMakeUpFitsOneArgument (AC2): make hands the whole up recipe to sh as one argument, which Windows cuts at a
// little over 8 KB, and up then dies on a syntax error. The recipe is expanded for a long env-file path and
// measured, never run: it sits in a variable of a temp copy, whose only goal does nothing.
func TestMakeUpFitsOneArgument(t *testing.T) {
	const pathLen, limit = 200, 7500 // the measured text lacks the line breaks, about 200 bytes
	makefile := strings.ReplaceAll(readRepoFile(t, "Makefile"), "\r", "")
	up := regexp.MustCompile(`(?m)^up:.*\n((?:\t.*\n)+)`).FindStringSubmatch(makefile)
	if up == nil {
		t.Fatal("the Makefile has no up recipe: fix this parser, do not delete the check")
	}
	copied := makefile + "\ndefine measured\n" + up[1] + "endef\n$(info <<<$(measured)>>>)\nmeasure:\n\t@:\n"
	tmp := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmp, "Makefile"), []byte(copied), 0o600); err != nil {
		t.Fatal(err)
	}
	envFile := "C:/" + strings.Repeat("x", pathLen-len("C:/"))
	out, code := runCmd(t, tmp, nil, "make", "measure", "STACK_ENV_FILE="+envFile)
	_, text, opened := strings.Cut(out, "<<<")
	text, _, closed := strings.Cut(text, ">>>")
	if code != 0 || !opened || !closed || !strings.Contains(text, envFile) || !strings.Contains(text, "install-files") {
		t.Fatalf("expanding the up recipe: exit %d\n%s", code, out)
	}
	if len(text) > limit {
		t.Errorf("the up recipe is %d bytes with an env-file path of %d; want at most %d: read a repeated value into a shell variable", len(text), pathLen, limit)
	}
}
