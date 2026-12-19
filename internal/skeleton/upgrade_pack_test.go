package skeleton

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// L2-M4-I06 T12-T14: `make agent-upgrade-pack` against a fake Docker CLI (D21), so the whole recipe runs without a
// daemon: hostctl pack, one stamped compose build, the label guard (D4) and the save, then an install over a bundle.

// fakeDocker logs STACK_VERSION and its arguments, answers image inspect with FAKE_DOCKER_LABEL and writes fixed
// bytes for save -o.
const fakeDocker = `#!/bin/sh
printf '%s|%s\n' "${STACK_VERSION-}" "$*" >> "$FAKE_DOCKER_LOG"
case "$1" in
compose) exit 0 ;;
image) printf 'linux/amd64 %s\n' "$FAKE_DOCKER_LABEL" ;;
save) printf 'fake agent image' > "$3" ;;
*) exit 3 ;;
esac
`

// runUpgradePack runs the target with env added; it returns the output, exit code, state directory and docker log.
func runUpgradePack(t *testing.T, env ...string) (out string, code int, state string, log []string) {
	t.Helper()
	requireTool(t, "make")
	requireTool(t, "sh")
	tmp := filepath.ToSlash(t.TempDir())
	if strings.Contains(tmp, " ") {
		t.Fatalf("temp dir %q holds a space, which the unquoted $(DOCKER) splits: set TMP to a path without one", tmp)
	}
	state, logPath := tmp+"/state", tmp+"/docker.log"
	for name, data := range map[string]string{"fake-docker": fakeDocker, "stack.env": ""} {
		if err := os.WriteFile(filepath.Join(tmp, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env = append([]string{"GOPROXY=off", "HOSTCTL_STATE_DIR=" + state, "FAKE_DOCKER_LOG=" + logPath}, env...)
	out, code = runCmd(t, repoRoot(t), env, "make", "agent-upgrade-pack", "STACK_ENV_FILE="+tmp+"/stack.env", "DOCKER=sh "+tmp+"/fake-docker")
	data, err := os.ReadFile(logPath) //nolint:gosec // G304: the test's own temp file
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if text := strings.TrimSpace(strings.ReplaceAll(string(data), "\r", "")); text != "" {
		log = strings.Split(text, "\n")
	}
	return out, code, state, log
}

func TestMakeAgentUpgradePack(t *testing.T) {
	unit := []byte(readRepoFile(t, "deploy/agent/docker-compose.yml"))

	// T12 (AC1, AC2, AC3, AC5; invariants 2, 7): exactly three files, the unit byte for byte, one stamped build, the
	// image checked before it is saved; copying the pack into a bundle keeps every host file byte-identical.
	t.Run("builds_labels_saves_and_installs", func(t *testing.T) {
		out, code, state, log := runUpgradePack(t, "STACK_VERSION=v0.0.0-test", "FAKE_DOCKER_LABEL=v0.0.0-test")
		if code != 0 {
			t.Fatalf("make agent-upgrade-pack: exit %d\n%s", code, out)
		}
		pack := filepath.Join(state, "upgrade", "v0.0.0-test")
		names := dirNames(t, pack)
		if !slices.Equal(names, []string{"README-upgrade.md", "agent-image.tar", "docker-compose.yml"}) {
			t.Errorf("the pack holds %q; want exactly README-upgrade.md, agent-image.tar, docker-compose.yml", names)
		}
		if !bytes.Equal(readBytes(t, filepath.Join(pack, "docker-compose.yml")), unit) {
			t.Error("the pack's docker-compose.yml is not a byte copy of deploy/agent/docker-compose.yml")
		}
		if len(log) != 3 ||
			!strings.HasPrefix(log[0], "v0.0.0-test|compose ") || !strings.HasSuffix(log[0], " build agent") ||
			!strings.Contains(log[1], "|image inspect ") ||
			!strings.HasPrefix(log[2], "v0.0.0-test|save -o ") ||
			!strings.HasSuffix(log[2], "/upgrade/v0.0.0-test/agent-image.tar docker-observability-agent") {
			t.Errorf("docker calls %q; want the stamped compose build, image inspect, then save into the pack", log)
		}

		bundle := t.TempDir() // a host's bundle directory, one line of agent.env changed by hand
		host := map[string]string{
			"agent.env": "HOST_ID=host_03\nLOG_LEVEL=debug\n", "agent-host_03.creds": "creds placeholder\n",
			"ca.crt": "ca placeholder\n", "README.md": "# Agent bundle for host `host_03`\n", "docker-compose.yml": "old unit\n",
		}
		for name, data := range host {
			if err := os.WriteFile(filepath.Join(bundle, name), []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		for _, name := range names { // what the pinned scp -p <pack>/* <bundle>/ does
			if err := os.WriteFile(filepath.Join(bundle, name), readBytes(t, filepath.Join(pack, name)), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		for _, name := range []string{"agent.env", "agent-host_03.creds", "ca.crt", "README.md"} {
			if string(readBytes(t, filepath.Join(bundle, name))) != host[name] {
				t.Errorf("installing the pack changed the host's %s", name)
			}
		}
		if !bytes.Equal(readBytes(t, filepath.Join(bundle, "docker-compose.yml")), unit) {
			t.Error("after the install the bundle's docker-compose.yml is not the committed unit")
		}
	})

	// T13 (AC3; D4's control): an image without the version label is never saved.
	t.Run("refuses_unlabelled_image", func(t *testing.T) {
		out, code, state, log := runUpgradePack(t, "STACK_VERSION=v0.0.0-test", "FAKE_DOCKER_LABEL=")
		if code == 0 || !strings.Contains(out, "nothing saved") {
			t.Errorf("exit %d; want a refusal saying nothing saved\n%s", code, out)
		}
		if _, err := os.Stat(filepath.Join(state, "upgrade", "v0.0.0-test", "agent-image.tar")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("an unlabelled image reached agent-image.tar (err %v)", err)
		}
		for _, line := range log {
			if strings.Contains(line, "|save ") {
				t.Errorf("docker save ran after the label check failed: %q", line)
			}
		}
	})
}

// T14 (AC3; D7 end to end): with no git the version is dev, which hostctl pack refuses before any Docker call.
func TestMakeAgentUpgradePackRefusesDev(t *testing.T) {
	out, code, state, log := runUpgradePack(t, "STACK_VERSION=", "VERSION_GIT=git-does-not-exist", "FAKE_DOCKER_LABEL=dev")
	if code == 0 || !strings.Contains(out, "version dev names no build") {
		t.Errorf("exit %d; want hostctl pack's dev refusal\n%s", code, out)
	}
	if _, err := os.Stat(filepath.Join(state, "upgrade")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a dev run created <state>/upgrade (err %v)", err)
	}
	if len(log) != 0 {
		t.Errorf("a dev run called docker: %q", log)
	}
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func readBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: a file under the test's own temp dirs or the repo
	if err != nil {
		t.Fatal(err)
	}
	return data
}
