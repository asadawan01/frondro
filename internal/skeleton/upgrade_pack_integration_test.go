//go:build integration

package skeleton

import (
	"archive/tar"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// L2-M4-I06 T15 (AC1, AC3): the real make agent-upgrade-pack saves an image whose own config carries the version label.
// It re-stamps the local agent image's current label, so the developer's image keeps its string (no git: I05 D11).
func TestUpgradePackImageCarriesVersion(t *testing.T) {
	requireTool(t, "docker")
	if out, code := stackDocker(t, "info", "-f", "{{.ServerVersion}}"); code != 0 {
		t.Skipf("blocked: no Docker daemon — %s", out)
	}
	label, code := stackDocker(t, "image", "inspect", "-f", versionLabel, "docker-observability-agent")
	if code != 0 || label == "" || label == "<no value>" || label == "dev" {
		t.Skipf("blocked: build the stack with make up first (agent image label %q)", label)
	}
	state := filepath.ToSlash(t.TempDir())
	env := []string{"GOPROXY=off", "HOSTCTL_STATE_DIR=" + state, "STACK_VERSION=" + label}
	out, code := runCmd(t, repoRoot(t), env, "make", "agent-upgrade-pack", "STACK_ENV_FILE=.env.example")
	if code != 0 {
		t.Fatalf("make agent-upgrade-pack: exit %d\n%s", code, out)
	}
	pack := filepath.Join(state, "upgrade", label)
	if names := dirNames(t, pack); !slices.Equal(names, []string{"README-upgrade.md", "agent-image.tar", "docker-compose.yml"}) {
		t.Errorf("the pack holds %q; want exactly the three pack files", names)
	}
	tarPath := filepath.Join(pack, "agent-image.tar")
	var manifest []struct{ Config string }
	if err := json.Unmarshal(tarEntry(t, tarPath, "manifest.json"), &manifest); err != nil || len(manifest) == 0 {
		t.Fatalf("manifest.json: %v (%d entries)", err, len(manifest))
	}
	var config struct {
		Config struct{ Labels map[string]string }
	}
	if err := json.Unmarshal(tarEntry(t, tarPath, manifest[0].Config), &config); err != nil {
		t.Fatalf("image config %s: %v", manifest[0].Config, err)
	}
	if got := config.Config.Labels["org.opencontainers.image.version"]; got != label {
		t.Errorf("the saved image's org.opencontainers.image.version is %q; want %q", got, label)
	}
}

// tarEntry is the content of the entry named name in the tar at path.
func tarEntry(t *testing.T, path, name string) []byte {
	t.Helper()
	f, err := os.Open(path) //nolint:gosec // G304: the test's own pack
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	r := tar.NewReader(f)
	for {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			t.Fatalf("%s holds no %s", path, name)
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == name {
			data, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
	}
}
