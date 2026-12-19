//go:build integration

package skeleton

import (
	"encoding/json"
	"strings"
	"testing"
)

// L2-M4-I05 T6 (AC4, AC1): on a stack built by `make up`, every built image carries one non-empty
// org.opencontainers.image.version, and each Go service's startup line reports its image's label (D12).

const versionLabel = `{{index .Config.Labels "org.opencontainers.image.version"}}`

// stackDocker runs the docker CLI; a missing image or container is an exit code, never a fatal.
func stackDocker(t *testing.T, args ...string) (string, int) {
	t.Helper()
	out, code := runCmd(t, repoRoot(t), nil, "docker", args...)
	return strings.TrimSpace(strings.ReplaceAll(out, "\r", "")), code
}

func TestStackImagesShareOneVersion(t *testing.T) {
	requireTool(t, "docker")
	if out, code := stackDocker(t, "info", "-f", "{{.ServerVersion}}"); code != 0 {
		t.Skipf("blocked: no Docker daemon — %s", out)
	}
	images := []string{"docker-observability-backend", "docker-observability-agent", "docker-observability-web"}
	// sre-agent is built only under the sre profile (D9): checked when its container runs, i.e. the last up built it.
	if out, code := stackDocker(t, "inspect", "-f", "{{.State.Running}}", "docker-observability-sre-agent-1"); code == 0 && out == "true" {
		images = append(images, "docker-observability-sre-agent")
	}
	labels := map[string]string{}
	for _, image := range images {
		out, code := stackDocker(t, "image", "inspect", "-f", versionLabel, image)
		if code != 0 {
			t.Skipf("blocked: image %s is absent — make up", image)
		}
		labels[image] = out
	}
	want := labels["docker-observability-backend"]
	for image, got := range labels {
		if got == "" || got == "<no value>" || got != want {
			t.Errorf("%s carries version %q; every built image must carry the backend's %q", image, got, want)
		}
	}

	t.Run("startup_lines_match_their_image", func(t *testing.T) {
		for _, c := range []struct{ container, msg string }{
			{"docker-observability-backend-1", "backend starting"},
			{"docker-observability-archiver-1", "archiver starting"},
			{"docker-observability-metrics-writer-1", "metrics-writer starting"},
			{"docker-observability-agent-1", "agent starting"},
		} {
			t.Run(c.msg, func(t *testing.T) {
				image, code := stackDocker(t, "inspect", "-f", "{{.Image}}", c.container)
				if code != 0 {
					t.Skipf("blocked: no %s container — make up", c.container)
				}
				label, _ := stackDocker(t, "image", "inspect", "-f", versionLabel, image)
				logs, _ := stackDocker(t, "logs", c.container)
				for _, line := range strings.Split(logs, "\n") {
					var rec struct{ Msg, Version string }
					if json.Unmarshal([]byte(line), &rec) != nil || rec.Msg != c.msg {
						continue
					}
					if rec.Version != label {
						t.Errorf("%s logs version %q, its image's label is %q", c.container, rec.Version, label)
					}
					return
				}
				t.Skipf("%s: no %q line in the retained log (rotated out; R7)", c.container, c.msg)
			})
		}
	})
}
