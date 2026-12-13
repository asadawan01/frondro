//go:build integration

package docker

import (
	"context"
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T6 — against the local daemon (DOCKER_HOST from the env; else the Docker Desktop pipe on
// Windows; else the platform default), list, host info, probe and not-found hold their
// contract. It never starts a container or the compose stack, and skips when no daemon
// answers (AC1, AC2).
func TestEngineLive(t *testing.T) {
	host := os.Getenv(EnvHost)
	if host == "" && runtime.GOOS == "windows" {
		host = "npipe:////./pipe/docker_engine"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := Open(ctx, envWith(host))
	if errors.Is(err, ErrUnavailable) {
		t.Skipf("no Docker daemon answers at %q — skipping (%v)", host, err)
	}
	if err != nil {
		t.Fatalf("Open(%q): %v", host, err)
	}
	defer func() { _ = c.Close() }()
	t.Logf("connected to %s", c.DaemonHost())

	list, err := c.ListContainers(ctx)
	if err != nil {
		t.Fatalf("ListContainers: %v", err)
	}
	for _, s := range list.GetContainers() {
		if validateContainerID(s.GetContainerId()) != nil || strings.HasPrefix(s.GetName(), "/") {
			t.Errorf("container %q named %q: want a full 64-hex id and no leading slash", s.GetContainerId(), s.GetName())
		}
	}
	t.Logf("%d containers listed", len(list.GetContainers()))

	if info, err := c.HostInfo(ctx); err != nil || info.GetDockerVersion() == "" {
		t.Errorf("HostInfo = %v, %v; want a docker_version", info, err)
	}
	if got := c.Probe(ctx); got != messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED {
		t.Errorf("Probe = %v, want CONNECTED", got)
	}
	if _, err := c.GetContainer(ctx, strings.Repeat("0", 64)); ErrorCode(err) != messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND {
		t.Errorf("GetContainer(64 zeros) error %v, want CONTAINER_NOT_FOUND", err)
	}
}
