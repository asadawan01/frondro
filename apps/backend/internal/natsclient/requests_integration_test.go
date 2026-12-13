//go:build integration

package natsclient

import (
	"context"
	"errors"
	"net"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
)

// T6 — against the compose stack (`make up`), ListContainers returns the agent's normalized
// inventory; with the agent stopped it returns ErrHostUnavailable within the timeout and a
// no-responder counts once (spec AC1; manual M1, M2). It dials over TLS with the dev CA
// (L1-M1-X03) and the backend .creds (L1-M1-X04); a skip when :4222 is down or a credential is
// missing is blocked. It never starts or stops the stack (D-21).
func TestRequestsLive(t *testing.T) {
	conn, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second)
	if err != nil {
		t.Skipf("blocked: stack not running at 127.0.0.1:4222 — make up first (%v)", err)
	}
	_ = conn.Close()

	c, err := Connect(context.Background(), Options{
		URLs: []string{natstest.LiveURL}, TLSRequired: true, TLSCA: natstest.LiveCA(t),
		CredsFile: natstest.LiveCreds(t, "backend"), RequesterID: "backend-b02-t6",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	}()
	for deadline := time.Now().Add(5 * time.Second); !c.Connected(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("backend identity did not connect")
		}
	}
	m := metrics.NewBackend()
	r, err := NewRequests(c, RequestsConfig{Timeout: 5 * time.Second, NoResponderTotal: m.NATSNoResponderTotal,
		Rejections: admission.NewRejections(admission.RejectionsConfig{})})
	if err != nil {
		t.Fatalf("NewRequests: %v", err)
	}

	ctx := context.Background()
	start := time.Now()
	list, err := r.ListContainers(ctx, testHost)
	elapsed := time.Since(start)
	switch {
	case errors.Is(err, ErrHostUnavailable):
		if elapsed > 5500*time.Millisecond {
			t.Errorf("ErrHostUnavailable after %v, want within the 5s timeout + 500ms", elapsed)
		}
		if errors.Is(err, nats.ErrNoResponders) && (elapsed >= time.Second || m.NATSNoResponderTotal.With(testHost).Value() != 1) {
			t.Errorf("no-responder after %v with counter %d, want < 1s and 1", elapsed, m.NATSNoResponderTotal.With(testHost).Value())
		}
		t.Skipf("compose agent not answering (%v): stopped-agent path verified; manual M1 needs it running", err)
	case err != nil:
		t.Fatalf("ListContainers: %v", err)
	}

	full := regexp.MustCompile(`^[0-9a-f]{64}$`)
	for _, s := range list {
		if !full.MatchString(s.GetContainerId()) || strings.HasPrefix(s.GetName(), "/") ||
			s.GetState() == messagingv1.ContainerState_CONTAINER_STATE_UNSPECIFIED {
			t.Errorf("container %v is not normalized (64-hex id, name without /, a state)", s)
		}
	}
	info, err := r.GetHostInfo(ctx, testHost)
	if err != nil || info.GetDockerVersion() == "" {
		t.Errorf("GetHostInfo = %v, %v; want a docker_version", info, err)
	}
	if len(list) > 0 {
		id := list[0].GetContainerId()
		if d, err := r.GetContainer(ctx, testHost, id); err != nil || d.GetContainer().GetContainerId() != id {
			t.Errorf("GetContainer(%s) = %v, %v; want that container", id, d, err)
		}
	} else if _, err := r.GetContainer(ctx, testHost, strings.Repeat("0", 64)); !errors.Is(err, ErrContainerNotFound) {
		t.Errorf("GetContainer(64 zeros) error %v, want ErrContainerNotFound", err)
	}
	if n := m.NATSNoResponderTotal.With(testHost).Value(); n != 0 {
		t.Errorf("nats_no_responder_total = %d against a live agent, want 0", n)
	}
}
