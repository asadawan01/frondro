//go:build integration

package natsclient

import (
	"context"
	"errors"
	"net"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// liveRequest sends req on subject and decodes the reply into reply.
func liveRequest(t *testing.T, nc *nats.Conn, subject string, req, reply proto.Message) {
	t.Helper()
	payload, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	msg, err := nc.Request(subject, payload, 5*time.Second)
	if errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("no responder on %s — the agent is not running or its image is stale (rebuild: make up)", subject)
	}
	if err != nil {
		t.Fatalf("request %s: %v", subject, err)
	}
	if err := proto.Unmarshal(msg.Data, reply); err != nil {
		t.Fatalf("reply on %s does not decode as %T: %v", subject, reply, err)
	}
}

// T4 — the three subjects answer decodable replies against a live Docker daemon (in-process NATS),
// and the compose agent answers under the real allow-lists, over TLS with the dev CA (L1-M1-X03).
// Each row skips when its dependency is absent; neither starts a container or the stack (AC1; D-21).
func TestRequestHandlersLive(t *testing.T) {
	t.Run("live_docker", func(t *testing.T) {
		host := os.Getenv(docker.EnvHost)
		if host == "" && runtime.GOOS == "windows" {
			host = "npipe:////./pipe/docker_engine"
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		eng, err := docker.Open(ctx, func(k string) string {
			if k == docker.EnvHost {
				return host
			}
			return ""
		})
		if errors.Is(err, docker.ErrUnavailable) {
			t.Skipf("no Docker daemon answers at %q — skipping (%v)", host, err)
		}
		if err != nil {
			t.Fatalf("docker.Open(%q): %v", host, err)
		}
		defer func() { _ = eng.Close() }()
		c, _, requester, _ := agentWithRequests(t, eng, 0)
		unspecified := messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED

		info := &messagingv1.HostInfo{}
		liveRequest(t, requester, rpcSubject(t, subjects.AgentRPCHostInfo, testHost), &messagingv1.GetHostInfoRequest{RequestId: "t4-info"}, info)
		if info.GetErrorCode() != unspecified || info.GetDockerVersion() == "" {
			t.Errorf("host_info reply %v, want UNSPECIFIED with a docker_version", info)
		}
		list := &messagingv1.ListContainersResponse{}
		liveRequest(t, requester, rpcSubject(t, subjects.AgentRPCContainersList, testHost), &messagingv1.ListContainersRequest{RequestId: "t4-list"}, list)
		if list.GetErrorCode() != unspecified {
			t.Errorf("containers.list reply %v, want UNSPECIFIED", list)
		}
		id, want := strings.Repeat("0", 64), messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND
		if cs := list.GetContainers(); len(cs) > 0 {
			id, want = cs[0].GetContainerId(), unspecified
		}
		detail := &messagingv1.ContainerDetail{}
		liveRequest(t, requester, rpcSubject(t, subjects.AgentRPCContainerGet, testHost), &messagingv1.GetContainerRequest{RequestId: "t4-get", ContainerId: id}, detail)
		if detail.GetErrorCode() != want || (want == unspecified && detail.GetContainer().GetContainerId() != id) {
			t.Errorf("container.get(%s) reply %v, want %v", id, detail, want)
		}
		t.Logf("live daemon %s: docker %s, %d containers", eng.DaemonHost(), info.GetDockerVersion(), len(list.GetContainers()))
		assertNoFatal(t, c)
	})

	t.Run("compose_stack", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second)
		if err != nil {
			t.Skipf("blocked: stack not running — make up first (%v)", err)
		}
		_ = conn.Close()
		nc, err := nats.Connect(natstest.LiveURL, nats.UserCredentials(natstest.LiveCreds(t, "backend")), nats.CustomInboxPrefix("_INBOX_backend"),
			nats.RootCAs(natstest.LiveCA(t)))
		if err != nil {
			t.Fatalf("backend connect: %v", err)
		}
		defer nc.Close()
		list := &messagingv1.ListContainersResponse{}
		liveRequest(t, nc, rpcSubject(t, subjects.AgentRPCContainersList, "host_01"), &messagingv1.ListContainersRequest{RequestId: "t4-compose"}, list)
		if list.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			t.Errorf("compose agent containers.list reply %v, want UNSPECIFIED", list)
		}
	})
}
