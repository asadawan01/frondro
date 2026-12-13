//go:build integration

package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/internal/natstest"
)

// T8 — against the live compose stack (`make up`), the backend identity's JetStream probe and
// the Centrifugo info probe pass, and a wrong API key fails (spec AC2). NATS is dialled over TLS
// with the dev CA (L1-M1-X03) as the backend .creds make up minted (L1-M1-X04). A skip when
// 127.0.0.1:4222 or :8000 is down, or a credential is missing, is blocked; it never starts the stack.
func TestBackendReadinessLive(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:4222", "127.0.0.1:8000"} {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Skipf("blocked: stack not running at %s — make up first (%v)", addr, err)
		}
		_ = conn.Close()
	}
	creds, key := natstest.LiveCreds(t, "backend"), liveSecret(t, "CENTRIFUGO_API_KEY")

	t.Run("jetstream", func(t *testing.T) {
		c, err := natsclient.Connect(context.Background(), natsclient.Options{
			URLs: []string{natstest.LiveURL}, TLSRequired: true, TLSCA: natstest.LiveCA(t),
			CredsFile: creds, RequesterID: "backend-t8",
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
		p, err := jetstream.NewProber(c.Conn(), jetstream.DefaultTargets(), nil)
		if err != nil {
			t.Fatalf("NewProber: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := p.Probe(ctx); err != nil {
			t.Fatalf("Probe: %v — run `make up`, which provisions the streams after --wait", err)
		}
	})

	t.Run("centrifugo", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := centrifugo.NewClient("http://127.0.0.1:8000/api", key, nil).Info(ctx); err != nil {
			t.Errorf("Info with the real key: %v", err)
		}
		if err := centrifugo.NewClient("http://127.0.0.1:8000/api", "wrong-key", nil).Info(ctx); err == nil {
			t.Error("Info with wrong-key returned nil")
		}
	})
}

// liveSecret reads key from the env, else from the repository-root .env; it skips when neither has it.
func liveSecret(t *testing.T, key string) string {
	t.Helper()
	if v := os.Getenv(key); v != "" {
		return v
	}
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test directory")
		}
		dir = parent
	}
	data, err := os.ReadFile(filepath.Join(dir, ".env")) //nolint:gosec // G304: the repo-root .env, read-only
	if err != nil {
		t.Skipf("blocked: no %s in the env and no .env — cp .env.example .env && make up", key)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if value, ok := strings.CutPrefix(line, key+"="); ok {
			value, _, _ = strings.Cut(value, " #")
			return strings.TrimSpace(value)
		}
	}
	t.Skipf("blocked: .env has no %s", key)
	return ""
}
