package main

import (
	"bytes"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/archive"
	"github.com/asadawan01/frondro/internal/natstest"
)

// U12 (AC8; D11; invariant 10) — ConfigFromEnv's defaults and its bounds, each refused naming its
// key and never clamped; DURABLE_WAIT must stay below ACK_WAIT; the binary exits 2 on a plaintext
// NATS URL, a missing CA or an unreadable .creds file before it connects; healthcheck is 0
// against a live handler and 1 against a dead port.
func TestConfigAndBinary(t *testing.T) {
	lookup := func(kv ...string) func(string) (string, bool) {
		m := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}
	def, err := archive.ConfigFromEnv(lookup())
	want := archive.Config{HTTPAddr: ":8081", MaxAckPending: 2048, PullMaxMessages: 256, FlushBytes: 4 << 20, AckWait: 30 * time.Second,
		DurableWait: 8 * time.Second, FlushInterval: time.Second, StateInterval: 2 * time.Second}
	if err != nil || def != want {
		t.Fatalf("defaults: %+v, %v; want %+v", def, err, want)
	}
	for _, c := range []struct{ key, value string }{
		{archive.EnvHTTPAddr, "8081"}, {archive.EnvMaxAckPending, "63"}, {archive.EnvMaxAckPending, "65537"},
		{archive.EnvPullMaxMessages, "0"}, {archive.EnvPullMaxMessages, "2049"}, {archive.EnvAckWait, "9s"}, {archive.EnvAckWait, "6m"},
		{archive.EnvDurableWait, "2s"}, {archive.EnvDurableWait, "61s"}, {archive.EnvFlushInterval, "99ms"}, {archive.EnvFlushInterval, "11s"},
		{archive.EnvFlushBytes, "63KB"}, {archive.EnvFlushBytes, "5MB"}, {archive.EnvFlushBytes, "4MiB"}, {archive.EnvStateInterval, "999ms"},
		{archive.EnvStateInterval, "61s"}, {archive.EnvDurableWait, "30s"}, // = the default ACK_WAIT
	} {
		if _, err := archive.ConfigFromEnv(lookup(c.key, c.value)); !errors.Is(err, archive.ErrInvalidConfig) || !strings.Contains(err.Error(), c.key) {
			t.Errorf("%s=%s: %v; want a refusal naming the key", c.key, c.value, err)
		}
	}

	dir := t.TempDir()
	file := func(name, data string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	env := map[string]string{"NATS_URL": "tls://127.0.0.1:1", "NATS_TLS_CA": natstest.NewPKI(t).CAFile,
		"NATS_CREDS_FILE": file("archiver.creds", "creds"), "LOGSTORE_PASSWORD_FILE": file("password", "pw")}
	for _, c := range []struct{ name, key, value, says string }{
		{"plaintext", "NATS_URL", "nats://127.0.0.1:1", "nats:// is refused"},
		{"no CA", "NATS_TLS_CA", "", "requires NATS_TLS_CA"},
		{"unreadable creds", "NATS_CREDS_FILE", filepath.Join(dir, "missing.creds"), "NATS_CREDS_FILE is not a readable"},
		{"archiver key", archive.EnvAckWait, "1s", archive.EnvAckWait},
	} {
		getenv := func(k string) string {
			if k == c.key {
				return c.value
			}
			return env[k]
		}
		var stderr bytes.Buffer
		if code := run(t.Context(), nil, getenv, &stderr); code != 2 || !strings.Contains(stderr.String(), c.says) {
			t.Errorf("%s: exit %d, %q; want 2 naming %q", c.name, code, stderr.String(), c.says)
		}
	}

	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health/live" {
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer live.Close()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := ln.Addr().String()
	_ = ln.Close()
	for addr, code := range map[string]int{live.Listener.Addr().String(): 0, dead: 1, "nonsense": 2} {
		var stderr bytes.Buffer
		if got := run(t.Context(), []string{"healthcheck"}, func(k string) string {
			if k == archive.EnvHTTPAddr {
				return addr
			}
			return ""
		}, &stderr); got != code {
			t.Errorf("healthcheck against %s: %d (%s); want %d", addr, got, stderr.String(), code)
		}
	}
}
