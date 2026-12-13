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

	"github.com/asadawan01/frondro/internal/natstest"
)

// U1 (AC8; D10; invariant 10) — METRICS_WRITER_HTTP_ADDR takes exactly hostctl's form, refused
// naming the key and the form and never the value; the binary exits 2 on a usage error, a bad
// address, a plaintext NATS URL, a missing CA, unreadable creds or an unreadable delete key, before
// it connects.
func TestConfigAndRun(t *testing.T) {
	lookup := func(v string, set bool) func(string) (string, bool) {
		return func(k string) (string, bool) {
			if k == EnvHTTPAddr && set {
				return v, true
			}
			return "", false
		}
	}
	for _, c := range []struct {
		value string
		set   bool
		want  string
	}{{"", false, ":8082"}, {"", true, ":8082"}, {"127.0.0.1:9000", true, "127.0.0.1:9000"}, {":65535", true, ":65535"}} {
		if got, err := ConfigFromEnv(lookup(c.value, c.set)); err != nil || got.HTTPAddr != c.want {
			t.Errorf("%q: %+v, %v; want %s", c.value, got, err, c.want)
		}
	}
	for _, bad := range []string{":0", ":65536", ":+80", ":8a", "nohost", "[::1]:123456"} {
		_, err := ConfigFromEnv(lookup(bad, true))
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), EnvHTTPAddr) ||
			!strings.Contains(err.Error(), "1 to 65535") || strings.Contains(err.Error(), bad) {
			t.Errorf("%q: %v; want a refusal naming the key and form, not the value", bad, err)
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
		"NATS_CREDS_FILE": file("metrics-writer.creds", "creds"), "METRICSTORE_PASSWORD_FILE": file("password", "pw")}
	for _, c := range []struct {
		name, key, value, says string
		args                   []string
	}{
		{name: "extra args", args: []string{"serve"}, says: "usage: metrics-writer [healthcheck]"},
		{name: "bad addr", key: EnvHTTPAddr, value: ":0", says: EnvHTTPAddr},
		{name: "plaintext", key: "NATS_URL", value: "nats://127.0.0.1:1", says: "nats:// is refused"},
		{name: "no CA", key: "NATS_TLS_CA", value: "", says: "requires NATS_TLS_CA"},
		{name: "unreadable creds", key: "NATS_CREDS_FILE", value: filepath.Join(dir, "missing.creds"), says: "NATS_CREDS_FILE is not a readable"},
		// L2-M1-B04 M1 (AC4; D20): the default 6GB budget enables cleanup, so the delete key is configuration.
		{name: "unreadable delete key", key: "METRICSTORE_DELETE_KEY_FILE", value: filepath.Join(dir, "missing.key"), says: "METRICSTORE_DELETE_KEY_FILE is not a readable"},
	} {
		getenv := func(k string) string {
			if k == c.key {
				return c.value
			}
			return env[k]
		}
		var stderr bytes.Buffer
		if code := run(t.Context(), c.args, getenv, &stderr); code != 2 || !strings.Contains(stderr.String(), c.says) {
			t.Errorf("%s: exit %d, %q; want 2 naming %q", c.name, code, stderr.String(), c.says)
		}
	}
}

// U2 (AC8) — healthcheck is 0 against a live /health/live, 1 when nothing listens or it answers
// 503, 2 on a bad address; it reads only METRICS_WRITER_HTTP_ADDR.
func TestHealthcheck(t *testing.T) {
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health/live" {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer live.Close()
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer down.Close()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := ln.Addr().String()
	_ = ln.Close()
	for addr, code := range map[string]int{live.Listener.Addr().String(): 0, dead: 1, down.Listener.Addr().String(): 1, ":0": 2} {
		var stderr bytes.Buffer
		if got := run(t.Context(), []string{"healthcheck"}, func(k string) string {
			if k == EnvHTTPAddr {
				return addr
			}
			return "unread"
		}, &stderr); got != code {
			t.Errorf("healthcheck against %s: %d (%s); want %d", addr, got, stderr.String(), code)
		}
	}
}
