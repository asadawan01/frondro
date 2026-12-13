package metricstore

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// U10 (AC2, AC3) — NewDeleter reads its key once and refuses a bad key file by key name, never by
// content; a bad scope, tier or month sends nothing (the pin would answer 200 to any prefix, F5);
// the month is UTC; the deleter counts its own 401 retry.
func TestDeleter(t *testing.T) {
	var (
		mu       sync.Mutex
		prefixes []string
		codes    = []int{http.StatusUnauthorized, http.StatusNoContent}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		defer mu.Unlock()
		prefixes = append(prefixes, r.PostForm.Get("partition_prefix"))
		code := http.StatusOK
		if r.URL.Path == deletePath && len(codes) > 0 {
			code, codes = codes[0], codes[1:]
		}
		w.WriteHeader(code)
	}))
	defer srv.Close()
	sent := func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), prefixes...) }
	cfg, _ := testConfig(t, srv.URL, "http://rollup.invalid:8428", 5*time.Second)

	dir := t.TempDir()
	secret := "key-" + randomHex(8)
	for name, path := range map[string]string{"missing": filepath.Join(dir, "missing"), "directory": dir} {
		if _, err := NewDeleter(cfg, path); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), EnvDeleteKeyFile) {
			t.Errorf("key file %s: %v; want ErrInvalidConfig naming %s", name, err, EnvDeleteKeyFile)
		}
	}
	for name, content := range map[string]string{"empty": "", "over-size": secret + strings.Repeat("k", 1100)} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewDeleter(cfg, path); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), EnvDeleteKeyFile) || strings.Contains(err.Error(), secret) {
			t.Errorf("key file %s: %v; want ErrInvalidConfig naming the key, not the content", name, err)
		}
	}
	if DeleteKeyFile(mapEnv()) != DefaultDeleteKeyFile || DeleteKeyFile(mapEnv(EnvDeleteKeyFile, "/k")) != "/k" {
		t.Errorf("DeleteKeyFile: the default or the override is wrong")
	}

	kf, _ := keyFile(t)
	d, err := NewDeleter(cfg, kf)
	if err != nil {
		t.Fatal(err)
	}
	east := time.FixedZone("UTC-5", -5*60*60)
	refused := []error{
		d.Delete(t.Context(), 0, scopeA),
		d.Delete(t.Context(), Raw, Scope{HostID: "h_a", ContainerID: "abc"}),
		d.ForceMerge(t.Context(), 3, t0),
		d.ForceMerge(t.Context(), Raw, time.Date(1969, 12, 1, 0, 0, 0, 0, time.UTC)),
		d.ForceMerge(t.Context(), Raw, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)),
	}
	for i, err := range refused {
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("refusal %d: %v; want ErrInvalidRequest", i, err)
		}
	}
	if n := len(sent()); n != 0 {
		t.Fatalf("%d requests for refused calls; want 0", n)
	}
	if err := d.ForceMerge(t.Context(), Raw, time.Date(2026, 11, 30, 23, 30, 0, 0, east)); err != nil || len(sent()) != 1 || sent()[0] != "2026_12" {
		t.Errorf("ForceMerge(2026-11-30T23:30-05:00) = %v, sent %q; want 2026_12 (UTC)", err, sent())
	}
	if err := d.Delete(t.Context(), Raw, scopeA); err != nil || d.AuthRetries() != 1 {
		t.Errorf("a 401 then 204: %v, AuthRetries %d; want nil and 1", err, d.AuthRetries())
	}
	if p, err := PartitionPrefix(time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)); err != nil || p != "1970_01" {
		t.Errorf("PartitionPrefix(1970-01) = %q, %v", p, err)
	}
}
