package metricstore

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// U1 (AC2) — FromEnv takes exactly D6's and D7's forms with scope §5.1's defaults; every bad key is
// reported once, by key and form and never by value, in one ErrInvalidConfig; the password is read
// from its file, trimmed, and never logged.
func TestConfig(t *testing.T) {
	dir := t.TempDir()
	file := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	pass := "pw-" + randomHex(8)
	pw := file("pw", pass+"\n")
	want := Config{RawURL: "http://metricstore:8428", RollupURL: "http://metricstore_rollup:8428", Username: "metricstore",
		PasswordFile: pw, QueryTimeout: 10 * time.Second, MaxConcurrentQueries: 8, password: pass}
	for name, env := range map[string]func(string) (string, bool){
		"unset": mapEnv(EnvPasswordFile, pw),
		"empty": mapEnv(EnvPasswordFile, pw, EnvRawURL, "", EnvRollupURL, "", EnvUsername, "", EnvQueryTimeout, "", EnvMaxConcurrentQueries, ""),
	} {
		if cfg, err := FromEnv(env); err != nil || cfg != want {
			t.Errorf("%s: %+v, %v; want the defaults", name, cfg, err)
		}
	}
	var logged bytes.Buffer
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("config", "metricstore", want)
	for _, field := range []string{"raw_url", "rollup_url", "username", "password_file", "query_timeout", "max_concurrent_queries"} {
		if !strings.Contains(logged.String(), `"`+field+`"`) {
			t.Errorf("LogValue drops %s: %s", field, logged.String())
		}
	}
	if strings.Contains(logged.String(), pass) {
		t.Errorf("LogValue leaks the password: %s", logged.String())
	}

	edges, err := FromEnv(mapEnv(EnvPasswordFile, pw, EnvRawURL, "https://raw.example:443/", EnvQueryTimeout, "25s", EnvMaxConcurrentQueries, "08"))
	if err != nil || edges.RawURL != "https://raw.example:443" || edges.QueryTimeout != 25*time.Second || edges.MaxConcurrentQueries != 8 {
		t.Errorf("accepted edges: %+v, %v", edges, err)
	}
	if low, err := FromEnv(mapEnv(EnvPasswordFile, pw, EnvQueryTimeout, "1.5s", EnvMaxConcurrentQueries, "1")); err != nil || low.MaxConcurrentQueries != 1 {
		t.Errorf("1.5s and 1: %+v, %v", low, err)
	}

	long := strings.Repeat("u", 65)
	for _, c := range []struct{ key, value, leak string }{
		{EnvUsername, "a:b", "a:b"}, {EnvUsername, long, long}, {EnvUsername, "del\x7f", "del"},
		{EnvQueryTimeout, "10", ""}, {EnvQueryTimeout, "999ms", "999ms"}, {EnvQueryTimeout, "26s", "26s"},
		{EnvMaxConcurrentQueries, "0", ""}, {EnvMaxConcurrentQueries, "9", ""}, {EnvMaxConcurrentQueries, "+8", "+8"},
		{EnvMaxConcurrentQueries, " 8", ""}, {EnvMaxConcurrentQueries, "8.0", "8.0"},
		{EnvRawURL, "https://u:p@metricstore:8428", "u:p"}, {EnvRawURL, "http://metricstore:8428/x", "/x"},
		{EnvRawURL, "http://metricstore:8428?q=1", "q=1"}, {EnvRawURL, "ftp://x", "ftp"}, {EnvRawURL, "metricstore:8428", ""},
		{EnvRawURL, "http://metricstore_rollup:8428", ""}, // equal to the rollup default: both keys named
		{EnvPasswordFile, filepath.Join(dir, "missing"), ""}, {EnvPasswordFile, dir, ""}, {EnvPasswordFile, file("empty", ""), ""},
		{EnvPasswordFile, file("blank", " \n\t\n"), ""}, {EnvPasswordFile, file("long", strings.Repeat("p", 1025)), "ppp"},
	} {
		got, err := FromEnv(mapEnv(EnvPasswordFile, pw, c.key, c.value))
		if !errors.Is(err, ErrInvalidConfig) || strings.Count(err.Error(), c.key) != 1 || got != (Config{}) {
			t.Errorf("%s=%q: %+v, %v; want one refusal naming the key", c.key, c.value, got, err)
			continue
		}
		if c.key == EnvRawURL && c.value == "http://metricstore_rollup:8428" && !strings.Contains(err.Error(), EnvRollupURL) {
			t.Errorf("raw = rollup: %v; want both keys named", err)
		}
		if strings.Contains(err.Error(), pass) || (c.leak != "" && strings.Contains(err.Error(), c.leak)) {
			t.Errorf("%s=%q: the error echoes a value: %v", c.key, c.value, err)
		}
	}

	_, err = FromEnv(mapEnv(EnvPasswordFile, pw, EnvUsername, "a:b", EnvQueryTimeout, "26s", EnvMaxConcurrentQueries, "9"))
	for _, key := range []string{EnvUsername, EnvQueryTimeout, EnvMaxConcurrentQueries} {
		if !errors.Is(err, ErrInvalidConfig) || strings.Count(err.Error(), key) != 1 {
			t.Errorf("several bad keys: %v; want %s listed once", err, key)
		}
	}
	hand := want
	hand.password, hand.MaxConcurrentQueries = "", 9
	if _, err := New(hand); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), EnvMaxConcurrentQueries) {
		t.Errorf("New on a hand-built Config with 9 queries: %v; want check()'s refusal", err)
	}
}

// T5 (L2-M2-B05 AC7; D8, §6.3) — HistoryFromEnv accepts exactly the writer's forms with scope §5.1's
// defaults (R7: drift from the writer's grammar shows here), and refuses every other value by key
// and form, never echoing it, all bad keys joined.
func TestHistoryFromEnv(t *testing.T) {
	def := HistoryConfig{RawRetention: 30 * 24 * time.Hour, RollupResolution: time.Minute, RollupMaxDisk: 6442450944,
		WriterURL: "http://metrics-writer:8082"}
	for name, env := range map[string]func(string) (string, bool){"unset": mapEnv(), "empty": mapEnv(EnvRawRetention, " ",
		EnvRollupResolution, "", EnvRollupMaxDisk, "", EnvWriterHTTPAddr, "")} {
		if hc, err := HistoryFromEnv(env); err != nil || hc != def {
			t.Errorf("%s: %+v, %v; want the defaults %+v", name, hc, err, def)
		}
	}
	for _, c := range []struct {
		key, value string
		check      func(HistoryConfig) bool
	}{
		{EnvRawRetention, "7d", func(h HistoryConfig) bool { return h.RawRetention == 7*24*time.Hour }},
		{EnvRawRetention, "2w", func(h HistoryConfig) bool { return h.RawRetention == 14*24*time.Hour }},
		{EnvRawRetention, "100y", func(h HistoryConfig) bool { return h.RawRetention == 876000*time.Hour }},
		{EnvRollupResolution, "60m", func(h HistoryConfig) bool { return h.RollupResolution == time.Hour }},
		{EnvRollupMaxDisk, "0", func(h HistoryConfig) bool { return h.RollupMaxDisk == 0 }},
		{EnvRollupMaxDisk, "64MB", func(h HistoryConfig) bool { return h.RollupMaxDisk == 64<<20 }},
		{EnvRollupMaxDisk, "6gb", func(h HistoryConfig) bool { return h.RollupMaxDisk == 6<<30 }},
		{EnvWriterHTTPAddr, "0.0.0.0:9000", func(h HistoryConfig) bool { return h.WriterURL == "http://metrics-writer:9000" }},
	} {
		if hc, err := HistoryFromEnv(mapEnv(c.key, c.value)); err != nil || !c.check(hc) {
			t.Errorf("%s=%q: %+v, %v; want accepted", c.key, c.value, hc, err)
		}
	}
	for _, c := range []struct{ key, value string }{
		{EnvRawRetention, "12h"}, {EnvRawRetention, "1M"}, {EnvRawRetention, "0d"}, {EnvRawRetention, "101y"},
		{EnvRollupResolution, "90s"}, {EnvRollupResolution, "61m"},
		{EnvRollupMaxDisk, "6GiB"}, {EnvRollupMaxDisk, "63MB"},
		{EnvWriterHTTPAddr, "8082"}, {EnvWriterHTTPAddr, ":0"}, {EnvWriterHTTPAddr, ":65536"},
	} {
		hc, err := HistoryFromEnv(mapEnv(c.key, c.value))
		if !errors.Is(err, ErrInvalidConfig) || strings.Count(err.Error(), c.key) != 1 || strings.Contains(err.Error(), c.value) || hc != (HistoryConfig{}) {
			t.Errorf("%s=%q: %+v, %v; want one refusal naming the key and not the value", c.key, c.value, hc, err)
		}
	}
	_, err := HistoryFromEnv(mapEnv(EnvRawRetention, "12h", EnvRollupResolution, "90s", EnvRollupMaxDisk, "6GiB", EnvWriterHTTPAddr, ":0"))
	for _, key := range []string{EnvRawRetention, EnvRollupResolution, EnvRollupMaxDisk, EnvWriterHTTPAddr} {
		if !errors.Is(err, ErrInvalidConfig) || strings.Count(err.Error(), key) != 1 {
			t.Errorf("several bad keys: %v; want %s listed once", err, key)
		}
	}
}

// testConfig is a FromEnv Config for test servers: raw and rollup URLs, a run-time password.
func testConfig(t *testing.T, raw, rollup string, timeout time.Duration) (Config, string) {
	t.Helper()
	pass := "pw-" + randomHex(8)
	path := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(path, []byte(pass+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := FromEnv(mapEnv(EnvRawURL, raw, EnvRollupURL, rollup, EnvPasswordFile, path, EnvQueryTimeout, timeout.String()))
	if err != nil {
		t.Fatal(err)
	}
	return cfg, pass
}

// keyFile writes a run-time delete key and returns its path and value.
func keyFile(t *testing.T) (string, string) {
	t.Helper()
	key := "key-" + randomHex(8)
	path := filepath.Join(t.TempDir(), "delete_key")
	if err := os.WriteFile(path, []byte(key), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, key
}

func mapEnv(kv ...string) func(string) (string, bool) {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
