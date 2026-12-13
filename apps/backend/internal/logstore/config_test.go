package logstore

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// U6 (AC6) — FromEnv's defaults, its accepted edges taken exactly, and every out-of-range value
// refused with an error naming its key, never clamped; the password is trimmed on the right as
// the store trims it and never reaches a log.
func TestFromEnvRejectsAndNeverClamps(t *testing.T) {
	dir := t.TempDir()
	file := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	pw := file("pw", " s3cret-pw\t\n")

	cfg, err := FromEnv(mapEnv(EnvPasswordFile, pw))
	if err != nil {
		t.Fatal(err)
	}
	want := Config{URL: "http://logstore:9428", Username: "logstore", PasswordFile: pw, QueryTimeout: 10 * time.Second,
		MaxConcurrentQueries: 8, ExportMaxLines: 1_000_000, ScanBudget: 768 << 20, password: " s3cret-pw"}
	if cfg != want {
		t.Errorf("defaults: %+v\nwant %+v", cfg, want)
	}
	var logged bytes.Buffer
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("config", "logstore", cfg)
	if strings.Contains(logged.String(), "s3cret") || !strings.Contains(logged.String(), "logstore:9428") {
		t.Errorf("LogValue leaks the password or drops the URL: %s", logged.String())
	}

	edges, err := FromEnv(mapEnv(EnvPasswordFile, pw, EnvURL, "https://store.example:443/", EnvQueryTimeout, "120s",
		EnvMaxConcurrentQueries, "64", EnvExportMaxLines, "1000", EnvScanBudget, "16mb"))
	if err != nil || edges.URL != "https://store.example:443" || edges.QueryTimeout != 120*time.Second ||
		edges.MaxConcurrentQueries != 64 || edges.ExportMaxLines != 1000 || edges.ScanBudget != 16<<20 {
		t.Errorf("accepted edges: %+v, %v", edges, err)
	}

	for _, c := range []struct{ key, value string }{
		{EnvURL, "http://user:pw@logstore:9428"}, {EnvURL, "http://logstore:9428/?a=1"}, {EnvURL, "ftp://logstore"},
		{EnvURL, "http://logstore:9428/select"}, {EnvURL, "http://logstore#frag"}, {EnvURL, "logstore:9428"},
		{EnvUsername, "a:b"}, {EnvUsername, strings.Repeat("u", 65)}, {EnvUsername, "tab\tuser"},
		{EnvQueryTimeout, "999ms"}, {EnvQueryTimeout, "121s"}, {EnvQueryTimeout, "10"},
		{EnvMaxConcurrentQueries, "0"}, {EnvMaxConcurrentQueries, "65"}, {EnvMaxConcurrentQueries, "eight"},
		{EnvExportMaxLines, "999"}, {EnvExportMaxLines, "10000001"},
		{EnvScanBudget, "15MB"}, {EnvScanBudget, "65GB"}, {EnvScanBudget, "768MiB"}, {EnvScanBudget, "0.5GB"},
		{EnvPasswordFile, filepath.Join(dir, "missing")}, {EnvPasswordFile, dir}, {EnvPasswordFile, file("empty", "")},
		{EnvPasswordFile, file("blank", " \n\t\n")}, {EnvPasswordFile, file("long", strings.Repeat("p", 1025))},
	} {
		env := mapEnv(EnvPasswordFile, pw, c.key, c.value)
		got, err := FromEnv(env)
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), c.key) || got != (Config{}) {
			t.Errorf("%s=%q: %+v, %v; want a refusal naming the key", c.key, c.value, got, err)
		}
		if err != nil && strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s=%q: the error carries the password", c.key, c.value)
		}
	}
}
