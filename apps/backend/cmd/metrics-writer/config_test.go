package main

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// U1 (L2-M1-B03 AC5; D1, D3; L2-M1-B04 AC4, §6.1) — the four rollup keys and the two cleanup keys
// take exactly hostctl's forms, defaults when unset (cleanup: keep, and 6GB = 6,442,450,944 B); the
// delay is refused below OBS_METRICS_MAX_AGE + 30m + 1h and above the raw retention − 2h; every
// refusal names its key, is joined with the others, and never echoes the refused value.
func TestRollupConfigFromEnv(t *testing.T) {
	type env map[string]string
	keep := cleanupConfig{RemovedRetention: 0, RollupMaxDisk: 6_442_450_944}
	day := rollupConfig{time.Minute, 24 * time.Hour, 720 * time.Hour}
	for _, c := range []struct {
		name  string
		env   env
		want  rollupConfig   // when no refusal
		clean *cleanupConfig // when no refusal; nil = keep
		bad   []string       // the keys refused, in order
	}{
		{"all unset", env{}, day, nil, nil},
		{"resolution 5m", env{EnvRollupResolution: "5m"}, rollupConfig{5 * time.Minute, 24 * time.Hour, 720 * time.Hour}, nil, nil},
		{"resolution 90s", env{EnvRollupResolution: "90s"}, rollupConfig{}, nil, []string{EnvRollupResolution}},
		{"resolution 0", env{EnvRollupResolution: "0"}, rollupConfig{}, nil, []string{EnvRollupResolution}},
		{"resolution 61m", env{EnvRollupResolution: "61m"}, rollupConfig{}, nil, []string{EnvRollupResolution}},
		{"resolution 1h1m", env{EnvRollupResolution: "1h1m"}, rollupConfig{}, nil, []string{EnvRollupResolution}},
		{"delay at the lower bound", env{EnvRollupDelay: "13h30m"}, rollupConfig{time.Minute, 13*time.Hour + 30*time.Minute, 720 * time.Hour}, nil, nil},
		{"delay below the lower bound", env{EnvRollupDelay: "13h29m"}, rollupConfig{}, nil, []string{EnvRollupDelay}},
		{"max age 18h, delay below", env{EnvObsMetricsMaxAge: "18h", EnvRollupDelay: "19h29m"}, rollupConfig{}, nil, []string{EnvRollupDelay}},
		{"max age 18h, delay at", env{EnvObsMetricsMaxAge: "18h", EnvRollupDelay: "19h30m"}, rollupConfig{time.Minute, 19*time.Hour + 30*time.Minute, 720 * time.Hour}, nil, nil},
		{"retention 1d, delay at the upper bound", env{EnvRawRetention: "1d", EnvRollupDelay: "22h"}, rollupConfig{time.Minute, 22 * time.Hour, 24 * time.Hour}, nil, nil},
		{"retention 1d, delay above", env{EnvRawRetention: "1d", EnvRollupDelay: "22h1m"}, rollupConfig{}, nil, []string{EnvRollupDelay}},
		{"retention 720h", env{EnvRawRetention: "720h"}, rollupConfig{}, nil, []string{EnvRawRetention}},
		{"retention 30", env{EnvRawRetention: "30"}, rollupConfig{}, nil, []string{EnvRawRetention}},
		{"retention 0d", env{EnvRawRetention: "0d"}, rollupConfig{}, nil, []string{EnvRawRetention}},
		{"retention 4w", env{EnvRawRetention: "4w"}, rollupConfig{time.Minute, 24 * time.Hour, 672 * time.Hour}, nil, nil},
		{"max age 0s", env{EnvObsMetricsMaxAge: "0s"}, rollupConfig{}, nil, []string{EnvObsMetricsMaxAge}},
		{"two bad keys", env{EnvRollupResolution: "90s", EnvRawRetention: "30"}, rollupConfig{}, nil, []string{EnvRollupResolution, EnvRawRetention}},

		{"cleanup off", env{EnvRemovedRetention: "0", EnvRollupMaxDisk: "0"}, day, &cleanupConfig{}, nil},
		{"cleanup lower bounds", env{EnvRemovedRetention: "1h", EnvRollupMaxDisk: "64MB"}, day, &cleanupConfig{time.Hour, 64 << 20}, nil},
		{"cleanup upper bounds", env{EnvRemovedRetention: "876000h", EnvRollupMaxDisk: "65536GB"}, day, &cleanupConfig{876000 * time.Hour, 65536 << 30}, nil},
		{"budget in lower case", env{EnvRollupMaxDisk: "6gb"}, day, &keep, nil},
		{"removed retention 0s", env{EnvRemovedRetention: "0s"}, rollupConfig{}, nil, []string{EnvRemovedRetention}},
		{"removed retention 59m", env{EnvRemovedRetention: "59m"}, rollupConfig{}, nil, []string{EnvRemovedRetention}},
		{"removed retention 876001h", env{EnvRemovedRetention: "876001h"}, rollupConfig{}, nil, []string{EnvRemovedRetention}},
		{"removed retention 1d", env{EnvRemovedRetention: "1d"}, rollupConfig{}, nil, []string{EnvRemovedRetention}},
		{"budget 6GiB", env{EnvRollupMaxDisk: "6GiB"}, rollupConfig{}, nil, []string{EnvRollupMaxDisk}},
		{"budget 63MB", env{EnvRollupMaxDisk: "63MB"}, rollupConfig{}, nil, []string{EnvRollupMaxDisk}},
		{"budget 65537GB", env{EnvRollupMaxDisk: "65537GB"}, rollupConfig{}, nil, []string{EnvRollupMaxDisk}},
		{"budget 1.5GB", env{EnvRollupMaxDisk: "1.5GB"}, rollupConfig{}, nil, []string{EnvRollupMaxDisk}},
		{"budget -1GB", env{EnvRollupMaxDisk: "-1GB"}, rollupConfig{}, nil, []string{EnvRollupMaxDisk}},
		{"both cleanup keys bad", env{EnvRemovedRetention: "1d", EnvRollupMaxDisk: "63MB"}, rollupConfig{}, nil, []string{EnvRemovedRetention, EnvRollupMaxDisk}},
	} {
		got, err := ConfigFromEnv(func(k string) (string, bool) { v, ok := c.env[k]; return v, ok })
		if c.bad == nil {
			clean := keep
			if c.clean != nil {
				clean = *c.clean
			}
			if err != nil || got.Rollup != c.want || got.Cleanup != clean {
				t.Errorf("%s: %+v %+v, %v; want %+v %+v", c.name, got.Rollup, got.Cleanup, err, c.want, clean)
			}
			continue
		}
		var parts []error
		if j, ok := err.(interface{ Unwrap() []error }); ok { //nolint:errorlint // errors.Join's own shape
			parts = j.Unwrap()
		}
		if !errors.Is(err, ErrInvalidConfig) || len(parts) != len(c.bad) {
			t.Errorf("%s: %v; want %d joined refusals", c.name, err, len(c.bad))
			continue
		}
		for i, key := range c.bad {
			if !strings.Contains(parts[i].Error(), key) {
				t.Errorf("%s: refusal %q does not name %s", c.name, parts[i], key)
			}
		}
		for _, v := range c.env {
			if len(v) > 1 && strings.Contains(err.Error(), v) { // a one-character value is in any message's digits
				t.Errorf("%s: %q echoes the value %q", c.name, err, v)
			}
		}
	}
}

// U2 (L2-M1-B03 AC5; P01 H4/R7) — the Go default of OBS_METRICS_MAX_AGE is the committed stream's
// max_age, so the delay's lower bound follows the stream definition.
func TestObsMetricsMaxAgeDefaultIsCommitted(t *testing.T) {
	raw, err := os.ReadFile(repoRoot + "deploy/nats/streams/OBS_METRICS.json")
	if err != nil {
		t.Fatal(err)
	}
	var def struct {
		MaxAge string `json:"max_age"`
	}
	if err := json.Unmarshal(raw, &def); err != nil {
		t.Fatal(err)
	}
	if d, err := time.ParseDuration(def.MaxAge); err != nil || d != DefaultObsMetricsMaxAge {
		t.Errorf("OBS_METRICS.json max_age %q (%v); want DefaultObsMetricsMaxAge %v", def.MaxAge, err, DefaultObsMetricsMaxAge)
	}
}
