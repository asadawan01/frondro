package main

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// T1a-d (spec L2-M1-I01 AC3; D5, D6): init prints the metric stores' floor in binary bytes, and refuses
// every bad METRICSTORE_*/METRICS_* value with exit 2, naming each key, before anything is written;
// a rollup delay not below the raw retention is reported under the delay's name only.
func TestInitMetricstoreSettings(t *testing.T) {
	for _, tc := range []struct {
		name, env string
		code      int
		inOut     []string // substrings of stdout (exit 0) or stderr (exit 2)
		notInOut  string
	}{
		{"a_floor_is_binary_bytes", "METRICSTORE_MIN_FREE_DISK=2GB\n", 0,
			[]string{"hostctl init: metricstore floor -storage.minFreeDiskSpaceBytes=2147483648\n"}, "2000000000"},
		{"b_store_keys_named", "METRICSTORE_RAW_RETENTION=12h\nMETRICSTORE_MEMORY_PERCENT=0\nMETRICSTORE_MIN_FREE_DISK=1GiB\n", 2,
			[]string{`METRICSTORE_RAW_RETENTION "12h"`, `METRICSTORE_MEMORY_PERCENT "0"`, `METRICSTORE_MIN_FREE_DISK "1GiB"`}, ""},
		{"c_writer_and_client_keys_named",
			"METRICS_ROLLUP_RESOLUTION=90s\nMETRICS_ROLLUP_MAX_DISK=6GiB\nMETRICS_WRITER_HTTP_ADDR=8082\nMETRICSTORE_MAX_CONCURRENT_QUERIES=9\n", 2,
			[]string{`METRICS_ROLLUP_RESOLUTION "90s"`, `METRICS_ROLLUP_MAX_DISK "6GiB"`, `METRICS_WRITER_HTTP_ADDR "8082"`,
				`METRICSTORE_MAX_CONCURRENT_QUERIES "9"`}, ""},
		{"d_delay_not_below_raw_retention", "METRICSTORE_RAW_RETENTION=1d\n", 2, []string{`METRICS_ROLLUP_DELAY "24h"`},
			`METRICSTORE_RAW_RETENTION "`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			envFile := filepath.Join(root, "metrics.env")
			if err := os.WriteFile(envFile, []byte(tc.env), 0o600); err != nil {
				t.Fatal(err)
			}
			code, out, errOut := runTool(t, append(initArgs(permsFile()), "-env-file="+envFile)...)
			got := out
			if tc.code != 0 {
				got = errOut
			}
			if code != tc.code || (tc.code != 0 && out != "") {
				t.Fatalf("exit %d, stdout %q, stderr %q; want exit %d", code, out, errOut, tc.code)
			}
			for _, want := range tc.inOut {
				if !strings.Contains(got, want) {
					t.Errorf("output %q lacks %q", got, want)
				}
			}
			if tc.code != 0 && strings.Count(errOut, `: want `) != len(tc.inOut) {
				t.Errorf("stderr %q names %d bad values; want exactly %d", errOut, strings.Count(errOut, `: want `), len(tc.inOut))
			}
			if tc.notInOut != "" && strings.Contains(got, tc.notInOut) {
				t.Errorf("output %q also carries %s", got, tc.notInOut)
			}
			if _, err := os.Stat(filepath.Join(root, ".hostctl")); tc.code != 0 && !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("a refused init created the state directory (err %v)", err)
			}
		})
	}
}

// T2 (AC3; D9, invariant 2): the first init mints both store secrets (64 hex + newline, 0644) and prints
// the default floor in bytes; a re-run keeps both byte for byte; neither run prints either secret.
// L2-M3-S08 T21 (AC6; D3): the web <-> sre-agent gRPC shared secret is minted, kept and never printed the same
// way, and an invalid one is refused, never replaced.
func TestInitMetricstoreSecrets(t *testing.T) {
	root := setup(t)
	names := []string{"metricstore_password", "metricstore_delete_key", "sre_agent_shared_secret"}
	labels := []string{"metricstore password", "metricstore delete key", "sre-agent shared secret"}
	minted := map[string][]byte{}
	var outputs []string
	for i, verb := range []string{"created", "kept"} {
		code, out, errOut := runTool(t, initArgs(permsFile())...)
		if code != 0 || !strings.Contains(out, "hostctl init: metricstore floor -storage.minFreeDiskSpaceBytes=1073741824\n") {
			t.Fatalf("run %d: exit %d, stdout %q, stderr %q; want exit 0 and the default floor in bytes", i+1, code, out, errOut)
		}
		outputs = append(outputs, out, errOut)
		for j, name := range names {
			if line := "hostctl init: " + labels[j] + " " + verb + " (secrets/" + name + ")\n"; !strings.Contains(out, line) {
				t.Errorf("run %d: stdout lacks %q", i+1, line)
			}
			data := readFile(t, filepath.Join(root, ".hostctl", "secrets", name))
			if minted[name] == nil {
				minted[name] = data
			} else if !bytes.Equal(data, minted[name]) {
				t.Errorf("a re-run replaced %s; init mints it once", name)
			}
		}
	}
	for _, name := range names {
		if !regexp.MustCompile(`^[0-9a-f]{64}\n$`).Match(minted[name]) {
			t.Errorf("%s holds %d bytes; want 64 lowercase hex characters and a newline", name, len(minted[name]))
		}
		if info, err := os.Stat(filepath.Join(root, ".hostctl", "secrets", name)); err != nil ||
			(runtime.GOOS != "windows" && info.Mode().Perm() != 0o644) {
			t.Errorf("%s stat %v; want mode 0644 (D-90)", name, err)
		}
		for _, o := range outputs {
			if strings.Contains(o, string(bytes.TrimSpace(minted[name]))) {
				t.Errorf("init printed %s", name)
			}
		}
	}
	if bytes.Equal(minted[names[0]], minted[names[1]]) || bytes.Equal(minted[names[0]], minted[names[2]]) {
		t.Error("two secrets are the same bytes; each is minted on its own")
	}
	shared := filepath.Join(root, ".hostctl", "secrets", names[2])
	if err := os.WriteFile(shared, nil, 0o644); err != nil { //nolint:gosec // G306: the mode hostctl itself writes
		t.Fatal(err)
	}
	code, out, errOut := runTool(t, initArgs(permsFile())...)
	if code != 1 || out != "" || !strings.Contains(errOut, "secrets/sre_agent_shared_secret is not a valid secret file") {
		t.Errorf("an empty shared secret: exit %d, stdout %q, stderr %q; want exit 1 naming the file", code, out, errOut)
	}
}
