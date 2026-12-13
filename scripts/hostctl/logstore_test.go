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

// T1a-e (spec L1-M8-I12 AC3; D2, D3, D18): init derives exactly one store disk flag from
// LOGSTORE_MAX_DISK, refuses a bad store setting with exit 2 naming its key before anything is
// written, and warns when a shortened retention needs a backfill floor.
func TestInitLogstoreSettings(t *testing.T) {
	const bytesFlag, percentFlag = "-retention.maxDiskSpaceUsageBytes=", "-retention.maxDiskUsagePercent="
	for _, tc := range []struct {
		name, env string
		code      int
		inOut     []string // substrings of stdout (exit 0) or stderr (exit 2)
		notInOut  string
	}{
		{"a_unset_is_5GB_in_bytes", "", 0, []string{"hostctl init: logstore disk limit " + bytesFlag + "5368709120\n"}, percentFlag},
		{"b_percent_maps_to_the_percent_flag", "LOGSTORE_MAX_DISK=80%\n", 0,
			[]string{"hostctl init: logstore disk limit " + percentFlag + "80\n"}, bytesFlag},
		{"c_GiB_is_refused", "LOGSTORE_MAX_DISK=5GiB\n", 2, []string{"LOGSTORE_MAX_DISK", `"5GiB"`}, ""},
		{"d_every_bad_value_named", "LOGSTORE_RETENTION=12\nLOGSTORE_MEMORY_PERCENT=0\nLOGSTORE_MEMORY_LIMIT=2G\n", 2,
			[]string{`LOGSTORE_RETENTION "12"`, `LOGSTORE_MEMORY_PERCENT "0"`, `LOGSTORE_MEMORY_LIMIT "2G"`}, ""},
		{"e_shortened_retention_warns", "LOGSTORE_RETENTION=30d\n", 0, []string{"hostctl init: warning: LOGSTORE_RETENTION 30d drops rows " +
			"older than 720h; set LOG_ARCHIVE_BACKFILL_MAX_AGE=720h in .env and every agent.env (runbook §9)\n"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			envFile := filepath.Join(root, "store.env")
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
			if n := strings.Count(out, "hostctl init: logstore disk limit "); tc.code == 0 && n != 1 {
				t.Errorf("stdout has %d disk limit lines; want exactly one (never both flags)", n)
			}
			if tc.notInOut != "" && strings.Contains(out, tc.notInOut) {
				t.Errorf("stdout %q also carries %s", out, tc.notInOut)
			}
			if _, err := os.Stat(filepath.Join(root, ".hostctl")); tc.code != 0 && !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("a refused init created the state directory (err %v)", err)
			}
		})
	}
}

// T2 (AC3; D4, invariant 2): the first init mints secrets/logstore_password (64 hex + newline, 0644),
// a re-run keeps it byte for byte, and neither run prints it.
func TestInitLogstorePassword(t *testing.T) {
	root := setup(t)
	path := filepath.Join(root, ".hostctl", "secrets", "logstore_password")
	var outputs []string
	var minted []byte
	for i, verb := range []string{"created", "kept"} {
		code, out, errOut := runTool(t, initArgs(permsFile())...)
		if code != 0 || !strings.Contains(out, "hostctl init: logstore password "+verb+" (secrets/logstore_password)\n") {
			t.Fatalf("run %d: exit %d, stdout %q, stderr %q; want exit 0 and the password %s", i+1, code, out, errOut, verb)
		}
		outputs = append(outputs, out, errOut)
		if data := readFile(t, path); minted == nil {
			minted = data
		} else if !bytes.Equal(data, minted) {
			t.Error("a re-run replaced the password; init mints it once")
		}
	}
	if !regexp.MustCompile(`^[0-9a-f]{64}\n$`).Match(minted) {
		t.Errorf("logstore_password holds %d bytes; want 64 lowercase hex characters and a newline", len(minted))
	}
	if info, err := os.Stat(path); err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0o644) {
		t.Errorf("logstore_password stat %v; want mode 0644 (D-90)", err)
	}
	for _, o := range outputs {
		if secret := bytes.TrimSpace(minted); len(secret) > 0 && strings.Contains(o, string(secret)) {
			t.Error("init printed the log store password")
		}
	}
}
