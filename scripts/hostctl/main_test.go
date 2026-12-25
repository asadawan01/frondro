package main

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// The state-directory contract (spec §6.3), written out rather than taken from the constants.
var layout = []string{"", "pki/", "pki/ca.crt", "pki/ca.key", "pki/enroll.crt", "pki/enroll.key", "pki/server.crt", "pki/server.key"}

// setup gives each test a fresh cwd, every hostctl key unset, and TMP/TEMP/TMPDIR (G3) pointing at a
// directory that does not exist, so any os.TempDir write fails the run instead of passing
// unseen; t.Chdir follows t.TempDir so the cwd is restored before removal (G6). No t.Parallel.
func setup(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, key := range []string{"TMP", "TEMP", "TMPDIR"} {
		t.Setenv(key, filepath.Join(root, "tmp"))
	}
	t.Setenv("HOSTCTL_STATE_DIR", "")
	t.Setenv("NATS_TLS_SERVER_NAMES", "")
	t.Setenv("NATS_PUBLISH_ADDR", "")  // a developer's shell value would fail every pki run (L1-M1-I06 G4)
	t.Setenv("OBS_LOGS_MAX_BYTES", "") // ... and these would resize APP's JetStream disk (L1-M2-I08 gotcha 2)
	t.Setenv("OBS_EVENTS_MAX_BYTES", "")
	for _, key := range []string{logstoreMaxDiskEnv, logstoreRetentionEnv, logstoreMemoryPercentEnv, logstoreMemoryLimitEnv, backfillMaxAgeEnv} {
		t.Setenv(key, "") // ... and these would change init's store lines (L1-M8-I12)
	}
	for _, key := range []string{"PUBLISH_ADDR", "SESSION_SIGNING_KEY", "CENTRIFUGO_API_KEY", "CENTRIFUGO_TOKEN_SECRET", "CENTRIFUGO_PROXY_SECRET"} {
		t.Setenv(key, "") // ... and these would make every init refuse off loopback (spec L2-M4-I04 D9)
	}
	t.Chdir(root)
	return root
}

// credentialPatterns are the no-committed-credentials gate's seed and JWT classes, copied from
// scripts/check-committed-credentials/main.go (dash runs written -{5} so no pattern matches itself).
var credentialPatterns = map[string]*regexp.Regexp{
	"nkey-seed":      regexp.MustCompile(`\bS[OAUNCX][A-Z2-7]{56}\b`),
	"nats-jwt-block": regexp.MustCompile(`-{5}BEGIN NATS [A-Z]+ JWT-{5}`),
	"jwt":            regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*`),
}

// runTool runs hostctl and fails the test if any output carries PEM, a seed or a JWT (I04 D15;
// I05 §6.7).
func runTool(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	stdout, stderr = out.String(), errOut.String()
	for _, banned := range []string{"PRIVATE KEY", "BEGIN"} {
		if strings.Contains(stdout+stderr, banned) {
			t.Errorf("hostctl %q printed %q", args, banned)
		}
	}
	for class, re := range credentialPatterns {
		if re.MatchString(stdout + stderr) {
			t.Errorf("hostctl %q printed %s material", args, class)
		}
	}
	return code, stdout, stderr
}

func mustRun(t *testing.T, args ...string) string {
	t.Helper()
	code, out, errOut := runTool(t, args...)
	if code != 0 {
		t.Fatalf("hostctl %q: exit %d\nstdout: %s\nstderr: %s", args, code, out, errOut)
	}
	return out
}

func setNow(t *testing.T, tm time.Time) {
	t.Helper()
	orig := now
	now = func() time.Time { return tm }
	t.Cleanup(func() { now = orig })
}

// snapshot maps every path under root (relative, slash-separated, directories ending in "/") to
// its content.
func snapshot(t *testing.T, root string) map[string]string {
	t.Helper()
	snap := map[string]string{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel = filepath.ToSlash(rel); d.IsDir() {
			snap[strings.TrimPrefix(rel+"/", "./")] = ""
			return nil
		}
		data, err := os.ReadFile(path) //nolint:gosec // G304: a file under the test's own TempDir
		snap[rel] = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func readCertFile(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: a file under the test's own TempDir
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("%s holds no PEM block", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func leaf(t *testing.T, state string) *x509.Certificate {
	t.Helper()
	return readCertFile(t, filepath.Join(state, "pki", "server.crt"))
}

// verifyName verifies the leaf for name the way a NATS client does: ca.crt only, ServerAuth.
func verifyName(t *testing.T, state, name string) error {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(state, "pki", "ca.crt")) //nolint:gosec // G304: the test's own state directory
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(data) {
		t.Fatalf("ca.crt unusable as a client CA: %v", err)
	}
	_, err = leaf(t, state).Verify(x509.VerifyOptions{DNSName: name, Roots: roots,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, CurrentTime: now()})
	return err
}

// TestPKIWritesOnlyUnderStateDir: every created path lies under the resolved state directory
// (process env > -env-file > .hostctl in the cwd), nothing reaches TMP, no temp file survives
// (AC4, AC1; invariant 2).
func TestPKIWritesOnlyUnderStateDir(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, root string) (args []string, state string)
	}{
		{"default", func(_ *testing.T, root string) ([]string, string) {
			return []string{"pki", "-env-file", ""}, filepath.Join(root, ".hostctl")
		}},
		{"precedence", func(t *testing.T, root string) ([]string, string) {
			if err := os.Mkdir(filepath.Join(root, "conf"), 0o700); err != nil {
				t.Fatal(err)
			}
			envFile := "HOSTCTL_STATE_DIR=" + filepath.Join(root, "a") + "\nNATS_TLS_SERVER_NAMES=from-file.example\n"
			if err := os.WriteFile(filepath.Join(root, "conf", "h.env"), []byte(envFile), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("HOSTCTL_STATE_DIR", filepath.Join(root, "b"))
			return []string{"pki", "-env-file", filepath.Join("conf", "h.env")}, filepath.Join(root, "b")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			args, state := tc.prepare(t, root)
			before := snapshot(t, root)
			mustRun(t, args...)
			after := snapshot(t, root)

			prefix := filepath.Base(state) + "/"
			var inState []string
			for path, data := range after {
				if strings.HasPrefix(path, prefix) {
					inState = append(inState, strings.TrimPrefix(path, prefix))
				} else if old, ok := before[path]; !ok || old != data {
					t.Errorf("%s was written outside the state directory %s", path, state)
				}
			}
			for path := range before {
				if _, ok := after[path]; !ok {
					t.Errorf("%s was removed", path)
				}
			}
			if slices.Sort(inState); !slices.Equal(inState, layout) {
				t.Errorf("state directory holds %q; want exactly %q (no temp file survives)", inState, layout)
			}
			if _, err := os.Stat(filepath.Join(root, "tmp")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("TMP was created (err %v); hostctl must never write to os.TempDir", err)
			}
			if tc.name == "precedence" {
				if _, err := os.Stat(filepath.Join(root, "a")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("the -env-file state directory exists (err %v); the process env must win", err)
				}
				if !slices.Contains(leaf(t, state).DNSNames, "from-file.example") {
					t.Errorf("leaf DNS names %q lack the -env-file entry", leaf(t, state).DNSNames)
				}
			}
		})
	}
}

// TestPKIOwnerOnlyModes: directories 0700, keys 0600, certificates 0644, re-asserted on a re-run
// without rewriting content (AC4).
func TestPKIOwnerOnlyModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX modes not enforced by windows; card scopes owner-only to 'where the OS allows' (spec D10): n/a, not blocked")
	}
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	want := map[string]fs.FileMode{"": 0o700, "pki": 0o700, "pki/ca.key": 0o600, "pki/server.key": 0o600,
		"pki/ca.crt": 0o644, "pki/server.crt": 0o644, "pki/enroll.crt": 0o644, "pki/enroll.key": 0o644} // the key: L2-M5-I08 D10
	check := func(when string) {
		for rel, mode := range want {
			info, err := os.Stat(filepath.Join(state, rel))
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != mode {
				t.Errorf("%s: %q mode %v; want %v", when, rel, info.Mode().Perm(), mode)
			}
		}
	}
	mustRun(t, "pki", "-env-file", "")
	check("first run")
	before := snapshot(t, state)
	if err := os.Chmod(filepath.Join(state, "pki", "ca.key"), 0o644); err != nil { //nolint:gosec // G302: loosened on purpose
		t.Fatal(err)
	}
	if err := os.Chmod(state, 0o755); err != nil { //nolint:gosec // G302: loosened on purpose; the re-run must repair it
		t.Fatal(err)
	}
	mustRun(t, "pki", "-env-file", "")
	check("re-run")
	if !maps.Equal(before, snapshot(t, state)) {
		t.Error("the re-run changed file content; a mode repair must not rewrite files")
	}
}

// TestDispatch: help exits 0 on stdout and lists every subcommand, a missing or unknown
// subcommand, a stray argument or a missing host id exits 2 on stderr, and none of them creates
// the state directory (I04 AC5, D15; I05 AC8).
func TestDispatch(t *testing.T) {
	root := setup(t)
	const listed = "\n  pki "
	for _, step := range []struct {
		args               []string
		code               int
		inStdout, inStderr string
	}{
		{nil, 2, "", listed},
		{[]string{"bogus"}, 2, "", `"bogus"`},
		{[]string{"help"}, 0, listed, ""},
		{[]string{"-h"}, 0, listed, ""},
		{[]string{"--help"}, 0, listed, ""},
		{[]string{"pki", "-h"}, 0, "", "-env-file"},
		{[]string{"pki", "extra"}, 2, "", "extra"},
		{[]string{"help"}, 0, "\n  init ", ""},
		{[]string{"help"}, 0, "\n  add ", ""},
		{[]string{"init", "-h"}, 0, "", "-env-file"},
		{[]string{"add", "-h"}, 0, "", "-env-file"},
		{[]string{"init", "extra"}, 2, "", "extra"},
		{[]string{"add"}, 2, "", "host id"},
		{[]string{"help"}, 0, "\n  remove ", ""},
		{[]string{"help"}, 0, "\n  rotate ", ""},
		{[]string{"help"}, 0, "\n  check ", ""},
		{[]string{"remove", "-h"}, 0, "", "-env-file"},
		{[]string{"rotate", "-h"}, 0, "", "-env-file"},
		{[]string{"check", "-h"}, 0, "", "-env-file"},
		{[]string{"check", "extra"}, 2, "", "extra"},
		{[]string{"remove"}, 2, "", "host id"},
		{[]string{"help"}, 0, "\n  bundle ", ""},
		{[]string{"bundle", "-h"}, 0, "", "-env-file"},
	} {
		code, out, errOut := runTool(t, step.args...)
		okOut := (step.inStdout == "" && out == "") || (step.inStdout != "" && strings.Contains(out, step.inStdout))
		okErr := (step.inStderr == "" && errOut == "") || (step.inStderr != "" && strings.Contains(errOut, step.inStderr))
		if code != step.code || !okOut || !okErr {
			t.Errorf("hostctl %q: exit %d, stdout %q, stderr %q; want exit %d, stdout with %q, stderr with %q",
				step.args, code, out, errOut, step.code, step.inStdout, step.inStderr)
		}
	}
	if _, err := os.Stat(filepath.Join(root, ".hostctl")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("dispatch created .hostctl (err %v)", err)
	}
}
