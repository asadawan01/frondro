package main

import (
	"bytes"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// The committed unit and env template, resolved before any test changes the working directory.
var (
	agentUnitFile     = filepath.Join(repoRoot, filepath.FromSlash(agentUnitPath))
	agentTemplateFile = filepath.Join(repoRoot, filepath.FromSlash(agentEnvTemplate))
)

// bundleHost is a state with host_03 added and the dev PKI, plus the env file bundle reads; the
// two copied keys come from that file, never from the developer's shell.
func bundleHost(t *testing.T) (root, state, envFile string) {
	t.Helper()
	root = setup(t)
	t.Setenv(heartbeatIntervalEnv, "")
	t.Setenv(logLevelEnv, "")
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("host_03")...)
	mustRun(t, "pki", "-env-file=")
	envFile = filepath.Join(root, "bundle.env")
	if err := os.WriteFile(envFile, []byte("AGENT_HEARTBEAT_INTERVAL=7s\nLOG_LEVEL=debug\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return root, filepath.Join(root, ".hostctl"), envFile
}

func bundleArgs(envFile string, rest ...string) []string {
	return append([]string{"bundle", "-env-file=" + envFile, "-unit=" + agentUnitFile, "-env-example=" + agentTemplateFile}, rest...)
}

// envValues is agent.env's uncommented KEY=value lines.
func envValues(t *testing.T, path string) map[string]string {
	t.Helper()
	values := map[string]string{}
	for _, line := range strings.Split(string(readFile(t, path)), "\n") {
		if key, value, ok := strings.Cut(strings.TrimSuffix(line, "\r"), "="); ok && !strings.HasPrefix(key, "#") {
			values[key] = value
		}
	}
	return values
}

// TestBundleWritesHostBundle (T1): exactly the five §6.1 files with their modes under
// bundles/host_03/ only; byte copies of the unit, CA and current .creds; agent.env filled per
// §6.2.3 with every other template line kept; the README's egress rule names the literal NATS
// host:port; a re-run is byte-identical (AC2; D1, D2, D6, D9, D13-D15; invariants 2, 7).
func TestBundleWritesHostBundle(t *testing.T) {
	_, state, envFile := bundleHost(t)
	dir := filepath.Join(state, "bundles", "host_03")
	outside := func() map[string]string {
		snap := snapshot(t, state)
		maps.DeleteFunc(snap, func(path, _ string) bool { return strings.HasPrefix(path, "bundles/") })
		return snap
	}
	before := outside()

	out := mustRun(t, bundleArgs(envFile, "host_03")...)
	if !maps.Equal(before, outside()) {
		t.Error("bundle changed the state directory outside bundles/")
	}
	if names := listNames(t, filepath.Join(state, "bundles")); !slices.Equal(names, []string{"host_03"}) {
		t.Errorf("bundles/ holds %q; want only host_03", names)
	}
	want := []string{"README.md", "agent-host_03.creds", "agent.env", "ca.crt", "docker-compose.yml"}
	if names := listNames(t, dir); !slices.Equal(names, want) {
		t.Errorf("the bundle holds %q; want exactly %q (no temp file survives)", names, want)
	}
	if runtime.GOOS != "windows" { // POSIX modes only (I04 D10): n/a on windows, not blocked
		modes := map[string]fs.FileMode{"bundles": 0o700, "bundles/host_03": 0o700}
		for _, name := range want {
			modes["bundles/host_03/"+name] = 0o644 // uid 65532 reads the single-file bind; the 0700 directory guards it
		}
		for rel, mode := range modes {
			info, err := os.Stat(filepath.Join(state, filepath.FromSlash(rel)))
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != mode {
				t.Errorf("%s: mode %v; want %v", rel, info.Mode().Perm(), mode)
			}
		}
	}
	for name, src := range map[string]string{"docker-compose.yml": agentUnitFile, "ca.crt": filepath.Join(state, "pki", "ca.crt"),
		"agent-host_03.creds": filepath.Join(state, "creds", "agent-host_03.creds")} {
		if !bytes.Equal(readFile(t, filepath.Join(dir, name)), readFile(t, src)) {
			t.Errorf("%s is not a byte copy of %s", name, src)
		}
	}

	owned := map[string]string{"HOST_ID": "host_03", "NATS_URL": "tls://127.0.0.1:4222", "NATS_TLS_SERVER_NAME": "127.0.0.1",
		"DOCKER_SOCKET_GID": "", "AGENT_HEARTBEAT_INTERVAL": "7s", "LOG_LEVEL": "debug"}
	tmpl := strings.Split(string(readFile(t, agentTemplateFile)), "\n")
	got := strings.Split(string(readFile(t, filepath.Join(dir, "agent.env"))), "\n")
	if len(got) != len(tmpl) {
		t.Fatalf("agent.env has %d lines; the template has %d", len(got), len(tmpl))
	}
	filled := 0
	for i, line := range tmpl {
		key, _, _ := strings.Cut(line, "=")
		if value, ok := owned[key]; ok {
			filled++
			if strings.TrimSuffix(got[i], "\r") != key+"="+value {
				t.Errorf("agent.env line %d is %q; want the bare %s=%s", i+1, got[i], key, value)
			}
		} else if got[i] != line {
			t.Errorf("agent.env line %d is %q; want the template's %q", i+1, got[i], line)
		}
	}
	if filled != len(owned) {
		t.Errorf("agent.env filled %d owned lines; want %d", filled, len(owned))
	}

	readme := string(readFile(t, filepath.Join(dir, "README.md")))
	for _, s := range []string{"outbound TCP", "`127.0.0.1:4222`", "--env-file agent.env", "docker load -i agent-image.tar"} {
		if !strings.Contains(readme, s) {
			t.Errorf("README.md lacks %q", s)
		}
	}
	if strings.Contains(readme, "nats://") {
		t.Error("README.md names a plaintext NATS URL")
	}
	for _, s := range []string{"notice: NATS_URL is loopback", "notice: DOCKER_SOCKET_GID is empty"} {
		if !strings.Contains(out, s) {
			t.Errorf("stdout lacks %q\n%s", s, out)
		}
	}
	_, printed, _ := strings.Cut(out, "hostctl bundle: bundle directory ") // make agent-bundle parses this line (D16)
	printed, _, _ = strings.Cut(printed, "\n")
	if a, errA := os.Stat(printed); errA != nil || !os.SameFile(a, statDir(t, dir)) {
		t.Errorf("stdout's bundle directory line names %q (err %v); want %s", printed, errA, dir)
	}

	first := snapshot(t, dir)
	mustRun(t, bundleArgs(envFile, "host_03")...)
	if !maps.Equal(first, snapshot(t, dir)) {
		t.Error("a second bundle run changed the bundle")
	}
}

// TestBundleFlagsAndRotation (T2): -server sets NATS_URL and the README's egress host:port while
// the server name stays NATS_PUBLISH_ADDR; -docker-gid fills the group. After a plain rotate the
// bundle packs the new .creds, even with an unreadable rotation record, which it never reads
// (AC2; D6, D10, D14; spec L1-M3-I09 H3; invariant 7).
func TestBundleFlagsAndRotation(t *testing.T) {
	_, state, envFile := bundleHost(t)
	dir := filepath.Join(state, "bundles", "host_03")
	out := mustRun(t, bundleArgs(envFile, "-server", "tls://host.docker.internal:4222", "-docker-gid", "0", "host_03")...)
	env := envValues(t, filepath.Join(dir, "agent.env"))
	if env["NATS_URL"] != "tls://host.docker.internal:4222" || env["NATS_TLS_SERVER_NAME"] != "127.0.0.1" || env["DOCKER_SOCKET_GID"] != "0" {
		t.Errorf("agent.env NATS_URL %q, NATS_TLS_SERVER_NAME %q, DOCKER_SOCKET_GID %q; want the -server URL, 127.0.0.1, 0",
			env["NATS_URL"], env["NATS_TLS_SERVER_NAME"], env["DOCKER_SOCKET_GID"])
	}
	if !strings.Contains(string(readFile(t, filepath.Join(dir, "README.md"))), "`host.docker.internal:4222`") {
		t.Error("README.md's egress rule does not name the -server host:port")
	}
	if strings.Contains(out, "notice:") {
		t.Errorf("a non-loopback -server with -docker-gid printed a notice\n%s", out)
	}
	oldCreds := readFile(t, filepath.Join(dir, "agent-host_03.creds"))

	mustRun(t, "rotate", "-env-file=", "host_03")
	writeRecord(t, state, "host_03", "not a JWT")
	mustRun(t, bundleArgs(envFile, "host_03")...)
	packed := readFile(t, filepath.Join(dir, "agent-host_03.creds"))
	if !bytes.Equal(packed, stateFile(t, state, "creds/agent-host_03.creds")) || bytes.Equal(packed, oldCreds) {
		t.Error("after rotate, the bundle's .creds is not the new creds/agent-host_03.creds")
	}
}

// TestBundleRefusals (T3a-f): invalid input exits 2 and an unusable state exits 1, each naming the
// cause on stderr, and neither creates <state>/bundles (AC2; §6.2.1, D10, D11; invariant 10).
func TestBundleRefusals(t *testing.T) {
	root, state, envFile := bundleHost(t)
	noGID := filepath.Join(root, "no-gid.env.example")
	var kept []string
	for _, line := range strings.Split(string(readFile(t, agentTemplateFile)), "\n") {
		if !strings.HasPrefix(line, "DOCKER_SOCKET_GID=") {
			kept = append(kept, line)
		}
	}
	offCert := filepath.Join(root, "off-cert.env")
	for path, data := range map[string]string{noGID: strings.Join(kept, "\n"), offCert: "NATS_PUBLISH_ADDR=192.0.2.10\n"} {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []struct {
		name    string
		prepare func(t *testing.T)
		args    []string
		code    int
		inErr   string
	}{
		{"a_plaintext_server", nil, bundleArgs(envFile, "-server", "nats://127.0.0.1:4222", "host_03"), 2, "want tls://host:port"},
		{"b_bad_docker_gid", nil, bundleArgs(envFile, "-docker-gid", "abc", "host_03"), 2, "-docker-gid"},
		{"c_template_lacks_owned_key", nil, append(bundleArgs(envFile), "-env-example="+noGID, "host_03"), 2, "DOCKER_SOCKET_GID=0"},
		{"d_unregistered_host", nil, bundleArgs(envFile, "host_09"), 1, "not registered"},
		{"f_publish_addr_not_on_cert", nil, bundleArgs(offCert, "host_03"), 1, "is not on pki/server.crt"},
		{"e_no_identity", func(t *testing.T) { // last: the identity is gone for good
			if err := os.Remove(filepath.Join(state, "creds", "agent-host_03.creds")); err != nil {
				t.Fatal(err)
			}
		}, bundleArgs(envFile, "host_03"), 1, "has no identity"},
	} {
		if row.prepare != nil {
			row.prepare(t)
		}
		code, out, errOut := runTool(t, row.args...)
		if code != row.code || out != "" || !strings.Contains(errOut, row.inErr) {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit %d naming %q", row.name, code, out, errOut, row.code, row.inErr)
		}
		if _, err := os.Stat(filepath.Join(state, "bundles")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s: <state>/bundles exists (err %v); a refusal creates nothing", row.name, err)
		}
	}
}

func statDir(t *testing.T, dir string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// listNames is dir's sorted entry names.
func listNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}
