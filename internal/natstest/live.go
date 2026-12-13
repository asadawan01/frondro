package natstest

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// LiveURL is the local compose stack's NATS client port over TLS (L1-M1-X03).
const LiveURL = "tls://127.0.0.1:4222"

// stateDirEnv is hostctl's state directory key; LiveCA and LiveCreds resolve it the way `make up` does.
const stateDirEnv = "HOSTCTL_STATE_DIR"

// LiveCA returns the absolute path of <HOSTCTL_STATE_DIR>/pki/ca.crt for the local stack. A
// missing or non-regular file is a blocked skip: the dev PKI is `make up`'s, never the test's.
func LiveCA(t testing.TB) string {
	t.Helper()
	ca := filepath.Join(liveStateDir(t), "pki", "ca.crt")
	//nolint:gosec // G703: the developer's own state directory (env or .env), stat only, in tests
	if info, err := os.Stat(ca); err != nil || !info.Mode().IsRegular() {
		t.Skipf("blocked: no dev CA at %s — run make up (it runs hostctl pki)", ca)
	}
	return ca
}

// LiveCreds returns the absolute path of <HOSTCTL_STATE_DIR>/creds/<identity>.creds for the
// local stack ("backend", "provisioner", "agent-host_01"), with the state directory resolved
// as LiveCA resolves it. A missing or non-regular file is a blocked skip: the credentials are
// make up's (hostctl init and add), never the test's.
func LiveCreds(t testing.TB, identity string) string {
	t.Helper()
	creds := filepath.Join(liveStateDir(t), "creds", identity+".creds")
	//nolint:gosec // G703: the developer's own state directory (env or .env), stat only, in tests
	if info, err := os.Stat(creds); err != nil || !info.Mode().IsRegular() {
		t.Skipf("blocked: no %s — run make up (it runs hostctl init and add)", creds)
	}
	return creds
}

// LiveAdminPassword returns the local install's admin password: <HOSTCTL_STATE_DIR>/admin_password,
// resolved as LiveCA resolves the state directory, trimmed (L2-M4-X08 D6). An install whose registry
// predates generated passwords has no such file; it still holds the seed's dev password, which is
// returned then. A non-regular or empty file fails the test. The password is never logged.
func LiveAdminPassword(t testing.TB) string {
	t.Helper()
	const devPassword = "dev-only-admin-password" //nolint:gosec // G101: the committed seed's public dev password (MVP D-29), for installs created before L2-M4-X08
	path := filepath.Join(liveStateDir(t), "admin_password")
	info, err := os.Lstat(path) //nolint:gosec // G703: the developer's own state directory (env or .env), in tests
	switch {
	case errors.Is(err, fs.ErrNotExist):
		t.Logf("natstest: no %s: an install created before L2-M4-X08; using the seed's dev password", path)
		return devPassword
	case err != nil:
		t.Fatalf("natstest: %v", err)
	case !info.Mode().IsRegular():
		t.Fatalf("natstest: %s is not a regular file", path)
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: the developer's own state file, Lstat-checked regular
	if err != nil {
		t.Fatalf("natstest: %v", err)
	}
	pw := strings.TrimSpace(string(data))
	if pw == "" {
		t.Fatalf("natstest: %s is empty", path)
	}
	return pw
}

// LiveEnv returns key from the process env, else the module-root .env (an uncommented KEY= line;
// an inline " #" comment and quotes stripped), else "". It never logs the value.
func LiveEnv(t testing.TB, key string) string {
	t.Helper()
	if v := os.Getenv(key); v != "" {
		return v
	}
	return dotEnvValue(filepath.Join(moduleRoot(t), ".env"), key)
}

// LivePublishURL is tls://<NATS_PUBLISH_ADDR>:4222, or tls://127.0.0.1:4222 when the key is
// unset — compose's own ${NATS_PUBLISH_ADDR:-127.0.0.1} (D-92). It is the only live helper that
// follows the publish address; LiveURL stays on loopback (spec L1-M1-X05 D11).
func LivePublishURL(t testing.TB) string {
	t.Helper()
	addr := LiveEnv(t, "NATS_PUBLISH_ADDR")
	if addr == "" {
		addr = "127.0.0.1"
	}
	return "tls://" + net.JoinHostPort(addr, "4222")
}

// liveStateDir resolves HOSTCTL_STATE_DIR through LiveEnv, else ".hostctl"; a relative value
// resolves against the module root (spec L1-M1-I04 D3, H3).
func liveStateDir(t testing.TB) string {
	t.Helper()
	dir := LiveEnv(t, stateDirEnv)
	if dir == "" {
		dir = ".hostctl"
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(moduleRoot(t), dir)
	}
	return dir
}

// moduleRoot walks up from the working directory to the directory holding go.mod.
func moduleRoot(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("natstest: getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("natstest: no go.mod above the test directory")
		}
		dir = parent
	}
}

// dotEnvValue returns key's value from the env file at path, or "" when the file or line is absent.
func dotEnvValue(path, key string) string {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the module-root .env, read-only
	if err != nil {
		return ""
	}
	value := ""
	for _, line := range strings.Split(string(data), "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), key+"="); ok {
			v, _, _ = strings.Cut(v, " #")
			value = strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	return value
}
