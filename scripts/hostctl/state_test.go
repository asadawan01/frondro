package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/conf"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/natsgrants"
)

// repoRoot is resolved at package init, before any test changes the working directory. The
// repository files are only ever read.
var repoRoot = func() string {
	wd, err := os.Getwd()
	if err != nil {
		panic(err)
	}
	return filepath.Join(wd, "..", "..")
}()

func permsFile() string  { return filepath.Join(repoRoot, filepath.FromSlash(natsgrants.Path)) }
func seedFile() string   { return filepath.Join(repoRoot, filepath.FromSlash(registrySeedPath)) }
func serverConf() string { return filepath.Join(repoRoot, filepath.FromSlash(serverConfPath)) }

// initArgs is `init` on the committed stream definitions and server conf.
func initArgs(perms string) []string {
	return []string{"init", "-env-file=", "-permissions=" + perms,
		"-streams=" + filepath.Join(repoRoot, filepath.FromSlash(streamsPath)), "-server-conf=" + serverConf()}
}

// addArgs is `add` with the committed seed; rest is the flags, then the host id.
func addArgs(rest ...string) []string {
	return append([]string{"add", "-env-file=", "-registry-seed=" + seedFile()}, rest...)
}

func readFile(t *testing.T, p string) []byte {
	t.Helper()
	data, err := os.ReadFile(p) //nolint:gosec // G304: a test-owned path
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func stateFile(t *testing.T, state, rel string) []byte {
	t.Helper()
	return readFile(t, filepath.Join(state, filepath.FromSlash(rel)))
}

func loadGrants(t *testing.T) natsgrants.File {
	t.Helper()
	f, err := natsgrants.Load(permsFile())
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func loadApp(t *testing.T, state string) *jwt.AccountClaims {
	t.Helper()
	c, err := jwt.DecodeAccountClaims(string(bytes.TrimSpace(stateFile(t, state, "shared/app.jwt"))))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func seedPub(t *testing.T, state, name string) string {
	t.Helper()
	kp, err := nkeys.FromSeed(bytes.TrimSpace(stateFile(t, state, "operator/"+name+".nk")))
	if err != nil {
		t.Fatalf("operator/%s.nk: %v", name, err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	return pub
}

// credsClaims reads a .creds file back with jwt/v2 and requires its seed to match its subject.
func credsClaims(t *testing.T, data []byte) *jwt.UserClaims {
	t.Helper()
	token, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	kp, err := jwt.ParseDecoratedUserNKey(data)
	if err != nil {
		t.Fatal(err)
	}
	if pub, err := kp.PublicKey(); err != nil || pub != uc.Subject {
		t.Fatalf("the .creds seed does not match its subject %s", uc.Subject)
	}
	return uc
}

// signerScope is APP's one signing key, which must be a *jwt.UserScope with role agent.
func signerScope(t *testing.T, app *jwt.AccountClaims, signerPub string) *jwt.UserScope {
	t.Helper()
	s, ok := app.SigningKeys.GetScope(signerPub)
	us, isUser := s.(*jwt.UserScope)
	if len(app.SigningKeys) != 1 || !ok || !isUser || us.Role != "agent" {
		t.Fatalf("APP signing keys %v; want exactly the agent-signer key as a scope with role agent", app.SigningKeys)
	}
	return us
}

func respMatches(r *jwt.ResponsePermission, want *natsgrants.Responses) bool {
	if r == nil || want == nil {
		return r == nil && want == nil
	}
	return r.MaxMsgs == want.Max && r.Expires == want.TTL
}

func parseInclude(t *testing.T, state string) map[string]any {
	t.Helper()
	m, err := conf.Parse(string(stateFile(t, state, "nats/operator.conf"))) // never ProcessConfigFile (G3)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// permissionsFixture is the real permissions.json, decoded, edited by mutate and written to a
// temp file; fixtures only remove or add keys, they never write a grant (G5).
func permissionsFixture(t *testing.T, mutate func(m map[string]any)) string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(readFile(t, permsFile()), &m); err != nil {
		t.Fatal(err)
	}
	mutate(m)
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "permissions.json")
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func dropLast(m map[string]any, keys ...string) {
	for _, k := range keys[:len(keys)-1] {
		m = m[k].(map[string]any)
	}
	list := m[keys[len(keys)-1]].([]any)
	m[keys[len(keys)-1]] = list[:len(list)-1]
}

// dropUser is a permissionsFixture mutation removing one users entry: a state made before it existed.
func dropUser(name string) func(m map[string]any) {
	return func(m map[string]any) { delete(m["users"].(map[string]any), name) }
}

// TestInitAddKeepSecretsInStateDir: init and add write only under the state directory, leave no
// temp file, and credential material lands exactly where §6.2 puts it: seeds in operator/*.nk and
// creds/ and in issuer/, JWTs also in operator/*.jwt, shared/app.jwt and the include, nothing in registry/ (AC1,
// AC7; inv. 2).
func TestInitAddKeepSecretsInStateDir(t *testing.T) {
	root := setup(t)
	before := snapshot(t, root)
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("host_03")...)
	after := snapshot(t, root)

	found := map[string][]string{}
	for p, data := range after {
		if old, ok := before[p]; !strings.HasPrefix(p, ".hostctl/") && (!ok || old != data) {
			t.Errorf("%s was written outside the state directory", p)
		}
		if strings.Contains(path.Base(p), ".tmp-") {
			t.Errorf("temp file %s survived", p)
		}
		for class, re := range credentialPatterns {
			if re.MatchString(data) {
				found[class] = append(found[class], strings.TrimPrefix(p, ".hostctl/"))
			}
		}
	}
	if _, err := os.Stat(filepath.Join(root, "tmp")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("TMP was created (err %v); hostctl must never write to os.TempDir", err)
	}
	var creds []string
	for _, u := range append(loadGrants(t).UserNames(), "agent-host_03") {
		creds = append(creds, "creds/"+u+".creds")
	}
	creds = append(creds, "issuer/system.creds") // L2-M5-I08 §6.1
	want := map[string][]string{
		"nkey-seed": append([]string{"operator/agent-signer.nk", "operator/app.nk", "operator/operator.nk", "operator/sys.nk",
			"issuer/operator-signing.nk"}, creds...),
		"jwt": append([]string{"nats/operator.conf", "shared/app.jwt", "operator/operator.jwt", "operator/sys.jwt",
			"shared/bundled/agent-host_03.jwt"}, // L2-M5-B11 §6.1: the host's JWT alone
			creds...),
		"nats-jwt-block": creds,
	}
	for class := range credentialPatterns {
		got, exp := slices.Sorted(slices.Values(found[class])), slices.Sorted(slices.Values(want[class]))
		if !slices.Equal(got, exp) {
			t.Errorf("%s material in %q; want exactly %q", class, got, exp)
		}
	}
}

// TestStateModes: the §6.2 modes, exactly these paths, and a re-run of init and add -exist-ok
// repairs every loosened mode (AC7; D8).
func TestStateModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX modes are not enforced by windows (D-88, G7): n/a, not blocked")
	}
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	want := map[string]fs.FileMode{"": 0o700, "operator": 0o700, "creds": 0o700, "nats": 0o700, "registry": 0o755, "install": 0o755,
		"nats/operator.conf": 0o644, "registry/persistence.json": 0o644, "creds/agent-host_03.creds": 0o644,
		"secrets": 0o700, "secrets/logstore_password": 0o644, "secrets/logstore_delete_key": 0o644, // L1-M8-I12 D4; L1-M9-B28 D4
		"secrets/metricstore_password": 0o644, "secrets/metricstore_delete_key": 0o644, // L2-M1-I01 D9
		"secrets/sre_agent_shared_secret": 0o644,                                                 // L2-M3-S08 D3 (D-90: nonroot sre-agent and web read it)
		"admin_password":                  0o600,                                                 // X08-T6 (L2-M4-X08 D3)
		"shared":                          0o700, "shared/.lock": 0o600, "shared/app.jwt": 0o600} // L2-M5-I07 §6.1
	maps.Copy(want, map[string]fs.FileMode{"issuer": 0o700, "issuer/operator-signing.nk": 0o600, "issuer/system.creds": 0o600,
		"secrets/issuer_shared_secret": 0o644,                                             // L2-M5-I08 §6.1
		"shared/bundled":               0o700, "shared/bundled/agent-host_03.jwt": 0o600}) // L2-M5-B11 §6.1
	for _, name := range identitystate.OperatorFiles() {
		want["operator/"+name] = 0o600
	}
	for _, u := range loadGrants(t).UserNames() {
		want["creds/"+u+".creds"] = 0o644
	}
	check := func(when string) {
		got := map[string]fs.FileMode{}
		err := filepath.WalkDir(state, func(p string, _ fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			info, err := os.Lstat(p)
			rel, _ := filepath.Rel(state, p)
			got[strings.TrimPrefix(filepath.ToSlash(rel), ".")] = info.Mode().Perm()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		for rel, mode := range want {
			if got[rel] != mode {
				t.Errorf("%s: %q mode %v; want %v", when, rel, got[rel], mode)
			}
		}
		if len(got) != len(want) {
			t.Errorf("%s: the state holds %d paths; want exactly %d (§6.2)", when, len(got), len(want))
		}
		for rel := range want { // as root, what the issuer mounts is its user's and nothing else is (L2-M5-B11 D15)
			top, _, _ := strings.Cut(rel, "/")
			uid := os.Geteuid()
			if uid == 0 && (slices.Contains([]string{"shared", "issuer", "nats", "registry"}, top) || rel == "operator/agent-signer.nk") {
				uid = 65532
			}
			if got := ownerOf(t, filepath.Join(state, filepath.FromSlash(rel))); got != uid {
				t.Errorf("%s: %q belongs to %d; want %d", when, rel, got, uid)
			}
		}
	}
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("host_03")...)
	check("first run")
	err := filepath.WalkDir(state, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		mode := fs.FileMode(0o666)
		if d.IsDir() {
			mode = 0o777
		}
		return os.Chmod(p, mode) //nolint:gosec // G302: loosened on purpose; the re-run must repair it
	})
	if err != nil {
		t.Fatal(err)
	}
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("-exist-ok", "host_03")...)
	check("re-run")
}

// waitNextSecond returns once time.Now is in a later second than iat (jwt stamps whole seconds).
func waitNextSecond(iat int64) {
	for time.Now().Unix() <= iat {
		time.Sleep(50 * time.Millisecond)
	}
}
