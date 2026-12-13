package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"golang.org/x/crypto/bcrypt"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/subjects"
)

// backendHost and backendDoc are the backend's registry schema (apps/backend/internal/persistence
// file.go:29-44), written out here so a drift in hostctl's mirror shows (R3).
type backendHost struct {
	HostID      string `json:"host_id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

type backendDoc struct {
	Comment string            `json:"_comment"`
	Users   []json.RawMessage `json:"users"`
	Hosts   []backendHost     `json:"hosts"`
}

func decodeStrict(t *testing.T, data []byte) backendDoc {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var doc backendDoc
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("registry does not decode strictly: %v", err)
	}
	return doc
}

func registryPath(state string) string { return filepath.Join(state, "registry", "persistence.json") }

// TestAddRejectsInvalidHostIDs: every id outside N3 (case, length, an IP, an FQDN, a space,
// empty, absent) exits 2 citing N3 and writes nothing (AC1, AC4; D9).
func TestAddRejectsInvalidHostIDs(t *testing.T) {
	root := setup(t)
	mustRun(t, initArgs(permsFile())...)
	before := snapshot(t, root)
	for _, id := range [][]string{{"Host_01"}, {strings.Repeat("a", 65)}, {"10.0.0.7"}, {"fe80::1"}, {"node.example.com"},
		{"a b"}, {""}, nil} {
		if code, out, errOut := runTool(t, addArgs(id...)...); code != 2 || out != "" || !strings.Contains(errOut, "N3") {
			t.Errorf("add %q: exit %d, stdout %q, stderr %q; want exit 2 citing N3", id, code, out, errOut)
		}
	}
	if !maps.Equal(before, snapshot(t, root)) {
		t.Error("a rejected id changed the state")
	}
	if _, err := os.Stat(filepath.Join(root, ".hostctl", "registry")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("registry/ exists after only rejected adds (err %v)", err)
	}
}

// TestAddMintsHostScopedAgent: agent-<id> carries exactly tag host:<id>, is issued by the agent
// scoped key for APP with no permissions of its own, and the key's template rendered for that tag
// equals File.RenderAgent(<id>), the gate's renderer; APP is untouched (AC1, AC5; D10a, J4).
func TestAddMintsHostScopedAgent(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	mustRun(t, initArgs(permsFile())...)
	f := loadGrants(t)
	appBefore := stateFile(t, state, "operator/app.jwt")
	app := loadApp(t, state)
	signerPub := seedPub(t, state, "agent-signer")
	scope := signerScope(t, app, signerPub)

	for _, id := range []string{strings.Repeat("a1_-", 16), "host_03"} {
		mustRun(t, addArgs(id)...)
		uc := credsClaims(t, stateFile(t, state, "creds/agent-"+id+".creds"))
		if uc.Name != "agent-"+id || !slices.Equal([]string(uc.Tags), []string{"host:" + id}) || uc.IssuerAccount != app.Subject ||
			uc.Issuer != signerPub || !uc.HasEmptyPermissions() {
			t.Errorf("%s: name %q tags %q issuer_account %s issuer %s empty %v; want agent-<id>, [host:<id>], APP, the signer, no permissions",
				id, uc.Name, uc.Tags, uc.IssuerAccount, uc.Issuer, uc.HasEmptyPermissions())
		}
		if err := scope.ValidateScopedSigner(uc); err != nil {
			t.Errorf("%s: the scope rejects the agent: %v", id, err)
		}
		tagHost := strings.TrimPrefix(uc.Tags[0], "host:")
		expand := func(list jwt.StringList) []string {
			out := make([]string, len(list))
			for i, g := range list {
				out[i] = strings.ReplaceAll(g, natsgrants.HostTag, tagHost)
			}
			return out
		}
		rendered, err := f.RenderAgent(id)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(expand(scope.Template.Pub.Allow), rendered.Publish) || !slices.Equal(expand(scope.Template.Sub.Allow), rendered.Subscribe) ||
			!respMatches(scope.Template.Resp, rendered.Responses) {
			t.Errorf("%s: the template rendered for its tag differs from File.RenderAgent", id)
		}
	}
	if !bytes.Equal(appBefore, stateFile(t, state, "operator/app.jwt")) {
		t.Error("add changed app.jwt; adding a user needs no account change (J4)")
	}
}

// TestAddExistingHostStates: a duplicate is refused unless -exist-ok, a seeded host is minted, an
// identity without an entry is registered, and no operator is refused; every refusal and every
// kept host leaves the state byte-unchanged (AC1, AC4; D4, D5).
func TestAddExistingHostStates(t *testing.T) {
	unchanged := func(t *testing.T, root string, before map[string]string) {
		if !maps.Equal(before, snapshot(t, root)) {
			t.Error("the state changed")
		}
	}
	addHost03 := func(t *testing.T, _ string) { mustRun(t, addArgs("host_03")...) }
	for _, tc := range []struct {
		name     string
		noInit   bool
		prepare  func(t *testing.T, state string)
		args     []string
		code     int
		inOutput []string
		check    func(t *testing.T, root string, before map[string]string)
	}{
		{"duplicate", false, addHost03, []string{"host_03"}, 1, []string{"already exists", "-exist-ok"}, unchanged},
		{"exist_ok", false, addHost03, []string{"-exist-ok", "host_03"}, 0, []string{"host host_03 kept"}, unchanged},
		{"seeded_host", false, nil, []string{"host_01"}, 0,
			[]string{"host host_01 added: identity minted", "registry entry kept"}, func(t *testing.T, root string, _ map[string]string) {
				got := decodeStrict(t, readFile(t, registryPath(filepath.Join(root, ".hostctl")))).Hosts
				if want := decodeStrict(t, readFile(t, seedFile())).Hosts; !slices.Equal(got, want) {
					t.Errorf("registry hosts %v; want the seed's %v", got, want)
				}
			}},
		{"identity_without_entry", false, func(t *testing.T, state string) {
			addHost03(t, state)
			doc := decodeStrict(t, readFile(t, registryPath(state)))
			doc.Hosts = doc.Hosts[:len(doc.Hosts)-1]
			data, _ := json.Marshal(doc)
			if err := os.WriteFile(registryPath(state), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}, []string{"host_03"}, 0, []string{"host host_03 registered: identity kept", "registry entry appended"},
			func(t *testing.T, root string, before map[string]string) {
				if after := snapshot(t, root); after[".hostctl/creds/agent-host_03.creds"] != before[".hostctl/creds/agent-host_03.creds"] {
					t.Error("the identity was re-minted")
				}
				hosts := decodeStrict(t, readFile(t, registryPath(filepath.Join(root, ".hostctl")))).Hosts
				if hosts[len(hosts)-1].HostID != "host_03" {
					t.Errorf("registry hosts %v; want host_03 appended", hosts)
				}
			}},
		{"no_operator", true, nil, []string{"host_03"}, 1, []string{"run hostctl init"}, unchanged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			state := filepath.Join(root, ".hostctl")
			if !tc.noInit {
				mustRun(t, initArgs(permsFile())...)
			}
			if tc.prepare != nil {
				tc.prepare(t, state)
			}
			before := snapshot(t, root)
			code, out, errOut := runTool(t, addArgs(tc.args...)...)
			if code != tc.code {
				t.Errorf("exit %d (stderr %q); want %d", code, errOut, tc.code)
			}
			for _, s := range tc.inOutput {
				if !strings.Contains(out+errOut, s) {
					t.Errorf("output %q lacks %q", out+errOut, s)
				}
			}
			tc.check(t, root, before)
		})
	}
}

// TestAddWritesRegistryWhereRecorded: the registry is <state>/registry/persistence.json, seeded
// from the committed file (users preserved, its hosts first), new hosts appended in order with
// their metadata; the committed seed and permissions.json are never written (AC1, AC6; S7, D1, D2).
func TestAddWritesRegistryWhereRecorded(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	sums := func() [2][32]byte {
		return [2][32]byte{sha256.Sum256(readFile(t, seedFile())), sha256.Sum256(readFile(t, permsFile()))}
	}
	sumsBefore := sums()
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("-name", "Edge box", "-description", "remote", "host_03")...)
	mustRun(t, addArgs("host_04")...)

	if entries, err := os.ReadDir(filepath.Join(state, "registry")); err != nil || len(entries) != 1 || entries[0].Name() != "persistence.json" {
		t.Errorf("registry/ holds %v (err %v); want only persistence.json", entries, err)
	}
	doc, seed := decodeStrict(t, readFile(t, registryPath(state))), decodeStrict(t, readFile(t, seedFile()))
	if !strings.Contains(doc.Comment, "hostctl") {
		t.Errorf("_comment %q is not hostctl's", doc.Comment)
	}
	if !reflect.DeepEqual(usersSansAdminHash(t, doc.Users), usersSansAdminHash(t, seed.Users)) { // X08-T5
		t.Error("registry users are not JSON-equal to the seed's apart from admin's password_hash")
	}
	wantHosts := append(slices.Clone(seed.Hosts), backendHost{"host_03", "Edge box", "remote"}, backendHost{"host_04", "host_04", ""})
	if !slices.Equal(doc.Hosts, wantHosts) {
		t.Errorf("registry hosts %v; want %v", doc.Hosts, wantHosts)
	}
	if sums() != sumsBefore {
		t.Error("the committed seed or permissions.json changed")
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestAddRejectsBadHostMetadata: a blank or 129-byte name, a 513-byte description and a flag after
// the id each exit 2 and write nothing (AC4, AC8).
func TestAddRejectsBadHostMetadata(t *testing.T) {
	root := setup(t)
	mustRun(t, initArgs(permsFile())...)
	before := snapshot(t, root)
	for _, args := range [][]string{{"-name", "", "host_03"}, {"-name", "   ", "host_03"}, {"-name", strings.Repeat("n", 129), "host_03"},
		{"-description", strings.Repeat("d", 513), "host_03"}, {"host_03", "-exist-ok"}} {
		if code, out, _ := runTool(t, addArgs(args...)...); code != 2 || out != "" {
			t.Errorf("add %q: exit %d, stdout %q; want exit 2", args, code, out)
		}
	}
	if !maps.Equal(before, snapshot(t, root)) {
		t.Error("rejected metadata changed the state")
	}
}

// TestAddRefusesUnusableRegistry: a missing seed, or a registry with an unknown field or a
// duplicate host, exits 1 naming the file, before any identity is minted (AC6; §6.5).
func TestAddRefusesUnusableRegistry(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	mustRun(t, initArgs(permsFile())...)
	seedWith := func(mutate func(m map[string]any)) []byte {
		var m map[string]any
		if err := json.Unmarshal(readFile(t, seedFile()), &m); err != nil {
			t.Fatal(err)
		}
		mutate(m)
		return mustJSON(t, m)
	}
	noAdmin := filepath.Join(t.TempDir(), "seed.json")
	if err := os.WriteFile(noAdmin, seedWith(func(m map[string]any) {
		m["users"].([]any)[0].(map[string]any)["username"] = "root"
	}), 0o600); err != nil {
		t.Fatal(err)
	}
	pwPath := filepath.Join(state, adminPasswordName)
	for _, step := range []struct {
		name, seed, inErr string
		registry          []byte
		pwDir             bool
	}{
		{"missing_seed", filepath.Join(root, "missing.json"), "registry seed", nil, false},
		// X08-T4: while no registry exists (rows below leave one behind).
		{"admin_password_not_a_file", seedFile(), adminPasswordName, nil, true},
		{"seed_without_admin", noAdmin, `no user "admin"`, nil, false},
		{"unknown_field", seedFile(), registryPath(state), seedWith(func(m map[string]any) { m["extra"] = 1 }), false},
		{"duplicate_host", seedFile(), registryPath(state), seedWith(func(m map[string]any) {
			hosts := m["hosts"].([]any)
			m["hosts"] = append(hosts, hosts[0])
		}), false},
	} {
		if step.pwDir {
			if err := os.Mkdir(pwPath, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		if step.registry != nil {
			if err := os.MkdirAll(filepath.Dir(registryPath(state)), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(registryPath(state), step.registry, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		before := snapshot(t, root)
		args := []string{"add", "-env-file=", "-registry-seed=" + step.seed, "host_03"}
		if code, _, errOut := runTool(t, args...); code != 1 || !strings.Contains(errOut, step.inErr) {
			t.Errorf("%s: exit %d, stderr %q; want exit 1 naming %s", step.name, code, errOut, step.inErr)
		}
		if !maps.Equal(before, snapshot(t, root)) {
			t.Errorf("%s: an unusable registry still changed the state", step.name)
		}
		if err := os.RemoveAll(pwPath); err != nil {
			t.Fatal(err)
		}
	}
}

// adminFields is the registry user named admin, decoded.
func adminFields(t *testing.T, users []json.RawMessage) map[string]any {
	t.Helper()
	for _, raw := range users {
		var u map[string]any
		if err := json.Unmarshal(raw, &u); err != nil {
			t.Fatal(err)
		}
		if u["username"] == "admin" {
			return u
		}
	}
	t.Fatal("no user admin")
	return nil
}

// usersSansAdminHash is users as JSON values with admin's password_hash removed.
func usersSansAdminHash(t *testing.T, users []json.RawMessage) []any {
	t.Helper()
	var out []any
	for _, raw := range users {
		var u map[string]any
		if err := json.Unmarshal(raw, &u); err != nil {
			t.Fatal(err)
		}
		if u["username"] == "admin" {
			delete(u, "password_hash")
		}
		out = append(out, u)
	}
	return out
}

const mintedLine = "hostctl add: admin password created (admin_password)"

// installPassword is <state>/admin_password and the registry's admin hash.
func installPassword(t *testing.T, state string) (file []byte, hash string) {
	t.Helper()
	h, _ := adminFields(t, decodeStrict(t, readFile(t, registryPath(state))).Users)["password_hash"].(string)
	return stateFile(t, state, adminPasswordName), h
}

// TestAddMintsAdminPassword (X08-T1): creating the registry writes a 0600 base32 admin_password and
// gives admin only a cost-10 bcrypt hash of it, the seed's other fields kept; the password is never
// printed and the seed never written (AC2; L2-M4-X08 D2, D3; invariant 2).
func TestAddMintsAdminPassword(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	seedSum := sha256.Sum256(readFile(t, seedFile()))
	mustRun(t, initArgs(permsFile())...)
	code, out, errOut := runTool(t, addArgs("host_03")...)
	if code != 0 {
		t.Fatalf("add: exit %d, stderr %q", code, errOut)
	}
	file, hash := installPassword(t, state)
	if !regexp.MustCompile(`^[A-Z2-7]{26,}\n$`).Match(file) {
		t.Errorf("admin_password is %d bytes, not base32 >= 26 characters and a newline", len(file))
	}
	if info, err := os.Stat(filepath.Join(state, adminPasswordName)); err != nil {
		t.Fatal(err)
	} else if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("admin_password mode %v; want 0600", info.Mode().Perm())
	}
	pw := strings.TrimSpace(string(file))
	if cost, err := bcrypt.Cost([]byte(hash)); err != nil || cost != adminBcryptCost {
		t.Errorf("admin hash cost %d (err %v); want %d", cost, err, adminBcryptCost)
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(pw)) != nil {
		t.Error("the registry's admin hash does not verify admin_password")
	}
	seed := decodeStrict(t, readFile(t, seedFile()))
	if hash == adminFields(t, seed.Users)["password_hash"] {
		t.Error("the registry kept the seed's admin hash")
	}
	got, want := adminFields(t, decodeStrict(t, readFile(t, registryPath(state))).Users), adminFields(t, seed.Users)
	delete(got, "password_hash")
	delete(want, "password_hash")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("admin %v; want the seed's %v apart from password_hash", got, want)
	}
	if n := strings.Count(out, mintedLine); n != 1 {
		t.Errorf("stdout has %d %q lines; want 1", n, mintedLine)
	}
	if strings.Contains(out+errOut, pw) {
		t.Error("hostctl printed the admin password")
	}
	if sha256.Sum256(readFile(t, seedFile())) != seedSum {
		t.Error("the committed seed changed")
	}
}

// TestAddPasswordUniquePerInstall (X08-T2): two empty state folders get two different passwords,
// each hash verifying only its own (AC1, AC2: the hostctl form of two fresh make up runs).
func TestAddPasswordUniquePerInstall(t *testing.T) {
	root := setup(t)
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("-exist-ok", "host_01")...)
	t.Setenv("HOSTCTL_STATE_DIR", "second")
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("-exist-ok", "host_01")...)
	fileA, hashA := installPassword(t, filepath.Join(root, ".hostctl"))
	fileB, hashB := installPassword(t, filepath.Join(root, "second"))
	pwA, pwB := []byte(strings.TrimSpace(string(fileA))), []byte(strings.TrimSpace(string(fileB)))
	if bytes.Equal(pwA, pwB) || hashA == hashB {
		t.Fatal("two installs share an admin password or hash")
	}
	if bcrypt.CompareHashAndPassword([]byte(hashA), pwA) != nil || bcrypt.CompareHashAndPassword([]byte(hashB), pwB) != nil ||
		bcrypt.CompareHashAndPassword([]byte(hashA), pwB) == nil || bcrypt.CompareHashAndPassword([]byte(hashB), pwA) == nil {
		t.Error("each install's hash must verify its own password and only that")
	}
}

// TestAddAdminPasswordLifecycle (X08-T3): once the registry exists add never rewrites the users or
// admin_password (L1 D-90), an orphan file is replaced at creation, and a registry still holding
// the seed's hash only draws the stderr warning (AC2, AC3; L2-M4-X08 D3, D4).
func TestAddAdminPasswordLifecycle(t *testing.T) {
	users := func(t *testing.T, state string) string {
		return string(mustJSON(t, decodeStrict(t, readFile(t, registryPath(state))).Users))
	}
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, state string)
		runs    [][]string
		check   func(t *testing.T, state string, pwBefore []byte, usersBefore string, errOut string)
	}{
		{"rerun_keeps", nil, [][]string{{"-exist-ok", "host_03"}, {"host_04"}},
			func(t *testing.T, state string, pwBefore []byte, usersBefore, _ string) {
				if !bytes.Equal(stateFile(t, state, adminPasswordName), pwBefore) || users(t, state) != usersBefore {
					t.Error("a re-run changed admin_password or the users")
				}
			}},
		{"deleted_file_not_reminted", func(t *testing.T, state string) {
			if err := os.Remove(filepath.Join(state, adminPasswordName)); err != nil {
				t.Fatal(err)
			}
		}, [][]string{{"host_05"}}, func(t *testing.T, state string, _ []byte, usersBefore, _ string) {
			if _, err := os.Lstat(filepath.Join(state, adminPasswordName)); !errors.Is(err, fs.ErrNotExist) || users(t, state) != usersBefore {
				t.Errorf("admin_password re-created (err %v) or users changed", err)
			}
		}},
		{"pre_x08_registry_warns", func(t *testing.T, state string) {
			doc := decodeStrict(t, readFile(t, registryPath(state)))
			doc.Users = decodeStrict(t, readFile(t, seedFile())).Users
			if err := os.WriteFile(registryPath(state), mustJSON(t, doc), 0o600); err != nil {
				t.Fatal(err)
			}
		}, [][]string{{"-exist-ok", "host_03"}}, func(t *testing.T, state string, pwBefore []byte, usersBefore, errOut string) {
			if !strings.Contains(errOut, "still has the public seed password") {
				t.Errorf("stderr %q lacks the seed-password warning", errOut)
			}
			if !bytes.Equal(stateFile(t, state, adminPasswordName), pwBefore) || users(t, state) != usersBefore {
				t.Error("the warning path changed admin_password or the users")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			state := filepath.Join(root, ".hostctl")
			mustRun(t, initArgs(permsFile())...)
			mustRun(t, addArgs("host_03")...)
			if tc.prepare != nil {
				tc.prepare(t, state)
			}
			pwBefore, _ := os.ReadFile(filepath.Join(state, adminPasswordName)) //nolint:gosec // G304: a test-owned path
			usersBefore := users(t, state)
			var errAll string
			for _, args := range tc.runs {
				code, out, errOut := runTool(t, addArgs(args...)...)
				if code != 0 || strings.Contains(out, mintedLine) {
					t.Errorf("add %q: exit %d, stdout %q; want exit 0 and no %q", args, code, out, mintedLine)
				}
				errAll += errOut
			}
			tc.check(t, state, pwBefore, usersBefore, errAll)
		})
	}
	t.Run("orphan_file_replaced", func(t *testing.T) {
		root := setup(t)
		state := filepath.Join(root, ".hostctl")
		mustRun(t, initArgs(permsFile())...)
		if err := os.WriteFile(filepath.Join(state, adminPasswordName), []byte("stale\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if out := mustRun(t, addArgs("host_03")...); !strings.Contains(out, mintedLine) {
			t.Errorf("stdout %q lacks %q", out, mintedLine)
		}
		file, hash := installPassword(t, state)
		if string(file) == "stale\n" || bcrypt.CompareHashAndPassword([]byte(hash), bytes.TrimSpace(file)) != nil {
			t.Error("the orphan admin_password was not replaced by the password the registry verifies")
		}
	})
}

// TestMintedIdentitiesOnOperatorModeServer: on a TLS operator-mode server configured only from
// the rendered include, backend, provisioner and two agents authenticate; agent-host_a reaches
// its own heartbeat and is denied host_b's publish and subscribe (AC2, AC5; D10c, invariant 7).
func TestMintedIdentitiesOnOperatorModeServer(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	mustRun(t, initArgs(permsFile())...)
	mustRun(t, addArgs("host_a")...)
	mustRun(t, addArgs("host_b")...)

	inc := parseInclude(t, state)
	op, err := jwt.DecodeOperatorClaims(inc["operator"].(string))
	if err != nil {
		t.Fatal(err)
	}
	resolver := &server.MemAccResolver{}
	for pub, token := range inc["resolver_preload"].(map[string]any) {
		_ = resolver.Store(pub, token.(string))
	}
	o := natstest.Options(t)
	o.JetStream = false // G4: no store, no reservation against free disk
	pki := natstest.NewPKI(t)
	natstest.RequireTLS(t, o, pki)
	o.TrustedOperators, o.SystemAccount, o.AccountResolver = []*jwt.OperatorClaims{op}, inc["system_account"].(string), resolver
	url := natstest.URL(natstest.Start(t, o), "tls")

	violations := make(chan error, 8)
	connect := func(user string) *nats.Conn {
		nc, err := nats.Connect(url, nats.UserCredentials(filepath.Join(state, "creds", user+".creds")), nats.RootCAs(pki.CAFile),
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
				if user == "agent-host_a" {
					violations <- err
				}
			}), nats.MaxReconnects(0), nats.Timeout(5*time.Second))
		if err != nil {
			t.Fatalf("%s does not authenticate: %v", user, err)
		}
		t.Cleanup(nc.Close)
		if err := nc.Flush(); err != nil {
			t.Fatalf("%s: %v", user, err)
		}
		return nc
	}
	backend, agentA := connect("backend"), connect("agent-host_a")
	connect("provisioner")
	connect("agent-host_b")

	hbA, _ := subjects.AgentHeartbeat("host_a")
	hbB, _ := subjects.AgentHeartbeat("host_b")
	rpcB, _ := subjects.AgentRPCHostInfo("host_b")
	subA, errA := backend.SubscribeSync(hbA)
	subB, errB := backend.SubscribeSync(hbB)
	if err := errors.Join(errA, errB, backend.Flush()); err != nil {
		t.Fatal(err)
	}
	expectViolation := func(subject string) {
		t.Helper()
		select {
		case err := <-violations:
			if !strings.Contains(strings.ToLower(err.Error()), "permissions violation") || !strings.Contains(err.Error(), subject) {
				t.Errorf("agent-host_a error %v; want a permissions violation for %s", err, subject)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("agent-host_a was not denied %s", subject)
		}
	}

	if err := errors.Join(agentA.Publish(hbA, []byte("own")), agentA.Flush()); err != nil {
		t.Fatal(err)
	}
	if _, err := subA.NextMsg(2 * time.Second); err != nil {
		t.Errorf("agent-host_a's own heartbeat did not arrive: %v", err)
	}
	if err := errors.Join(agentA.Publish(hbB, []byte("foreign")), agentA.Flush()); err != nil {
		t.Fatal(err)
	}
	expectViolation(hbB)
	if _, err := subB.NextMsg(500 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Errorf("host_b's heartbeat subject received agent-host_a's publish (err %v)", err)
	}
	if _, err := agentA.SubscribeSync(rpcB); err != nil {
		t.Fatal(err)
	}
	_ = agentA.Flush()
	expectViolation(rpcB)
}
