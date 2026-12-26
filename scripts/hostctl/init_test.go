package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
)

// committedDisk is APP's JetStream disk on the committed streams (spec L1-M2-I08 §6.3; L1-M8-I11 D12): OBS_LOGS
// 1 GiB + OBS_EVENTS 128 MiB + OBS_ARCHIVE 1 GiB + KV_OBS_ARCHIVE_STATE 16 MiB + OBS_METRICS 256 MiB +
// KV_OBS_METRICS_STATE 16 MiB (L2-M1-P01 D13) + 64 MiB headroom.
const committedDisk int64 = 2528 << 20

// TestInitCreatesOperatorState: a fresh init mints the operator (system account SYS), SYS and APP
// issued by it, APP's formula limits, the agent scoped key whose template is agent_template
// verbatim, and one plain user per permissions.json user holding exactly its grants (AC2, AC8, AC1).
func TestInitCreatesOperatorState(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	out := mustRun(t, initArgs(permsFile())...)
	f := loadGrants(t)

	wantOut := []string{"hostctl init: state directory " + state, "hostctl init: operator created (operator/)",
		"hostctl init: operator signing key created (issuer/operator-signing.nk)", // L2-M5-I08 §6.5
		"hostctl init: account APP created (JetStream disk 2528 MiB)"}
	for _, u := range f.UserNames() {
		wantOut = append(wantOut, fmt.Sprintf("hostctl init: user %s created (creds/%s.creds)", u, u))
	}
	wantOut = append(wantOut, "hostctl init: issuer system user created (issuer/system.creds)", // L2-M5-I08 §6.5
		"hostctl init: server include written (nats/operator.conf)",
		"hostctl init: logstore password created (secrets/logstore_password)",     // L1-M8-I12 §6.3
		"hostctl init: logstore delete key created (secrets/logstore_delete_key)", // L1-M9-B28 D4
		"hostctl init: logstore disk limit -retention.maxDiskSpaceUsageBytes=5368709120",
		"hostctl init: metricstore password created (secrets/metricstore_password)",     // L2-M1-I01 §6.3
		"hostctl init: metricstore delete key created (secrets/metricstore_delete_key)", // L2-M1-I01 §6.3
		"hostctl init: metricstore floor -storage.minFreeDiskSpaceBytes=1073741824",
		"hostctl init: sre-agent shared secret created (secrets/sre_agent_shared_secret)", // L2-M3-S08 D3
		"hostctl init: issuer shared secret created (secrets/issuer_shared_secret)",       // L2-M5-I08 §6.5
		issuerUserLine()) // L2-M5-B11 §6.4
	if got := strings.Split(strings.TrimSuffix(out, "\n"), "\n"); !slices.Equal(got, wantOut) {
		t.Errorf("stdout %q; want %q", got, wantOut)
	}

	opPub, sysPub, appPub, signerPub := seedPub(t, state, "operator"), seedPub(t, state, "sys"), seedPub(t, state, "app"),
		seedPub(t, state, "agent-signer")
	op, err := jwt.DecodeOperatorClaims(string(bytes.TrimSpace(stateFile(t, state, "operator/operator.jwt"))))
	if err != nil || op.Subject != opPub || op.SystemAccount != sysPub {
		t.Fatalf("operator.jwt: %v; subject %s system account %s; want %s, %s", err, op.Subject, op.SystemAccount, opPub, sysPub)
	}
	sys, err := jwt.DecodeAccountClaims(string(bytes.TrimSpace(stateFile(t, state, "operator/sys.jwt"))))
	if err != nil {
		t.Fatal(err)
	}
	app := loadApp(t, state)
	for _, a := range []struct {
		c   *jwt.AccountClaims
		pub string
	}{{sys, sysPub}, {app, appPub}} {
		if a.c.Subject != a.pub || a.c.Issuer != opPub {
			t.Errorf("account %s: subject %s issuer %s; want %s issued by the operator", a.c.Name, a.c.Subject, a.c.Issuer, a.pub)
		}
	}
	if want := (jwt.JetStreamLimits{DiskStorage: committedDisk, MemoryStorage: -1, Streams: -1, Consumer: -1}); app.Limits.JetStreamLimits != want {
		t.Errorf("APP JetStream limits %+v; want %+v (L1-M2-I08 §6.3)", app.Limits.JetStreamLimits, want)
	}

	scope := signerScope(t, app, signerPub)
	tmpl := scope.Template
	if !slices.Equal([]string(tmpl.Pub.Allow), f.AgentTemplate.Publish) || !slices.Equal([]string(tmpl.Sub.Allow), f.AgentTemplate.Subscribe) ||
		!respMatches(tmpl.Resp, f.AgentTemplate.Responses) || len(tmpl.Pub.Deny)+len(tmpl.Sub.Deny) > 0 {
		t.Errorf("scope template pub %q sub %q resp %+v; want agent_template verbatim", tmpl.Pub.Allow, tmpl.Sub.Allow, tmpl.Resp)
	}
	for _, g := range append(slices.Clone(tmpl.Pub.Allow), tmpl.Sub.Allow...) {
		if !strings.Contains(g, natsgrants.HostTag) {
			t.Errorf("template grant %q lacks %s", g, natsgrants.HostTag)
		}
	}

	entries, err := os.ReadDir(filepath.Join(state, "creds"))
	if err != nil {
		t.Fatal(err)
	}
	var got, want []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	for _, u := range f.UserNames() {
		want = append(want, u+".creds")
		uc := credsClaims(t, stateFile(t, state, "creds/"+u+".creds"))
		g := f.Users[u]
		if uc.Name != u || uc.Issuer != appPub || uc.IssuerAccount != "" || !slices.Equal([]string(uc.Pub.Allow), g.Publish) ||
			!slices.Equal([]string(uc.Sub.Allow), g.Subscribe) || !respMatches(uc.Resp, g.Responses) {
			t.Errorf("user %s: name %q issuer %s issuer_account %q pub %q sub %q; want the file's grants, issued by APP",
				u, uc.Name, uc.Issuer, uc.IssuerAccount, uc.Pub.Allow, uc.Sub.Allow)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("creds/ holds %q; want exactly %q (no measurement identity, D15)", got, want)
	}
}

// TestInitRendersServerInclude: nats/operator.conf parses as server config holding exactly the
// operator JWT, SYS as system account, the S3 resolver and a SYS + APP preload equal to the state
// (AC2; D11).
func TestInitRendersServerInclude(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	mustRun(t, initArgs(permsFile())...)
	m := parseInclude(t, state)

	if keys := slices.Sorted(maps.Keys(m)); !slices.Equal(keys, []string{"operator", "resolver", "resolver_preload", "system_account"}) {
		t.Errorf("include keys %q", keys)
	}
	trim := func(rel string) string { return string(bytes.TrimSpace(stateFile(t, state, rel))) }
	if m["operator"] != trim("operator/operator.jwt") {
		t.Error("include operator is not operator/operator.jwt")
	}
	if op, err := jwt.DecodeOperatorClaims(fmt.Sprint(m["operator"])); err != nil || op.Subject != seedPub(t, state, "operator") {
		t.Errorf("include operator does not decode to the operator key: %v", err)
	}
	sysPub, appPub := seedPub(t, state, "sys"), seedPub(t, state, "app")
	if m["system_account"] != sysPub {
		t.Errorf("system_account %v; want %s", m["system_account"], sysPub)
	}
	wantResolver := map[string]any{"type": "full", "dir": "/data/jwt", "allow_delete": false, "interval": "2m", "timeout": "1.9s"}
	if r, ok := m["resolver"].(map[string]any); !ok || !maps.Equal(r, wantResolver) {
		t.Errorf("resolver %v; want %v", m["resolver"], wantResolver)
	}
	wantPreload := map[string]any{sysPub: trim("operator/sys.jwt"), appPub: trim("shared/app.jwt")}
	if p, ok := m["resolver_preload"].(map[string]any); !ok || !maps.Equal(p, wantPreload) {
		t.Error("resolver_preload is not exactly SYS and APP as stored in operator/")
	}
}

// issuerUserLine is init's last line: 65532 on Windows and for root, otherwise this process's user.
func issuerUserLine() string {
	uid, gid := os.Getuid(), os.Getgid()
	if uid <= 0 {
		uid, gid = 65532, 65532
	}
	return fmt.Sprintf("hostctl init: issuer user %d:%d", uid, gid)
}

// TestInitIsIdempotent: a second init with unchanged inputs reports every line kept and leaves
// the whole tree byte-identical (AC1, AC3).
func TestInitIsIdempotent(t *testing.T) {
	root := setup(t)
	mustRun(t, initArgs(permsFile())...)
	before := snapshot(t, root)
	out := mustRun(t, initArgs(permsFile())...)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n")[1:] {
		if !strings.Contains(line, " kept ") && !strings.HasPrefix(line, "hostctl init: logstore disk limit ") && // derived, not state (L1-M8-I12)
			!strings.HasPrefix(line, "hostctl init: metricstore floor ") && // derived, not state (L2-M1-I01 D6)
			line != issuerUserLine() { // derived, not state (L2-M5-B11 D15)
			t.Errorf("re-run line %q; want kept", line)
		}
	}
	if !maps.Equal(before, snapshot(t, root)) {
		t.Error("an unchanged re-run changed the state")
	}
}

// plantRevocation is plantRevocationAs signed by operator.nk.
func plantRevocation(t *testing.T, state string, shrink bool, key ...string) (string, int64) {
	t.Helper()
	return plantRevocationAs(t, state, filepath.Join(state, "operator", "operator.nk"), shrink, key...)
}

// plantRevocationAs re-signs app.jwt with the operator key in seedPath, with a revocation of key (default: a
// fresh user key) and, when shrink, a 1 GiB disk limit, in a later second, as I09 does; it returns the key
// and the new iat.
func plantRevocationAs(t *testing.T, state, seedPath string, shrink bool, key ...string) (string, int64) {
	t.Helper()
	opKP, err := nkeys.FromSeed(bytes.TrimSpace(readFile(t, seedPath)))
	if err != nil {
		t.Fatal(err)
	}
	ukp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	revoked, _ := ukp.PublicKey()
	if len(key) > 0 {
		revoked = key[0]
	}
	app := loadApp(t, state)
	app.RevokeAt(revoked, time.Now())
	if shrink {
		app.Limits.DiskStorage = 1 << 30
	}
	waitNextSecond(app.IssuedAt)
	token, err := app.Encode(opKP)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "shared", "app.jwt"), []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := jwt.DecodeAccountClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	return revoked, c.IssuedAt
}

// TestInitConvergesDrift: a re-run converges agent-scope, user-grant and limit drift, re-encoding
// only what changed: APP from its stored claims (revocation kept, iat newer), a user with its own
// key; no seed, operator.jwt or sys.jwt ever changes (AC3; D7). new_user (L1-M8-I11 T12) and
// new_hyphenated_user (L2-M1-P01 T9): a state made before the user existed gains its creds on the
// next run, every other creds kept.
func TestInitConvergesDrift(t *testing.T) {
	for _, tc := range []struct {
		name       string
		fixture    func(m map[string]any)
		shrink     bool
		wantLine   string
		appUpdated bool
		first      func(m map[string]any) // the first run's fixture; the re-run then uses the committed file
		added      string                 // the user the first run lacked
	}{
		{"agent_scope", func(m map[string]any) { dropLast(m, "agent_template", "publish") }, false,
			"account APP updated (agent scope changed)", true, nil, ""},
		{"user_grants", func(m map[string]any) { dropLast(m, "users", "backend", "subscribe") }, false,
			"user backend updated", false, nil, ""},
		{"limits", nil, true, "account APP updated (limits changed)", true, nil, ""},
		{"new_user", nil, false, "user archiver created (creds/archiver.creds)", false, dropUser("archiver"), "archiver"},
		{"new_hyphenated_user", nil, false, "user metrics-writer created (creds/metrics-writer.creds)", false,
			dropUser("metrics-writer"), "metrics-writer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			state := filepath.Join(root, ".hostctl")
			if tc.first != nil {
				mustRun(t, initArgs(permissionsFixture(t, tc.first))...)
			} else {
				mustRun(t, initArgs(permsFile())...)
			}
			perms := permsFile()
			if tc.fixture != nil {
				perms = permissionsFixture(t, tc.fixture)
			}
			revoked, plantedIat := plantRevocation(t, state, tc.shrink)
			before := snapshot(t, state)
			out := mustRun(t, initArgs(perms)...)
			after := snapshot(t, state)
			f, err := natsgrants.Load(perms)
			if err != nil {
				t.Fatal(err)
			}

			if !strings.Contains(out, tc.wantLine) {
				t.Errorf("stdout %q lacks %q", out, tc.wantLine)
			}
			for _, rel := range []string{"operator/operator.nk", "operator/sys.nk", "operator/app.nk", "operator/agent-signer.nk",
				"operator/operator.jwt", "operator/sys.jwt"} {
				if before[rel] != after[rel] {
					t.Errorf("%s changed; init never replaces a key", rel)
				}
			}
			app := loadApp(t, state)
			if tc.appUpdated {
				preload, _ := parseInclude(t, state)["resolver_preload"].(map[string]any)
				if _, kept := app.Revocations[revoked]; app.IssuedAt <= plantedIat || !kept {
					t.Errorf("APP iat %d (planted %d), revocation kept %v; want a newer iat from the stored claims", app.IssuedAt, plantedIat, kept)
				}
				if preload[app.Subject] != strings.TrimSpace(after["shared/app.jwt"]) || !strings.Contains(out, "server include written") {
					t.Error("the include's APP preload is not the re-encoded app.jwt")
				}
			} else if before["shared/app.jwt"] != after["shared/app.jwt"] {
				t.Error("app.jwt changed without APP drift")
			}

			switch tc.name {
			case "agent_scope":
				if tmpl := signerScope(t, app, seedPub(t, state, "agent-signer")).Template; !slices.Equal([]string(tmpl.Pub.Allow), f.AgentTemplate.Publish) {
					t.Errorf("template publish %q; want the fixture's %q", tmpl.Pub.Allow, f.AgentTemplate.Publish)
				}
			case "user_grants":
				old, cur := credsClaims(t, []byte(before["creds/backend.creds"])), credsClaims(t, []byte(after["creds/backend.creds"]))
				if cur.Subject != old.Subject || !slices.Equal([]string(cur.Sub.Allow), f.Users["backend"].Subscribe) {
					t.Errorf("backend subject %s (was %s) sub %q; want the same key holding the fixture's grants", cur.Subject, old.Subject, cur.Sub.Allow)
				}
				if !strings.Contains(out, "user provisioner kept") || !strings.Contains(out, "account APP kept") {
					t.Errorf("stdout %q; want provisioner and APP kept", out)
				}
			case "new_user", "new_hyphenated_user":
				for _, u := range f.UserNames() {
					if rel := "creds/" + u + ".creds"; u != tc.added && (before[rel] == "" || before[rel] != after[rel]) {
						t.Errorf("%s changed or was missing; adding a user keeps every existing creds", rel)
					}
				}
				if rel := "creds/" + tc.added + ".creds"; before[rel] != "" || after[rel] == "" {
					t.Errorf("%s: before %d bytes, after %d; want it minted by the re-run", rel, len(before[rel]), len(after[rel]))
				}
			case "limits":
				if app.Limits.DiskStorage != committedDisk {
					t.Errorf("APP disk %d; want the formula's %d restored", app.Limits.DiskStorage, committedDisk)
				}
			}
		})
	}
}

// TestInitSizesAPPFromStreams — AC5 (spec L1-M2-I08 §6.3, D3, D4): APP's JetStream disk is the
// committed streams' max_bytes total + 64 MiB, the committed max_file_store is that rounded up to a
// whole GiB, a byte override resizes APP in place, and one past max_file_store is refused before
// anything is written.
func TestInitSizesAPPFromStreams(t *testing.T) {
	t.Run("committed_formula", func(t *testing.T) {
		root := setup(t)
		out := mustRun(t, initArgs(permsFile())...)
		if disk := loadApp(t, filepath.Join(root, ".hostctl")).Limits.DiskStorage; disk != committedDisk ||
			!strings.Contains(out, "account APP created (JetStream disk 2528 MiB)") {
			t.Errorf("APP disk %d, stdout %q; want %d, printed as 2528 MiB", disk, out, committedDisk)
		}
		if limit, err := fileStoreLimit(serverConf()); err != nil || limit != (committedDisk+1<<30-1)>>30<<30 {
			t.Errorf("committed max_file_store %d (%v); want APP's disk rounded up to a whole GiB, %d", limit, err,
				(committedDisk+1<<30-1)>>30<<30)
		}
	})

	t.Run("override_resizes_in_place", func(t *testing.T) {
		root := setup(t)
		state := filepath.Join(root, ".hostctl")
		mustRun(t, initArgs(permsFile())...)
		appPub := seedPub(t, state, "app")
		envFile := filepath.Join(root, "override.env")
		if err := os.WriteFile(envFile, []byte("OBS_LOGS_MAX_BYTES=1536MB\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		args := append(initArgs(permsFile()), "-env-file="+envFile)
		out := mustRun(t, args...)
		app := loadApp(t, state)
		if !strings.Contains(out, "account APP updated (limits changed) (JetStream disk 3040 MiB)") || app.Limits.DiskStorage != 3040<<20 ||
			app.Subject != appPub || seedPub(t, state, "app") != appPub {
			t.Errorf("stdout %q, APP %s disk %d; want APP %s updated in place to 3040 MiB", out, app.Subject, app.Limits.DiskStorage, appPub)
		}
		if out := mustRun(t, args...); !strings.Contains(out, "account APP kept (JetStream disk 3040 MiB)") {
			t.Errorf("re-run stdout %q; want APP kept", out)
		}
	})

	t.Run("override_past_max_file_store_refused", func(t *testing.T) {
		root := setup(t)
		t.Setenv("OBS_LOGS_MAX_BYTES", "2GB")
		code, out, errOut := runTool(t, initArgs(permsFile())...)
		if code != 2 || out != "" {
			t.Errorf("exit %d, stdout %q; want exit 2 and nothing on stdout", code, out)
		}
		for _, want := range []string{"max_file_store", serverConf(), "3552 MiB", "4GB"} {
			if !strings.Contains(errOut, want) {
				t.Errorf("stderr %q does not name %q", errOut, want)
			}
		}
		if _, err := os.Stat(filepath.Join(root, ".hostctl")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("a refused init created the state directory (err %v)", err)
		}
	})
}

// TestInitRefusesInconsistentState: a partial operator/ or a plain user's .creds from another
// account exits 1 naming the file and writes nothing: a key is never replaced (AC3; D7).
func TestInitRefusesInconsistentState(t *testing.T) {
	for _, tc := range []struct {
		name, file string
		mutate     func(t *testing.T, state string)
	}{
		{"partial_operator", "operator/sys.nk", func(t *testing.T, state string) {
			if err := os.Remove(filepath.Join(state, "operator", "sys.nk")); err != nil {
				t.Fatal(err)
			}
		}},
		{"foreign_user_creds", "creds/backend.creds", func(t *testing.T, state string) {
			foreign := readFile(t, natstest.NewOperator(t).Creds(t, "backend", nil))
			if err := os.WriteFile(filepath.Join(state, "creds", "backend.creds"), foreign, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"signing_key_of_an_account", "issuer/operator-signing.nk", func(t *testing.T, state string) { // L2-M5-I08 T3
			if err := os.WriteFile(filepath.Join(state, "issuer", "operator-signing.nk"), stateFile(t, state, "operator/app.nk"), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"foreign_system_user", "issuer/system.creds", func(t *testing.T, state string) { // L2-M5-I08 T3
			foreign := filepath.Join(t.TempDir(), "other")
			t.Setenv("HOSTCTL_STATE_DIR", foreign)
			mustRun(t, initArgs(permsFile())...)
			t.Setenv("HOSTCTL_STATE_DIR", "")
			if err := os.WriteFile(filepath.Join(state, "issuer", "system.creds"), stateFile(t, foreign, "issuer/system.creds"), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			mustRun(t, initArgs(permsFile())...)
			tc.mutate(t, filepath.Join(root, ".hostctl"))
			before := snapshot(t, root)
			code, out, errOut := runTool(t, initArgs(permsFile())...)
			if code != 1 || out != "" || !strings.Contains(errOut, tc.file) || !strings.Contains(errOut, "never replaces") {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 1 naming %s and that hostctl never replaces it", code, out, errOut, tc.file)
			}
			if !maps.Equal(before, snapshot(t, root)) {
				t.Error("a refused init changed the state")
			}
		})
	}
}

// TestInitRejectsInvalidInput: an invalid permissions file, a missing one, a stray argument and a
// missing env file each exit 2 before the state directory exists (AC8).
func TestInitRejectsInvalidInput(t *testing.T) {
	root := setup(t)
	unknownKey := permissionsFixture(t, func(m map[string]any) { m["bogus"] = true })
	for _, args := range [][]string{
		initArgs(unknownKey),
		initArgs(filepath.Join(root, "missing.json")),
		append(initArgs(permsFile()), "extra"),
		{"init", "-env-file=" + filepath.Join(root, "missing.env"), "-permissions=" + permsFile()},
	} {
		if code, out, errOut := runTool(t, args...); code != 2 || out != "" || !strings.HasPrefix(errOut, "hostctl init: ") {
			t.Errorf("hostctl %q: exit %d, stdout %q, stderr %q; want exit 2 with hostctl init: on stderr", args, code, out, errOut)
		}
	}
	if _, err := os.Stat(filepath.Join(root, ".hostctl")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("invalid input created .hostctl (err %v)", err)
	}
}
