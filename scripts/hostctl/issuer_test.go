package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

const signingKeyRel = "issuer/operator-signing.nk"

func loadOp(t *testing.T, state string) *jwt.OperatorClaims {
	t.Helper()
	c, err := jwt.DecodeOperatorClaims(string(bytes.TrimSpace(stateFile(t, state, "operator/operator.jwt"))))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func operatorSeed(t *testing.T, path string) (kp nkeys.KeyPair, pub string) {
	t.Helper()
	kp, err := nkeys.FromSeed(bytes.TrimSpace(readFile(t, path)))
	if err != nil {
		t.Fatalf("%s is not an nkey seed", path)
	}
	if pub, err = kp.PublicKey(); err != nil || !nkeys.IsValidPublicOperatorKey(pub) {
		t.Fatalf("%s holds no operator key (%v)", path, err)
	}
	return kp, pub
}

func signingPub(t *testing.T, state string) string {
	t.Helper()
	_, pub := operatorSeed(t, filepath.Join(state, filepath.FromSlash(signingKeyRel)))
	return pub
}

// newOperatorSeed writes a fresh operator seed to path.
func newOperatorSeed(t *testing.T, path string) {
	t.Helper()
	kp, err := nkeys.CreateOperator()
	if err != nil {
		t.Fatal(err)
	}
	seed, err := kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(slices.Clone(seed), '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}

// beforeSigningKey takes back what this release's init and pki add, so the state is one an earlier release
// made: operator.jwt and the include list no signing key, and the new files are gone.
func beforeSigningKey(t *testing.T, state string) {
	t.Helper()
	kp, _ := operatorSeed(t, filepath.Join(state, "operator", "operator.nk"))
	c := loadOp(t, state)
	c.SigningKeys = nil
	token, err := c.Encode(kp)
	if err != nil {
		t.Fatal(err)
	}
	was := string(bytes.TrimSpace(stateFile(t, state, "operator/operator.jwt")))
	include := strings.Replace(string(stateFile(t, state, "nats/operator.conf")), was, token, 1)
	for rel, content := range map[string]string{"operator/operator.jwt": token + "\n", "nats/operator.conf": include} {
		if err := os.WriteFile(filepath.Join(state, filepath.FromSlash(rel)), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, rel := range []string{"issuer", "secrets/issuer_shared_secret", "pki/enroll.crt", "pki/enroll.key"} {
		if err := os.RemoveAll(filepath.Join(state, filepath.FromSlash(rel))); err != nil {
			t.Fatal(err)
		}
	}
}

// expectAllKept requires a run of init that changes nothing and says so.
func expectAllKept(t *testing.T, state string) {
	t.Helper()
	before := snapshot(t, state)
	out := mustRun(t, initArgs(permsFile())...)
	if bootstrapChanged(t).MatchString(out) || !maps.Equal(before, snapshot(t, state)) {
		t.Errorf("the next init changed the state or reported a change: %q", out)
	}
}

// TestInitUpgradesExistingState (T1): the first init and pki of this release on an older install add the new
// files, touch no identity, and report every change with a line that make up recreates the stack for (AC1, AC2).
func TestInitUpgradesExistingState(t *testing.T) {
	state := filepath.Join(setup(t), ".hostctl")
	twoHosts(t)
	mustRun(t, "rotate", "-env-file=", "host_02")
	plantRevocation(t, state, false)
	mustRun(t, initArgs(permsFile())...) // the include follows the planted APP
	mustRun(t, "pki", "-env-file=")
	beforeSigningKey(t, state)
	legacyLayout(t, state)
	_, wantKinds := checkKinds(t)
	old := snapshot(t, state)

	out := mustRun(t, initArgs(permsFile())...) + mustRun(t, "pki", "-env-file=")
	got := snapshot(t, state)
	want := map[string]string{}
	for p, content := range old {
		p = strings.Replace(p, "operator/rotating/", "shared/rotating/", 1)
		want[strings.Replace(p, "operator/app.jwt", "shared/app.jwt", 1)] = content
	}
	for _, p := range []string{"shared/", "shared/.lock", "issuer/", signingKeyRel, "issuer/system.creds", "secrets/issuer_shared_secret",
		"pki/enroll.crt", "pki/enroll.key", "operator/operator.jwt", "nats/operator.conf"} { // new, or changed
		if got[p] == old[p] && !strings.HasPrefix(p, "shared/") && p != "issuer/" {
			t.Errorf("%s did not change", p)
		}
		want[p] = got[p]
	}
	wantBundled(t, state, want, "host_01", "host_02")
	if !maps.Equal(got, want) {
		t.Errorf("paths %q; want %q, every other file with its old bytes", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
	}

	op, signer := loadOp(t, state), signingPub(t, state)
	if op.Issuer != seedPub(t, state, "operator") || op.Subject != op.Issuer || !slices.Equal(op.SigningKeys, jwt.StringList{signer}) {
		t.Errorf("operator.jwt issuer %s subject %s signing keys %v; want it self-signed, listing exactly %s", op.Issuer, op.Subject, op.SigningKeys, signer)
	}
	if parseInclude(t, state)["operator"] != strings.TrimSpace(got["operator/operator.jwt"]) {
		t.Error("the include does not hold the new operator.jwt")
	}
	if _, kinds := checkKinds(t); !slices.Equal(kinds, wantKinds) {
		t.Errorf("check found %v; want %v as before", kinds, wantKinds)
	}

	recreates := bootstrapChanged(t)
	for _, line := range []string{"hostctl init: operator updated (signing key added) (operator/)",
		"hostctl init: operator signing key created (issuer/operator-signing.nk)", "hostctl init: issuer system user created (issuer/system.creds)",
		"hostctl init: server include written (nats/operator.conf)", "hostctl init: issuer shared secret created (secrets/issuer_shared_secret)",
		"hostctl pki: enrollment certificate issued (new key) (pki/enroll.crt, expires "} {
		if !strings.Contains(out, line) || !recreates.MatchString(line) {
			t.Errorf("%q: printed %v, matched by BOOTSTRAP_CHANGED %v; want both", line, strings.Contains(out, line), recreates.MatchString(line))
		}
	}
	if !strings.Contains(out, "account APP kept") {
		t.Errorf("stdout %q; want APP kept", out)
	}
	expectAllKept(t, state)
	if out := mustRun(t, "pki", "-env-file="); recreates.MatchString(out) || !maps.Equal(got, snapshot(t, state)) {
		t.Errorf("a second pki changed the state or reported a change: %q", out)
	}
}

// TestInitCompletesIssuerState (T2): whatever an init that stopped left, or a lost signing key, the next init
// ends with operator.jwt trusting exactly the key on disk, and no identity or revocation is lost (AC2).
func TestInitCompletesIssuerState(t *testing.T) {
	at := func(state, rel string) string { return filepath.Join(state, filepath.FromSlash(rel)) }
	write := func(t *testing.T, path string, content []byte) {
		t.Helper()
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, state string)
		want    []string
		judge   func(t *testing.T, before, after map[string]string, state string)
	}{
		{"seed_only", func(t *testing.T, state string) {
			seed := stateFile(t, state, signingKeyRel)
			beforeSigningKey(t, state)
			if err := os.Mkdir(at(state, "issuer"), 0o700); err != nil {
				t.Fatal(err)
			}
			write(t, at(state, signingKeyRel), seed)
		}, []string{"operator updated (signing key added)", "operator signing key kept", "account APP kept", "server include written"},
			func(t *testing.T, before, after map[string]string, _ string) {
				if before[signingKeyRel] != after[signingKeyRel] {
					t.Error("the signing key was replaced; want it adopted")
				}
			}},
		{"include_stale", func(t *testing.T, state string) {
			beforeSigningKey(t, state)
			include := stateFile(t, state, "nats/operator.conf")
			mustRun(t, initArgs(permsFile())...)
			write(t, at(state, "nats/operator.conf"), include)
		}, []string{"operator kept", "operator signing key kept", "server include written"}, nil},
		{"key_lost", func(t *testing.T, state string) {
			plantRevocationAs(t, state, at(state, signingKeyRel), false)
			mustRun(t, initArgs(permsFile())...)
			if err := os.Remove(at(state, signingKeyRel)); err != nil {
				t.Fatal(err)
			}
		}, []string{"operator updated (signing key replaced)", "operator signing key created",
			"account APP updated (its signing key is no longer trusted)", "server include written"},
			func(t *testing.T, before, after map[string]string, state string) {
				was, err := jwt.DecodeAccountClaims(strings.TrimSpace(before["shared/app.jwt"]))
				if err != nil {
					t.Fatal(err)
				}
				app := loadApp(t, state)
				if len(was.Revocations) != 1 || !maps.Equal(app.Revocations, was.Revocations) || app.IssuedAt <= was.IssuedAt ||
					app.Issuer != seedPub(t, state, "operator") {
					t.Errorf("APP issuer %s iat %d revocations %v; want operator.nk's, newer than %d, with %v",
						app.Issuer, app.IssuedAt, app.Revocations, was.IssuedAt, was.Revocations)
				}
				if signingPub(t, state) == was.Issuer {
					t.Error("the lost key came back")
				}
			}},
		{"replacement_cut_off", func(t *testing.T, state string) { newOperatorSeed(t, at(state, signingKeyRel)) },
			[]string{"operator updated (signing key replaced)", "operator signing key kept", "account APP kept", "server include written"},
			func(t *testing.T, before, after map[string]string, _ string) {
				if before["shared/app.jwt"] != after["shared/app.jwt"] || before[signingKeyRel] != after[signingKeyRel] {
					t.Error("APP or the new signing key changed; want both kept")
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := filepath.Join(setup(t), ".hostctl")
			twoHosts(t)
			tc.prepare(t, state)
			before := snapshot(t, state)
			out := mustRun(t, initArgs(permsFile())...)
			after := snapshot(t, state)
			for _, want := range tc.want {
				if !strings.Contains(out, "hostctl init: "+want) {
					t.Errorf("stdout %q lacks %q", out, want)
				}
			}
			if op := loadOp(t, state); !slices.Equal(op.SigningKeys, jwt.StringList{signingPub(t, state)}) {
				t.Errorf("operator.jwt lists %v; want exactly the key on disk", op.SigningKeys)
			}
			if parseInclude(t, state)["operator"] != strings.TrimSpace(after["operator/operator.jwt"]) {
				t.Error("the include does not hold operator.jwt")
			}
			for p, content := range before {
				if strings.HasPrefix(p, "creds/") && after[p] != content {
					t.Errorf("%s changed", p)
				}
			}
			if tc.judge != nil {
				tc.judge(t, before, after, state)
			}
			expectAllKept(t, state)
		})
	}
}

// TestEitherSigner (T4): an APP signed by the signing key is as good as operator.nk's to hostctl and to the
// server, and its revocation holds; one signed by any other operator key is refused everywhere (AC3; inv. 7).
func TestEitherSigner(t *testing.T) {
	state := filepath.Join(setup(t), ".hostctl")
	twoHosts(t)
	host01, host02 := stateFile(t, state, "creds/agent-host_01.creds"), stateFile(t, state, "creds/agent-host_02.creds")
	gone := credsClaims(t, host02)
	plantRevocationAs(t, state, filepath.Join(state, filepath.FromSlash(signingKeyRel)), false, gone.Subject)
	signed := stateFile(t, state, "shared/app.jwt")
	if loadApp(t, state).Issuer != signingPub(t, state) {
		t.Fatal("the planted APP is not signed by the signing key; the test premise is broken")
	}

	if code, kinds := checkKinds(t); code != 1 || !slices.Equal(kinds, []string{"revoked-identity"}) {
		t.Errorf("check: exit %d %v; want 1 [revoked-identity]", code, kinds)
	}
	mustRun(t, addArgs("-exist-ok", "host_01")...)
	mustRun(t, initArgs(permsFile())...)
	if !bytes.Equal(signed, stateFile(t, state, "shared/app.jwt")) {
		t.Error("add or init re-signed an APP that a listed key had signed")
	}
	url, _ := operatorServer(t, state)
	mustDialAgent(t, url, state, host01)
	expectRefused(t, url, state, host02, "the revoked host_02")

	mustRun(t, initArgs(permissionsFixture(t, func(m map[string]any) { dropLast(m, "agent_template", "publish") }))...)
	if app := loadApp(t, state); app.Issuer != seedPub(t, state, "operator") || !app.IsClaimRevoked(gone) {
		t.Errorf("after a grant change APP's issuer is %s, host_02 revoked %v; want operator.nk's key and the revocation kept",
			app.Issuer, app.IsClaimRevoked(gone))
	}

	stranger := filepath.Join(t.TempDir(), "stranger.nk")
	newOperatorSeed(t, stranger)
	plantRevocationAs(t, state, stranger, false)
	before := snapshot(t, state)
	for _, args := range [][]string{initArgs(permsFile()), addArgs("-exist-ok", "host_01"), {"check", "-env-file="}, {"rotate", "-env-file=", "host_01"},
		{"remove", "-env-file=", "-server", closedURL(t), "host_02"}, {"rollback", "-env-file="}} {
		code, _, errOut := runTool(t, args...)
		if code != 1 || !strings.Contains(errOut, "shared/app.jwt: not issued by operator.nk or by a signing key that operator.jwt lists") ||
			!strings.Contains(errOut, "restore the file from a backup") {
			t.Errorf("%s: exit %d, stderr %q; want 1, the file named and a backup advised", args[0], code, errOut)
		}
	}
	if !maps.Equal(before, snapshot(t, state)) {
		t.Error("a refused command changed the state")
	}
}

// TestIssuerSystemUser (T5): on a real server the issuer's user pushes an account and reads APP's claims, and
// is refused everything else; init puts drifted grants right without changing its key (AC3; invariant 4).
func TestIssuerSystemUser(t *testing.T) {
	state := filepath.Join(setup(t), ".hostctl")
	mustRun(t, initArgs(permsFile())...)
	appPub, sysPub := seedPub(t, state, "app"), seedPub(t, state, "sys")
	expectClaims := func(uc *jwt.UserClaims) {
		t.Helper()
		if uc.Name != "issuer" || uc.Issuer != sysPub || uc.IssuerAccount != "" || uc.Expires != 0 ||
			!slices.Equal(uc.Pub.Allow, jwt.StringList{"$SYS.REQ.CLAIMS.UPDATE", "$SYS.REQ.ACCOUNT." + appPub + ".INFO"}) ||
			!slices.Equal(uc.Sub.Allow, jwt.StringList{"_INBOX_issuer.>"}) || len(uc.Pub.Deny)+len(uc.Sub.Deny) > 0 || uc.Resp != nil {
			t.Errorf("issuer user %+v; want exactly the two subjects and its own inbox, from SYS, without expiry", uc)
		}
	}
	creds := stateFile(t, state, "issuer/system.creds")
	expectClaims(credsClaims(t, creds))

	url, _ := operatorServer(t, state)
	mustDialAgent(t, url, state, stateFile(t, state, "creds/backend.creds")) // the server answers only for an account in use
	violations := make(chan string, 8)
	nc, err := nats.Connect(url, nats.UserCredentialBytes(creds), nats.RootCAs(filepath.Join(state, "pki", "ca.crt")),
		nats.CustomInboxPrefix("_INBOX_issuer"), nats.NoReconnect(), nats.Timeout(5*time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				violations <- err.Error()
			}
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	app := string(bytes.TrimSpace(stateFile(t, state, "shared/app.jwt")))
	request := func(subject, body string, into any) {
		t.Helper()
		msg, err := nc.Request(subject, []byte(body), 5*time.Second)
		if err != nil {
			t.Fatalf("%s: %v", subject, err)
		}
		if err := json.Unmarshal(msg.Data, into); err != nil {
			t.Fatalf("%s: the reply is not JSON", subject)
		}
	}
	var push struct{ Data struct{ Code int } }
	if request("$SYS.REQ.CLAIMS.UPDATE", app, &push); push.Data.Code != 200 {
		t.Errorf("push: code %d; want 200", push.Data.Code)
	}
	var info struct{ Data struct{ JWT string } }
	if request("$SYS.REQ.ACCOUNT."+appPub+".INFO", "", &info); info.Data.JWT != app {
		t.Error("APP's INFO does not return app.jwt")
	}
	for subject, try := range map[string]func(subject string) error{
		"$SYS.REQ.ACCOUNT." + sysPub + ".INFO": func(s string) error { return nc.Publish(s, nil) },
		"$SYS.REQ.SERVER.PING.VARZ":            func(s string) error { return nc.Publish(s, nil) },
		"_INBOX.>":                             func(s string) error { _, err := nc.SubscribeSync(s); return err },
	} {
		if err := errors.Join(try(subject), nc.Flush()); err != nil {
			t.Fatalf("%s: %v", subject, err)
		}
		select {
		case got := <-violations:
			if !strings.Contains(got, `"`+subject+`"`) {
				t.Errorf("violation %q; want one for %s", got, subject)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s was allowed; want a permissions violation", subject)
		}
	}

	sys, err := nkeys.FromSeed(bytes.TrimSpace(stateFile(t, state, "operator/sys.nk")))
	if err != nil {
		t.Fatal(err)
	}
	kp, err := jwt.ParseDecoratedUserNKey(creds)
	if err != nil {
		t.Fatal(err)
	}
	seed, _ := kp.Seed()
	drifted := credsClaims(t, creds)
	drifted.Pub.Allow.Add("$SYS.>")
	drifted.Expires = time.Now().Add(time.Hour).Unix()
	token, err := drifted.Encode(sys)
	if err != nil {
		t.Fatal(err)
	}
	wide, err := jwt.FormatUserConfig(token, seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "issuer", "system.creds"), wide, 0o600); err != nil {
		t.Fatal(err)
	}
	const line = "hostctl init: issuer system user updated (issuer/system.creds)"
	if out := mustRun(t, initArgs(permsFile())...); !strings.Contains(out, line+"\n") || !bootstrapChanged(t).MatchString(line) {
		t.Errorf("stdout %q; want %q, matched by BOOTSTRAP_CHANGED", out, line)
	}
	now := credsClaims(t, stateFile(t, state, "issuer/system.creds"))
	if expectClaims(now); now.Subject != drifted.Subject {
		t.Error("the user's key changed with its grants")
	}
}

// exists says whether the state-relative rel exists.
func exists(t *testing.T, state, rel string) bool {
	t.Helper()
	_, err := os.Lstat(filepath.Join(state, filepath.FromSlash(rel)))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}
