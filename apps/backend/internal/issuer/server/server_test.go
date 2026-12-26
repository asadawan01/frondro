package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/identitystate/statetest"
)

const testHost = "host_07"

var newTestHost = issuer.NewHost{HostID: testHost, Name: "Web 7", Description: "a <remote> & small host"}

// TestHostLifecycle (T1): a host added from the page is enrolled, rotated and removed against a real server,
// which closes each revoked connection within 5 s and refuses it from then on, also after a restart. No log
// line, error or state file holds a token, a seed or the shared secret, and every changing call wrote exactly
// one operation line (AC1, AC3).
func TestHostLifecycle(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, "host_01").serve(statetest.Options{})
	c := f.client(f.service())
	var errs []string
	calls := 0
	must := func(what string, err error) {
		t.Helper()
		calls++
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}

	first, err := c.Create(ctx, newTestHost)
	must("create", err)
	if first.Host == nil || first.Host.State != issuer.StatePending || first.Host.Token == nil || first.ExpiresAt.Sub(first.Host.Token.IssuedAt) != time.Hour {
		t.Errorf("create answered %+v; want the pending host and its token for one hour", first)
	}
	expectHost(t, c, testHost, issuer.StatePending, issuer.ActionEdit, issuer.ActionNewToken, issuer.ActionCancelToken, issuer.ActionCancel)
	_, err = c.Edit(ctx, testHost, "Web seven", "")
	must("edit the pending host", err)
	k1 := f.mustRedeem(c, first.Token)
	calls++
	conn1 := f.mustDial("the enrolled host", k1)
	if h := expectHost(t, c, testHost, issuer.StateActive, issuer.ActionEdit, issuer.ActionNewToken, issuer.ActionRemove); !h.HoldsOwnKey || h.Name != "Web seven" || h.IdentityIssuedAt == nil {
		t.Errorf("after enrolling: %+v; want its own key, its edited name and the identity's time", h)
	}
	_, err = c.Redeem(ctx, first.Token.Reveal(), newIdentity(t).pub)
	calls++
	errs = append(errs, expectCode(t, "a used token", err, issuer.CodeTokenRefused).Error())
	_, err = c.Edit(ctx, testHost, "Web 7", "again")
	must("edit the registered host", err)

	second, err := c.IssueToken(ctx, testHost, false)
	must("new token", err)
	k2 := f.mustRedeem(c, second.Token)
	calls++
	conn2 := f.mustDial("the rotated host", k2)
	if err := conn1.Flush(); err != nil {
		t.Errorf("the previous identity was cut off before finish: %v", err)
	}
	expectHost(t, c, testHost, issuer.StateRotationWaiting, issuer.ActionEdit, issuer.ActionRestartRotation, issuer.ActionFinish, issuer.ActionRemove)
	start := time.Now()
	finished, err := c.Finish(ctx, testHost)
	must("finish", err)
	expectRevoked(t, "the previous identity", conn1, start)
	if finished.Host.State != issuer.StateActive || finished.RetiredFile != "" {
		t.Errorf("finish answered %+v; want an active host and no retired file", finished)
	}
	if err := conn2.Flush(); err != nil {
		t.Errorf("the new identity was disturbed: %v", err)
	}
	f.expectConnects("the previous identity", k1, false)

	start = time.Now()
	removed, err := c.Remove(ctx, testHost)
	must("remove", err)
	expectRevoked(t, "the removed host", conn2, start)
	f.expectConnects("the removed host", k2, false)
	if removed.RetiredFile != "" || hostNow(t, c, testHost) != nil {
		t.Errorf("after remove: retired file %q, host %+v; want neither", removed.RetiredFile, hostNow(t, c, testHost))
	}
	files := f.files()
	for rel, content := range files {
		if strings.Contains(rel, testHost) || rel == identitystate.RegistryRel && strings.Contains(content, testHost) {
			t.Errorf("%s still names the removed host", rel)
		}
	}

	f.recreate()
	f.expectConnects("host_01 after a restart", f.bundled("host_01"), true)
	f.expectConnects("the previous identity after a restart", k1, false)
	f.expectConnects("the removed host after a restart", k2, false)

	logs := f.logs.String()
	for what, secret := range map[string]string{"the first token": first.Token.Reveal(), "the second token": second.Token.Reveal(),
		"the first seed": k1.seed(t), "the second seed": k2.seed(t), "the shared secret": testSecret} {
		for where, text := range files {
			if strings.Contains(text, secret) {
				t.Errorf("%s holds %s", where, what)
			}
		}
		if strings.Contains(logs, secret) || strings.Contains(strings.Join(errs, "\n"), secret) || strings.Contains(fmt.Sprintf("%v %+v %#v %q", first, second, first, second.Token), secret) {
			t.Errorf("a log line, an error or a printed answer holds %s", what)
		}
	}
	lines := strings.Split(strings.TrimSpace(logs), "\n")
	if len(lines) != calls {
		t.Errorf("%d log lines for %d changing calls:\n%s", len(lines), calls, logs)
	}
	for _, line := range lines {
		var got map[string]any
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatal(err)
		}
		want := []string{"duration_ms", "host_id", "level", "msg", "op", "outcome", "request_id", "time"}
		if got["outcome"] == "token_refused" { // the host of a refused token is not named, only why it was refused
			want = []string{"duration_ms", "level", "msg", "op", "outcome", "reason", "request_id", "time"}
		}
		if keys := slices.Sorted(maps.Keys(got)); got["msg"] != "host operation" || !slices.Equal(keys, want) {
			t.Errorf("log line %s: fields %v; want %v", line, keys, want)
		}
	}
}

// TestExistingHostNeedsNoSeed (T2): a host whose key hostctl made is rotated to its own key, and removed, by an
// issuer that sees neither creds/ nor operator/; hostctl's next change then deletes the .creds (AC1, AC6).
func TestExistingHostNeedsNoSeed(t *testing.T) {
	for _, name := range []string{"rotate_to_own_key", "remove"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t, "host_01", testHost).serve(statetest.Options{})
			old := f.bundled(testHost)
			away := t.TempDir()
			move := func(from, to string) {
				t.Helper()
				if err := os.Rename(from, to); err != nil {
					t.Fatal(err)
				}
			}
			for _, dir := range []string{"creds", "operator"} {
				move(f.at(dir), away+"/"+dir)
			}
			c := f.client(f.service())
			conn := f.mustDial("the bundle host", old)
			retired, start := "", time.Now()
			if name == "remove" {
				out, err := c.Remove(ctx, testHost)
				if err != nil {
					t.Fatal(err)
				}
				retired = out.RetiredFile
			} else {
				own := f.rotateToOwnKey(c, testHost)
				f.expectConnects("the new identity", own, true)
				if err := conn.Flush(); err != nil {
					t.Fatalf("the bundle host was cut off before finish: %v", err)
				}
				start = time.Now()
				out, err := c.Finish(ctx, testHost)
				if err != nil {
					t.Fatal(err)
				}
				retired = out.RetiredFile
				f.expectConnects("the new identity after finish", own, true)
			}
			expectRevoked(t, "the bundle host", conn, start)
			f.expectConnects("the bundle host", old, false)
			if retired != "creds/agent-"+testHost+".creds" {
				t.Errorf("retired file %q; want the .creds", retired)
			}

			for _, dir := range []string{"creds", "operator"} {
				move(away+"/"+dir, f.at(dir))
			}
			f.withState(func(s *identitystate.Session, o *identitystate.Operator) error {
				cleaned, err := s.ConvergeHosts(o, t.Logf)
				if !slices.Equal(cleaned, []string{testHost}) {
					t.Errorf("hostctl cleaned %v; want %s", cleaned, testHost)
				}
				return err
			})
			for rel, content := range f.files() {
				if strings.Contains(content, old.seed(t)) || rel == retired {
					t.Errorf("%s still holds the host's old identity", rel)
				}
			}
		})
	}
}

// TestOneTokenOneIdentity (T3): of two issuers that redeem one token at the same moment, exactly one gets an
// identity, and the state holds that one (AC1, AC3; invariant 13).
func TestOneTokenOneIdentity(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, "host_01").serve(statetest.Options{})
	clients := []*issuer.Client{f.client(f.service()), f.client(f.service())}
	for round := range 20 {
		id := fmt.Sprintf("race_%02d", round)
		issued, err := clients[0].Create(ctx, issuer.NewHost{HostID: id, Name: id})
		if err != nil {
			t.Fatal(err)
		}
		var got [2]*identity
		var errs [2]error
		begin := make(chan struct{})
		var wg sync.WaitGroup
		for i, c := range clients {
			got[i] = newIdentity(t)
			wg.Go(func() {
				<-begin
				_, errs[i] = c.Redeem(ctx, issued.Token.Reveal(), got[i].pub)
			})
		}
		close(begin)
		wg.Wait()
		winner := slices.Index(errs[:], nil)
		if winner < 0 {
			t.Fatalf("round %d: nobody got an identity: %v", round, errs)
		}
		_ = expectCode(t, "the other redemption", errs[1-winner], issuer.CodeTokenRefused)
		keys := f.recordKeys()
		if rel := keys[got[winner].pub]; rel != "shared/enrolled/agent-"+id+".jwt" || keys[got[1-winner].pub] != "" {
			t.Errorf("round %d: the winner's key is in %q and the other's in %q", round, rel, keys[got[1-winner].pub])
		}
		reg, err := identitystate.ReadRegistry(f.state)
		if err != nil {
			t.Fatal(err)
		}
		if n := len(reg.Hosts); n != round+2 || reg.Hosts[n-1].HostID != id {
			t.Errorf("round %d: %d hosts registered; want %s once, at the end", round, n, id)
		}
	}
}

// TestTokenGivesNoNATSAccess (spec L2-M5-X15, T2): NATS refuses an enrollment token in every way a client can offer
// it, before and after the token is used. The redemption in between works, so the attempts did not spend the token,
// and the identity it gives connects (AC4 there; invariant 13).
func TestTokenGivesNoNATSAccess(t *testing.T) {
	f := newFixture(t, "host_01").serve(statetest.Options{})
	c := f.client(f.service())
	issued, err := c.Create(t.Context(), newTestHost)
	if err != nil {
		t.Fatal(err)
	}
	token, key := issued.Token.Reveal(), newIdentity(t)
	refused := func(when string) {
		t.Helper()
		for how, offer := range map[string]nats.Option{"auth token": nats.Token(token), "password": nats.UserInfo(testHost, token), "user name": nats.UserInfo(token, "any"),
			"user JWT": nats.UserJWT(func() (string, error) { return token, nil }, key.kp.Sign)} {
			nc, err := nats.Connect(f.url, offer, nats.RootCAs(f.pki.CAFile), nats.NoReconnect())
			if err == nil {
				nc.Close()
				t.Errorf("%s: NATS accepts the token as %s", when, how)
			} else if !errors.Is(err, nats.ErrAuthorization) {
				t.Errorf("%s: the token as %s: %s; want an authorization violation", when, how, strings.ReplaceAll(err.Error(), token, "<token>"))
			}
		}
	}
	refused("unused")
	f.expectConnects("the identity the token gave", f.mustRedeem(c, issued.Token), true)
	refused("used")
}

// redeemRaw posts one redemption and returns the answer as it is on the wire.
func redeemRaw(t *testing.T, s *Service, token, pub string) (int, string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"token": token, "public_key": pub})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/redeem", bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+testSecret)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w.Code, w.Body.String()
}

// TestRedeemRefusals (T4): every token that is not good gets the answer of one that never existed, byte for
// byte, and a public key that central already knows is refused without using up the token (AC3; D27).
func TestRedeemRefusals(t *testing.T) {
	ctx := context.Background()
	refused := func(t *testing.T, f *fixture, s *Service, token issuer.Token, reason string) {
		t.Helper()
		before := len(f.logs.String())
		status, body := redeemRaw(t, s, token.Reveal(), newIdentity(t).pub)
		if !strings.Contains(f.logs.String()[before:], `"reason":"`+reason+`"`) {
			t.Errorf("the log line does not say %s: %s", reason, f.logs.String()[before:])
		}
		wantStatus, wantBody := redeemRaw(t, s, issuer.NewToken().Reveal(), newIdentity(t).pub)
		if status != http.StatusForbidden || status != wantStatus || body != wantBody {
			t.Errorf("answered %d %s; want exactly an unknown token's %d %s", status, body, wantStatus, wantBody)
		}
	}
	create := func(t *testing.T, c *issuer.Client) issuer.Issued {
		t.Helper()
		out, err := c.Create(ctx, newTestHost)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	t.Run("expired", func(t *testing.T) {
		f := newFixture(t, "host_01").serve(statetest.Options{})
		s := f.service()
		now := time.Now()
		s.now = func() time.Time { return now }
		c := f.client(s)
		issued := create(t, c)
		now = issued.ExpiresAt // the very instant is already too late
		refused(t, f, s, issued.Token, "expired")
		if h := hostNow(t, c, testHost); h == nil || h.Token == nil || !h.Token.Expired {
			t.Errorf("listed as %+v; want its token expired", h)
		}
		now = issued.ExpiresAt.Add(-time.Nanosecond)
		f.mustRedeem(c, issued.Token)
	})

	t.Run("cancelled", func(t *testing.T) {
		f := newFixture(t, "host_01").serve(statetest.Options{})
		s := f.service()
		c := f.client(s)
		first := create(t, c)
		if err := c.CancelToken(ctx, testHost); err != nil {
			t.Fatal(err)
		}
		refused(t, f, s, first.Token, "unknown")
		second, err := c.IssueToken(ctx, testHost, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Cancel(ctx, testHost); err != nil {
			t.Fatal(err)
		}
		refused(t, f, s, second.Token, "unknown")
		if h := hostNow(t, c, testHost); h != nil {
			t.Errorf("the cancelled host is still listed: %+v", h)
		}
	})

	t.Run("superseded", func(t *testing.T) {
		f := newFixture(t, "host_01").serve(statetest.Options{})
		s := f.service()
		c := f.client(s)
		enroll := create(t, c)
		mint := func(s *identitystate.Session, o *identitystate.Operator) error {
			creds, err := o.MintAgent(testHost)
			if err == nil {
				_, err = s.SaveCreds(o, testHost, creds)
			}
			return err
		}
		f.withState(func(s *identitystate.Session, o *identitystate.Operator) error { // hostctl add
			reg, err := identitystate.ReadRegistry(f.state)
			reg.Hosts = append(reg.Hosts, identitystate.RegistryHost{HostID: testHost, Name: "by hostctl"})
			return errors.Join(err, mint(s, o), s.SaveRegistry(reg))
		})
		refused(t, f, s, enroll.Token, "superseded")
		if h := expectHost(t, c, testHost, issuer.StateActive); h.Name != "by hostctl" || h.HoldsOwnKey || h.Token != nil {
			t.Errorf("listed as %+v; want what hostctl added, without the void token", h)
		}
		rotate, err := c.IssueToken(ctx, testHost, false)
		if err != nil {
			t.Fatal(err)
		}
		f.withState(mint) // the identity the token was issued for is not the host's own any more
		refused(t, f, s, rotate.Token, "superseded")
	})

	t.Run("key_in_use", func(t *testing.T) {
		f := newFixture(t, "host_01", "host_08").serve(statetest.Options{})
		c := f.client(f.service())
		own := f.mustRedeem(c, create(t, c).Token)
		gone := f.bundled("host_08")
		if _, err := c.Remove(ctx, "host_08"); err != nil {
			t.Fatal(err)
		}
		issued, err := c.IssueToken(ctx, testHost, false)
		if err != nil {
			t.Fatal(err)
		}
		for who, pub := range map[string]string{"another host's key": f.bundled("host_01").pub, "the host's own current key": own.pub, "a revoked key": gone.pub} {
			f.expectUnchanged(who, func() {
				_, err := c.Redeem(ctx, issued.Token.Reveal(), pub)
				_ = expectCode(t, who, err, issuer.CodeKeyInUse)
			})
		}
		f.expectConnects("the host with a fresh key", f.mustRedeem(c, issued.Token), true)
	})
}

// TestNotApplied (T6): the operation is done only when the server shows it, and when it does not, the server
// still accepts every host after a restart, and repeating the operation completes it (AC4).
func TestNotApplied(t *testing.T) {
	ctx := context.Background()
	appKey := func(f *fixture) string {
		app, err := jwt.DecodeAccountClaims(strings.TrimSpace(string(f.read("shared/app.jwt"))))
		if err != nil {
			t.Fatal(err)
		}
		return app.Subject
	}

	t.Run("untrusted_signer", func(t *testing.T) {
		f := newFixture(t, "host_01", testHost).serve(statetest.Options{WithoutSigningKey: true})
		c := f.client(f.service())
		agentKey := f.bundled(testHost)
		conn := f.mustDial("the host", agentKey)
		earlier := f.nats.StoredJWT(t, appKey(f))
		_, err := c.Remove(ctx, testHost)
		if e := expectCode(t, "remove", err, issuer.CodeNotApplied); !e.Changed || !strings.Contains(e.Message, "make down, then make up") {
			t.Errorf("remove answered %+v; want changed, and the remedy", e)
		}
		if !strings.Contains(f.logs.String(), `"repaired":true`) {
			t.Errorf("log %s; want it to say that the server was repaired", f.logs)
		}
		if err := conn.Flush(); err != nil {
			t.Errorf("the host was cut off: %v", err)
		}
		expectHost(t, c, testHost, issuer.StateRemovalInterrupted, issuer.ActionRemove)
		if got := f.nats.StoredJWT(t, appKey(f)); got != earlier {
			t.Error("the server has stored a JWT that it does not accept")
		}
		f.use(f.nats.Restart(t))
		for _, id := range []string{"host_01", testHost} {
			f.expectConnects(id+" after a restart", f.bundled(id), true)
		}

		f.recreate()
		if _, err := f.client(f.service()).Remove(ctx, testHost); err != nil {
			t.Fatalf("the repeated remove: %v", err)
		}
		f.expectConnects("the removed host", agentKey, false)
		if h := hostNow(t, c, testHost); h != nil {
			t.Errorf("still listed: %+v", h)
		}
	})

	t.Run("account_not_loaded", func(t *testing.T) {
		f := newFixture(t, "host_01", testHost).serve(statetest.Options{})
		f.backend.Close()
		f.use(f.nats.Restart(t)) // nobody has connected to this one
		c := f.client(f.service())
		f.expectUnchanged("remove", func() {
			_, err := c.Remove(ctx, testHost)
			if e := expectCode(t, "remove", err, issuer.CodeAccountNotLoaded); e.Changed {
				t.Error("it says that something changed")
			}
		})
		f.connectBackend()
		if _, err := c.Remove(ctx, testHost); err != nil {
			t.Errorf("remove with an APP client: %v", err)
		}
	})

	t.Run("state_behind", func(t *testing.T) {
		f := newFixture(t, "host_01", testHost, "host_08").serve(statetest.Options{})
		c := f.client(f.service())
		backup := f.files()
		if _, err := c.Remove(ctx, "host_08"); err != nil {
			t.Fatal(err)
		}
		for rel, content := range backup {
			f.write(f.at(rel), []byte(content))
		}
		stored := f.nats.StoredJWT(t, appKey(f))
		f.expectUnchanged("remove", func() {
			_, err := c.Remove(ctx, testHost)
			if e := expectCode(t, "remove", err, issuer.CodeStateBehind); e.Changed {
				t.Error("it says that something changed")
			}
		})
		if f.nats.StoredJWT(t, appKey(f)) != stored {
			t.Error("something was pushed")
		}
		f.expectConnects("the host", f.bundled(testHost), true)
	})
}

// TestOperationRefusals (T7): each refusal gives its code and changes no file; a file that is damaged or a
// server that is away fails only what needs it (AC7, AC8).
func TestOperationRefusals(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, "host_01", "host_02", testHost, "host_08", "host_09")
	s := f.service()
	s.cfg.Multihost = true
	c := f.client(s)
	if _, err := c.Create(ctx, issuer.NewHost{HostID: "pending", Name: "pending"}); err != nil {
		t.Fatal(err)
	}
	f.rotateToOwnKey(c, "host_08")
	token := func(id string) error { _, err := c.IssueToken(ctx, id, false); return err }
	restart := func(id string) error { _, err := c.IssueToken(ctx, id, true); return err }
	finish := func(id string) error { _, err := c.Finish(ctx, id); return err }
	remove := func(id string) error { _, err := c.Remove(ctx, id); return err }
	create := func(id string) error {
		_, err := c.Create(ctx, issuer.NewHost{HostID: id, Name: id})
		return err
	}
	edit := func(id string) error { _, err := c.Edit(ctx, id, " ", ""); return err }
	refused := func(what string, code issuer.Code, do func(string) error, id string) {
		t.Helper()
		f.expectUnchanged(what, func() {
			if e := expectCode(t, what, do(id), code); e.Changed || e.Message == "" {
				t.Errorf("%s: %+v; want a message, and nothing changed", what, e)
			}
		})
	}

	for _, id := range []string{"host_01", "host_02"} {
		for what, do := range map[string]func(string) error{"remove": remove, "a new token": token, "finish": finish, "restart": restart} {
			refused(what+" of "+id, issuer.CodeProtected, do, id)
		}
		if h := expectHost(t, c, id, issuer.StateActive, issuer.ActionEdit); h.Protected == "" {
			t.Errorf("%s is listed without its protection", id)
		}
	}
	s.cfg.Multihost = false
	expectHost(t, c, "host_02", issuer.StateActive, issuer.ActionEdit, issuer.ActionNewToken, issuer.ActionRemove)
	refused("create host_01", issuer.CodeReserved, create, "host_01")
	refused("create host_02", issuer.CodeReserved, create, "host_02")
	refused("create a registered id", issuer.CodeExists, create, testHost)
	refused("create a pending id", issuer.CodeExists, create, "pending")
	refused("create a bad id", issuer.CodeInvalidRequest, create, "Host 7")
	refused("edit with a blank name", issuer.CodeInvalidRequest, edit, testHost)
	refused("remove an unknown host", issuer.CodeNotFound, remove, "host_99")
	refused("remove a pending host", issuer.CodeNotAllowed, remove, "pending")
	refused("cancel a registered host", issuer.CodeNotPending, func(id string) error { return c.Cancel(ctx, id) }, testHost)
	refused("finish without a rotation", issuer.CodeNoRotation, finish, testHost)
	refused("a new token on a waiting rotation", issuer.CodeRotationWaiting, token, "host_08")
	refused("remove with NATS away", issuer.CodeNATSUnreachable, remove, testHost)

	// hostctl was cut off while it replaced host_09's identity.
	f.write(f.at("shared/bundled/agent-host_09.next"), f.read("shared/bundled/agent-host_09.jwt"))
	refused("a new token beside a cut-off hostctl", issuer.CodeNeedsCLI, token, "host_09")
	refused("finish beside a cut-off hostctl", issuer.CodeNeedsCLI, finish, "host_09")
	if h := expectHost(t, c, "host_09", issuer.StateNeedsCLI, issuer.ActionEdit, issuer.ActionRemove); !strings.Contains(h.CLIHint, "make up") {
		t.Errorf("hint %q; want it to name make up", h.CLIHint)
	}

	f.withState(func(s *identitystate.Session, _ *identitystate.Operator) error {
		e, err := identitystate.ReadEnrollment(f.state)
		for i := len(e.Hosts); i < identitystate.MaxPendingHosts; i++ {
			e.Hosts = append(e.Hosts, identitystate.PendingHost{HostID: fmt.Sprintf("p%02d", i), Name: "p", CreatedAt: time.Now()})
		}
		return errors.Join(err, s.SaveEnrollment(e))
	})
	refused("a 51st pending host", issuer.CodeLimitReached, create, "one_more")
	for range cap(s.places) {
		s.places <- struct{}{}
	}
	refused("one change too many", issuer.CodeBusy, token, testHost)
	for range cap(s.places) {
		<-s.places
	}

	damaged := func(rel string, content []byte, check func()) {
		t.Helper()
		good := f.read(rel)
		f.write(f.at(rel), content)
		check()
		f.write(f.at(rel), good)
	}
	damaged("shared/enrollment.json", []byte(`{"version": 1, "hosts": [], "tokens": [], "more": 1}`), func() {
		refused("a new token with a damaged list", issuer.CodeStateInvalid, token, testHost)
	})
	damaged("nats/operator.conf", append(f.read("nats/operator.conf"), "# edited\n"...), func() {
		refused("create with a damaged include", issuer.CodeStateInvalid, create, "one_more")
	})
	damaged("issuer/operator-signing.nk", []byte("not a seed\n"), func() {
		refused("remove with a damaged signing key", issuer.CodeStateInvalid, remove, testHost)
		expectHost(t, c, testHost, issuer.StateActive) // which needs no key
		if err := token(testHost); err != nil {
			t.Errorf("a new token needs no operator signing key: %v", err)
		}
	})

	last := newFixture(t, "only")
	f, c = last, last.client(last.service())
	expectHost(t, c, "only", issuer.StateActive, issuer.ActionEdit, issuer.ActionNewToken)
	refused("remove the last host", issuer.CodeLastHost, remove, "only")
}

// unread fails the test when anything reads it.
type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) {
	u.t.Error("the body of an unauthorized request was read")
	return 0, io.EOF
}

// TestOnlyTheBackend (T8): no route answers anything without the exact shared secret, and none of the request
// is read; only liveness is open (AC2). It walks the handler's own table, so a new route is covered.
func TestOnlyTheBackend(t *testing.T) {
	f := newFixture(t, "host_01")
	s := f.service()
	h := s.Handler()
	ask := func(method, path, authorization string, body io.Reader) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, strings.ReplaceAll(path, "{id}", "host_01"), body)
		if authorization != "" {
			r.Header.Set("Authorization", authorization)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	routes := append(s.routes(), route{method: http.MethodGet, path: "/v1/nothing"}, route{method: http.MethodPost, path: livePath})
	if len(routes) < 11 {
		t.Fatalf("the table holds %d routes; want all nine", len(routes)-2)
	}
	f.expectUnchanged("an unauthorized request", func() {
		for _, rt := range routes {
			for _, authorization := range []string{"", "Bearer ", "Bearer " + strings.Repeat("0", 64), "Bearer " + testSecret[:63], "Bearer " + testSecret + "0", testSecret, "Basic " + testSecret} {
				w := ask(rt.method, rt.path, authorization, unread{t})
				if w.Code != http.StatusUnauthorized || w.Body.Len() != 0 {
					t.Errorf("%s %s with %q: %d %q; want 401 and nothing else", rt.method, rt.path, authorization, w.Code, w.Body)
				}
			}
		}
	})
	if f.logs.String() != "" {
		t.Errorf("unauthorized requests were logged: %s", f.logs)
	}
	if w := ask(http.MethodGet, livePath, "", http.NoBody); w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `{"status":"ok"}` {
		t.Errorf("liveness: %d %q", w.Code, w.Body)
	}
	if w := ask(http.MethodGet, "/v1/hosts", "Bearer "+testSecret, http.NoBody); w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("list with the secret: %d, Cache-Control %q", w.Code, w.Header().Get("Cache-Control"))
	}
	if text := fmt.Sprintf("%v %+v %#v %s", s.cfg.Secret, s.cfg.Secret, s.cfg.Secret, slog.AnyValue(s.cfg.Secret).Resolve()); strings.Contains(text, testSecret) {
		t.Error("the shared secret prints itself")
	}
}
