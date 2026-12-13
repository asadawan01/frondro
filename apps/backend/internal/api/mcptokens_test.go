package api

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/logging"
)

const mcpTokensPath = "/api/v1/admin/mcp-tokens" //nolint:gosec // G101: a route path, not a credential

var (
	tokenIDRe = regexp.MustCompile(`^[0-9a-f]{32}$`)
	secretRe  = regexp.MustCompile(`^obs_mcp_[A-Za-z0-9_-]{43}$`)
)

func atFixtureNow() time.Time { return fixtureNow }

func rfc(t time.Time) string { return t.UTC().Format(time.RFC3339) }

func openTokenStore(t *testing.T, clock func() time.Time) persistence.MCPTokens {
	t.Helper()
	store, err := persistence.OpenMCPTokens(filepath.Join(t.TempDir(), "mcp-tokens.json"), clock)
	if err != nil {
		t.Fatalf("OpenMCPTokens: %v", err)
	}
	return store
}

// newTokenAPIFixture is the resource fixture (allow-all authorizer, admin session) with a real
// token store on clock (nil → time.Now) as Deps.MCPTokens and Deps.MCPEnabled = enabled.
func newTokenAPIFixture(t *testing.T, enabled bool, clock func() time.Time) (*resourceFixture, persistence.MCPTokens) {
	t.Helper()
	rf := newResourceFixture(t)
	store := openTokenStore(t, clock)
	rf.deps.MCPEnabled, rf.deps.MCPTokens = enabled, store
	return rf, store
}

// seed stores one admin record expiring at fixtureNow+720h, under a token minted at run time (D-78).
func seed(t *testing.T, store persistence.MCPTokens) persistence.MCPToken {
	t.Helper()
	_, sum := auth.NewMCPToken()
	rec, err := store.CreateMCPToken(context.Background(), persistence.MCPTokenInput{Label: "seed", Owner: "admin",
		ExpiresAt: fixtureNow.Add(720 * time.Hour), SHA256: sum})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	return rec
}

func listOf(t *testing.T, store persistence.MCPTokens) []persistence.MCPToken {
	t.Helper()
	list, err := store.ListMCPTokens(context.Background())
	if err != nil {
		t.Fatalf("ListMCPTokens: %v", err)
	}
	return list
}

// jsonType is the Content-Type a body-carrying request sends.
func jsonType(body string) string {
	if body == "" {
		return ""
	}
	return "application/json"
}

// created decodes a 201 body's record id and secret.
func created(t *testing.T, body string) (id, secret string) {
	t.Helper()
	var b struct {
		Token  struct{ ID string }
		Secret string
	}
	if err := json.Unmarshal([]byte(body), &b); err != nil {
		t.Fatalf("decoding the 201 %s: %v", body, err)
	}
	return b.Token.ID, b.Secret
}

// logRecords returns every JSON line of logs whose msg is msg, or every line when msg is "".
func logRecords(logs *bytes.Buffer, msg string) []map[string]any {
	var out []map[string]any
	for _, line := range strings.Split(logs.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && (msg == "" || m["msg"] == msg) {
			out = append(out, m)
		}
	}
	return out
}

func viewJSON(id, label, owner string, createdAt, expiresAt time.Time) string {
	return fmt.Sprintf(`{"id":%q,"label":%q,"owner":%q,"createdAt":%q,"expiresAt":%q}`, id, label, owner, rfc(createdAt), rfc(expiresAt))
}

// T1–T2, T4–T8 — the four admin routes over a real store: the contract and the one-time secret,
// the server-side refusal of a non-admin, the 4 KiB and 20-record bounds, revocation on /mcp, the
// failure mapping, and a change line that names only the action and the id (spec L1-M7-B22 AC1–AC5).
func TestMCPTokenAPI(t *testing.T) {
	t.Run("admin_round_trip", func(t *testing.T) {
		for _, enabled := range []bool{false, true} {
			rf, store := newTokenAPIFixture(t, enabled, atFixtureNow)
			h := NewHandler(rf.deps)
			emptyList := fmt.Sprintf(`{"version":1,"mcpEnabled":%t,"tokens":[]}`, enabled)
			var others []string // every body but the 201

			res, body := serve(h, http.MethodGet, mcpTokensPath, "", "", rf.cookie)
			if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != emptyList ||
				res.Header.Get("Content-Type") != "application/json" || res.Header.Get("Cache-Control") != "no-store" {
				t.Fatalf("enabled=%t GET: %d %q %q %s, want 200 application/json no-store %s", enabled, res.StatusCode,
					res.Header.Get("Content-Type"), res.Header.Get("Cache-Control"), body, emptyList)
			}
			others = append(others, body)

			expiry := fixtureNow.Add(720 * time.Hour)
			res, made := serve(h, http.MethodPost, mcpTokensPath, "application/json; charset=utf-8",
				`{"label":"Claude Code 1.0","expiresAt":"`+expiry.Add(750*time.Millisecond).Format("2006-01-02T15:04:05.000Z07:00")+`"}`, rf.cookie)
			id, secret := created(t, made)
			view := viewJSON(id, "Claude Code 1.0", "admin", fixtureNow, expiry)
			if want := `{"version":1,"token":` + view + `,"secret":"` + secret + `"}`; res.StatusCode != http.StatusCreated ||
				strings.TrimSpace(made) != want || !tokenIDRe.MatchString(id) || !secretRe.MatchString(secret) {
				t.Fatalf("enabled=%t POST: %d %s, want 201 %s with a 32-hex id and a well-formed secret", enabled, res.StatusCode, made, want)
			}
			sum, ok := auth.HashMCPToken(secret)
			if list := listOf(t, store); !ok || len(list) != 1 || list[0].SHA256 != sum {
				t.Fatalf("enabled=%t: the secret does not hash to the one stored record", enabled)
			}

			if res, body = serve(h, http.MethodGet, mcpTokensPath, "", "", rf.cookie); strings.TrimSpace(body) !=
				fmt.Sprintf(`{"version":1,"mcpEnabled":%t,"tokens":[%s]}`, enabled, view) {
				t.Errorf("enabled=%t GET after POST: %d %s, want exactly the 201's record", enabled, res.StatusCode, body)
			}
			others = append(others, body)

			redated := fixtureNow.Add(48 * time.Hour)
			view = viewJSON(id, "Claude Code 1.0", "admin", fixtureNow, redated)
			res, body = serve(h, http.MethodPatch, mcpTokensPath+"/"+id, "application/json",
				`{"expiresAt":"`+redated.In(time.FixedZone("", 2*3600)).Format(time.RFC3339)+`"}`, rf.cookie)
			if want := `{"version":1,"token":` + view + `}`; res.StatusCode != http.StatusOK || strings.TrimSpace(body) != want {
				t.Errorf("enabled=%t PATCH: %d %s, want 200 %s", enabled, res.StatusCode, body, want)
			}
			others = append(others, body)
			if _, body = serve(h, http.MethodGet, mcpTokensPath, "", "", rf.cookie); !strings.Contains(body, view) {
				t.Errorf("enabled=%t GET after PATCH: %s, want the new expiry listed", enabled, body)
			}
			others = append(others, body)

			res, body = serve(h, http.MethodDelete, mcpTokensPath+"/"+id, "", "", rf.cookie)
			if _, typed := res.Header["Content-Type"]; res.StatusCode != http.StatusNoContent || body != "" ||
				res.Header.Get("Cache-Control") != "no-store" || typed {
				t.Errorf("enabled=%t DELETE: %d %q, headers %v; want 204, no body, no-store, no Content-Type", enabled, res.StatusCode, body, res.Header)
			}
			if _, body = serve(h, http.MethodGet, mcpTokensPath, "", "", rf.cookie); strings.TrimSpace(body) != emptyList {
				t.Errorf("enabled=%t GET after DELETE: %s, want %s", enabled, body, emptyList)
			}
			others = append(others, body)

			digest := hex.EncodeToString(sum[:])
			for _, b := range others {
				if strings.Contains(b, secret[len(auth.MCPTokenPrefix):]) || strings.Contains(b, digest) {
					t.Errorf("enabled=%t: a reply other than the 201 carries the secret or its digest: %s", enabled, b)
				}
			}
			if strings.Contains(made, digest) {
				t.Errorf("enabled=%t: the 201 carries the digest", enabled)
			}
		}
	})

	t.Run("non_admin_refused", func(t *testing.T) {
		f := newAuthFixture(t, authz.AllowAuthenticated())
		store := openTokenStore(t, atFixtureNow)
		f.deps.MCPTokens = store
		rec := seed(t, store)
		h, before := NewHandler(f.deps), listOf(t, store)
		valid := `{"expiresAt":"` + rfc(fixtureNow.Add(24*time.Hour)) + `"}`
		item := mcpTokensPath + "/" + rec.ID
		requests := []struct {
			method, path, body string
			admin              int
		}{
			{http.MethodGet, mcpTokensPath, "", http.StatusOK},
			{http.MethodPatch, item, valid, http.StatusOK},
			{http.MethodPost, mcpTokensPath, `{"label":"x",` + valid[1:], http.StatusCreated},
			{http.MethodDelete, item, "", http.StatusNoContent},
		}
		viewer := sessionFor(t, f.sessions, "viewer")
		for _, rq := range requests {
			if res, body := serve(h, rq.method, rq.path, jsonType(rq.body), rq.body, viewer); res.StatusCode != http.StatusForbidden ||
				strings.TrimSpace(body) != `{"version":1,"error":"forbidden"}` {
				t.Errorf("viewer %s %s: %d %s, want 403 forbidden", rq.method, rq.path, res.StatusCode, body)
			}
		}
		if res, body := serve(h, http.MethodPost, mcpTokensPath, "application/json", requests[2].body, nil); res.StatusCode != http.StatusUnauthorized ||
			strings.TrimSpace(body) != `{"version":1,"error":"unauthenticated"}` {
			t.Errorf("no cookie POST: %d %s, want 401 unauthenticated", res.StatusCode, body)
		}
		if after := listOf(t, store); !reflect.DeepEqual(after, before) || len(logRecords(f.logs, msgMCPTokenChanged)) != 0 {
			t.Errorf("refused requests changed the store (%v → %v) or wrote a change line\n%s", before, after, f.logs)
		}
		admin := sessionFor(t, f.sessions, "admin")
		for _, rq := range requests {
			if res, body := serve(h, rq.method, rq.path, jsonType(rq.body), rq.body, admin); res.StatusCode != rq.admin {
				t.Errorf("admin %s %s: %d %s, want %d", rq.method, rq.path, res.StatusCode, body, rq.admin)
			}
		}
	})

	t.Run("body_limit", func(t *testing.T) {
		const limit = 4096 // L1_SCOPE.md :225, "at most 4 KiB"; not the constant, so a changed bound fails
		rf, store := newTokenAPIFixture(t, false, atFixtureNow)
		h := NewHandler(rf.deps)
		pad := func(body string, n int) string { return body + strings.Repeat(" ", n-len(body)) }
		valid := `{"label":"limit","expiresAt":"` + rfc(fixtureNow.Add(24*time.Hour)) + `"}`
		res, body := serve(h, http.MethodPost, mcpTokensPath, "application/json", pad(valid, limit), rf.cookie)
		if res.StatusCode != http.StatusCreated {
			t.Fatalf("POST of exactly %d bytes: %d %s, want 201", limit, res.StatusCode, body)
		}
		id, _ := created(t, body)
		if res, body = serve(h, http.MethodPost, mcpTokensPath, "application/json", pad(valid, limit+1), rf.cookie); res.StatusCode != http.StatusBadRequest ||
			strings.TrimSpace(body) != `{"version":1,"error":"bad_request"}` || len(listOf(t, store)) != 1 {
			t.Errorf("POST of %d bytes: %d %s with %d records, want 400 bad_request and 1", limit+1, res.StatusCode, body, len(listOf(t, store)))
		}
		patch := `{"expiresAt":"` + rfc(fixtureNow.Add(48*time.Hour)) + `"}`
		if res, body = serve(h, http.MethodPatch, mcpTokensPath+"/"+id, "application/json", pad(patch, limit+1), rf.cookie); res.StatusCode != http.StatusBadRequest ||
			!listOf(t, store)[0].ExpiresAt.Equal(fixtureNow.Add(24*time.Hour)) {
			t.Errorf("PATCH of %d bytes: %d %s, want 400 with the expiry unchanged", limit+1, res.StatusCode, body)
		}
		if res, body = serve(h, http.MethodPatch, mcpTokensPath+"/"+id, "application/json", pad(patch, limit), rf.cookie); res.StatusCode != http.StatusOK {
			t.Errorf("PATCH of exactly %d bytes: %d %s, want 200", limit, res.StatusCode, body)
		}
	})

	t.Run("record_limit", func(t *testing.T) {
		rf, store := newTokenAPIFixture(t, false, atFixtureNow)
		h := NewHandler(rf.deps)
		post := func(label string) (*http.Response, string) {
			return serve(h, http.MethodPost, mcpTokensPath, "application/json",
				`{"label":"`+label+`","expiresAt":"`+rfc(fixtureNow.Add(24*time.Hour))+`"}`, rf.cookie)
		}
		var last string
		for i := 1; i <= persistence.MaxMCPTokens; i++ {
			res, body := post(fmt.Sprintf("t%02d", i))
			if res.StatusCode != http.StatusCreated {
				t.Fatalf("POST %d: %d %s, want 201", i, res.StatusCode, body)
			}
			last, _ = created(t, body)
		}
		if res, body := post("t21"); res.StatusCode != http.StatusConflict || strings.TrimSpace(body) != `{"version":1,"error":"too_many_tokens"}` ||
			len(listOf(t, store)) != persistence.MaxMCPTokens {
			t.Errorf("POST 21: %d %s, want 409 too_many_tokens with the list at 20", res.StatusCode, body)
		}
		if res, body := post(""); res.StatusCode != http.StatusBadRequest || strings.TrimSpace(body) != `{"version":1,"error":"invalid_label"}` {
			t.Errorf("POST 21 with label \"\": %d %s, want 400 invalid_label (label before cap)", res.StatusCode, body)
		}
		if res, _ := serve(h, http.MethodDelete, mcpTokensPath+"/"+last, "", "", rf.cookie); res.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE at the cap: %d, want 204", res.StatusCode)
		}
		if res, body := post("t21"); res.StatusCode != http.StatusCreated {
			t.Errorf("POST after a DELETE: %d %s, want 201", res.StatusCode, body)
		}
	})

	t.Run("next_mcp_call_after_change", func(t *testing.T) {
		rf, _ := newTokenAPIFixture(t, true, nil) // the bearer's clock is time.Now (routes.go)
		h := NewHandler(rf.deps)
		res, body := serve(h, http.MethodPost, mcpTokensPath, "application/json",
			`{"label":"mcp","expiresAt":"`+rfc(time.Now().Add(24*time.Hour))+`"}`, rf.cookie)
		if res.StatusCode != http.StatusCreated {
			t.Fatalf("POST: %d %s", res.StatusCode, body)
		}
		id, secret := created(t, body)
		if rec := mcpRequest(rf.deps, http.MethodPost, toolCall("list_hosts"), secret, nil); rec.Code != http.StatusOK {
			t.Fatalf("/mcp with the new token: %d %s, want 200", rec.Code, rec.Body)
		}
		redated := rfc(time.Now().Add(48 * time.Hour))
		if res, body = serve(h, http.MethodPatch, mcpTokensPath+"/"+id, "application/json", `{"expiresAt":"`+redated+`"}`, rf.cookie); res.StatusCode != http.StatusOK {
			t.Fatalf("PATCH: %d %s", res.StatusCode, body)
		}
		if _, body = serve(h, http.MethodGet, mcpTokensPath, "", "", rf.cookie); !strings.Contains(body, `"expiresAt":"`+redated+`"`) {
			t.Errorf("GET after PATCH: %s, want expiresAt %s", body, redated)
		}
		if rec := mcpRequest(rf.deps, http.MethodPost, toolCall("list_hosts"), secret, nil); rec.Code != http.StatusOK {
			t.Errorf("/mcp after the re-date: %d %s, want 200", rec.Code, rec.Body)
		}
		if res, _ = serve(h, http.MethodDelete, mcpTokensPath+"/"+id, "", "", rf.cookie); res.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE: %d", res.StatusCode)
		}
		never, _ := auth.NewMCPToken()
		got, want := mcpRequest(rf.deps, http.MethodPost, toolCall("list_hosts"), secret, nil), mcpRequest(rf.deps, http.MethodPost, toolCall("list_hosts"), never, nil)
		if got.Code != http.StatusUnauthorized || got.Header().Get("WWW-Authenticate") != "Bearer" || got.Code != want.Code || got.Body.String() != want.Body.String() {
			t.Errorf("/mcp after the delete: %d %q %s; want the never-stored token's %d %s", got.Code, got.Header().Get("WWW-Authenticate"), got.Body, want.Code, want.Body)
		}
	})

	t.Run("failures", func(t *testing.T) {
		rf, store := newTokenAPIFixture(t, false, atFixtureNow)
		rec := seed(t, store)
		before := listOf(t, store)
		valid := `{"expiresAt":"` + rfc(fixtureNow.Add(24*time.Hour)) + `"}`
		requests := [][3]string{
			{http.MethodGet, mcpTokensPath, ""},
			{http.MethodPost, mcpTokensPath, `{"label":"x",` + valid[1:]},
			{http.MethodPatch, mcpTokensPath + "/" + rec.ID, valid},
			{http.MethodDelete, mcpTokensPath + "/" + rec.ID, ""},
		}
		for name, tokens := range map[string]persistence.MCPTokens{"nil_store": nil, "store_error": failingStore{store, errors.New("disk-detail-b22")}} {
			d := rf.deps
			d.MCPTokens = tokens
			h := NewHandler(d)
			for _, rq := range requests {
				rf.logs.Reset()
				res, body := serve(h, rq[0], rq[1], jsonType(rq[2]), rq[2], rf.cookie)
				if res.StatusCode != http.StatusInternalServerError || strings.TrimSpace(body) != `{"version":1,"error":"internal_error"}` {
					t.Errorf("%s %s %s: %d %s, want 500 internal_error", name, rq[0], rq[1], res.StatusCode, body)
				}
				lines := logRecords(rf.logs, "mcp token store failed")
				if len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0][logging.KeyRequestID] != res.Header.Get(HeaderRequestID) ||
					!slices.Equal(slices.Sorted(maps.Keys(lines[0])), []string{"error", "level", "msg", logging.KeyRequestID, "time"}) {
					t.Errorf("%s %s %s: failure lines %v, want one Error line of request_id and error\n%s", name, rq[0], rq[1], lines, rf.logs)
				}
				if strings.Contains(rf.logs.String(), auth.MCPTokenPrefix) || len(logRecords(rf.logs, msgMCPTokenChanged)) != 0 {
					t.Errorf("%s %s %s: the log carries a token or a change line\n%s", name, rq[0], rq[1], rf.logs)
				}
			}
		}

		h := NewHandler(rf.deps)
		rf.logs.Reset()
		for _, rq := range [][3]string{requests[1], requests[3]} {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			req := httptest.NewRequest(rq[0], rq[1], strings.NewReader(rq[2])).WithContext(ctx)
			if rq[2] != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			req.AddCookie(rf.cookie)
			out := httptest.NewRecorder()
			h.ServeHTTP(out, req)
			if out.Body.Len() != 0 {
				t.Errorf("cancelled %s: body %q, want nothing written", rq[0], out.Body)
			}
		}
		for _, line := range logRecords(rf.logs, "") {
			if line["level"] == "ERROR" || line["msg"] == msgMCPTokenChanged {
				t.Errorf("cancelled requests logged %v", line)
			}
		}
		if after := listOf(t, store); !reflect.DeepEqual(after, before) {
			t.Errorf("the store changed: %v → %v", before, after)
		}
	})

	t.Run("change_lines", func(t *testing.T) {
		rf, _ := newTokenAPIFixture(t, false, atFixtureNow)
		h := NewHandler(rf.deps)
		const label = "b22-distinct-label"
		_, body := serve(h, http.MethodPost, mcpTokensPath, "application/json", `{"label":"`+label+`","expiresAt":"`+rfc(fixtureNow.Add(24*time.Hour))+`"}`, rf.cookie)
		id, secret := created(t, body)
		sum, _ := auth.HashMCPToken(secret)
		item := mcpTokensPath + "/" + id
		serve(h, http.MethodPatch, item, "application/json", `{"expiresAt":"`+rfc(fixtureNow.Add(48*time.Hour))+`"}`, rf.cookie)
		serve(h, http.MethodDelete, item, "", "", rf.cookie)
		serve(h, http.MethodPost, mcpTokensPath, "application/json", `{"label":"a/b","expiresAt":"`+rfc(fixtureNow.Add(24*time.Hour))+`"}`, rf.cookie)
		serve(h, http.MethodDelete, item, "", "", rf.cookie)
		serve(h, http.MethodPatch, item, "text/plain", `{}`, rf.cookie)

		lines := logRecords(rf.logs, msgMCPTokenChanged)
		var actions []string
		for _, line := range lines {
			actions = append(actions, fmt.Sprint(line[keyMCPTokenAction]))
			if line["level"] != "INFO" || line[keyMCPTokenID] != id ||
				!slices.Equal(slices.Sorted(maps.Keys(line)), []string{"action", "level", "mcp_token_id", "msg", "time"}) {
				t.Errorf("change line %v, want INFO with exactly action and mcp_token_id %s", line, id)
			}
		}
		if !slices.Equal(actions, []string{"created", "redated", "deleted"}) {
			t.Errorf("change actions %v, want created, redated, deleted and none for the refusals\n%s", actions, rf.logs)
		}
		if all := rf.logs.String(); strings.Contains(all, auth.MCPTokenPrefix) || strings.Contains(all, hex.EncodeToString(sum[:])) || strings.Contains(all, label) {
			t.Errorf("the log carries the token, its digest or the label\n%s", all)
		}
		for _, line := range logRecords(rf.logs, "") {
			if slices.ContainsFunc(slices.Collect(maps.Values(line)), func(v any) bool { return v == "admin" }) {
				t.Errorf("log line %v carries the username as a value", line)
			}
		}
	})
}

// failingStore is the seeded real store with every admin call failing with err.
type failingStore struct {
	persistence.MCPTokens
	err error
}

func (f failingStore) ListMCPTokens(context.Context) ([]persistence.MCPToken, error) {
	return nil, f.err
}

func (f failingStore) CreateMCPToken(context.Context, persistence.MCPTokenInput) (persistence.MCPToken, error) {
	return persistence.MCPToken{}, f.err
}

func (f failingStore) SetMCPTokenExpiry(context.Context, string, time.Time) (persistence.MCPToken, error) {
	return persistence.MCPToken{}, f.err
}

func (f failingStore) DeleteMCPToken(context.Context, string) error { return f.err }

// T3 — every §6.3 input refusal over HTTP: its status and exact body, in the store's precedence,
// and the list unchanged with no change line (spec L1-M7-B22 AC3, D4, D5, D7).
func TestMCPTokenAPIBounds(t *testing.T) {
	rf, store := newTokenAPIFixture(t, false, atFixtureNow)
	rec := seed(t, store)
	h, before := NewHandler(rf.deps), listOf(t, store)
	e := rfc(fixtureNow.Add(24 * time.Hour))
	valid := `{"label":"x","expiresAt":"` + e + `"}`
	withExpiry := func(label, expiry string) string { return `{"label":"` + label + `","expiresAt":"` + expiry + `"}` }
	zeros, item := mcpTokensPath+"/"+strings.Repeat("0", 32), mcpTokensPath+"/"+rec.ID
	late := rfc(fixtureNow.Add(persistence.MaxMCPTokenLifetime + time.Second))
	rows := []struct {
		method, path, contentType, body string
		status                          int
		code                            string
	}{
		{http.MethodPost, mcpTokensPath, "text/plain", valid, 415, codeUnsupportedMediaType},
		{http.MethodPost, mcpTokensPath, "", valid, 415, codeUnsupportedMediaType},
		{http.MethodPost, mcpTokensPath, "application/json", `{`, 400, codeBadRequest},
		{http.MethodPost, mcpTokensPath, "application/json", valid + `{}`, 400, codeBadRequest},
		{http.MethodPost, mcpTokensPath, "application/json", `{"label":5,"expiresAt":"` + e + `"}`, 400, codeBadRequest},
		{http.MethodPost, mcpTokensPath, "application/json", `{"label":"x","owner":"eve","expiresAt":"` + e + `"}`, 400, codeBadRequest},
		{http.MethodPost, mcpTokensPath, "application/json", `{"label":"x","expires_at":"` + e + `"}`, 400, codeBadRequest},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry("", e), 400, codeInvalidLabel},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry(strings.Repeat("a", 65), e), 400, codeInvalidLabel},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry("a/b", e), 400, codeInvalidLabel},
		{http.MethodPost, mcpTokensPath, "application/json", `{"label":"x"}`, 400, codeInvalidExpiry},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry("x", "tomorrow"), 400, codeInvalidExpiry},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry("x", "2026-09-14T13:00:00"), 400, codeInvalidExpiry},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry("x", rfc(fixtureNow.Add(time.Hour-time.Second))), 400, codeInvalidExpiry},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry("x", late), 400, codeInvalidExpiry},
		{http.MethodPost, mcpTokensPath, "application/json", withExpiry("a/b", "tomorrow"), 400, codeInvalidLabel},
		{http.MethodPatch, item, "text/plain", `{"expiresAt":"` + e + `"}`, 415, codeUnsupportedMediaType},
		{http.MethodPatch, item, "application/json", `{"expiresAt":"` + e + `","label":"y"}`, 400, codeBadRequest},
		{http.MethodPatch, item, "application/json", `{}`, 400, codeInvalidExpiry},
		{http.MethodPatch, item, "application/json", `{"expiresAt":"` + late + `"}`, 400, codeInvalidExpiry},
		{http.MethodPatch, zeros, "application/json", `{"expiresAt":"` + e + `"}`, 404, codeTokenNotFound},
		{http.MethodPatch, mcpTokensPath + "/not-an-id", "application/json", `{"expiresAt":"` + e + `"}`, 404, codeTokenNotFound},
		{http.MethodPatch, mcpTokensPath + "/a%2Fb", "application/json", `{"expiresAt":"` + e + `"}`, 404, codeTokenNotFound},
		{http.MethodPatch, zeros, "application/json", `{"expiresAt":"` + late + `"}`, 400, codeInvalidExpiry},
		{http.MethodPatch, zeros, "text/plain", `{"expiresAt":"` + e + `"}`, 415, codeUnsupportedMediaType},
		{http.MethodDelete, zeros, "", "", 404, codeTokenNotFound},
		{http.MethodDelete, mcpTokensPath + "/not-an-id", "", "", 404, codeTokenNotFound},
	}
	for _, r := range rows {
		res, body := serve(h, r.method, r.path, r.contentType, r.body, rf.cookie)
		if want := `{"version":1,"error":"` + r.code + `"}`; res.StatusCode != r.status || strings.TrimSpace(body) != want {
			t.Errorf("%s %s %q %s: %d %s, want %d %s", r.method, r.path, r.contentType, r.body, res.StatusCode, body, r.status, want)
		}
		if after := listOf(t, store); !reflect.DeepEqual(after, before) || len(logRecords(rf.logs, msgMCPTokenChanged)) != 0 {
			t.Fatalf("%s %s %s changed the store or wrote a change line", r.method, r.path, r.body)
		}
	}
}
