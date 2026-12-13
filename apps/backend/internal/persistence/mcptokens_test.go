package persistence

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// testOwner is distinctive, so a test can prove no store error carries an owner (spec L1-M7-B21
// D16, §10.3).
const testOwner = "owner_b21"

var storeT0 = time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)

// testToken mints an obs_mcp_ token and its digest the way auth.NewMCPToken does; persistence
// cannot import auth, and no token literal is committed (D-78).
func testToken(t *testing.T) (string, [32]byte) {
	t.Helper()
	var b [32]byte
	_, _ = rand.Read(b[:])
	token := "obs_mcp_" + base64.RawURLEncoding.EncodeToString(b[:])
	return token, sha256.Sum256([]byte(token))
}

func openStore(t *testing.T, path string, now *time.Time) MCPTokens {
	t.Helper()
	s, err := OpenMCPTokens(path, func() time.Time { return *now })
	if err != nil {
		t.Fatalf("OpenMCPTokens: %v", err)
	}
	return s
}

func mustCreate(t *testing.T, s MCPTokens, label string, exp time.Time) (MCPToken, [32]byte) {
	t.Helper()
	_, sum := testToken(t)
	rec, err := s.CreateMCPToken(context.Background(), MCPTokenInput{Label: label, Owner: testOwner, ExpiresAt: exp, SHA256: sum})
	if err != nil {
		t.Fatalf("CreateMCPToken(%s): %v", label, err)
	}
	return rec, sum
}

func list(t *testing.T, s MCPTokens) []MCPToken {
	t.Helper()
	l, err := s.ListMCPTokens(context.Background())
	if err != nil {
		t.Fatalf("ListMCPTokens: %v", err)
	}
	return l
}

func equalTokens(a, b []MCPToken) bool {
	return slices.EqualFunc(a, b, func(x, y MCPToken) bool {
		return x.ID == y.ID && x.Label == y.Label && x.Owner == y.Owner && x.SHA256 == y.SHA256 &&
			x.CreatedAt.Equal(y.CreatedAt) && x.ExpiresAt.Equal(y.ExpiresAt)
	})
}

// assertReopens: a fresh OpenMCPTokens on path lists exactly what the live store lists (AC3).
func assertReopens(t *testing.T, path string, live MCPTokens, after string) {
	t.Helper()
	fresh, err := OpenMCPTokens(path, nil)
	if err != nil {
		t.Fatalf("after %s: reopening: %v", after, err)
	}
	if got, want := list(t, fresh), list(t, live); !equalTokens(got, want) {
		t.Errorf("after %s: the reopened store lists %v, the live one %v", after, got, want)
	}
}

// assertNoSecret: an error's text carries no digest, owner or token (D16).
func assertNoSecret(t *testing.T, what string, err error, secrets ...string) {
	t.Helper()
	for _, s := range append(secrets, testOwner) {
		if s != "" && strings.Contains(fmt.Sprint(err), s) {
			t.Errorf("%s: error %q quotes a secret", what, err)
		}
	}
}

func hexOf(sum [32]byte) string { return hex.EncodeToString(sum[:]) }

// fileBytes reads the store's file as the test sees it; a missing file reads as nil.
func fileBytes(path string) []byte {
	data, _ := os.ReadFile(path) //nolint:gosec // G304: a t.TempDir() path
	return data
}

// T1–T3 — the store's contract and its persistence: every mutation survives a reopen, the cap
// counts expired records, and a failed write changes nothing (spec L1-M7-B21 AC1, AC3; D6, D7,
// D10, D22).
func TestMCPTokenStore(t *testing.T) {
	ctx := context.Background()

	t.Run("crud_and_reopen", func(t *testing.T) {
		now := storeT0.Add(300 * time.Millisecond)
		dir := filepath.Join(t.TempDir(), "sub")
		path := filepath.Join(dir, "mcp-tokens.json")
		s := openStore(t, path, &now)
		if l := list(t, s); len(l) != 0 {
			t.Errorf("a missing file lists %v, want empty", l)
		}
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() || (runtime.GOOS != "windows" && info.Mode().Perm() != 0o700) {
			t.Errorf("the store's directory: %v, %v; want a 0700 directory", info, err)
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 0 {
			t.Errorf("opening left %d entries in the directory, want none", len(entries))
		}

		a, sumA := mustCreate(t, s, "A", now.Add(24*time.Hour))
		if !tokenIDPattern.MatchString(a.ID) || !a.CreatedAt.Equal(storeT0) || a.CreatedAt.Location() != time.UTC ||
			!a.ExpiresAt.Equal(storeT0.Add(24*time.Hour)) || a.Owner != testOwner || a.SHA256 != sumA {
			t.Errorf("created %+v; want a 32-hex id, created %v, expiring %v, UTC whole seconds", a, storeT0, storeT0.Add(24*time.Hour))
		}
		assertReopens(t, path, s, "the first create")
		_, sumB := testToken(t)
		b, err := s.CreateMCPToken(ctx, MCPTokenInput{Label: "B", Owner: testOwner, SHA256: sumB,
			ExpiresAt: now.Add(48 * time.Hour).In(time.FixedZone("plus1", 3600))})
		if err != nil || !tokenIDPattern.MatchString(b.ID) || b.ID == a.ID || b.ExpiresAt.Location() != time.UTC {
			t.Fatalf("the second create: %+v, %v", b, err)
		}
		assertReopens(t, path, s, "the second create")
		if l := list(t, s); len(l) != 2 || l[0].ID != a.ID || l[1].ID != b.ID {
			t.Errorf("List = %v, want [A B] in creation order", l)
		}
		if got, err := s.MCPTokenByHash(ctx, sumB); err != nil || got.ID != b.ID {
			t.Errorf("MCPTokenByHash(B) = %+v, %v", got, err)
		}
		_, unknown := testToken(t)
		if _, err := s.MCPTokenByHash(ctx, unknown); !errors.Is(err, ErrNotFound) {
			t.Errorf("MCPTokenByHash(unknown) error %v, want %v", err, ErrNotFound)
		}

		upd, err := s.SetMCPTokenExpiry(ctx, a.ID, now.Add(72*time.Hour))
		if err != nil || upd.ID != a.ID || !upd.ExpiresAt.Equal(storeT0.Add(72*time.Hour)) {
			t.Errorf("SetMCPTokenExpiry(A) = %+v, %v; want A expiring %v", upd, err, storeT0.Add(72*time.Hour))
		}
		if got, _ := s.MCPTokenByHash(ctx, sumA); !got.ExpiresAt.Equal(upd.ExpiresAt) {
			t.Errorf("MCPTokenByHash(A) after the re-date expires %v, want %v", got.ExpiresAt, upd.ExpiresAt)
		}
		assertReopens(t, path, s, "the re-date")
		if err := s.DeleteMCPToken(ctx, b.ID); err != nil {
			t.Fatalf("DeleteMCPToken(B): %v", err)
		}
		if _, err := s.MCPTokenByHash(ctx, sumB); !errors.Is(err, ErrNotFound) {
			t.Errorf("MCPTokenByHash(B) after its delete: %v, want %v", err, ErrNotFound)
		}
		assertReopens(t, path, s, "the delete")
		for _, id := range []string{"0123456789abcdef0123456789abcdef", "../x", b.ID} {
			if _, err := s.SetMCPTokenExpiry(ctx, id, now.Add(24*time.Hour)); !errors.Is(err, ErrNotFound) {
				t.Errorf("SetMCPTokenExpiry(%q) error %v, want %v", id, err, ErrNotFound)
			}
			if err := s.DeleteMCPToken(ctx, id); !errors.Is(err, ErrNotFound) {
				t.Errorf("DeleteMCPToken(%q) error %v, want %v", id, err, ErrNotFound)
			}
		}
		if err := s.DeleteMCPToken(ctx, a.ID); err != nil {
			t.Fatalf("DeleteMCPToken(A): %v", err)
		}
		assertReopens(t, path, s, "the last delete")
		if data := fileBytes(path); !bytes.Contains(data, []byte(`"tokens": []`)) {
			t.Errorf("the emptied file is %q, want \"tokens\": []", data)
		}
	})

	t.Run("limit_counts_expired", func(t *testing.T) {
		now := storeT0
		path := filepath.Join(t.TempDir(), "mcp-tokens.json")
		s := openStore(t, path, &now)
		var ids []string
		for i := range MaxMCPTokens {
			rec, _ := mustCreate(t, s, fmt.Sprintf("t%02d", i), now.Add(time.Hour))
			ids = append(ids, rec.ID)
		}
		now = storeT0.Add(2 * time.Hour)
		l := list(t, s)
		if len(l) != MaxMCPTokens || slices.ContainsFunc(l, func(r MCPToken) bool { return !r.Expired(now) }) {
			t.Fatalf("after expiry List has %d records; want all %d listed and expired", len(l), MaxMCPTokens)
		}
		before := fileBytes(path)
		_, sum := testToken(t)
		_, err := s.CreateMCPToken(ctx, MCPTokenInput{Label: "one more", Owner: testOwner, ExpiresAt: now.Add(time.Hour), SHA256: sum})
		if !errors.Is(err, ErrTooManyMCPTokens) {
			t.Errorf("the 21st create: error %v, want %v", err, ErrTooManyMCPTokens)
		}
		assertNoSecret(t, "the 21st create", err, hexOf(sum))
		if after := fileBytes(path); len(list(t, s)) != MaxMCPTokens || len(before) == 0 || !bytes.Equal(after, before) {
			t.Errorf("the refused create changed the store or its file")
		}
		if err := s.DeleteMCPToken(ctx, ids[0]); err != nil {
			t.Fatalf("DeleteMCPToken: %v", err)
		}
		mustCreate(t, s, "after a delete", now.Add(time.Hour))
		rec, err := s.SetMCPTokenExpiry(ctx, ids[1], now.Add(time.Hour))
		if err != nil || rec.Expired(now) {
			t.Errorf("re-dating an expired record: %+v, %v; want it live again (D7)", rec, err)
		}
	})

	t.Run("write_failure_changes_nothing", func(t *testing.T) {
		now := storeT0
		dir := filepath.Join(t.TempDir(), "store")
		s := openStore(t, filepath.Join(dir, "mcp-tokens.json"), &now)
		a, sumA := mustCreate(t, s, "A", now.Add(24*time.Hour))
		if err := os.RemoveAll(dir); err != nil {
			t.Fatalf("removing the store's directory: %v", err)
		}
		_, sumB := testToken(t)
		_, err := s.CreateMCPToken(ctx, MCPTokenInput{Label: "B", Owner: testOwner, ExpiresAt: now.Add(24 * time.Hour), SHA256: sumB})
		for _, sentinel := range []error{ErrTooManyMCPTokens, ErrInvalidLabel, ErrInvalidExpiry, ErrInvalidRecord, ErrNotFound} {
			if err == nil || errors.Is(err, sentinel) {
				t.Errorf("a create with no directory: error %v, want a write error, not %v", err, sentinel)
			}
		}
		assertNoSecret(t, "the failed create", err, hexOf(sumB), hexOf(sumA))
		if err := s.DeleteMCPToken(ctx, a.ID); err == nil {
			t.Errorf("a delete with no directory succeeded")
		}
		if l := list(t, s); len(l) != 1 || l[0].ID != a.ID {
			t.Errorf("after the failed writes List = %v, want [A]", l)
		}
		if _, err := s.MCPTokenByHash(ctx, sumB); !errors.Is(err, ErrNotFound) {
			t.Errorf("the failed create's hash is found: %v", err)
		}
		if _, err := s.MCPTokenByHash(ctx, sumA); err != nil {
			t.Errorf("the failed delete removed A from memory: %v", err)
		}
	})
}

// T4 — the label rule and the 1h–2160h window at create and at every re-date, the owner and hash
// rules, and D22's order; a refused change leaves List as it was (spec L1-M7-B21 AC3; D5, D7, D22).
func TestMCPTokenStoreBounds(t *testing.T) {
	ctx := context.Background()
	now := storeT0
	s := openStore(t, filepath.Join(t.TempDir(), "mcp-tokens.json"), &now)
	existing, existingSum := mustCreate(t, s, "existing", now.Add(24*time.Hour))
	fresh := func() [32]byte { _, sum := testToken(t); return sum }
	truncated := func(rec MCPToken, err error, exp time.Time) error {
		if err == nil && !rec.ExpiresAt.Equal(exp.Truncate(time.Second)) {
			return fmt.Errorf("stored expiry %v, want %v", rec.ExpiresAt, exp.Truncate(time.Second))
		}
		return err
	}
	create := func(label, owner string, exp time.Time, sum [32]byte) func() error {
		return func() error {
			rec, err := s.CreateMCPToken(ctx, MCPTokenInput{Label: label, Owner: owner, ExpiresAt: exp, SHA256: sum})
			return truncated(rec, err, exp)
		}
	}
	set := func(id string, exp time.Time) func() error {
		return func() error {
			rec, err := s.SetMCPTokenExpiry(ctx, id, exp)
			return truncated(rec, err, exp)
		}
	}
	ok := now.Add(24 * time.Hour)
	rows := []struct {
		name string
		run  func() error
		want error
	}{
		{"label_empty", create("", testOwner, ok, fresh()), ErrInvalidLabel},
		{"label_65", create(strings.Repeat("a", 65), testOwner, ok, fresh()), ErrInvalidLabel},
		{"label_non_ascii", create("é", testOwner, ok, fresh()), ErrInvalidLabel},
		{"label_slash", create("a/b", testOwner, ok, fresh()), ErrInvalidLabel},
		{"label_newline", create("a\nb", testOwner, ok, fresh()), ErrInvalidLabel},
		{"label_64_allowed", create(strings.Repeat("aZ0 ._-x", 8), testOwner, ok, fresh()), nil},
		{"label_claude_code", create("Claude Code 1.0_x-y", testOwner, ok, fresh()), nil},
		{"create_1h_minus_1s", create("e", testOwner, now.Add(time.Hour-time.Second), fresh()), ErrInvalidExpiry},
		{"create_2160h_plus_1s", create("e", testOwner, now.Add(2160*time.Hour+time.Second), fresh()), ErrInvalidExpiry},
		{"create_1h", create("e", testOwner, now.Add(time.Hour), fresh()), nil},
		{"create_2160h", create("e", testOwner, now.Add(2160*time.Hour), fresh()), nil},
		{"create_1h_500ms_truncates", create("e", testOwner, now.Add(time.Hour+500*time.Millisecond), fresh()), nil},
		{"set_1h_minus_1s", set(existing.ID, now.Add(time.Hour-time.Second)), ErrInvalidExpiry},
		{"set_2160h_plus_1s", set(existing.ID, now.Add(2160*time.Hour+time.Second)), ErrInvalidExpiry},
		{"set_1h", set(existing.ID, now.Add(time.Hour)), nil},
		{"set_2160h", set(existing.ID, now.Add(2160*time.Hour)), nil},
		{"set_1h_500ms_truncates", set(existing.ID, now.Add(time.Hour+500*time.Millisecond)), nil},
		{"owner_with_space", create("o", "bad user", ok, fresh()), ErrInvalidRecord},
		{"zero_sum", create("z", testOwner, ok, [32]byte{}), ErrInvalidRecord},
		{"duplicate_sum", create("d", testOwner, ok, existingSum), ErrInvalidRecord},
		{"order_label_before_expiry", create("", testOwner, now, fresh()), ErrInvalidLabel},
		{"order_expiry_before_owner", create("x", "bad user", now, fresh()), ErrInvalidExpiry},
		{"order_expiry_before_id", set("no-such-id", now), ErrInvalidExpiry},
	}
	for _, r := range rows {
		before := list(t, s)
		err := r.run()
		if !errors.Is(err, r.want) {
			t.Errorf("%s: error %v, want %v", r.name, err, r.want)
		}
		if r.want != nil && !equalTokens(list(t, s), before) {
			t.Errorf("%s: a refused change altered List", r.name)
		}
		assertNoSecret(t, r.name, err, hexOf(existingSum), "bad user")
	}
}

func recordJSON(id, label, owner, created, expires, sum string) string {
	return fmt.Sprintf(`{"id":%q,"label":%q,"owner":%q,"created_at":%q,"expires_at":%q,"sha256":%q}`,
		id, label, owner, created, expires, sum)
}

func tokensDoc(records ...string) string {
	return `{"version":1,"tokens":[` + strings.Join(records, ",") + `]}`
}

// T5 — every load fault is ErrInvalidFile naming its field, faults are reported together, and no
// message quotes a digest or a bad value; an unusable directory refuses too (spec L1-M7-B21 AC4;
// D5, D9, D10, D16).
func TestOpenMCPTokensRejects(t *testing.T) {
	const (
		id1, id2 = "0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"
		created  = "2026-11-01T12:00:00Z"
		expires  = "2026-12-01T12:00:00Z"
	)
	_, a := testToken(t)
	_, b := testToken(t)
	hexA, hexB := hexOf(a), hexOf(b)
	rec := func(id, sum string) string { return recordJSON(id, "label", "admin", created, expires, sum) }
	valid := tokensDoc(rec(id1, hexA))
	var many []string
	for i := range MaxMCPTokens + 1 {
		_, sum := testToken(t)
		many = append(many, rec(fmt.Sprintf("%032x", i), hexOf(sum)))
	}
	parentFile := filepath.Join(t.TempDir(), "a-file")
	if err := os.WriteFile(parentFile, nil, 0o600); err != nil {
		t.Fatalf("writing the parent file: %v", err)
	}
	rows := []struct {
		name, content, path, secret string
		names                       []string
	}{
		{name: "over_1MiB", content: valid + strings.Repeat(" ", MaxFileBytes+1-len(valid))},
		{name: "truncated", content: `{`},
		{name: "unknown_field", content: tokensDoc(strings.TrimSuffix(rec(id1, hexA), "}") + `,"token":"x"}`)},
		{name: "trailing_data", content: valid + `{}`},
		{name: "version_2", content: `{"version":2,"tokens":[]}`, names: []string{"version"}},
		{name: "version_missing", content: `{"tokens":[]}`, names: []string{"version"}},
		{name: "tokens_missing", content: `{"version":1}`, names: []string{"tokens"}},
		{name: "21_records", content: tokensDoc(many...), names: []string{"tokens: more than 20"}},
		{name: "id_X", content: tokensDoc(rec("X", hexA)), names: []string{"tokens[0].id"}},
		{name: "duplicate_id", content: tokensDoc(rec(id1, hexA), rec(id1, hexB)), names: []string{"tokens[1].id"}},
		{name: "label_empty", content: tokensDoc(recordJSON(id1, "", "admin", created, expires, hexA)), names: []string{"tokens[0].label"}},
		{name: "owner_a_b", content: tokensDoc(recordJSON(id1, "label", "a b", created, expires, hexA)), secret: "a b",
			names: []string{"tokens[0].owner"}},
		{name: "created_at_missing", content: tokensDoc(strings.Replace(rec(id1, hexA), `"created_at":"`+created+`",`, "", 1)),
			names: []string{"tokens[0].created_at"}},
		{name: "created_at_yesterday", content: tokensDoc(recordJSON(id1, "label", "admin", "yesterday", expires, hexA)),
			secret: "yesterday", names: []string{"tokens[0].created_at"}},
		{name: "sha256_upper", content: tokensDoc(rec(id1, strings.ToUpper(hexA))), secret: strings.ToUpper(hexA),
			names: []string{"tokens[0].sha256"}},
		{name: "sha256_63", content: tokensDoc(rec(id1, hexA[:63])), secret: hexA[:63], names: []string{"tokens[0].sha256"}},
		{name: "sha256_zero", content: tokensDoc(rec(id1, strings.Repeat("0", 64))), names: []string{"tokens[0].sha256"}},
		{name: "sha256_duplicate", content: tokensDoc(rec(id1, hexA), rec(id2, hexA)), names: []string{"tokens[1].sha256"}},
		{name: "two_faults", content: tokensDoc(recordJSON("X", "label", "a b", created, expires, hexA)),
			names: []string{"tokens[0].id", "tokens[0].owner"}},
		{name: "parent_is_a_file", path: filepath.Join(parentFile, "mcp-tokens.json")},
	}
	for _, r := range rows {
		path := r.path
		if path == "" {
			path = filepath.Join(t.TempDir(), "mcp-tokens.json")
			if err := os.WriteFile(path, []byte(r.content), 0o600); err != nil {
				t.Fatalf("%s: writing the fixture: %v", r.name, err)
			}
		}
		store, err := OpenMCPTokens(path, nil)
		if store != nil || !errors.Is(err, ErrInvalidFile) {
			t.Errorf("%s: store %v, error %v; want %v", r.name, store, err, ErrInvalidFile)
		}
		for _, name := range r.names {
			if !strings.Contains(fmt.Sprint(err), name) {
				t.Errorf("%s: error %q does not name %s", r.name, err, name)
			}
		}
		assertNoSecret(t, r.name, err, hexA, hexB, r.secret)
	}
}

// T6 — the file holds the D9 schema with the digest's hex once and never the token, its body or
// its bytes; 0600 on Unix, and no temp file outlives a write (spec L1-M7-B21 AC1, AC4; D9, D10).
func TestMCPTokenFileHoldsNoToken(t *testing.T) {
	now := storeT0
	dir := t.TempDir()
	path := filepath.Join(dir, "mcp-tokens.json")
	s := openStore(t, path, &now)
	token, sum := testToken(t)
	rec, err := s.CreateMCPToken(context.Background(), MCPTokenInput{Label: "file", Owner: testOwner, ExpiresAt: now.Add(24 * time.Hour), SHA256: sum})
	if err != nil {
		t.Fatalf("CreateMCPToken: %v", err)
	}
	if _, err := s.SetMCPTokenExpiry(context.Background(), rec.ID, now.Add(48*time.Hour)); err != nil {
		t.Fatalf("SetMCPTokenExpiry: %v", err)
	}
	data := fileBytes(path)
	if len(data) == 0 {
		t.Fatalf("the store wrote no file at %s", path)
	}
	body := strings.TrimPrefix(token, "obs_mcp_")
	raw, _ := base64.RawURLEncoding.DecodeString(body)
	if bytes.Contains(data, []byte(token)) || bytes.Contains(data, []byte(body)) || bytes.Contains(data, raw) {
		t.Errorf("the file holds the token, its body or its bytes")
	}
	if n := bytes.Count(data, []byte(hexOf(sum))); n != 1 || !bytes.HasSuffix(data, []byte("}\n")) {
		t.Errorf("the file holds the digest's hex %d times (want 1) or lacks its trailing newline", n)
	}
	var doc struct {
		Version int `json:"version"`
		Tokens  []struct {
			ID, Label, Owner string
			CreatedAt        string `json:"created_at"`
			ExpiresAt        string `json:"expires_at"`
			SHA256           string `json:"sha256"`
		} `json:"tokens"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	stamp := regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$`)
	if err := dec.Decode(&doc); err != nil || doc.Version != 1 || len(doc.Tokens) != 1 || doc.Tokens[0].ID != rec.ID ||
		doc.Tokens[0].Owner != testOwner || !stamp.MatchString(doc.Tokens[0].CreatedAt) ||
		doc.Tokens[0].ExpiresAt != "2026-11-03T12:00:00Z" || doc.Tokens[0].SHA256 != hexOf(sum) {
		t.Errorf("the file %s does not hold the D9 schema (%v)", data, err)
	}
	if info, err := os.Stat(path); err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0o600) {
		t.Errorf("the file's mode: %v, %v; want 0600", info, err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("the directory holds %d entries, want only the store's file", len(entries))
	}
}

// T7 — concurrent mutations serialise: exactly the cap succeeds, and the file left behind loads
// and equals memory (spec L1-M7-B21 AC4; D10).
func TestMCPTokenStoreConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	now := storeT0
	dir := t.TempDir()
	path := filepath.Join(dir, "mcp-tokens.json")
	s := openStore(t, path, &now)
	const attempts = MaxMCPTokens + 4
	sums := make([][32]byte, attempts)
	for i := range sums {
		_, sums[i] = testToken(t)
	}
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		ids      []string
		tooMany  int
		otherErr []error
	)
	for i := range attempts {
		wg.Go(func() {
			rec, err := s.CreateMCPToken(ctx, MCPTokenInput{Label: fmt.Sprintf("c%02d", i), Owner: testOwner,
				ExpiresAt: now.Add(24 * time.Hour), SHA256: sums[i]})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ids = append(ids, rec.ID)
			case errors.Is(err, ErrTooManyMCPTokens):
				tooMany++
			default:
				otherErr = append(otherErr, err)
			}
		})
	}
	wg.Wait()
	if len(ids) != MaxMCPTokens || tooMany != attempts-MaxMCPTokens || len(otherErr) != 0 {
		t.Fatalf("%d creates succeeded, %d hit the cap, other errors %v; want %d and %d", len(ids), tooMany, otherErr,
			MaxMCPTokens, attempts-MaxMCPTokens)
	}
	newExp := now.Add(48 * time.Hour)
	errs := make([]error, len(ids))
	for i, id := range ids {
		wg.Go(func() {
			if i%2 == 0 {
				errs[i] = s.DeleteMCPToken(ctx, id)
			} else {
				_, errs[i] = s.SetMCPTokenExpiry(ctx, id, newExp)
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("concurrent deletes and re-dates: %v", err)
	}
	live := list(t, s)
	if len(live) != MaxMCPTokens/2 || slices.ContainsFunc(live, func(r MCPToken) bool { return !r.ExpiresAt.Equal(newExp) }) {
		t.Errorf("after the concurrent changes List = %v; want %d records expiring %v", live, MaxMCPTokens/2, newExp)
	}
	assertReopens(t, path, s, "the concurrent changes")
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("the directory holds %d entries, want only the store's file", len(entries))
	}
}
