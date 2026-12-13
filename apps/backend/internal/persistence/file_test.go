package persistence

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

const devPassword = "dev-only-admin-password" //nolint:gosec // G101: the documented dev fixture

// validHash is generated once per package: a cost-10 bcrypt costs tens of ms (spec G1).
var validHash = sync.OnceValue(func() string {
	h, err := bcrypt.GenerateFromPassword([]byte("b03-persistence-password"), MinBcryptCost)
	if err != nil {
		panic(err)
	}
	return string(h)
})

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "persistence.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing the fixture: %v", err)
	}
	return path
}

func doc(users, hosts string) string {
	return `{"_comment":"fixture","users":` + users + `,"hosts":` + hosts + `}`
}

func user(name, hash string) string {
	return fmt.Sprintf(`{"username":%q,"password_hash":%q}`, name, hash)
}

// userWithRole writes role as raw JSON, so a test can give a string, null or a bad value.
func userWithRole(name, hash, role string) string {
	return fmt.Sprintf(`{"username":%q,"password_hash":%q,"role":%s}`, name, hash, role)
}

func host(id, name string) string {
	return fmt.Sprintf(`{"host_id":%q,"name":%q,"description":"d"}`, id, name)
}

// T8 — LoadFile serves users and hosts from a valid file, returning copies in file order, and
// the committed dev file loads with an admin hash that verifies the documented password
// (spec MVP-M1-B03 AC5, D4, D16).
func TestLoadFile(t *testing.T) {
	ctx := context.Background()
	store, err := LoadFile(writeFile(t, doc(`[`+user("admin", validHash())+`]`, `[`+host("host_01", "One")+`,`+host("host_02", "Two")+`]`)))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if u, err := store.UserByName(ctx, "admin"); err != nil || u != (User{Username: "admin", PasswordHash: validHash(), Role: RoleViewer}) {
		t.Errorf("UserByName(admin) = %v, %v", u.Username, err)
	}
	if _, err := store.UserByName(ctx, "ghost"); !errors.Is(err, ErrNotFound) {
		t.Errorf("UserByName(ghost) error %v, want %v", err, ErrNotFound)
	}
	want := []Host{{"host_01", "One", "d"}, {"host_02", "Two", "d"}}
	list, err := store.ListHosts(ctx)
	if err != nil || !slices.Equal(list, want) {
		t.Errorf("ListHosts = %v, %v; want %v", list, err, want)
	}
	list[0].Name = "mutated"
	if again, _ := store.ListHosts(ctx); !slices.Equal(again, want) {
		t.Errorf("mutating a returned slice changed the store: %v", again)
	}
	if h, err := store.HostByID(ctx, "host_02"); err != nil || h != want[1] {
		t.Errorf("HostByID(host_02) = %v, %v", h, err)
	}
	if _, err := store.HostByID(ctx, "host_03"); !errors.Is(err, ErrNotFound) {
		t.Errorf("HostByID(host_03) error %v, want %v", err, ErrNotFound)
	}

	committed, err := LoadFile(filepath.Join("..", "..", "..", "..", "deploy", "backend", "persistence.json"))
	if err != nil {
		t.Fatalf("the committed deploy/backend/persistence.json: %v", err)
	}
	admin, err := committed.UserByName(ctx, "admin")
	if err != nil || bcrypt.CompareHashAndPassword([]byte(admin.PasswordHash), []byte(devPassword)) != nil {
		t.Errorf("the committed admin hash does not verify the documented dev password (error %v)", err)
	}
	if _, err := committed.HostByID(ctx, "host_01"); err != nil {
		t.Errorf("the committed file has no host_01, the agent's HOST_ID: %v", err)
	}
}

// T9 — every D16 fault is refused with ErrInvalidFile, faults are reported together by index,
// and no message quotes a hash or a bad role value (spec MVP-M1-B03 AC5, D16; spec L1-M7-B20
// AC2, D2; invariant 4, 5).
func TestLoadFileRejects(t *testing.T) {
	hash := validHash()
	cheap, err := bcrypt.GenerateFromPassword([]byte("x"), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("cost-4 hash: %v", err)
	}
	users, hosts := `[`+user("admin", hash)+`]`, `[`+host("host_01", "One")+`]`
	valid := doc(users, hosts)
	rows := []struct {
		name, path, secret string
		names              []string // fields the joined error must name
	}{
		{"missing_path", filepath.Join(t.TempDir(), "missing.json"), hash, nil},
		{"over_1MiB", writeFile(t, valid+strings.Repeat(" ", MaxFileBytes+1-len(valid))), hash, nil},
		{"malformed_json", writeFile(t, `{"users":[`), hash, nil},
		{"unknown_key", writeFile(t, `{"users":`+users+`,"hosts":`+hosts+`,"roles":[]}`), hash, nil},
		{"trailing_data", writeFile(t, valid+`{}`), hash, nil},
		{"no_users", writeFile(t, doc(`[]`, hosts)), hash, nil},
		{"no_hosts", writeFile(t, doc(users, `[]`)), hash, nil},
		{"username_with_space", writeFile(t, doc(`[`+user("a b", hash)+`]`, hosts)), hash, nil},
		{"duplicate_username", writeFile(t, doc(`[`+user("admin", hash)+`,`+user("admin", hash)+`]`, hosts)), hash, nil},
		{"plaintext_hash", writeFile(t, doc(`[`+user("admin", "plaintext")+`]`, hosts)), "plaintext", nil},
		{"cost_4_hash", writeFile(t, doc(`[`+user("admin", string(cheap))+`]`, hosts)), string(cheap), nil},
		{"host_id_with_dot", writeFile(t, doc(users, `[`+host("host.01", "One")+`]`)), hash, nil},
		{"duplicate_host_id", writeFile(t, doc(users, `[`+host("host_01", "One")+`,`+host("host_01", "Two")+`]`)), hash, nil},
		{"blank_name", writeFile(t, doc(users, `[`+host("host_01", "  ")+`]`)), hash, nil},
		{"users_0_and_hosts_0", writeFile(t, doc(`[`+user("a b", hash)+`]`, `[`+host("host.01", "One")+`]`)), hash,
			[]string{"users[0].username", "hosts[0].host_id"}},
		{"unknown_role", writeFile(t, doc(`[`+userWithRole("admin", hash, `"superuser"`)+`]`, hosts)), "superuser",
			[]string{"users[0].role"}},
		{"roles_reported_together", writeFile(t, doc(`[`+userWithRole("a", hash, `""`)+`,`+userWithRole("b", hash, `"Viewer"`)+`]`, hosts)), "Viewer",
			[]string{"users[0].role", "users[1].role"}},
	}
	for _, r := range rows {
		store, err := LoadFile(r.path)
		if store != nil || !errors.Is(err, ErrInvalidFile) || strings.Contains(fmt.Sprint(err), r.secret) {
			t.Errorf("%s: store %v, error %v; want ErrInvalidFile naming no hash or value", r.name, store, err)
		}
		for _, name := range r.names {
			if !strings.Contains(fmt.Sprint(err), name) {
				t.Errorf("%s: error %q does not name %s", r.name, err, name)
			}
		}
	}
}

// T1 (spec L1-M7-B20) — each valid role is stored as given and an absent or null role as viewer;
// the committed seed's admin is RoleAdmin, which hostctl copies into every registry (spec
// L1-M7-B20 AC2, D1, D2, D12).
func TestLoadFileRoles(t *testing.T) {
	ctx := context.Background()
	hash := validHash()
	users := `[` + strings.Join([]string{userWithRole("a", hash, `"admin"`), userWithRole("o", hash, `"operator"`),
		userWithRole("v", hash, `"viewer"`), user("n", hash), userWithRole("z", hash, `null`)}, ",") + `]`
	store, err := LoadFile(writeFile(t, doc(users, `[`+host("host_01", "One")+`]`)))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	for name, want := range map[string]string{"a": RoleAdmin, "o": RoleOperator, "v": RoleViewer, "n": RoleViewer, "z": RoleViewer} {
		if u, err := store.UserByName(ctx, name); err != nil || u.Role != want {
			t.Errorf("UserByName(%s) role %q, %v; want %q", name, u.Role, err, want)
		}
	}

	committed, err := LoadFile(filepath.Join("..", "..", "..", "..", "deploy", "backend", "persistence.json"))
	if err != nil {
		t.Fatalf("the committed deploy/backend/persistence.json: %v", err)
	}
	if admin, err := committed.UserByName(ctx, "admin"); err != nil || admin.Role != RoleAdmin {
		t.Errorf("the committed admin's role is %q (%v), want %q", admin.Role, err, RoleAdmin)
	}
}

// W17-T5 — CountUsersExcept over a parsed store leaves out exactly the named record, matched
// case-sensitively (spec L2-M4-W17 AC3, D2, D5).
func TestCountUsersExcept(t *testing.T) {
	hash := validHash()
	for _, r := range []struct {
		users  []string
		except string
		want   int
	}{
		{[]string{"admin", "sre-agent", "alice"}, "sre-agent", 2},
		{[]string{"admin", "sre-agent", "alice"}, "nobody", 3},
		{[]string{"admin", "sre-agent", "alice"}, "Sre-Agent", 3},
		{[]string{"admin"}, "sre-agent", 1},
		{[]string{"sre-agent"}, "sre-agent", 0},
	} {
		records := make([]string, len(r.users))
		for i, name := range r.users {
			records[i] = user(name, hash)
		}
		store, err := Parse("fixture", []byte(doc(`[`+strings.Join(records, ",")+`]`, `[`+host("host_01", "One")+`]`)))
		if err != nil {
			t.Fatalf("Parse %v: %v", r.users, err)
		}
		if n, err := store.CountUsersExcept(context.Background(), r.except); err != nil || n != r.want {
			t.Errorf("users %v except %q: %d, %v; want %d", r.users, r.except, n, err, r.want)
		}
	}
}
