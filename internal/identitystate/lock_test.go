package identitystate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestLockLeftover (T4): what the host side does with each kind of owner file a crash can leave (AC3; §6.2's
// table).
func TestLockLeftover(t *testing.T) {
	const nameless = 700 * time.Millisecond
	for _, tc := range []struct {
		name, boot, content string
		want                string // at once, after nameless, or never
	}{
		{"own_side_other_boot", "boot-a", "host boot-b", "at once"},
		{"other_side_same_boot", "boot-a", "issuer boot-a", "at once"},
		{"other_side_other_boot", "boot-a", "issuer boot-b", "never"},
		{"other_side_no_boot_ids", "", "issuer ", "never"},
		{"empty", "boot-a", "", "after nameless"},
		{"names_neither_side", "boot-a", "iss", "after nameless"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := t.TempDir()
			owner := filepath.Join(state, "shared", ".lock.owner")
			if err := os.Mkdir(filepath.Dir(owner), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(owner, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			l := newLock(state, Host, 5*time.Second)
			l.boot, l.nameless = tc.boot, nameless
			if tc.want == "never" {
				l.limit = nameless + 300*time.Millisecond // longer than a file without a name would need
			}
			start := time.Now()
			s, err := begin(context.Background(), state, l)
			took := time.Since(start)
			if tc.want == "never" {
				var locked *LockedError
				if !errors.As(err, &locked) || locked.By != Issuer || locked.Side != Host {
					t.Fatalf("begin: %v; want a LockedError naming the issuer", err)
				}
				if b, err := os.ReadFile(owner); err != nil || string(b) != tc.content { //nolint:gosec // G304: the test's own file
					t.Errorf("the owner file holds %q (%v); want it untouched", b, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := s.End(); err != nil {
				t.Error(err)
			}
			if tc.want == "at once" != (took < nameless) {
				t.Errorf("cleared after %v; want %s (nameless limit %v)", took, tc.want, nameless)
			}
			if _, err := os.Stat(owner); !os.IsNotExist(err) {
				t.Errorf("the owner file outlived End (%v)", err)
			}
		})
	}
}
