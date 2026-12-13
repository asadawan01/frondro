package natstest

import (
	"os"
	"path/filepath"
	"testing"
)

// TestLiveAdminPassword (X08-T7): the install's admin_password, trimmed, or the seed's dev password
// for an install created before L2-M4-X08 (AC4; L2-M4-X08 D6).
func TestLiveAdminPassword(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv(stateDirEnv, dir)
		if err := os.WriteFile(filepath.Join(dir, "admin_password"), []byte("PW2345\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := LiveAdminPassword(t); got != "PW2345" {
			t.Errorf("LiveAdminPassword did not return the file's trimmed content")
		}
	})
	t.Run("absent", func(t *testing.T) {
		t.Setenv(stateDirEnv, t.TempDir())
		if got := LiveAdminPassword(t); got != "dev-only-admin-password" {
			t.Errorf("LiveAdminPassword without a file did not fall back to the dev password")
		}
	})
}
