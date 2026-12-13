package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestCheck (T3): offline, check passes a consistent two-host state (service .creds present) with
// one ok line per host, and fails each kind of inconsistency naming only that kind (AC1, AC4; D3,
// D12; invariant 7).
func TestCheck(t *testing.T) {
	root := setup(t)
	write := func(t *testing.T, path string, data []byte) {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []struct {
		kind   string // "" = consistent
		mutate func(t *testing.T, state string)
	}{
		{"", nil},
		{"no-identity", func(t *testing.T, state string) {
			if err := os.Remove(filepath.Join(state, "creds", "agent-host_02.creds")); err != nil {
				t.Fatal(err)
			}
		}},
		{"revoked-identity", func(t *testing.T, state string) {
			plantRevocation(t, state, false, credsClaims(t, stateFile(t, state, "creds/agent-host_02.creds")).Subject)
		}},
		{"bad-identity", func(t *testing.T, state string) {
			write(t, filepath.Join(state, "creds", "agent-host_02.creds"), stateFile(t, state, "creds/agent-host_01.creds"))
		}},
		{"no-host", func(t *testing.T, state string) {
			creds, _ := mintedAgent(t, state, "host_03")
			write(t, filepath.Join(state, "creds", "agent-host_03.creds"), creds)
		}},
		{"rotation-pending", func(t *testing.T, state string) {
			_, token := mintedAgent(t, state, "host_02")
			writeRecord(t, state, "host_02", token)
		}},
	} {
		name := row.kind
		if name == "" {
			name = "consistent"
		}
		state := filepath.Join(root, name)
		t.Setenv("HOSTCTL_STATE_DIR", state)
		twoHosts(t)
		if row.mutate != nil {
			row.mutate(t, state)
		}
		code, out, errOut := runTool(t, "check", "-env-file=")
		kinds := failKinds(out)
		switch {
		case row.kind == "":
			if code != 0 || len(kinds) != 0 || strings.Count(out, " ok: identity ") != 2 {
				t.Errorf("consistent: exit %d, stdout %q; want 0 with two ok lines", code, out)
			}
		case code != 1 || !slices.Equal(kinds, []string{row.kind}) || !strings.Contains(errOut, "inconsistent (1)"):
			t.Errorf("%s: exit %d, kinds %v, stderr %q; want 1 naming only %s", name, code, kinds, errOut, row.kind)
		}
	}
}
