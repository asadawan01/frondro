//go:build integration

package main

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/internal/natstest"
)

// TestReadAgainstLiveStack is AC1's live read for the host -host-id names. It is `auto` against
// the local compose stack (L1_DESIGN.md §8): it needs `make up`, and a skip is `blocked`, not a
// pass. host_01 is the only live agent until L1-M1-I07. It reads over TLS with the dev CA
// (L1-M1-X03) and the provisioner .creds make up minted (L1-M1-X04; spec L1-M1-I03 D12, D15).
func TestReadAgainstLiveStack(t *testing.T) {
	probe, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second)
	if err != nil {
		t.Skipf("blocked: stack not running — make up first (%v)", err)
	}
	_ = probe.Close()
	isolateEnv(t)
	// The .creds is the only input make up owns; -host-id makes .env unnecessary.
	code, out, errOut := runTool("-server", natstest.LiveURL, "-tls-ca", natstest.LiveCA(t),
		"-creds", natstest.LiveCreds(t, "provisioner"), "-env-file", "", "-host-id", "host_01", "-count", "1", "-timeout", "25s")
	if code != 0 || strings.Count(out, "\n") != 1 || !strings.Contains(out, `"hostId":"host_01"`) {
		t.Errorf("exit %d\nstdout: %s\nstderr: %s; want one heartbeat line for host_01", code, out, errOut)
	}
}
