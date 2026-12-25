package identitystate

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

// testGrants are built in code, so the compiled test binary needs no repository file.
func testGrants() natsgrants.File {
	return natsgrants.File{AgentTemplate: natsgrants.Grants{
		Publish: []string{"test.up." + natsgrants.HostTag}, Subscribe: []string{"test.down." + natsgrants.HostTag}}}
}

// newState is a fresh, complete operator state with throwaway keys.
func newState(t *testing.T) (state string, o *Operator) {
	t.Helper()
	state = t.TempDir()
	o, err := NewOperator(testGrants(), jwt.JetStreamLimits{DiskStorage: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	s, err := Begin(context.Background(), state, Host, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureDir(OperatorDir, DirMode); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteOperator(o); err != nil {
		t.Fatal(err)
	}
	if _, err := s.saveApp(o); err != nil {
		t.Fatal(err)
	}
	if err := s.End(); err != nil {
		t.Fatal(err)
	}
	return state, o
}

// TestAssembleWithoutOperatorKey (T10): a side that holds only the agent signing key verifies the state and
// mints an agent; what needs another key names it instead of panicking (AC1; D10, scope §3.6). The issuer
// side also changes no mode of what the host side owns: Docker Desktop's share refuses it that (V3).
func TestAssembleWithoutOperatorKey(t *testing.T) {
	state, full := newState(t)
	o, err := Assemble(Public{OperatorJWT: full.opJWT, SystemJWT: full.sysJWT, AppJWT: full.appJWT}, Keys{AgentSigner: full.signerKP})
	if err != nil {
		t.Fatal(err)
	}
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := kp.PublicKey()
	token, err := o.MintAgentToken("host_01", pub)
	if err != nil {
		t.Fatal(err)
	}
	id, err := verifyRecord(full, "host_01", token, "a token")
	if err != nil || id.Pub != pub {
		t.Fatalf("the minted token: %v, %v; want it verified for the given key", id, err)
	}
	if _, err := revokeIdentities(o, id); err == nil || !strings.Contains(err.Error(), "operator/operator.nk") {
		t.Errorf("signing APP without operator.nk: %v; want an error naming it", err)
	}
	if _, _, err := mintPusher(o.sysKP); err == nil || !strings.Contains(err.Error(), "operator/sys.nk") {
		t.Errorf("minting a pusher without sys.nk: %v; want an error naming it", err)
	}

	dir, include := Path(state, NATSDir), Path(state, IncludeRel)
	for p, mode := range map[string]os.FileMode{dir: 0o750, include: 0o640} {
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
	}
	before := []os.FileMode{modeOf(t, dir), modeOf(t, include)}
	s, err := Begin(context.Background(), state, Issuer, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if written, err := s.saveApp(full); err != nil || written {
		t.Fatalf("saving an unchanged state: written %v, %v", written, err)
	}
	if err := s.End(); err != nil {
		t.Fatal(err)
	}
	if after := []os.FileMode{modeOf(t, dir), modeOf(t, include)}; !slices.Equal(after, before) {
		t.Errorf("the issuer side changed the modes %v to %v", before, after)
	}
}

func modeOf(t *testing.T, p string) os.FileMode {
	t.Helper()
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode().Perm()
}
