package identitystate

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nkeys"
)

// The writer role: the test binary runs itself as a real second process. The same role, started by hand on
// two kernels, is the check of the lock across Docker Desktop's share (spec L2-M5-I07 §8 V3).
const (
	writerSideVar  = "IDENTITYSTATE_WRITER_SIDE"  // host or issuer; set = this process is a writer
	writerStateVar = "IDENTITYSTATE_WRITER_STATE" // the state directory
	writerCountVar = "IDENTITYSTATE_WRITER_COUNT" // how many revocations
	writerLockVar  = "IDENTITYSTATE_WRITER_LOCK"  // the control: a lock directory of its own
)

func TestMain(m *testing.M) {
	if side := os.Getenv(writerSideVar); side != "" {
		if err := writer(Side(side)); err != nil {
			fmt.Fprintf(os.Stderr, "writer %s: %v\n", side, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// writer makes its revocations after a line arrives on stdin, and prints each key once its change is saved.
func writer(side Side) error {
	state := os.Getenv(writerStateVar)
	n, err := strconv.Atoi(os.Getenv(writerCountVar))
	if err != nil {
		return err
	}
	fmt.Println("ready")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return err
	}
	for range n {
		pub, err := revokeOne(state, side, os.Getenv(writerLockVar))
		if err != nil {
			return err
		}
		fmt.Println(pub)
		time.Sleep(rand.N(100 * time.Millisecond)) //nolint:gosec // G404: only spreads the writers
	}
	return nil
}

func revokeOne(state string, side Side, ownLock string) (pub string, err error) {
	var s *Session
	if ownLock == "" {
		s, err = Begin(context.Background(), state, side, DefaultLimit)
	} else { // no tidy either: it would delete the other writers' live temp files
		l := newLock(state, side, DefaultLimit)
		l.dir = ownLock
		err = l.acquire(context.Background())
		s = &Session{state: state, side: side, lock: l}
	}
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, s.End()) }()
	o, present, err := Load(state)
	if err != nil || !present {
		return "", fmt.Errorf("loading: present %v: %w", present, err)
	}
	kp, err := nkeys.CreateUser()
	if err != nil {
		return "", err
	}
	if pub, err = kp.PublicKey(); err != nil {
		return "", err
	}
	token, err := o.MintAgentToken("host_01", pub)
	if err != nil {
		return "", err
	}
	id, err := verifyRecord(o, "host_01", token, "the minted token")
	if err != nil {
		return "", err
	}
	_, _, err = s.Revoke(o, id)
	return pub, err
}

// TestConcurrentWritersKeepEveryRevocation (T5): three processes, one issuer and two hosts, change one state
// at once, and no revocation of any is lost; the control, where each takes a lock of its own, loses some,
// so the lock is what keeps them (AC1, AC3; invariant 7).
func TestConcurrentWritersKeepEveryRevocation(t *testing.T) {
	const each = 3
	for _, tc := range []struct {
		name    string
		control bool
	}{{"one_lock", false}, {"control_separate_locks", true}} {
		t.Run(tc.name, func(t *testing.T) {
			state, _ := newState(t)
			sides := []Side{Issuer, Host, Host}
			var cmds []*exec.Cmd
			var stdins []io.WriteCloser
			outs, errs := make([]bytes.Buffer, len(sides)), make([]bytes.Buffer, len(sides))
			for i, side := range sides {
				cmd := exec.Command(os.Args[0]) //nolint:gosec // G204: this test binary itself
				cmd.Env = append(os.Environ(), writerSideVar+"="+string(side), writerStateVar+"="+state, writerCountVar+"="+strconv.Itoa(each))
				if tc.control {
					own := filepath.Join(t.TempDir(), strconv.Itoa(i))
					if err := os.Mkdir(own, 0o700); err != nil {
						t.Fatal(err)
					}
					cmd.Env = append(cmd.Env, writerLockVar+"="+own)
				}
				cmd.Stdout, cmd.Stderr = &outs[i], &errs[i]
				in, err := cmd.StdinPipe()
				if err != nil {
					t.Fatal(err)
				}
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = cmd.Process.Kill() })
				cmds, stdins = append(cmds, cmd), append(stdins, in)
			}
			for _, in := range stdins {
				if _, err := io.WriteString(in, "go\n"); err != nil {
					t.Fatal(err)
				}
			}
			var saved []string
			for i, cmd := range cmds {
				if err := cmd.Wait(); err != nil && !tc.control { // a control writer may also fail outright
					t.Fatalf("writer %d (%s): %v: %s", i, sides[i], err, errs[i].String())
				}
				saved = append(saved, strings.Fields(strings.TrimPrefix(outs[i].String(), "ready"))...)
			}
			o, _, err := Load(state)
			if err != nil {
				t.Fatal(err)
			}
			lost := 0
			for _, pub := range saved {
				if _, ok := o.app.Revocations[pub]; !ok {
					lost++
				}
			}
			t.Logf("%d of %d saved revocations lost", lost, len(saved))
			if tc.control {
				if lost == 0 {
					t.Error("separate locks lost nothing: this test cannot see a missing lock")
				}
				return
			}
			if len(saved) != each*len(sides) || lost != 0 {
				t.Errorf("%d saved, %d lost; want %d and 0", len(saved), lost, each*len(sides))
			}
			include, _, err := ReadFile(Path(state, IncludeRel), IncludeRel)
			if err != nil || !bytes.Equal(include, o.renderInclude()) {
				t.Errorf("the include does not hold the final app.jwt (%v)", err)
			}
		})
	}
}
