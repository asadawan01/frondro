package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/identitystate/statetest"
)

// interrupted is an operation that T5 stops after each of its steps.
type interrupted struct {
	name  string
	steps int // §6.7's number of durable steps, at least
	// prepare makes the state the operation starts from. It returns the identities that hosts already use, each
	// with whether it is live, and the operation. An identity the operation hands out is returned by it.
	prepare func(f *fixture, c *issuer.Client) (handed map[string]*identity, run func(c *issuer.Client) (*identity, error))
	states  []issuer.State // §6.7's state after each step; "" is a host that is not listed
	revokes string         // the identity in handed that the operation revokes, or ""
	// wayOn is §6.7's: how a person gets to the operation's end from the state a stop left.
	wayOn func(f *fixture, c *issuer.Client, after issuer.State) error
	end   issuer.State // the state of an uninterrupted run
}

// TestStopAfterEveryStep (T5): wherever an operation stops, no host is cut off by the stop itself, central
// knows every key that connects, the listed state is the one §6.7 names, and repeating the operation, or its
// way on, reaches the end that an uninterrupted run reaches (AC5, AC7).
func TestStopAfterEveryStep(t *testing.T) {
	ctx := context.Background()
	redeemNew := func(f *fixture, c *issuer.Client, restart bool) error {
		issued, err := c.IssueToken(ctx, testHost, restart)
		if err != nil {
			return err
		}
		_, err = f.redeem(c, issued.Token)
		return err
	}
	redeemWith := func(f *fixture, token issuer.Token) func(c *issuer.Client) (*identity, error) {
		return func(c *issuer.Client) (*identity, error) { return f.redeem(c, token) }
	}
	for _, op := range []interrupted{
		{
			name: "enroll", steps: 4,
			prepare: func(f *fixture, c *issuer.Client) (map[string]*identity, func(*issuer.Client) (*identity, error)) {
				issued, err := c.Create(ctx, newTestHost)
				if err != nil {
					f.t.Fatal(err)
				}
				return nil, redeemWith(f, issued.Token)
			},
			states: []issuer.State{issuer.StatePending, issuer.StatePending, issuer.StateActive, issuer.StateActive},
			wayOn: func(f *fixture, c *issuer.Client, after issuer.State) error {
				if err := redeemNew(f, c, false); err != nil || after == issuer.StatePending {
					return err
				}
				_, err := c.Finish(ctx, testHost) // the lost reply's key was a rotation away
				return err
			},
			end: issuer.StateActive,
		},
		{
			name: "rotate", steps: 3,
			prepare: func(f *fixture, c *issuer.Client) (map[string]*identity, func(*issuer.Client) (*identity, error)) {
				issued, err := c.IssueToken(ctx, testHost, false)
				if err != nil {
					f.t.Fatal(err)
				}
				return map[string]*identity{"the bundle's identity": f.bundled(testHost)}, redeemWith(f, issued.Token)
			},
			states: []issuer.State{issuer.StateActive, issuer.StateActive, issuer.StateRotationWaiting},
			wayOn: func(f *fixture, c *issuer.Client, after issuer.State) error {
				return redeemNew(f, c, after == issuer.StateRotationWaiting)
			},
			end: issuer.StateRotationWaiting,
		},
		{
			name: "restart_rotation", steps: 5,
			prepare: func(f *fixture, c *issuer.Client) (map[string]*identity, func(*issuer.Client) (*identity, error)) {
				first := f.rotateToOwnKey(c, testHost)
				if _, err := c.Finish(ctx, testHost); err != nil {
					f.t.Fatal(err)
				}
				return map[string]*identity{"the previous identity": first, "the newer identity": f.rotateToOwnKey(c, testHost)},
					func(c *issuer.Client) (*identity, error) {
						_, err := c.IssueToken(ctx, testHost, true)
						return nil, err
					}
			},
			states: []issuer.State{issuer.StateRotationInterrupted, issuer.StateRotationInterrupted, issuer.StateActive, issuer.StateActive, issuer.StateActive},
			wayOn: func(_ *fixture, c *issuer.Client, _ issuer.State) error {
				_, err := c.IssueToken(ctx, testHost, true)
				return err
			},
			revokes: "the newer identity",
			end:     issuer.StateActive,
		},
		{
			// hostctl rotate made this host a bundle host again and stopped before it deleted the public record: the
			// issuer finishes what hostctl started.
			name: "finish", steps: 4,
			prepare: func(f *fixture, c *issuer.Client) (map[string]*identity, func(*issuer.Client) (*identity, error)) {
				own := f.rotateToOwnKey(c, testHost)
				if _, err := c.Finish(ctx, testHost); err != nil {
					f.t.Fatal(err)
				}
				f.withState(func(s *identitystate.Session, o *identitystate.Operator) error {
					if _, err := s.ConvergeHosts(o, f.t.Logf); err != nil {
						return err
					}
					ids, err := identitystate.LoadHost(f.state, o, testHost)
					if err != nil {
						return err
					}
					creds, err := o.MintAgent(testHost)
					if err == nil {
						err = s.SaveRotation(testHost, ids.Current)
					}
					if err == nil {
						_, err = s.SaveCreds(o, testHost, creds)
					}
					return err
				})
				return map[string]*identity{"the host's own key": own, "the new bundle's identity": f.bundled(testHost)},
					func(c *issuer.Client) (*identity, error) { _, err := c.Finish(ctx, testHost); return nil, err }
			},
			states: []issuer.State{issuer.StateRotationWaiting, issuer.StateRotationWaiting, issuer.StateRotationWaiting, issuer.StateActive},
			wayOn: func(_ *fixture, c *issuer.Client, after issuer.State) error {
				_, err := c.Finish(ctx, testHost)
				if after == issuer.StateActive {
					err = wantCode(err, issuer.CodeNoRotation)
				}
				return err
			},
			revokes: "the host's own key",
			end:     issuer.StateActive,
		},
		{
			name: "remove", steps: 5,
			prepare: func(f *fixture, c *issuer.Client) (map[string]*identity, func(*issuer.Client) (*identity, error)) {
				if _, err := c.IssueToken(ctx, testHost, false); err != nil { // the token entry is a step of its own
					f.t.Fatal(err)
				}
				return map[string]*identity{"the host": f.bundled(testHost)},
					func(c *issuer.Client) (*identity, error) { _, err := c.Remove(ctx, testHost); return nil, err }
			},
			states: []issuer.State{issuer.StateRemovalInterrupted, issuer.StateRemovalInterrupted, "", "", ""},
			wayOn: func(_ *fixture, c *issuer.Client, after issuer.State) error {
				_, err := c.Remove(ctx, testHost)
				if after == "" {
					err = wantCode(err, issuer.CodeNotFound)
				}
				return err
			},
			revokes: "the host",
		},
	} {
		t.Run(op.name, func(t *testing.T) {
			// The uninterrupted run names the steps, so a new one cannot be missed, and shows the end.
			whole := newFixture(t, op.hosts()...).serve(statetest.Options{})
			s := whole.service()
			c := whole.client(s)
			_, run := op.prepare(whole, c)
			var steps []string
			s.step = func(name string) error { steps = append(steps, name); return nil }
			if _, err := run(c); err != nil {
				t.Fatal(err)
			}
			s.step = nil
			want := whole.outcome(c)
			if len(steps) < op.steps || len(steps) != len(op.states) {
				t.Fatalf("steps %q; want at least %d, one for each of the states %q", steps, op.steps, op.states)
			}
			if !strings.Contains(want, "state="+string(op.end)) {
				t.Fatalf("an uninterrupted run ends with %s; want the state %q", want, op.end)
			}
			for i, step := range steps {
				t.Run(fmt.Sprintf("%d_%s", i+1, step), func(t *testing.T) {
					t.Parallel()
					stopAfter(t, op, i, want)
				})
			}
		})
	}
}

// hosts are the hosts registered before the operation. A bundle host stays beside the one it is about.
func (op interrupted) hosts() []string {
	if op.name == "enroll" {
		return []string{"host_01"}
	}
	return []string{"host_01", testHost}
}

func stopAfter(t *testing.T, op interrupted, step int, want string) {
	f := newFixture(t, op.hosts()...).serve(statetest.Options{})
	s := f.service()
	c := f.client(s)
	handed, run := op.prepare(f, c)
	owner := filepath.Join(f.state, "shared", ".lock.owner")
	var left []byte
	n := 0
	s.step = func(string) error {
		if n++; n <= step {
			return nil
		}
		b, err := os.ReadFile(owner) //nolint:gosec // G304: the scratch state; held now, so this is what a crash leaves
		if err != nil {
			t.Error(err)
		}
		left = b
		return errors.New("stopped by the test")
	}
	if _, err := run(c); err == nil {
		t.Fatal("the operation did not stop")
	}
	f.write(owner, left)

	// A new process on what the stop left.
	c = f.client(f.service())
	state := issuer.State("")
	if h := hostNow(t, c, testHost); h != nil {
		state = h.State
	}
	if state != op.states[step] {
		t.Errorf("listed as %q; want %q", state, op.states[step])
	}
	known := f.recordKeys()
	known[f.bundled("host_01").pub] = "host_01"
	f.expectConnects("host_01", f.bundled("host_01"), true)
	for who, i := range handed {
		connects := f.connects(i)
		if who != op.revokes && !connects {
			t.Errorf("%s was cut off by the stop", who)
		}
		if connects && known[i.pub] == "" {
			t.Errorf("%s connects with a key that no file under shared/ names", who)
		}
	}

	if err := op.wayOn(f, c, state); err != nil {
		t.Fatalf("the way on: %v", err)
	}
	if got := f.outcome(c); got != want {
		t.Errorf("the way on ends with\n%s\nwant what an uninterrupted run ends with\n%s", got, want)
	}
	for who, i := range handed {
		f.expectConnects(who+" at the end", i, who != op.revokes)
	}
	if _, err := os.Stat(owner); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the lock's owner file is left: %v", err)
	}
}

// outcome is the state's end without keys and times: the host as it is listed, and which records there are.
func (f *fixture) outcome(c *issuer.Client) string {
	f.t.Helper()
	var b strings.Builder
	if h := hostNow(f.t, c, testHost); h == nil {
		b.WriteString("state= (not listed)")
	} else {
		fmt.Fprintf(&b, "state=%s own_key=%v name=%q token=%v actions=%v", h.State, h.HoldsOwnKey, h.Name, h.Token != nil, h.Actions)
	}
	var records []string
	for rel := range f.files() {
		if strings.HasPrefix(rel, "shared/") && strings.Count(rel, "/") == 2 {
			records = append(records, rel)
		}
	}
	slices.Sort(records)
	fmt.Fprintf(&b, "\nrecords %q", records)
	return b.String()
}

// wantCode turns the refusal code into success, and success into an error.
func wantCode(err error, code issuer.Code) error {
	var got *issuer.Error
	if errors.As(err, &got) && got.Code == code {
		return nil
	}
	return fmt.Errorf("%w (want the code %s)", errors.Join(err, errors.New("the repeated call")), code)
}
