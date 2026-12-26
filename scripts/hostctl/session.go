package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/asadawan01/frondro/internal/identitystate"
)

// lockLimit is how long a changing command waits for the state's lock; tests shorten it.
var lockLimit = identitystate.DefaultLimit

// withSession runs change under the identity state's lock and returns the exit code (spec L2-M5-I07 §6.2).
// An error freeing the lock makes a success exit 1: the change stands, and the next run clears the leftover.
func withSession(sub, state string, stderr io.Writer, change func(s *identitystate.Session) int) int {
	s, err := identitystate.Begin(context.Background(), state, identitystate.Host, lockLimit)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "hostctl %s: %v\n", sub, err)
		return 1
	}
	code := change(s)
	if err := s.End(); err != nil {
		_, _ = fmt.Fprintf(stderr, "hostctl %s: freeing the identity state's lock: %v\n", sub, err)
		return max(code, 1)
	}
	return code
}

func errNoOperator(state string) error {
	return fmt.Errorf("no operator in %s: run hostctl init first", identitystate.Path(state, identitystate.OperatorDir))
}

// needOperator refuses a state with no operator before the lock is taken, so nothing is created there
// (spec L2-M5-I07 D20). Every other decision is made from a load under the lock.
func needOperator(state string) error {
	present, err := identitystate.Present(state)
	if err == nil && !present {
		err = errNoOperator(state)
	}
	return err
}

// openOperator loads and verifies the state under the lock, then finishes the move of files an older
// release kept in operator/ and brings the hosts' public copies in step with creds/, reporting each change on
// out. A state that does not verify is refused unmoved. cleaned names the hosts of which something that no
// longer counts was deleted (spec L2-M5-B11 §6.4).
func openOperator(s *identitystate.Session, state string, out *audit) (op *identitystate.Operator, cleaned []string, present bool, err error) {
	op, present, err = identitystate.Load(state)
	if err != nil || !present {
		return nil, nil, present, err
	}
	if err := s.FinishMove(out.line); err != nil {
		return nil, nil, true, err
	}
	if op.AppFile() != identitystate.AppRel { // read again from where it is now
		if op, present, err = identitystate.Load(state); err == nil && !present {
			err = errors.New("the operator state disappeared while it was locked")
		}
		if err != nil {
			return nil, nil, true, err
		}
	}
	cleaned, err = s.ConvergeHosts(op, out.line)
	return op, cleaned, true, err
}

// loadOperator is the loader of check and bundle, which never lock, move or write the identity state.
func loadOperator(state string) (*identitystate.Operator, error) {
	op, present, err := identitystate.Load(state)
	if err == nil && !present {
		err = errNoOperator(state)
	}
	return op, err
}

// audit writes the D17 stdout lines `hostctl <sub>: …` as each change lands, so a failure part
// way still shows what landed before it. The first write error is kept for the exit code.
type audit struct {
	w   io.Writer
	sub string
	err error
}

func (a *audit) line(format string, args ...any) {
	if a.err == nil {
		_, a.err = fmt.Fprintf(a.w, "hostctl "+a.sub+": "+format+"\n", args...)
	}
}

func (a *audit) failed() error {
	if a.err != nil {
		return fmt.Errorf("writing to stdout: %w", a.err)
	}
	return nil
}
