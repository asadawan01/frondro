package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"path"

	"github.com/asadawan01/frondro/internal/identitystate"
)

const rollbackSummary = "prepare the identity state for an earlier release: re-sign the account JWT with operator.nk and move the files back (offline)"

// runRollback is `hostctl rollback` (spec L2-M5-I08 §6.6): under the state's lock it undoes what an earlier
// release cannot read. It connects to nothing, and a run that was cut off is finished by running it again.
func runRollback(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl rollback", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl rollback [-env-file F]\n\n%s, in %s.\n"+
			"Stop the stack first, and check out the earlier release right after: the next init, add, remove or rotate of\n"+
			"this release moves the files forward again.\n\n", rollbackSummary, stateDirEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl rollback: %v\n", err)
		return code
	}
	if flags.NArg() > 0 {
		return fail(2, fmt.Errorf("unexpected arguments %q", flags.Args()))
	}
	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	state, err := resolveStateDir(env)
	if err != nil {
		return fail(2, err)
	}

	// Every input is valid; nothing was created before this point.
	if err := needOperator(state); err != nil {
		return fail(1, err)
	}
	return withSession("rollback", state, stderr, func(s *identitystate.Session) int {
		if err := rollBack(s, state, &audit{w: stdout, sub: "rollback"}); err != nil {
			return fail(1, err)
		}
		return 0
	})
}

// rollBack is rollback under the lock. Unlike every other change it does not finish a move first, so a
// second run finds nothing to do. It never refuses because of a host that holds its own key: that host stays
// connected, and refusing would leave the install no way back (D4).
func rollBack(s *identitystate.Session, state string, out *audit) error {
	op, err := loadOperator(state)
	if err != nil {
		return err
	}
	out.line("state directory %s", state)
	if _, err := s.ConvergeHosts(op, out.line); err != nil {
		return err
	}
	enrolled, err := identitystate.EnrolledRecords(state)
	if err != nil {
		return err
	}
	if err := s.Rollback(op, out.line); err != nil {
		return err
	}
	for _, rel := range enrolled {
		hostID, ok := hostFileID(path.Base(rel), ".jwt")
		if !ok {
			continue // not a host's record; hostctl check reports it
		}
		out.line("host %s holds its own key (%s), which an earlier release does not know. It stays connected. There, check reports it as %s: "+
			"do not run the add it suggests, which makes a second identity, and do not remove the host there, which leaves its key valid",
			hostID, rel, kindNoIdentity)
	}
	out.line("ready for an earlier release: check it out now. The next init, add, remove or rotate of this release moves the files forward again")
	return out.failed()
}
