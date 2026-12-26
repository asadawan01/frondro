package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/natsgrants"
)

const rotateSummary = "mint a new agent-<host_id> beside the old one; -finish revokes the old one and pushes APP"

// runRotate is `hostctl rotate [-finish] <host_id>` (tracker S8, spec D1): the first step records
// the current identity's JWT and mints a fresh .creds, so both are live and APP is untouched;
// -finish, once the new bundle is installed, revokes the recorded key, pushes APP and deletes the
// record.
func runRotate(args []string, stdout, stderr io.Writer) int {
	flags, envFile, server, caFile := lifecycleFlags("rotate", "rotate [-env-file F] [-finish] [-server URL] [-tls-ca FILE] <host_id>",
		rotateSummary, stderr)
	finish := flags.Bool("finish", false, "revoke the previous identity and push APP (-server and -tls-ca are used only here)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl rotate: %v\n", err)
		return code
	}
	if flags.NArg() != 1 {
		return fail(2, fmt.Errorf("want exactly one host id after the flags, got %q (L1_SCOPE.md §5 N3: ^[a-z0-9_-]{1,64}$)", flags.Args()))
	}
	hostID := flags.Arg(0)
	if err := natsgrants.ValidateHost(hostID); err != nil {
		return fail(2, err)
	}
	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	state, err := resolveStateDir(env)
	if err != nil {
		return fail(2, err)
	}
	var target identitystate.PushTarget
	if *finish {
		if target, err = resolvePushTarget(env, state, *server, *caFile); err != nil {
			return fail(2, err)
		}
	}

	// Every input is valid; nothing was created before this point.
	if err := needOperator(state); err != nil {
		return fail(1, err)
	}
	return withSession("rotate", state, stderr, func(s *identitystate.Session) int {
		out := &audit{w: stdout, sub: "rotate"}
		hs, err := openHost(s, state, hostID, out)
		if err == nil {
			err = rotatable(hs, hostID)
		}
		switch {
		case err != nil:
		case *finish:
			err = finishRotation(s, state, hs, target, out, hostID)
		default:
			err = beginRotation(s, state, hs, out, hostID)
		}
		if err == nil {
			err = out.failed()
		}
		if err != nil {
			return fail(1, err)
		}
		return 0
	})
}

// rotatable refuses a host without exactly one live identity to rotate.
func rotatable(hs *hostState, hostID string) error {
	switch {
	case !hs.registered:
		return fmt.Errorf("host %s is not registered: run hostctl add %s first", hostID, hostID)
	case hs.ids.Conflict != nil:
		return hs.ids.Conflict
	case hs.ids.Current == nil:
		return fmt.Errorf("host %s has no identity (%s): run hostctl check", hostID, identitystate.CredsRel(hostID))
	case hs.op.Revoked(hs.ids.Current):
		return fmt.Errorf("host %s identity %s is revoked in %s: run hostctl check", hostID, hs.ids.Current.Pub, hs.op.AppFile())
	}
	return nil
}

// beginRotation is `rotate <id>`: record the current identity's JWT, then mint a fresh .creds. A record
// equal to the current identity is an interrupted first step and resumes at the mint; any other record is
// a pending rotation. A host that holds its own key becomes a bundle host: its public record is deleted
// last, so a stop at any point is a state that rotate or -finish completes (spec L2-M5-I07 §6.6).
func beginRotation(s *identitystate.Session, state string, hs *hostState, out *audit, hostID string) error {
	current, rot := hs.ids.Current, hs.ids.Rotation
	if rot != nil && rot.Pub != current.Pub {
		return fmt.Errorf("a rotation of %s is pending: install the new bundle, then run hostctl rotate -finish %s", hostID, hostID)
	}
	out.line("state directory %s", state)
	verb := "recorded"
	if rot != nil {
		verb = "already recorded"
	} else if err := s.SaveRotation(hostID, current); err != nil {
		return err
	}
	out.line("host %s rotation %s: previous identity %s (%s)", hostID, verb, current.Pub, identitystate.RotationRel(hostID))
	creds, err := hs.op.MintAgent(hostID)
	if err != nil {
		return err
	}
	pub, err := s.SaveCreds(hs.op, hostID, creds)
	if err != nil {
		return err
	}
	out.line("host %s identity %s minted (%s)", hostID, pub, identitystate.CredsRel(hostID))
	also := ""
	if current == hs.ids.Enrolled {
		if err := deleteEnrolled(s, out, hostID); err != nil {
			return err
		}
		also = " and no longer holds its own key"
	}
	out.line("host %s has two live identities%s: install the new bundle, then run hostctl rotate -finish %s", hostID, also, hostID)
	return nil
}

func deleteEnrolled(s *identitystate.Session, out *audit, hostID string) error {
	rel := identitystate.EnrolledRel(hostID)
	if err := s.Delete(rel); err != nil {
		return err
	}
	out.line("host %s enrolled record deleted (%s)", hostID, rel)
	return nil
}

// finishRotation is `rotate -finish <id>`: dial, revoke the recorded identity if not yet revoked, save,
// push, then delete what the rotation leaves behind. The current identity is never revoked here: a fresh
// key per mint means the old key's revocation cannot reach it (spec L1-M3-I09 D16).
func finishRotation(s *identitystate.Session, state string, hs *hostState, target identitystate.PushTarget, out *audit, hostID string) error {
	current, rot := hs.ids.Current, hs.ids.Rotation
	switch {
	case rot == nil:
		return fmt.Errorf("no rotation of %s pending (%s): run hostctl rotate %s first", hostID, identitystate.RotationRel(hostID), hostID)
	case rot.Pub == current.Pub:
		return fmt.Errorf("the first step did not complete (%s holds the current identity): re-run hostctl rotate %s", rot.Rel, hostID)
	}
	out.line("state directory %s", state)
	if err := s.RevokeAndPush(hs.op, target, out.line, "host "+hostID+" previous identity", "rotate -finish "+hostID, rot); err != nil {
		return err
	}
	// The leftover goes first: without the rotation record the two files would be a conflict.
	if left := hs.ids.Leftover; left != nil && left == hs.ids.Enrolled {
		if err := deleteEnrolled(s, out, hostID); err != nil {
			return err
		}
	} else if left != nil {
		if err := s.DeleteCreds(hostID); err != nil {
			return err
		}
		out.line("host %s identity %s deleted (%s)", hostID, left.Pub, left.Rel)
	}
	if err := s.Delete(rot.Rel); err != nil {
		return err
	}
	out.line("host %s rotation record deleted (%s)", hostID, rot.Rel)
	out.line("host %s rotation finished: identity %s is its only live identity", hostID, current.Pub)
	return nil
}
