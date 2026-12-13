package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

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
	var target pushTarget
	if *finish {
		if target, err = resolvePushTarget(env, state, *server, *caFile); err != nil {
			return fail(2, err)
		}
	}

	// Every input is valid; nothing was created before this point.
	hs, err := loadHostState(state, hostID)
	if err != nil {
		return fail(1, err)
	}
	switch {
	case !hs.registered:
		return fail(1, fmt.Errorf("host %s is not registered: run hostctl add %s first", hostID, hostID))
	case hs.ident == nil:
		return fail(1, fmt.Errorf("host %s has no identity (%s): run hostctl check", hostID, credsRel(hostID)))
	case hs.st.app.IsClaimRevoked(hs.ident.claims):
		return fail(1, fmt.Errorf("host %s identity %s is revoked in %s/%s: run hostctl check", hostID, hs.ident.pub, operatorDirName, appJWTFile))
	}
	out := &audit{w: stdout, sub: "rotate"}
	if *finish {
		err = finishRotation(state, hs, target, out, hostID)
	} else {
		err = beginRotation(state, hs, out, hostID)
	}
	if err == nil {
		err = out.failed()
	}
	if err != nil {
		return fail(1, err)
	}
	return 0
}

// beginRotation is §6.3 `rotate <id>`: record I's JWT as T, then mint a fresh I. A record equal to
// I is an interrupted first step and resumes at the mint; any other record is a pending rotation.
func beginRotation(state string, hs *hostState, out *audit, hostID string) error {
	rel := rotationRel(hostID)
	if hs.rot != nil && hs.rot.pub != hs.ident.pub {
		return fmt.Errorf("a rotation of %s is pending: install the new bundle, then run hostctl rotate -finish %s", hostID, hostID)
	}
	out.line("state directory %s", state)
	verb := "recorded"
	if hs.rot == nil {
		dir := filepath.Dir(statePath(state, rel))
		err := ensureDir(dir)
		if err == nil {
			err = writeAtomic(dir, filepath.Base(rel), []byte(hs.ident.token+"\n"), secretMode)
		}
		if err == nil {
			err = chmodIfExists(statePath(state, rel), secretMode)
		}
		if err != nil {
			return err
		}
	} else {
		verb = "already recorded"
	}
	out.line("host %s rotation %s: previous identity %s (%s)", hostID, verb, hs.ident.pub, rel)
	creds, err := mintAgent(hs.st, hostID)
	if err != nil {
		return err
	}
	uc, _, err := readCreds(creds)
	if err != nil {
		return fmt.Errorf("the new identity of %s: %w", hostID, err)
	}
	if err := writeAtomic(filepath.Join(state, credsDirName), filepath.Base(hs.ident.rel), creds, publicMode); err != nil {
		return err
	}
	if err := chmodIfExists(statePath(state, hs.ident.rel), publicMode); err != nil {
		return err
	}
	out.line("host %s identity %s minted (%s)", hostID, uc.Subject, hs.ident.rel)
	out.line("host %s has two live identities: install the new bundle, then run hostctl rotate -finish %s", hostID, hostID)
	return nil
}

// finishRotation is §6.3 `rotate -finish <id>`: dial, revoke T if not yet revoked, persist, push,
// then delete T. I is never revoked here: a fresh key per mint means T's revocation cannot reach it
// (D16).
func finishRotation(state string, hs *hostState, target pushTarget, out *audit, hostID string) error {
	switch {
	case hs.rot == nil:
		return fmt.Errorf("no rotation of %s pending (%s): run hostctl rotate %s first", hostID, rotationRel(hostID), hostID)
	case hs.rot.pub == hs.ident.pub:
		return fmt.Errorf("the first step did not complete (%s holds the current identity): re-run hostctl rotate %s", hs.rot.rel, hostID)
	}
	out.line("state directory %s", state)
	if err := revokeAndPush(state, hs.st, target, out, "host "+hostID+" previous identity", "rotate -finish "+hostID, hs.rot); err != nil {
		return err
	}
	if err := os.Remove(statePath(state, hs.rot.rel)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("deleting %s: %w", hs.rot.rel, err)
	}
	out.line("host %s rotation record deleted (%s)", hostID, hs.rot.rel)
	out.line("host %s rotation finished: identity %s is its only live identity", hostID, hs.ident.pub)
	return nil
}
