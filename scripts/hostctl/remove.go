package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/natsgrants"
)

const removeSummary = "revoke agent-<host_id>, push APP to the server, delete its .creds and registry entry (refuses the last host)"

// hostState is what remove and rotate gather under the lock (spec L1-M3-I09 §6.3): the operator, the
// registry and the host's identities, each verified.
type hostState struct {
	op         *identitystate.Operator
	doc        identitystate.Registry
	registered bool
	cleaned    bool // this command has just deleted what a finished removal or rotation left of the host
	ids        *identitystate.HostIdentities
}

func openHost(s *identitystate.Session, state, hostID string, out *audit) (*hostState, error) {
	op, cleaned, present, err := openOperator(s, state, out)
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, errNoOperator(state)
	}
	hs := &hostState{op: op, cleaned: slices.Contains(cleaned, hostID)}
	if hs.doc, err = identitystate.ReadRegistry(state); err != nil {
		return nil, err
	}
	hs.registered = hs.doc.HasHost(hostID)
	if hs.ids, err = identitystate.LoadHost(state, op, hostID); err != nil {
		return nil, err
	}
	return hs, nil
}

// lifecycleFlags are remove's and rotate's shared flags; D8 gives -server and -tls-ca no env key.
func lifecycleFlags(name, usage, summary string, stderr io.Writer) (*flag.FlagSet, *string, *string, *string) {
	flags := flag.NewFlagSet("hostctl "+name, flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	server := flags.String("server", "", "the NATS server to push APP to, tls://host:port only (default tls://<"+natsPublishAddrEnv+" or 127.0.0.1>:"+natsClientPort+")")
	caFile := flags.String("tls-ca", "", "the CA that verifies -server (default <state>/"+pkiDirName+"/"+caCertFile+")")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl %s\n\n%s, in %s. Flags precede the host id.\n\n", usage, summary, stateDirEnv)
		flags.PrintDefaults()
	}
	return flags, envFile, server, caFile
}

// runRemove is `hostctl remove <host_id>` (spec §6.3): validate, dial, revoke and persist APP and
// the include, push, delete the files, then write the registry (D6), all under the state's lock. A dial failure writes
// nothing; a failure after the persist is completed by re-running remove.
func runRemove(args []string, stdout, stderr io.Writer) int {
	flags, envFile, server, caFile := lifecycleFlags("remove", "remove [-env-file F] [-server URL] [-tls-ca FILE] <host_id>",
		removeSummary, stderr)
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl remove: %v\n", err)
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
	target, err := resolvePushTarget(env, state, *server, *caFile)
	if err != nil {
		return fail(2, err)
	}

	// Every input is valid; nothing was created before this point.
	if err := needOperator(state); err != nil {
		return fail(1, err)
	}
	return withSession("remove", state, stderr, func(s *identitystate.Session) int {
		if err := removeHost(s, state, hostID, target, &audit{w: stdout, sub: "remove"}); err != nil {
			return fail(1, err)
		}
		return 0
	})
}

// removeHost is remove under the lock. It revokes every identity it finds, a .creds, a public record and
// a rotation record, so it also resolves a conflict between the first two.
func removeHost(s *identitystate.Session, state, hostID string, target identitystate.PushTarget, out *audit) error {
	hs, err := openHost(s, state, hostID, out)
	if err != nil {
		return err
	}
	ids := hs.ids
	if ids.Creds == nil { // the .creds is gone, but its public copy still names a key that may be live
		public, err := identitystate.LoadPublic(state, hs.op, hostID)
		if err != nil {
			return err
		}
		ids.Creds = public.Creds
	}
	known := ids.Creds != nil || ids.Enrolled != nil || ids.Rotation != nil
	switch {
	case !hs.registered && !known && hs.cleaned:
		out.line("host %s removed", hostID)
		return out.failed()
	case !hs.registered && !known:
		return fmt.Errorf("host %s is not known (no registry entry, identity or pending rotation)", hostID)
	case hs.registered && len(hs.doc.Hosts) == 1: // tracker S5, D4
		return fmt.Errorf("host %s is the last registered host: the registry and the backend require at least one; add another host first", hostID)
	}
	out.line("state directory %s", state)
	if known {
		if err := s.RevokeAndPush(hs.op, target, out.line, "host "+hostID+" identity", "remove "+hostID, ids.Creds, ids.Enrolled, ids.Rotation); err != nil {
			return err
		}
		for _, id := range []*identitystate.HostIdentity{ids.Creds, ids.Enrolled, ids.Rotation} {
			if id == nil {
				continue
			}
			var err error
			if id == ids.Creds {
				err = s.DeleteCreds(hostID)
			} else {
				err = s.Delete(id.Rel)
			}
			if err != nil {
				return err
			}
			if id == ids.Rotation {
				out.line("host %s rotation record deleted (%s)", hostID, id.Rel)
			} else {
				out.line("host %s identity %s deleted (%s)", hostID, id.Pub, id.Rel)
			}
		}
	}
	if hs.doc.RemoveHost(hostID) {
		if err := s.SaveRegistry(hs.doc); err != nil {
			return err
		}
		out.line("host %s registry entry removed (%s)", hostID, identitystate.RegistryRel)
	} else {
		out.line("host %s not registered (%s)", hostID, identitystate.RegistryRel)
	}
	out.line("host %s removed", hostID)
	return out.failed()
}
