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

const removeSummary = "revoke agent-<host_id>, push APP to the server, delete its .creds and registry entry (refuses the last host)"

// hostState is what remove and rotate gather once every input is valid (spec §6.3): the
// operator, the registry (R), the identity (I) and the rotation record (T), each verified.
type hostState struct {
	st         *operatorState
	doc        registryDoc
	registered bool
	ident, rot *hostIdentity
}

func loadHostState(state, hostID string) (*hostState, error) {
	opDir := filepath.Join(state, operatorDirName)
	st, present, err := loadOperatorState(opDir)
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, fmt.Errorf("no operator in %s: run hostctl init first", opDir)
	}
	hs := &hostState{st: st}
	if hs.doc, err = readRegistryFile(state); err != nil {
		return nil, err
	}
	hs.registered = hs.doc.hasHost(hostID)
	if hs.ident, err = loadHostIdentity(state, st, hostID); err != nil {
		return nil, err
	}
	if hs.rot, err = loadRotation(state, st, hostID); err != nil {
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
// the include, push, delete the files, then write the registry (D6). A dial failure writes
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
	hs, err := loadHostState(state, hostID)
	if err != nil {
		return fail(1, err)
	}
	switch {
	case !hs.registered && hs.ident == nil && hs.rot == nil:
		return fail(1, fmt.Errorf("host %s is not known (no registry entry, identity or pending rotation)", hostID))
	case hs.registered && len(hs.doc.Hosts) == 1: // tracker S5, D4
		return fail(1, fmt.Errorf("host %s is the last registered host: the registry and the backend require at least one; add another host first", hostID))
	}
	out := &audit{w: stdout, sub: "remove"}
	out.line("state directory %s", state)
	if hs.ident != nil || hs.rot != nil {
		if err := revokeAndPush(state, hs.st, target, out, "host "+hostID+" identity", "remove "+hostID, hs.ident, hs.rot); err != nil {
			return fail(1, err)
		}
		for _, id := range []*hostIdentity{hs.ident, hs.rot} {
			if id == nil {
				continue
			}
			if err := os.Remove(statePath(state, id.rel)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return fail(1, fmt.Errorf("deleting %s: %w", id.rel, err))
			}
			if id == hs.ident {
				out.line("host %s identity %s deleted (%s)", hostID, id.pub, id.rel)
			} else {
				out.line("host %s rotation record deleted (%s)", hostID, id.rel)
			}
		}
	}
	regRel := registryDirName + "/" + registryName
	if hs.doc.removeHost(hostID) {
		data, err := hs.doc.encode()
		if err == nil {
			err = writeAtomic(filepath.Join(state, registryDirName), registryName, data, publicMode)
		}
		if err == nil {
			err = chmodIfExists(statePath(state, regRel), publicMode)
		}
		if err != nil {
			return fail(1, err)
		}
		out.line("host %s registry entry removed (%s)", hostID, regRel)
	} else {
		out.line("host %s not registered (%s)", hostID, regRel)
	}
	out.line("host %s removed", hostID)
	if err := out.failed(); err != nil {
		return fail(1, err)
	}
	return 0
}

// revokeAndPush is the shared core of remove and rotate -finish (D6, D7): dial first, so an
// unreachable server changes nothing; then revoke ids and persist app.jwt and the include; then
// push. label opens each revocation line; rerun names the command that completes a failed push.
func revokeAndPush(state string, st *operatorState, target pushTarget, out *audit, label, rerun string, ids ...*hostIdentity) error {
	nc, err := dialPusher(st, target)
	if err != nil {
		return err
	}
	defer nc.Close()
	revoked, err := revokeIdentities(st, ids...)
	if err != nil {
		return err
	}
	written, err := persistAPP(state, st)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if id == nil || seen[id.pub] {
			continue
		}
		seen[id.pub] = true
		verb := "already revoked"
		for _, r := range revoked {
			if r.pub == id.pub {
				verb = "revoked"
			}
		}
		out.line("%s %s %s (%s/%s)", label, id.pub, verb, operatorDirName, appJWTFile)
	}
	includeVerb := "kept"
	if written {
		includeVerb = "written"
	}
	out.line("server include %s (%s/%s)", includeVerb, natsDirName, includeName)
	if err := pushAPP(nc, st); err != nil {
		return fmt.Errorf("%w; the revocation is stored in %s/%s but the server has not applied it: re-run hostctl %s",
			err, operatorDirName, appJWTFile, rerun)
	}
	out.line("APP pushed to %s (code 200)", target.url)
	return nil
}
