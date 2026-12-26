package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/natsgrants"
)

const addSummary = "mint agent-<host_id> and register the host (-exist-ok for idempotent bootstraps)"

// runAdd is `hostctl add <host_id>` (spec §6.6): validate every input, verify the operator, then
// mint the identity when it is missing and append the registry entry when it is missing, identity
// first, so a crash between the two leaves a state a re-run completes (D5).
func runAdd(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl add", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	seedPath := flags.String("registry-seed", registrySeedPath, "the committed registry seed: copied while the registry does not exist, its admin given a generated password (L2-M4-X08), and only read after (never written)")
	name := flags.String("name", "", "the host's display name, 1-128 bytes (default: the host id)")
	description := flags.String("description", "", "the host's description, at most 512 bytes")
	existOK := flags.Bool("exist-ok", false, "accept a host that already has an identity and a registry entry (exit 0, kept)")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl add [flags] <host_id>\n\n%s, in %s. Flags precede the host id.\n\n",
			addSummary, stateDirEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl add: %v\n", err)
		return code
	}
	if flags.NArg() != 1 {
		return fail(2, fmt.Errorf("want exactly one host id after the flags, got %q (L1_SCOPE.md §5 N3: ^[a-z0-9_-]{1,64}$)", flags.Args()))
	}
	hostID := flags.Arg(0)
	if err := natsgrants.ValidateHost(hostID); err != nil {
		return fail(2, err)
	}
	nameSet := false
	flags.Visit(func(f *flag.Flag) { nameSet = nameSet || f.Name == "name" })
	if !nameSet {
		*name = hostID
	}
	if err := identitystate.CheckHostMeta(*name, *description); err != nil {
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

	// Every input is valid; nothing was created before this point.
	if err := needOperator(state); err != nil {
		return fail(1, err)
	}
	return withSession("add", state, stderr, func(s *identitystate.Session) int {
		host := identitystate.RegistryHost{HostID: hostID, Name: *name, Description: *description}
		if err := addHost(s, state, host, *seedPath, *existOK, stdout, stderr); err != nil {
			return fail(1, err)
		}
		return 0
	})
}

// addHost is add under the lock. A host that holds its own key has an identity, its public record, so
// nothing is minted for it (spec L2-M5-I07 §6.6).
func addHost(s *identitystate.Session, state string, host identitystate.RegistryHost, seedPath string, existOK bool, stdout, stderr io.Writer) error {
	hostID := host.HostID
	out := &audit{w: stdout, sub: "add"}
	op, _, present, err := openOperator(s, state, out)
	if err != nil {
		return err
	}
	if !present {
		return errNoOperator(state)
	}
	if !op.HasAgentScope() {
		return fmt.Errorf("%s does not hold the agent signing key with role %q: run hostctl init", op.AppFile(), "agent")
	}
	doc, regExists, err := identitystate.LoadRegistry(state, seedPath)
	if err != nil {
		return err
	}
	// The registry's creator gives user admin this install's own password (L2-M4-X08 D2-D4): planned
	// here, before any write; an existing registry is never rewritten, only warned about.
	password := ""
	if !regExists {
		if _, _, err := identitystate.ReadFile(identitystate.Path(state, adminPasswordName), adminPasswordName); err != nil {
			return err
		}
		if doc.Users, password, err = mintAdminPassword(doc.Users); err != nil {
			return fmt.Errorf("registry seed %s: %w", seedPath, err)
		}
	} else if seedPasswordKept(doc, seedPath) {
		_, _ = io.WriteString(stderr, "hostctl add: warning: user admin still has the public seed password; move registry/persistence.json aside and run make up to generate this install's own, then add again any host the seed does not list\n")
	}
	ids, err := identitystate.LoadCurrent(state, op, hostID)
	if err != nil {
		return err
	}
	identityRel, haveIdentity := identitystate.CredsRel(hostID), ids.Current != nil
	switch {
	case ids.Conflict != nil:
		return ids.Conflict
	case haveIdentity && op.Revoked(ids.Current): // a half-finished remove: never re-registered silently (spec L1-M3-I09 D5)
		return fmt.Errorf("%s: identity %s is revoked in %s (a remove did not complete): re-run hostctl remove %s",
			ids.Current.Rel, ids.Current.Pub, op.AppFile(), hostID)
	case haveIdentity:
		identityRel = ids.Current.Rel
	}
	registered := doc.HasHost(hostID)
	if haveIdentity && registered && !existOK {
		return fmt.Errorf("host %s already exists (identity and registry entry); pass -exist-ok to accept an existing host", hostID)
	}

	if !haveIdentity {
		creds, err := op.MintAgent(hostID)
		if err == nil {
			err = s.EnsureDir("", identitystate.DirMode)
		}
		if err == nil {
			_, err = s.SaveCreds(op, hostID, creds)
		}
		if err != nil {
			return err
		}
	}
	if !registered {
		doc.Hosts = append(doc.Hosts, host)
	}
	if !registered || !regExists { // a seeded registry is written even when the seed already lists the host (D2)
		err := s.EnsureDir("", identitystate.DirMode)
		if err == nil && password != "" { // before the registry: a crash between leaves an orphan the re-run replaces (D3)
			err = s.Write(adminPasswordName, []byte(password+"\n"), identitystate.SecretMode)
		}
		if err == nil {
			err = s.SaveRegistry(doc)
		}
		if err != nil {
			return err
		}
	}
	for _, m := range []struct {
		rel  string
		mode fs.FileMode
	}{{identitystate.CredsDir, identitystate.DirMode}, {identitystate.CredsRel(hostID), identitystate.PublicMode},
		{identitystate.EnrolledRel(hostID), identitystate.SecretMode}, {identitystate.RegistryDir, identitystate.OpenDirMode},
		{identitystate.RegistryRel, identitystate.PublicMode}, {adminPasswordName, identitystate.SecretMode}} {
		if err := s.Chmod(m.rel, m.mode); err != nil {
			return err
		}
	}
	if err := s.HandToIssuer(identitystate.IssuerUser(state)); err != nil { // the first add makes registry/, after init
		return err
	}

	hostVerb, identityVerb, entryVerb := "kept", "kept", "kept"
	if !haveIdentity {
		hostVerb, identityVerb = "added", "minted"
	} else if !registered {
		hostVerb = "registered"
	}
	if !registered {
		entryVerb = "appended"
	}
	out.line("state directory %s", state)
	out.line("host %s %s: identity %s (%s), registry entry %s (%s)", hostID, hostVerb, identityVerb, identityRel, entryVerb, identitystate.RegistryRel)
	if password != "" { // never the password itself (D3)
		out.line("admin password created (%s)", adminPasswordName)
	}
	return out.failed()
}
