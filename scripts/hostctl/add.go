package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"

	"github.com/nats-io/jwt/v2"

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
	if err := checkHostMeta(*name, *description); err != nil {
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
	opDir := filepath.Join(state, operatorDirName)
	st, present, err := loadOperatorState(opDir)
	if err != nil {
		return fail(1, err)
	}
	if !present {
		return fail(1, fmt.Errorf("no operator in %s: run hostctl init first", opDir))
	}
	if s, ok := st.app.SigningKeys.GetScope(st.signerPub); !ok || !isAgentScope(s) {
		return fail(1, fmt.Errorf("%s/%s does not hold the agent signing key with role %q: run hostctl init", operatorDirName, appJWTFile, agentRole))
	}
	regDir := filepath.Join(state, registryDirName)
	regPath := filepath.Join(regDir, registryName)
	regRel := registryDirName + "/" + registryName
	doc, regExists, err := loadRegistry(regPath, regRel, *seedPath)
	if err != nil {
		return fail(1, err)
	}
	// The registry's creator gives user admin this install's own password (L2-M4-X08 D2-D4): planned
	// here, before any write; an existing registry is never rewritten, only warned about.
	pwPath := filepath.Join(state, adminPasswordName)
	password := ""
	if !regExists {
		if _, _, err := readStateFile(pwPath, adminPasswordName); err != nil {
			return fail(1, err)
		}
		if doc.Users, password, err = mintAdminPassword(doc.Users); err != nil {
			return fail(1, fmt.Errorf("registry seed %s: %w", *seedPath, err))
		}
	} else if seedPasswordKept(doc, *seedPath) {
		_, _ = io.WriteString(stderr, "hostctl add: warning: user admin still has the public seed password; move registry/persistence.json aside and run make up to generate this install's own, then add again any host the seed does not list\n")
	}
	credsDir := filepath.Join(state, credsDirName)
	credsName := agentNamePrefix + hostID + ".creds"
	credsPath := filepath.Join(credsDir, credsName)
	credsRel := credsDirName + "/" + credsName
	data, haveIdentity, err := readStateFile(credsPath, credsRel)
	if err != nil {
		return fail(1, err)
	}
	if haveIdentity {
		uc, err := verifyAgentCreds(data, st, hostID)
		if err != nil {
			return fail(1, refuseCreds(credsPath, credsRel, err))
		}
		if st.app.IsClaimRevoked(uc) { // a half-finished remove: never re-registered silently (spec L1-M3-I09 D5)
			return fail(1, fmt.Errorf("%s: identity %s is revoked in %s/%s (a remove did not complete): re-run hostctl remove %s",
				credsRel, uc.Subject, operatorDirName, appJWTFile, hostID))
		}
	}
	registered := doc.hasHost(hostID)
	if haveIdentity && registered && !*existOK {
		return fail(1, fmt.Errorf("host %s already exists (identity and registry entry); pass -exist-ok to accept an existing host", hostID))
	}

	if !haveIdentity {
		creds, err := mintAgent(st, hostID)
		if err == nil {
			err = ensureDir(state)
		}
		if err == nil {
			err = ensureDir(credsDir)
		}
		if err == nil {
			err = writeAtomic(credsDir, credsName, creds, publicMode)
		}
		if err != nil {
			return fail(1, err)
		}
	}
	if !registered {
		doc.Hosts = append(doc.Hosts, registryHost{HostID: hostID, Name: *name, Description: *description})
	}
	if !registered || !regExists { // a seeded registry is written even when the seed already lists the host (D2)
		regData, err := doc.encode()
		if err == nil {
			err = ensureDir(state)
		}
		if err == nil && password != "" { // before the registry: a crash between leaves an orphan the re-run replaces (D3)
			err = writeAtomic(state, adminPasswordName, []byte(password+"\n"), secretMode)
		}
		if err == nil {
			err = ensureDirMode(regDir, registryDirMode)
		}
		if err == nil {
			err = writeAtomic(regDir, registryName, regData, publicMode)
		}
		if err != nil {
			return fail(1, err)
		}
	}
	for _, m := range []struct {
		path string
		mode fs.FileMode
	}{{credsDir, dirMode}, {credsPath, publicMode}, {regDir, registryDirMode}, {regPath, publicMode}, {pwPath, secretMode}} {
		if err := chmodIfExists(m.path, m.mode); err != nil {
			return fail(1, err)
		}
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
	summary := fmt.Sprintf("hostctl add: state directory %s\n"+
		"hostctl add: host %s %s: identity %s (%s), registry entry %s (%s)\n",
		state, hostID, hostVerb, identityVerb, credsRel, entryVerb, regRel)
	if password != "" { // never the password itself (D3)
		summary += "hostctl add: admin password created (" + adminPasswordName + ")\n"
	}
	if _, err := io.WriteString(stdout, summary); err != nil {
		return fail(1, fmt.Errorf("writing to stdout: %w", err))
	}
	return 0
}

func isAgentScope(s jwt.Scope) bool {
	us, ok := s.(*jwt.UserScope)
	return ok && us.Role == agentRole
}
