package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

const checkSummary = "verify every registered host has exactly one live identity and every identity a registered host (offline)"

// The inconsistency kinds (spec L1-M3-I09 §6.4).
const (
	kindNoIdentity      = "no-identity"
	kindRevokedIdentity = "revoked-identity"
	kindBadIdentity     = "bad-identity"
	kindNoHost          = "no-host"
	kindRotationPending = "rotation-pending"
)

// runCheck is `hostctl check` (spec §6.4, D3, D12): offline, it cross-checks the registry hosts,
// creds/agent-*.creds, operator/rotating/agent-*.jwt and APP's revocations. Each registered host
// must have exactly one live identity and each identity a registered host; a pending rotation is
// an inconsistency until -finish. Service .creds and dot-files are not identities of a host.
func runCheck(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl check", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl check [-env-file F]\n\n%s, in %s.\n\n", checkSummary, stateDirEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl check: %v\n", err)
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

	opDir := filepath.Join(state, operatorDirName)
	st, present, err := loadOperatorState(opDir)
	if err != nil {
		return fail(1, err)
	}
	if !present {
		return fail(1, fmt.Errorf("no operator in %s: run hostctl init first", opDir))
	}
	doc, err := readRegistryFile(state)
	if err != nil {
		return fail(1, err)
	}
	out := &audit{w: stdout, sub: "check"}
	out.line("state directory %s", state)
	k := 0
	report := func(subject, kind, reason string) {
		k++
		out.line("%s FAIL %s: %s", subject, kind, reason)
	}

	current := map[string]string{} // registered host -> its identity's key, when it verifies
	for _, h := range doc.Hosts {
		id, err := loadHostIdentity(state, st, h.HostID)
		switch {
		case err != nil:
			report("host "+h.HostID, kindBadIdentity, err.Error())
		case id == nil:
			report("host "+h.HostID, kindNoIdentity, fmt.Sprintf("no %s: run hostctl add -exist-ok %s, or hostctl remove %s",
				credsRel(h.HostID), h.HostID, h.HostID))
		case st.app.IsClaimRevoked(id.claims):
			current[h.HostID] = id.pub
			report("host "+h.HostID, kindRevokedIdentity, fmt.Sprintf("identity %s (%s) is revoked in %s/%s: run hostctl remove %s",
				id.pub, id.rel, operatorDirName, appJWTFile, h.HostID))
		default:
			current[h.HostID] = id.pub
			out.line("host %s ok: identity %s (%s)", h.HostID, id.pub, id.rel)
		}
	}
	registered := func(hostID string) bool { return doc.hasHost(hostID) }

	creds, err := listEntries(filepath.Join(state, credsDirName))
	if err != nil {
		return fail(1, err)
	}
	for _, name := range creds {
		hostID, ok := hostFileID(name, ".creds")
		switch {
		case !strings.HasPrefix(name, agentNamePrefix) || (ok && registered(hostID)):
			continue // a service user's .creds, or a registered host's, reported above
		case !ok:
			report("identity "+credsDirName+"/"+name, kindNoHost, "not named agent-<host_id>.creds for a valid host id: delete it by hand")
			continue
		}
		id, err := loadHostIdentity(state, st, hostID)
		switch {
		case err != nil:
			report("host "+hostID, kindNoHost, fmt.Sprintf("host %s is not registered and its identity does not verify (%v): delete it by hand", hostID, err))
		case st.app.IsClaimRevoked(id.claims):
			report("host "+hostID, kindNoHost, fmt.Sprintf("host %s is not registered; identity %s (%s) is revoked: run hostctl remove %s", hostID, id.pub, id.rel, hostID))
		default:
			report("host "+hostID, kindNoHost, fmt.Sprintf("host %s is not registered; identity %s (%s) is live: run hostctl remove %s", hostID, id.pub, id.rel, hostID))
		}
	}

	records, err := listEntries(filepath.Join(opDir, rotatingDirName))
	if err != nil {
		return fail(1, err)
	}
	for _, name := range records {
		rel := operatorDirName + "/" + rotatingDirName + "/" + name
		hostID, ok := hostFileID(name, ".jwt")
		if !ok {
			report("record "+rel, kindRotationPending, "not named agent-<host_id>.jwt for a valid host id: delete it by hand")
			continue
		}
		rot, err := loadRotation(state, st, hostID)
		var reason string
		switch {
		case err != nil:
			reason = err.Error() + ": delete it by hand"
		case !registered(hostID):
			reason = fmt.Sprintf("host %s is not registered; previous identity %s: run hostctl remove %s", hostID, rot.pub, hostID)
		case st.app.IsClaimRevoked(rot.claims):
			reason = fmt.Sprintf("previous identity %s is revoked but the rotation did not finish: re-run hostctl rotate -finish %s", rot.pub, hostID)
		case current[hostID] == rot.pub:
			reason = fmt.Sprintf("the first step did not complete (%s holds the current identity): re-run hostctl rotate %s", rel, hostID)
		default:
			reason = fmt.Sprintf("host %s has two live identities (previous %s): install the new bundle, then run hostctl rotate -finish %s",
				hostID, rot.pub, hostID)
		}
		report("host "+hostID, kindRotationPending, reason)
	}

	out.line("%d hosts, %d inconsistencies", len(doc.Hosts), k)
	if err := out.failed(); err != nil {
		return fail(1, err)
	}
	if k > 0 {
		_, _ = fmt.Fprintf(stderr, "hostctl check: inconsistent (%d)\n", k)
		return 1
	}
	return 0
}

// listEntries is dir's entry names, dot-files (writeAtomic's temp files) skipped; a missing dir is
// empty.
func listEntries(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("listing %s: %w", dir, err)
	}
	var names []string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), ".") {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

// hostFileID is <id> from agent-<id><ext>, when <id> is a valid host id.
func hostFileID(name, ext string) (string, bool) {
	rest, ok := strings.CutPrefix(name, agentNamePrefix)
	if !ok {
		return "", false
	}
	hostID, ok := strings.CutSuffix(rest, ext)
	return hostID, ok && natsgrants.ValidateHost(hostID) == nil
}
