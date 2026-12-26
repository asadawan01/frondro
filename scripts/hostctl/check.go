package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/asadawan01/frondro/internal/identitystate"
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
// creds/agent-*.creds, the public records of hosts that hold their own key, the rotation records and
// APP's revocations. Each registered host must have exactly one live identity and each identity a
// registered host; a pending rotation is an inconsistency until -finish. Service .creds and dot-files are
// not identities of a host. It takes no lock and changes nothing, so it also works while another command
// holds the lock or a crash left it, but beside a running change it may see a half-done state.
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

	op, err := loadOperator(state)
	if err != nil {
		return fail(1, err)
	}
	doc, err := identitystate.ReadRegistry(state)
	if err != nil {
		return fail(1, err)
	}
	out := &audit{w: stdout, sub: "check"}
	out.line("state directory %s", state)
	uid, gid := identitystate.IssuerUser(state)
	out.line("issuer user %d:%d", uid, gid) // for make issuer-unlock
	k := 0
	report := func(subject, kind, reason string) {
		k++
		out.line("%s FAIL %s: %s", subject, kind, reason)
	}

	spent := map[string]bool{} // files with a revoked key that the next change deletes: no inconsistency (spec L2-M5-B11 D31)
	leftovers, err := identitystate.ListSpent(state, op)
	if err != nil {
		return fail(1, err)
	}
	for _, l := range leftovers {
		spent[l.Rel] = true
		out.line("host %s retired: %s holds a revoked key; the next make up, or hostctl init, add, remove or rotate, deletes it", l.HostID, l.Rel)
	}

	current := map[string]string{} // registered host -> its identity's key, when it verifies
	for _, h := range doc.Hosts {
		ids, err := identitystate.LoadForCheck(state, op, h.HostID)
		switch {
		case err != nil:
			report("host "+h.HostID, kindBadIdentity, err.Error())
		case ids.Conflict != nil:
			report("host "+h.HostID, kindBadIdentity, ids.Conflict.Error())
		case ids.Current == nil:
			report("host "+h.HostID, kindNoIdentity, fmt.Sprintf("no %s: run hostctl add -exist-ok %s, or hostctl remove %s",
				identitystate.CredsRel(h.HostID), h.HostID, h.HostID))
		case op.Revoked(ids.Current):
			current[h.HostID] = ids.Current.Pub
			report("host "+h.HostID, kindRevokedIdentity, fmt.Sprintf("identity %s (%s) is revoked in %s: run hostctl remove %s",
				ids.Current.Pub, ids.Current.Rel, op.AppFile(), h.HostID))
		default:
			current[h.HostID] = ids.Current.Pub
			out.line("host %s ok: identity %s (%s)", h.HostID, ids.Current.Pub, ids.Current.Rel)
		}
	}

	names, err := identitystate.List(identitystate.Path(state, identitystate.CredsDir))
	if err != nil {
		return fail(1, err)
	}
	orphans := map[string]bool{} // unregistered hosts already reported
	orphan := func(hostID string, id *identitystate.HostIdentity, err error) {
		if err == nil && id == nil || orphans[hostID] { // deleted since it was listed, or reported from its .creds
			return
		}
		orphans[hostID] = true
		if err != nil {
			report("host "+hostID, kindNoHost, fmt.Sprintf("host %s is not registered and its identity does not verify (%v): delete it by hand", hostID, err))
			return
		}
		verb := "live"
		if op.Revoked(id) {
			verb = "revoked"
		}
		report("host "+hostID, kindNoHost, fmt.Sprintf("host %s is not registered; identity %s (%s) is %s: run hostctl remove %s", hostID, id.Pub, id.Rel, verb, hostID))
	}
	for _, name := range names {
		hostID, ok := hostFileID(name, ".creds")
		switch {
		case !strings.HasPrefix(name, identitystate.AgentPrefix) || (ok && doc.HasHost(hostID)) || spent[identitystate.CredsDir+"/"+name]:
			continue // a service user's .creds, or a registered host's or a retired one, reported above
		case !ok:
			report("identity "+identitystate.CredsDir+"/"+name, kindNoHost, "not named agent-<host_id>.creds for a valid host id: delete it by hand")
			continue
		}
		id, err := identitystate.LoadCreds(state, op, hostID)
		orphan(hostID, id, err)
	}
	enrolled, err := identitystate.EnrolledRecords(state)
	if err != nil {
		return fail(1, err)
	}
	for _, rel := range enrolled {
		hostID, ok := hostFileID(path.Base(rel), ".jwt")
		switch {
		case ok && doc.HasHost(hostID) || spent[rel]:
			continue // reported above
		case !ok:
			report("identity "+rel, kindNoHost, "not named agent-<host_id>.jwt for a valid host id: delete it by hand")
			continue
		}
		id, err := identitystate.LoadEnrolled(state, op, hostID)
		orphan(hostID, id, err)
	}

	records, err := identitystate.RotationRecords(state)
	if err != nil {
		return fail(1, err)
	}
	for _, rel := range records {
		hostID, ok := hostFileID(path.Base(rel), ".jwt")
		if spent[rel] {
			continue // reported above
		}
		if !ok {
			report("record "+rel, kindRotationPending, "not named agent-<host_id>.jwt for a valid host id: delete it by hand")
			continue
		}
		rot, err := identitystate.LoadRotation(state, op, hostID)
		var reason string
		switch {
		case err != nil:
			reason = err.Error() + ": delete it by hand"
		case rot == nil:
			continue // finished since it was listed
		case !doc.HasHost(hostID):
			reason = fmt.Sprintf("host %s is not registered; previous identity %s: run hostctl remove %s", hostID, rot.Pub, hostID)
		case op.Revoked(rot):
			reason = fmt.Sprintf("previous identity %s is revoked but the rotation did not finish: re-run hostctl rotate -finish %s", rot.Pub, hostID)
		case current[hostID] == rot.Pub:
			reason = fmt.Sprintf("the first step did not complete (%s holds the current identity): re-run hostctl rotate %s", rot.Rel, hostID)
		default:
			reason = fmt.Sprintf("host %s has two live identities (previous %s): install the new bundle, then run hostctl rotate -finish %s",
				hostID, rot.Pub, hostID)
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

// hostFileID is <id> from agent-<id><ext>, when <id> is a valid host id.
func hostFileID(name, ext string) (string, bool) {
	rest, ok := strings.CutPrefix(name, identitystate.AgentPrefix)
	if !ok {
		return "", false
	}
	hostID, ok := strings.CutSuffix(rest, ext)
	return hostID, ok && natsgrants.ValidateHost(hostID) == nil
}
