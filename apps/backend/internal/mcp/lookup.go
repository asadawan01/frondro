package mcp

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	cmodel "github.com/asadawan01/frondro/apps/backend/internal/containers"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const (
	minPrefixLen = 12 // the shortest id prefix the lookup accepts (D7)
	fullIDLen    = 64 // control.proto: container_id is the full 64-hex id
	msgNoMatch   = "no container you may view matches"
)

// unsearchedHost is a viewable host whose list failed during a host-less lookup (D16).
type unsearchedHost struct {
	HostID string `json:"hostId"`
	Status string `json:"status"` // the derived status word
	Error  string `json:"error"`  // an agentCode
}

type getContainerOut struct {
	HostID     string           `json:"hostId"`
	HostName   string           `json:"hostName"`
	Container  cmodel.Detail    `json:"container"`
	Unsearched []unsearchedHost `json:"unsearched"` // [] when every searched host answered
}

// candidate is one match of a lookup: a live container from its host's list, or, with
// include_removed, an archive-only one known from the host's archive state (spec L1-M9-B27 D8).
type candidate struct {
	host     hosts.Host
	c        *messagingv1.ContainerSummary // nil for an archive-only candidate
	archived *history.Record               // an archive-only candidate's record
}

func (m candidate) id() string {
	if m.c != nil {
		return m.c.GetContainerId()
	}
	return m.archived.ID
}

func (m candidate) name() string {
	if m.c != nil {
		return m.c.GetName()
	}
	return m.archived.Container.GetName()
}

// matches reports whether v names c: its exact name after one leading slash is stripped, or, when
// v is 12 to 64 hex characters in any case, a prefix of its lower-case id. The two rules are
// unioned, so a value matching both ways on two containers is ambiguous, never ranked (D6, D7).
func matches(v string, c *messagingv1.ContainerSummary) bool {
	if name := strings.TrimPrefix(v, "/"); name != "" && c.GetName() == name {
		return true
	}
	return matchesID(v, c.GetContainerId())
}

func matchesID(v, id string) bool {
	lv := strings.ToLower(v)
	return len(lv) >= minPrefixLen && len(lv) <= fullIDLen && isHex(lv) && strings.HasPrefix(id, lv)
}

// namedBy reports v naming name exactly, a leading slash ignored on both (§6.5).
func namedBy(v, name string) bool {
	n := strings.TrimPrefix(v, "/")
	return n != "" && n == strings.TrimPrefix(name, "/")
}

// matchesRecord is matches over an archive record (§6.5).
func matchesRecord(v string, r history.Record) bool {
	return namedBy(v, r.Container.GetName()) || matchesID(v, r.ID)
}

// collapse keeps the newest incarnation among one host's candidates that v names exactly: the live
// container holding the name, else the record with the largest last archived line, then removal
// time, then id. Matches by id or prefix are never ranked (D7).
func collapse(v string, found []candidate) []candidate {
	var named, out []candidate
	for _, m := range found {
		if namedBy(v, m.name()) {
			named = append(named, m)
		} else {
			out = append(out, m)
		}
	}
	if len(named) == 0 {
		return out
	}
	best := slices.MaxFunc(named, func(a, b candidate) int {
		switch {
		case a.c != nil || b.c != nil:
			return cmp.Compare(boolInt(a.c != nil), boolInt(b.c != nil))
		}
		return cmp.Or(cmp.Compare(a.archived.LastArchived, b.archived.LastArchived),
			cmp.Compare(a.archived.Removed, b.archived.Removed), cmp.Compare(a.archived.ID, b.archived.ID))
	})
	return append([]candidate{best}, out...)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// isHex reports a non-empty string of lower-case hex digits.
func isHex(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return s != ""
}

// isFullID reports a full 64-character lower-case hex id, the only form GetContainer is given
// (invariant 4; the agent refuses anything else).
func isFullID(id string) bool { return len(id) == fullIDLen && isHex(id) }

// resolveContainer resolves container on the named host or every viewable host, in §6.4's order:
// the argument, the host set (registry, then CanViewHost), each host's list, the match, then
// CanViewContainer on each match. It returns the single viewable match, whose id is the full id
// from its host's list, and the viewable hosts that could not be searched; it sets the record's
// ids. A name or prefix never reaches an agent read (spec L1-M6-B19 D19). With includeRemoved and
// the archive on, each host's worker also reads its archive state: a record not in the host's live
// list is an archive-only candidate, a failed state read leaves the host unsearched, and same-name
// incarnations on one host collapse to the newest (spec L1-M9-B27 D7, D8). Without it the lookup
// is the agents' alone.
func (s *server) resolveContainer(ctx context.Context, user auth.User, rec *callRecord, container, host string,
	includeRemoved bool) (candidate, []unsearchedHost, error) {
	if len(container) < 1 || len(container) > maxContainerArg {
		return candidate{}, nil, errInvalidName
	}
	hs, err := s.resolveHostSet(ctx, user, rec, host)
	if err != nil {
		return candidate{}, nil, err
	}
	var keepRecord recordFilter
	withArchive := includeRemoved && s.history != nil
	if withArchive {
		keepRecord = func(hostID string, live map[string]bool, r history.Record) (bool, error) {
			if live[r.ID] || !matchesRecord(container, r) {
				return false, nil
			}
			return s.authorizer.CanViewContainer(ctx, user, hostID, r.ID)
		}
	}
	results := s.listEach(ctx, user, hs, func(hostID string, c *messagingv1.ContainerSummary) (bool, error) {
		if !matches(container, c) {
			return false, nil
		}
		return s.authorizer.CanViewContainer(ctx, user, hostID, c.GetContainerId())
	}, keepRecord)
	if anyAuthz(results) {
		return candidate{}, nil, errInternal
	}
	if host != "" && results[0].err != nil && len(results[0].records) == 0 { // one named host: its failure is the call's (D11a)
		return candidate{}, nil, s.agentFailure(results[0].host.ID, results[0].err)
	}

	var found []candidate
	unsearched := []unsearchedHost{}
	for _, r := range results {
		switch {
		case r.err != nil:
			unsearched = append(unsearched, unsearchedHost{HostID: r.host.ID, Status: s.statusFields(r.host.ID).Status, Error: agentCode(r.err)})
		case r.archiveErr != nil:
			unsearched = append(unsearched, unsearchedHost{HostID: r.host.ID, Status: s.statusFields(r.host.ID).Status, Error: codeArchiveUnavailable})
		}
		var onHost []candidate
		for _, c := range r.items {
			onHost = append(onHost, candidate{host: r.host, c: c})
		}
		for i := range r.records {
			onHost = append(onHost, candidate{host: r.host, archived: &r.records[i]})
		}
		if withArchive {
			onHost = collapse(container, onHost)
		}
		found = append(found, onHost...)
	}
	switch {
	case len(found) == 0 && len(container) < minPrefixLen && isHex(strings.ToLower(container)):
		return candidate{}, nil, errPrefixTooShort
	case len(found) == 0:
		return candidate{}, nil, notFound(unsearched)
	case len(found) > 1:
		return candidate{}, nil, ambiguous(found)
	}

	m := found[0]
	id := m.id()
	rec.hostID, rec.containerID = m.host.ID, id
	if !isFullID(id) {
		return candidate{}, nil, errBadGateway
	}
	return m, unsearched, nil
}

// getContainer resolves in.Container, then asks only the single match for its detail.
func (s *server) getContainer(ctx context.Context, user auth.User, rec *callRecord, in getContainerIn) (any, bool, error) {
	m, unsearched, err := s.resolveContainer(ctx, user, rec, in.Container, in.Host, false)
	if err != nil {
		return nil, false, err
	}
	detail, err := s.requests.GetContainer(ctx, m.host.ID, m.c.GetContainerId())
	if err != nil {
		return nil, false, s.agentFailure(m.host.ID, err)
	}
	view, ok := cmodel.FromDetail(detail)
	if !ok {
		return nil, false, errBadGateway
	}
	return getContainerOut{HostID: m.host.ID, HostName: m.host.Name, Container: view, Unsearched: unsearched},
		len(unsearched) > 0, nil
}

// notFound names the hosts that could not be searched; they are viewable, so naming them reveals
// nothing (D16).
func notFound(unsearched []unsearchedHost) error {
	msg := msgNoMatch
	for i, u := range unsearched {
		sep := ", "
		if i == 0 {
			sep = "; not searched: "
		}
		msg += sep + u.HostID + " (" + u.Status + ")"
	}
	return &toolError{codeContainerNotFound, msg}
}

// ambiguous lists every viewable match's host, name and state, in registry then agent order; an
// archive-only match's state is removed, or archived when its agent did not answer (D8).
func ambiguous(found []candidate) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%d containers you may view match; call again with host or a longer id:", len(found))
	for _, m := range found {
		state := "archived"
		switch {
		case m.c != nil:
			state = cmodel.FromSummary(m.c).State
		case m.archived.Removed != 0:
			state = "removed"
		}
		fmt.Fprintf(&b, "\n- host %s, name %s, state %s", m.host.ID, m.name(), state)
	}
	return &toolError{codeAmbiguous, b.String()}
}
