package mcp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	cmodel "github.com/asadawan01/frondro/apps/backend/internal/containers"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Tool inputs; the SDK infers each schema, and a field without omitempty is required (§7 F5).
type (
	listHostsIn struct{}
	hostIn      struct {
		Host string `json:"host" jsonschema:"a host id from list_hosts"`
	}
	listContainersIn struct {
		Host           string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to list every host you may view"`
		State          string `json:"state,omitempty" jsonschema:"only containers in this state: created, running, paused, restarting, removing, exited, dead or unknown"`
		IncludeRemoved bool   `json:"include_removed,omitempty" jsonschema:"also list each host's removed containers that still have archived logs; default false"`
	}
	getContainerIn struct {
		Container string `json:"container" jsonschema:"a container name, full id, or id prefix of at least 12 hex characters"`
		Host      string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
	}
)

// hostView restates api's hostView: the JSON names match the REST views, and the six status
// fields come only from centrifugo.HostStatusFieldsOf (D-99).
type hostView struct {
	HostID      string `json:"hostId"`
	Name        string `json:"name"`
	Description string `json:"description"`
	centrifugo.HostStatusFields
}

// dockerView restates api's dockerView, from the agent's HostInfo.
type dockerView struct {
	EngineVersion     string `json:"engineVersion"`
	OS                string `json:"os"`
	Architecture      string `json:"architecture"`
	ContainersTotal   uint32 `json:"containersTotal"`
	ContainersRunning uint32 `json:"containersRunning"`
	ContainersPaused  uint32 `json:"containersPaused"`
	ContainersStopped uint32 `json:"containersStopped"`
}

type (
	listHostsOut struct {
		Hosts []hostView `json:"hosts"` // [] for none
	}
	hostDetail struct {
		hostView
		Docker dockerView `json:"docker"`
	}
	getHostOut struct {
		Host hostDetail `json:"host"`
	}
	// hostContainers is one host of list_containers: its containers, or the per-host error (D15).
	hostContainers struct {
		hostView
		Containers []cmodel.Summary `json:"containers"`      // [] when none; null when Error is set
		Error      string           `json:"error,omitempty"` // an agentCode
		// include_removed only (spec L1-M9-B27 D17): absent without it, [] when there are none.
		Removed        *[]archivedView `json:"removed,omitempty"`
		RemovedOmitted int             `json:"removedOmitted,omitempty"` // removed records that did not fit
		ArchiveError   string          `json:"archiveError,omitempty"`   // archive_disabled | archive_unavailable | internal_error
	}
	listContainersOut struct {
		Hosts []hostContainers `json:"hosts"` // registry file order
	}
)

// containerStates is the closed state vocabulary of containers.Summary (D11b).
var containerStates = []string{"created", "running", "paused", "restarting", "removing", "exited", "dead", cmodel.StateUnknown}

// statusFields renders hostID's six status fields from two in-memory reads (spec L1-M2-B06 R2).
func (s *server) statusFields(hostID string) centrifugo.HostStatusFields {
	rec, seen := s.records.Get(hostID)
	return centrifugo.HostStatusFieldsOf(s.status.Status(hostID), rec, seen)
}

func (s *server) view(h hosts.Host) hostView {
	return hostView{HostID: h.ID, Name: h.Name, Description: h.Description, HostStatusFields: s.statusFields(h.ID)}
}

// viewableHosts is the registry in file order, filtered by CanViewHost. A store or authz error
// fails the call: a host whose visibility is undetermined must not appear (D8).
func (s *server) viewableHosts(ctx context.Context, user auth.User) ([]hosts.Host, error) {
	registered, err := s.hosts.List(ctx)
	if err != nil {
		return nil, errInternal
	}
	out := make([]hosts.Host, 0, len(registered))
	for _, h := range registered {
		allowed, err := s.authorizer.CanViewHost(ctx, user, h.ID)
		if err != nil {
			return nil, errInternal
		}
		if allowed {
			out = append(out, h)
		}
	}
	return out, nil
}

// resolveHost reads hostID from the registry, which validates it, and then checks CanViewHost, so
// an unregistered or hidden host never reaches NATS. Both get the same error (D9, D14).
func (s *server) resolveHost(ctx context.Context, user auth.User, rec *callRecord, hostID string) (hosts.Host, error) {
	host, err := s.hosts.Get(ctx, hostID)
	switch {
	case errors.Is(err, subjects.ErrInvalidHostID):
		return hosts.Host{}, errInvalidHost
	case errors.Is(err, hosts.ErrHostNotFound):
		return hosts.Host{}, errHostNotFound
	case err != nil:
		return hosts.Host{}, errInternal
	}
	rec.hostID = host.ID
	allowed, err := s.authorizer.CanViewHost(ctx, user, host.ID)
	switch {
	case err != nil:
		return hosts.Host{}, errInternal
	case !allowed:
		return hosts.Host{}, errHostNotFound
	}
	return host, nil
}

// resolveHostSet is the hosts a list or lookup asks: the one named host, or every viewable host.
func (s *server) resolveHostSet(ctx context.Context, user auth.User, rec *callRecord, hostID string) ([]hosts.Host, error) {
	if hostID == "" {
		return s.viewableHosts(ctx, user)
	}
	host, err := s.resolveHost(ctx, user, rec, hostID)
	if err != nil {
		return nil, err
	}
	return []hosts.Host{host}, nil
}

// agentFailure maps a single-host agent error to its tool error (§6.6); an unreachable host's
// message names its derived status (D11a).
func (s *server) agentFailure(hostID string, err error) error {
	switch agentCode(err) {
	case codeCanceled:
		return errCanceled
	case codeContainerNotFound:
		return &toolError{codeContainerNotFound, msgNoMatch}
	case codeHostUnavailable:
		return &toolError{codeHostUnavailable, fmt.Sprintf("host %s did not answer (status %s)", hostID, s.statusFields(hostID).Status)}
	case codeBusy:
		return errBusy
	case codeBadGateway:
		return errBadGateway
	default:
		return errInternal
	}
}

// listHosts answers from the registry and memory, with no agent call.
func (s *server) listHosts(ctx context.Context, user auth.User, _ *callRecord, _ listHostsIn) (any, bool, error) {
	viewable, err := s.viewableHosts(ctx, user)
	if err != nil {
		return nil, false, err
	}
	out := listHostsOut{Hosts: make([]hostView, 0, len(viewable))}
	for _, h := range viewable {
		out.Hosts = append(out.Hosts, s.view(h))
	}
	return out, false, nil
}

// getHost is the registry record, the status fields and the agent's live Docker summary, asked
// only after the host is resolved and viewable.
func (s *server) getHost(ctx context.Context, user auth.User, rec *callRecord, in hostIn) (any, bool, error) {
	host, err := s.resolveHost(ctx, user, rec, in.Host)
	if err != nil {
		return nil, false, err
	}
	info, err := s.requests.GetHostInfo(ctx, host.ID)
	if err != nil {
		return nil, false, s.agentFailure(host.ID, err)
	}
	return getHostOut{Host: hostDetail{hostView: s.view(host), Docker: dockerView{
		EngineVersion:     info.GetDockerVersion(),
		OS:                info.GetOs(),
		Architecture:      info.GetArchitecture(),
		ContainersTotal:   info.GetContainersTotal(),
		ContainersRunning: info.GetContainersRunning(),
		ContainersPaused:  info.GetContainersPaused(),
		ContainersStopped: info.GetContainersStopped(),
	}}}, false, nil
}

// listContainers lists one host or every viewable host in parallel. Every item passes
// CanViewContainer before the state filter, and an agent failure is that host's entry, never the
// call's (D15).
func (s *server) listContainers(ctx context.Context, user auth.User, rec *callRecord, in listContainersIn) (any, bool, error) {
	if in.State != "" && !slices.Contains(containerStates, in.State) {
		return nil, false, errInvalidState
	}
	hs, err := s.resolveHostSet(ctx, user, rec, in.Host)
	if err != nil {
		return nil, false, err
	}
	var keepRecord recordFilter
	if in.IncludeRemoved && s.history != nil {
		keepRecord = func(hostID string, _ map[string]bool, r history.Record) (bool, error) {
			if r.Removed == 0 { // a live record is listed above (B26 D19)
				return false, nil
			}
			return s.authorizer.CanViewContainer(ctx, user, hostID, r.ID)
		}
	}
	results := s.listEach(ctx, user, hs, func(hostID string, c *messagingv1.ContainerSummary) (bool, error) {
		allowed, err := s.authorizer.CanViewContainer(ctx, user, hostID, c.GetContainerId())
		if err != nil || !allowed {
			return false, err
		}
		return in.State == "" || cmodel.FromSummary(c).State == in.State, nil
	}, keepRecord)
	if anyAuthz(results) {
		return nil, false, errInternal
	}
	out, partial := listContainersOut{Hosts: make([]hostContainers, 0, len(results))}, false
	for _, r := range results {
		entry := hostContainers{hostView: s.view(r.host)}
		if r.err != nil {
			entry.Error, partial = agentCode(r.err), true
		} else {
			entry.Containers = make([]cmodel.Summary, 0, len(r.items))
			for _, c := range r.items {
				entry.Containers = append(entry.Containers, cmodel.FromSummary(c))
			}
		}
		if in.IncludeRemoved {
			entry.Removed, entry.RemovedOmitted = &[]archivedView{}, len(r.records)
			switch {
			case s.history == nil:
				entry.ArchiveError = codeArchiveDisabled
			case r.archiveErr != nil:
				entry.ArchiveError, partial = codeArchiveUnavailable, true
				if !storeDown(r.archiveErr) {
					entry.ArchiveError = codeInternal
				}
			}
		}
		out.Hosts = append(out.Hosts, entry)
	}
	if in.IncludeRemoved {
		if err := fitRemoved(&out, results); err != nil {
			return nil, false, errInternal
		}
	}
	return out, partial, nil
}

// fitRemoved fills each host's removed list from its records, newest last archived line first
// across all hosts, into what the live listing leaves of maxReplyBytes; removedOmitted counts the
// rest per host (D17). The envelope counts every host's removedOmitted at its widest.
func fitRemoved(out *listContainersOut, results []hostResult) error {
	envelope, err := envelopeSize(out)
	if err != nil {
		return err
	}
	type ref struct {
		host int
		r    history.Record
	}
	var all []ref
	for i, r := range results {
		for _, rec := range r.records {
			all = append(all, ref{i, rec})
		}
	}
	slices.SortStableFunc(all, func(a, b ref) int {
		return cmp.Or(cmp.Compare(b.r.LastArchived, a.r.LastArchived), cmp.Compare(a.r.ID, b.r.ID))
	})
	room := maxReplyBytes - envelope
	for _, a := range all {
		v := newArchivedView(a.r)
		b, err := json.Marshal(v)
		if err != nil || len(b)+1 > room {
			return nil // the first that does not fit ends the run; the rest stay counted
		}
		room -= len(b) + 1
		h := &out.Hosts[a.host]
		*h.Removed = append(*h.Removed, v)
		h.RemovedOmitted--
	}
	return nil
}

// hostResult is one host's fan-out answer: the kept items in agent order, or the agent error, or
// an errAuthz the caller turns into a failed call after the join (D8). With include_removed it
// also holds the host's archive records the caller kept, or the state read's failure (B27 D8, D17).
type hostResult struct {
	host       hosts.Host
	items      []*messagingv1.ContainerSummary
	err        error
	records    []history.Record
	archiveErr error // never history.ErrNotArchived, which is no record
}

// recordFilter keeps a host's archive records for a lookup or listing with include_removed; live
// holds the ids of the host's live list, nil when its agent did not answer (spec L1-M9-B27 D8).
type recordFilter func(hostID string, live map[string]bool, r history.Record) (bool, error)

// listEach asks every host in hs for its containers, in parallel, under ctx (the call-budget
// context), and keeps what keep accepts; with keepRecord, each worker also reads its host's archive
// state as user. Results are indexed like hs. It returns after every worker has finished, and one
// host's slowness or failure never delays or fails another's entry (invariant 9). The slots are
// this call's own, D-101's shape (D4).
func (s *server) listEach(ctx context.Context, user auth.User, hs []hosts.Host,
	keep func(hostID string, c *messagingv1.ContainerSummary) (bool, error), keepRecord recordFilter) []hostResult {
	return eachHost(hs, func(h hosts.Host) hostResult { return s.listOne(ctx, user, h, keep, keepRecord) })
}

// eachHost runs one for every host in hs in parallel, on this call's own slots, and returns after
// every worker has finished, with results indexed like hs (invariant 9; D4).
func eachHost(hs []hosts.Host, one func(h hosts.Host) hostResult) []hostResult {
	out := make([]hostResult, len(hs))
	if len(hs) == 0 {
		return out
	}
	slots := make(chan struct{}, min(len(hs), maxParallelHosts))
	var wg sync.WaitGroup
	for i, h := range hs {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			out[i] = one(h)
		})
	}
	wg.Wait()
	return out
}

// archivedOn is hostID's archive records as user, those keep accepts, in Archived's order (newest
// last archived line first). Its error is the state read's, history.ErrNotArchived for a host with
// no record; an authorizer failure, MCP's or history's, is an *errAuthz.
func (s *server) archivedOn(ctx context.Context, user auth.User, hostID string, live map[string]bool, keep recordFilter) ([]history.Record, error) {
	recs, err := s.history.Archived(ctx, user, hostID)
	switch {
	case errors.Is(err, history.ErrAuthz):
		return nil, &errAuthz{err}
	case err != nil:
		return nil, err
	}
	var out []history.Record
	for _, r := range recs {
		ok, err := keep(hostID, live, r)
		if err != nil {
			return nil, &errAuthz{err}
		}
		if ok {
			out = append(out, r)
		}
	}
	return out, nil
}

func (s *server) listOne(ctx context.Context, user auth.User, h hosts.Host,
	keep func(hostID string, c *messagingv1.ContainerSummary) (bool, error), keepRecord recordFilter) hostResult {
	r := hostResult{host: h}
	var live map[string]bool
	if list, err := s.requests.ListContainers(ctx, h.ID); err != nil {
		r.err = err
	} else {
		live = make(map[string]bool, len(list))
		for _, c := range list {
			live[c.GetContainerId()] = true
			ok, err := keep(h.ID, c)
			if err != nil {
				return hostResult{host: h, err: &errAuthz{err}}
			}
			if ok {
				r.items = append(r.items, c)
			}
		}
	}
	if keepRecord == nil {
		return r
	}
	recs, err := s.archivedOn(ctx, user, h.ID, live, keepRecord)
	switch {
	case isAuthz(err):
		return hostResult{host: h, err: err}
	case errors.Is(err, history.ErrNotArchived):
	case err != nil:
		r.archiveErr = err
	}
	r.records = recs
	return r
}

func anyAuthz(results []hostResult) bool {
	return slices.ContainsFunc(results, func(r hostResult) bool { return isAuthz(r.err) })
}
