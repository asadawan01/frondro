// Package history is the log-history read model (L1 🔶22; L1_SCOPE.md §3.4.18; spec L1-M9-B26):
// the host's OBS_ARCHIVE_STATE document read by the exact direct get (D-146), the chain of earlier
// containers under the linking rules (D16), paging, the histogram and the export across that chain
// over one logstore.Reader (D-149), and the per-member authorization cut (D9). The REST routes
// (package api) and the MCP tools (L1-M9-B27) share one Service, so the store's read pool is the
// process's (D13).
//
// It never logs: callers log one line per failed request. No error carries a line, a search term
// or a cursor. Every read is bounded: the state read by stateReadTimeout, a page or histogram by
// maxReaderCalls and the caller's deadline (D12), an export by the line cap and exportMaxDuration
// (invariant 5). Nothing is cached and nothing is shared between hosts (invariant 9).
package history

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const (
	maxReaderCalls    = 4                // Reader calls per page or histogram request (D12)
	exportMaxDuration = 15 * time.Minute // one export's wall-clock cap (D12)
)

// The errors the routes map (spec §6.1). logstore's sentinels pass through %w-wrapped: ErrBusy is
// 503 busy; ErrUnavailable, ErrQueryTimeout, ErrAuth and context.DeadlineExceeded are 503
// archive_unavailable.
var (
	ErrNotArchived      = errors.New("history: container not archived")        // 404 archive_disabled (D3)
	ErrStateUnavailable = errors.New("history: archive state unavailable")     // 503 archive_unavailable
	ErrCursorScope      = errors.New("history: cursor outside the chain")      // 400 invalid_cursor (D8)
	ErrAuthz            = errors.New("history: authorization check failed")    // 500 internal_error (D9)
	ErrInvalidRange     = errors.New("history: from is not before to")         // 400 invalid_range
	ErrInvalidConfig    = errors.New("history: invalid service configuration") // New
)

// errExportTime is the cause of the export context's own deadline (exportMaxDuration).
var errExportTime = errors.New("history: export reached its time cap")

// StateSource reads one host's archive document. A missing document is an empty one, not an error.
type StateSource interface {
	State(ctx context.Context, hostID string) (*messagingv1.ArchiveState, error)
}

// Config is the Service's collaborators and bounds.
type Config struct {
	Reader logstore.Reader
	// Searcher reads many containers in one query (spec L1-M9-W22 D1); nil is Reader's own when the
	// Reader is one, as the store's and historytest's are. With none, Search and SearchHistogram fail.
	Searcher       logstore.Searcher
	State          StateSource
	Authorizer     authz.Authorizer
	QueryTimeout   time.Duration // logstore Config.QueryTimeout: the D12 hop rule
	ExportMaxLines int           // logstore Config.ExportMaxLines: one cap across the chain
	// ExportMaxDuration is the export's time cap; zero is exportMaxDuration (15 min).
	ExportMaxDuration time.Duration
}

// Service is the history read model; one per process (D13).
type Service struct {
	reader       logstore.Reader
	searcher     logstore.Searcher // nil: the two search methods answer ErrInvalidConfig
	state        StateSource
	authorizer   authz.Authorizer
	queryTimeout time.Duration
	exportMax    int
	exportTime   time.Duration
	now          func() time.Time
}

// New checks every collaborator and bound; a nil one or a non-positive bound is ErrInvalidConfig.
func New(cfg Config) (*Service, error) {
	if cfg.ExportMaxDuration == 0 {
		cfg.ExportMaxDuration = exportMaxDuration
	}
	if cfg.Reader == nil || cfg.State == nil || cfg.Authorizer == nil || cfg.QueryTimeout <= 0 || cfg.ExportMaxLines <= 0 || cfg.ExportMaxDuration < 0 {
		return nil, ErrInvalidConfig
	}
	if cfg.Searcher == nil {
		cfg.Searcher, _ = cfg.Reader.(logstore.Searcher)
	}
	return &Service{reader: cfg.Reader, searcher: cfg.Searcher, state: cfg.State, authorizer: cfg.Authorizer, queryTimeout: cfg.QueryTimeout,
		exportMax: cfg.ExportMaxLines, exportTime: cfg.ExportMaxDuration, now: time.Now}, nil
}

// Query names the path container and narrows every read. Chain false stays on it (D7).
type Query struct {
	HostID, ContainerID string
	Filter              logstore.Filter
	Chain               bool
}

// PageRequest asks for Limit rows (1–1000) in exactly one mode.
type PageRequest struct {
	Query
	Limit                 int
	Before, After, Around *logstore.Cursor
	At                    *time.Time
	// Until and Since (L1-M9-B27 D4) are before and after by time across the chain: Until T reads the newest rows
	// stamped at or before T, Since T the oldest stamped at or after T, each from the member At T would choose.
	// The REST routes never set them. Since before 1 ns is ErrInvalidRange.
	Until, Since *time.Time
}

// HistogramRequest counts [From, To) into Buckets; nil bounds take the spec §6.6 defaults.
type HistogramRequest struct {
	Query
	From, To *time.Time
	Buckets  int
}

// ExportRequest streams [From, To) oldest first; nil bounds take the spec §6.6 defaults.
type ExportRequest struct {
	Query
	From, To *time.Time
}

// Record is one archived container as the document holds it.
type Record struct {
	ID                                   string                        // 64 lowercase hex; other ids are skipped
	Container                            *messagingv1.ArchiveContainer // never nil (empty when absent)
	FirstArchived, LastArchived, Removed int64                         // unix ns; Removed 0 while it exists
}

// Line is one stored row of one chain member.
type Line struct {
	ContainerID string
	Entry       logstore.Entry
}

// Divider sits between two chain members; its cursors resume on either side of it (§6.4).
type Divider struct {
	Older                    Record          // the earlier container
	OlderCursor, NewerCursor logstore.Cursor // endCursor(Older), startCursor(the newer member)
}

// Item is exactly one of a line or a divider.
type Item struct {
	Line    *Line
	Divider *Divider
}

// StartReason says why a page reached the start of history (D6).
type StartReason string

const (
	ReasonContainerStart StartReason = "container-start"
	ReasonAmbiguous      StartReason = "ambiguous-predecessor"
	ReasonRetention      StartReason = "retention"
	ReasonArchiveStart   StartReason = "archive-start" // valid, never emitted: nothing stored records it (D6, R4)
	// ReasonChainLimit: the chain reached maxChainMembers with a further viewable link (spec
	// L2-M4-B10 D5, D6). Only ResolveChain emits it; a log page never does.
	ReasonChainLimit StartReason = "chain-limit"
)

// Page is one page across the chain, ascending.
type Page struct {
	Items        []Item
	Older, Newer *logstore.Cursor
	ReachedStart bool
	StartReason  StartReason // "" unless ReachedStart
	Candidates   []Record    // only with ReasonAmbiguous
	ScannedTo    *time.Time
	Container    Record // the path container
}

// Histogram is the chain's per-stream counts over identical buckets.
type Histogram struct {
	From, To  time.Time
	Step      time.Duration
	Buckets   []logstore.Bucket
	Total     uint64
	ScannedTo *time.Time
}

// ExportResult is how an export ended: Truncated is "", "lines" or "time".
type ExportResult struct {
	Lines     int
	Truncated string
}

// chain is one request's resolved chain: members[0] is the path container, each next one the
// previous one's predecessor; reason and candidates say why it stops after the last.
type chain struct {
	host       string
	members    []Record
	reason     StartReason
	candidates []Record
}

func (ch *chain) last() int { return len(ch.members) - 1 }

// records parses a document: ids that are not 64 lowercase hex, and repeats, are skipped.
func records(st *messagingv1.ArchiveState) []Record {
	out := make([]Record, 0, len(st.GetContainers()))
	seen := map[string]bool{}
	for _, r := range st.GetContainers() {
		id := r.GetContainerId()
		if !fullID(id) || seen[id] {
			continue
		}
		seen[id] = true
		c := r.GetContainer()
		if c == nil {
			c = &messagingv1.ArchiveContainer{}
		}
		out = append(out, Record{ID: id, Container: c, FirstArchived: r.GetFirstArchivedUnixNano(),
			LastArchived: r.GetLastArchivedUnixNano(), Removed: r.GetRemovedUnixNano()})
	}
	return out
}

// fullID is the archive's container key: 64 lowercase hex (logstore key.go).
func fullID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if (id[i] < '0' || id[i] > '9') && (id[i] < 'a' || id[i] > 'f') {
			return false
		}
	}
	return true
}

// canView is CanViewContainer with its error wrapped as ErrAuthz (D9).
func (s *Service) canView(ctx context.Context, u auth.User, hostID, id string) (bool, error) {
	ok, err := s.authorizer.CanViewContainer(ctx, u, hostID, id)
	if err != nil {
		return false, fmt.Errorf("%w: container %s: %w", ErrAuthz, id, err)
	}
	return ok, nil
}

// resolve reads the host's document once and builds the chain from the path container (§6.5)
// over the authorization cut: a denied member ends the chain as if nothing linked, and a denied
// candidate is dropped (D9). The path container itself is the caller's to authorize (the route
// guard; the MCP tool's own check). No record of it is ErrNotArchived (D3).
func (s *Service) resolve(ctx context.Context, u auth.User, q Query) (*chain, error) {
	ch, l, err := s.start(ctx, q.HostID, q.ContainerID)
	if err != nil {
		return nil, err
	}
	if !q.Chain {
		return ch, nil
	}
	if err := s.walk(ctx, u, q.HostID, l, ch, nil); err != nil {
		return nil, err
	}
	return ch, nil
}

// start reads the host's document once and returns the chain of the path container alone, and
// the linker over the document's records.
func (s *Service) start(ctx context.Context, hostID, containerID string) (*chain, *linker, error) {
	st, err := s.state.State(ctx, hostID)
	if err != nil {
		return nil, nil, err
	}
	recs := records(st)
	i := slices.IndexFunc(recs, func(r Record) bool { return r.ID == containerID })
	if i < 0 {
		return nil, nil, ErrNotArchived
	}
	return &chain{host: hostID, members: []Record{recs[i]}, reason: ReasonContainerStart}, newLinker(recs), nil
}

// walkBound stops a walk early (spec L2-M4-B10 D5): at a member starting at or before since (the
// chain covers the range: no reason), or before a link that would exceed max members (chain-limit).
type walkBound struct {
	since int64 // unix ns
	max   int
}

// walk extends ch from its last member over the authorization cut until nothing links; b nil
// walks the whole chain (the log routes' walk).
func (s *Service) walk(ctx context.Context, u auth.User, hostID string, l *linker, ch *chain, b *walkBound) error {
	for {
		m := ch.members[ch.last()]
		if b != nil && m.Start() <= b.since {
			ch.reason = ""
			return nil
		}
		link, candidates := l.predecessor(m)
		if link == nil {
			for _, c := range candidates {
				ok, err := s.canView(ctx, u, hostID, c.ID)
				if err != nil {
					return err
				}
				if ok {
					ch.candidates = append(ch.candidates, c)
				}
			}
			if len(ch.candidates) > 0 { // every candidate denied reads as nothing linked
				ch.reason = ReasonAmbiguous
			}
			return nil
		}
		ok, err := s.canView(ctx, u, hostID, link.ID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if b != nil && len(ch.members) == b.max {
			ch.reason = ReasonChainLimit
			return nil
		}
		ch.members = append(ch.members, *link)
	}
}

// maxChainMembers is the most members ResolveChain returns (spec L2-M4-B10 D5); equal to
// metricstore.MaxMembers.
const maxChainMembers = 32

// Start is the record's creation, else its first archived instant (unix ns; 0 when neither)
// (spec L2-M4-B10 D4).
func (r Record) Start() int64 {
	if c := r.Container.GetCreatedUnixNano(); c != 0 {
		return c
	}
	return r.FirstArchived
}

// Lineage is one container's chain for a read outside the log store (spec L2-M4-B10).
type Lineage struct {
	Members     []Record    // newest first: [0] the path container, each next the previous one's predecessor
	StartReason StartReason // "" when the oldest member starts at or before since: the chain covers the range
	Candidates  []Record    // only with ReasonAmbiguous: the viewable immediate candidates, newest first
}

// ResolveChain reads the host's archive document once and walks the chain from containerID back
// over the authorization cut (a denied link ends it as if nothing linked; a denied candidate is
// dropped), stopping once a member starts at or before since, or at maxChainMembers with
// ReasonChainLimit. The path container is the caller's to authorize. Errors: ErrNotArchived, the
// state source's (ErrStateUnavailable), ErrAuthz, ctx's.
func (s *Service) ResolveChain(ctx context.Context, u auth.User, hostID, containerID string, since time.Time) (Lineage, error) {
	ch, l, err := s.start(ctx, hostID, containerID)
	if err != nil {
		return Lineage{}, err
	}
	if err := s.walk(ctx, u, hostID, l, ch, &walkBound{since: since.UnixNano(), max: maxChainMembers}); err != nil {
		return Lineage{}, err
	}
	return Lineage{Members: ch.members, StartReason: ch.reason, Candidates: ch.candidates}, nil
}

// Archived is the host's archived containers the user may view, newest last line first, then by
// id (D19). A document with no record is ErrNotArchived (D3); one whose records are all denied is
// an empty list.
func (s *Service) Archived(ctx context.Context, u auth.User, hostID string) ([]Record, error) {
	st, err := s.state.State(ctx, hostID)
	if err != nil {
		return nil, err
	}
	recs := records(st)
	if len(recs) == 0 {
		return nil, ErrNotArchived
	}
	out := make([]Record, 0, len(recs))
	for _, r := range recs {
		ok, err := s.canView(ctx, u, hostID, r.ID)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b Record) int {
		return cmp.Or(cmp.Compare(b.LastArchived, a.LastArchived), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}
