// Package agents is the backend's agent registry and the heartbeat consumer that feeds it
// (L1_SCOPE.md §3.4.1; L1_DESIGN.md §5). The consumer holds one plain Core NATS subscription
// on subjects.AgentHeartbeatAll, so every backend replica sees every host; the registry keeps,
// per registered host, the newest accepted heartbeat and a bounded session history. status.go
// derives each host's status from it on a timer and on every accepted heartbeat, and sets the
// host_status and active_agent_heartbeats metrics (spec L1-M2-B05); publishing and REST are
// L1-M2-B06's.
//
// Invariant 5 — every async boundary is bounded: the subscription's pending buffer
// (heartbeatPendingMsgs, heartbeatPendingBytes), the record map (only hosts that passed
// admission.CheckRegistered get one), maxSessionsPerHost sessions per host, maxIdentityBytes
// per identity string, and the log limiter's key cap.
//
// Invariant 6 — the transport split: heartbeats are Core NATS and droppable. Nothing here is
// durable, acked, replayed or queue-grouped; TestHeartbeatPathIsPlainCoreNATS guards the
// imports and calls (spec D3).
//
// Invariant 8 — the subject names the host: the consumer runs admission.Parse, decode,
// admission.Match and admission.CheckRegistered before the registry sees anything, and every
// count is keyed by the subject's host (D-94).
//
// Invariant 9 — one subscription and one handler serve every host, so the handler does O(1)
// work with no I/O and the registry's one lock covers O(1) map work only; no log line or
// callback runs under it (spec D10; the residual under a sustained flood is spec R1).
//
// D7 — "newest" is receive order. Each accepted heartbeat overwrites its host's latest fields
// whatever its sent_at; the receive time is the backend clock, kept raw with its monotonic
// reading. There is no store and no replay: the registry starts empty on every process start.
package agents

import (
	"cmp"
	"slices"
	"strings"
	"sync"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const (
	maxSessionsPerHost = 4  // D8; not configuration
	maxIdentityBytes   = 64 // D6; each identity string is cut to this many bytes of valid UTF-8
)

// Liveness is one registered host's newest accepted heartbeat, as this backend received it
// (D6, D7).
type Liveness struct {
	HostID           string        // the subject's verified host
	ReceivedAt       time.Time     // backend clock, raw cfg.Now() (monotonic reading kept); render with .UTC()
	SentAt           time.Time     // agent clock, UTC; zero when sent_at_unix_nano <= 0
	ClockOffset      time.Duration // ReceivedAt.UnixNano() - sent_at_unix_nano (D9); 0 when unknown
	ClockOffsetKnown bool

	// Each identity string is at most maxIdentityBytes of valid UTF-8.
	AgentID, AgentVersion, SessionID string

	Docker messagingv1.DockerConnectivity // raw; only CONNECTED means connected (R6)

	// Fields 8, 9 and 12, then 10, 11 and 13; the totals reset with the session.
	ActiveLogStreams, ActiveStatsStreams, ActiveStreamLeases                uint32
	LogEntriesDroppedTotal, QueueOverflowTotal, JetStreamPublishErrorsTotal uint64

	Archive ArchiveCollector // field 14 (spec L1-M9-W21 D1); gauges, so nothing resets with the session
	Metrics MetricsPublisher // field 15 (spec L2-M2-B05 D7); its totals reset with the session

	Sessions []Session // newest LastReceivedAt first, len ≤ maxSessionsPerHost (D8)
}

// ArchiveCollector is a heartbeat's archive_collector (telemetry.proto field 14; spec L1-M9-W21 D1).
// Reported is false when the heartbeat carried none: an agent older than the field.
type ArchiveCollector struct {
	Reported                                                bool
	MaxContainers, Following, Backfilling, Drained, OverCap uint32
}

// MetricsPublisher is a heartbeat's metrics_publisher (telemetry.proto field 15; spec L2-M2-B05 D7e).
// Reported is false when the heartbeat carried none: an agent older than the field. ResolutionMs 0
// is a publisher that is off (D-188).
type MetricsPublisher struct {
	Reported                                                  bool
	ResolutionMs                                              uint32
	BatchesPublishedTotal, BatchesDroppedTotal, BufferedBytes uint64
}

// Session is one session_id seen for a host since this backend started (D8). First and last
// receive times let a reader tell interleaved sessions (a duplicate agent) from consecutive
// ones (a restart).
type Session struct {
	ID                              string
	FirstReceivedAt, LastReceivedAt time.Time
	Heartbeats                      uint64
	PublishErrorsTotal              uint64    // field 13 on this session's latest heartbeat (spec L1-M2-B05 D5)
	PublishErrorsRoseAt             time.Time // receive time of the latest heartbeat whose total exceeded the session's previous; zero = never
}

// Registry is the in-memory agent registry. Only this package's consumer writes it (observe),
// and RetainHosts from the host reload removes from it; readers get deep copies (D20). Safe for
// concurrent use.
type Registry struct {
	mu    sync.Mutex
	hosts map[string]*Liveness
}

// NewRegistry returns an empty registry: nothing survives a restart (D7).
func NewRegistry() *Registry {
	return &Registry{hosts: map[string]*Liveness{}}
}

// Get returns a copy of hostID's record. false means no heartbeat from it has been accepted
// since this process started, which a reader maps to unknown.
func (r *Registry) Get(hostID string) (Liveness, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.hosts[hostID]
	if !ok {
		return Liveness{}, false
	}
	return rec.clone(), true
}

// RetainHosts drops the record of every host keep refuses and returns how many it dropped: the
// host reload's hosts.Holder, so a re-added host reads unknown until its first heartbeat rather
// than its old status (spec L1-M3-B14 D9; spec L1-M2-B05 H4's Forget). It holds r.mu for map work
// only, as observe does.
func (r *Registry) RetainHosts(keep func(hostID string) bool) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for id := range r.hosts {
		if !keep(id) {
			delete(r.hosts, id)
			n++
		}
	}
	return n
}

// Snapshot returns a copy of every record, sorted by HostID. It is O(registered hosts).
func (r *Registry) Snapshot() []Liveness {
	r.mu.Lock()
	out := make([]Liveness, 0, len(r.hosts))
	for _, rec := range r.hosts {
		out = append(out, rec.clone())
	}
	r.mu.Unlock()
	slices.SortFunc(out, func(a, b Liveness) int { return cmp.Compare(a.HostID, b.HostID) })
	return out
}

// observation is what observe hands back for the caller to log after the lock is released
// (D10, D11).
type observation struct {
	rec            Liveness // copy, for the log line
	first          bool     // first accepted heartbeat for this host since start
	sessionChanged bool     // SessionID differs from the previous latest
	prevSession    string
}

// observe is the only writer. handle calls it after admission, with the subject's verified
// host and the receive time taken first thing in handle. It holds r.mu for O(1) work: the
// session list is at most maxSessionsPerHost long.
func (r *Registry) observe(hostID string, hb *messagingv1.AgentHeartbeat, recv time.Time) observation {
	next := Liveness{
		HostID:                      hostID,
		ReceivedAt:                  recv,
		AgentID:                     clampIdentity(hb.GetAgentId()),
		AgentVersion:                clampIdentity(hb.GetAgentVersion()),
		SessionID:                   clampIdentity(hb.GetSessionId()),
		Docker:                      hb.GetDockerConnectivity(),
		ActiveLogStreams:            hb.GetActiveLogStreams(),
		ActiveStatsStreams:          hb.GetActiveStatsStreams(),
		ActiveStreamLeases:          hb.GetActiveStreamLeases(),
		LogEntriesDroppedTotal:      hb.GetLogEntriesDroppedTotal(),
		QueueOverflowTotal:          hb.GetQueueOverflowTotal(),
		JetStreamPublishErrorsTotal: hb.GetJetstreamPublishErrorsTotal(),
	}
	if a := hb.GetArchiveCollector(); a != nil {
		next.Archive = ArchiveCollector{
			Reported: true, MaxContainers: a.GetMaxContainers(), Following: a.GetFollowing(),
			Backfilling: a.GetBackfilling(), Drained: a.GetDrained(), OverCap: a.GetOverCap(),
		}
	}
	if m := hb.GetMetricsPublisher(); m != nil {
		next.Metrics = MetricsPublisher{
			Reported: true, ResolutionMs: m.GetResolutionMs(), BatchesPublishedTotal: m.GetBatchesPublishedTotal(),
			BatchesDroppedTotal: m.GetBatchesDroppedTotal(), BufferedBytes: m.GetBufferedBytes(),
		}
	}
	// D9: an unset or non-positive sent_at is an unknown offset, never an agent at the epoch.
	if sent := hb.GetSentAtUnixNano(); sent > 0 {
		next.SentAt = time.Unix(0, sent).UTC()
		next.ClockOffset = time.Duration(recv.UnixNano() - sent)
		next.ClockOffsetKnown = true
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	obs := observation{}
	prev, known := r.hosts[hostID]
	if known {
		obs.prevSession = prev.SessionID
		obs.sessionChanged = prev.SessionID != next.SessionID
		next.Sessions = prev.Sessions
	} else {
		obs.first = true
	}
	next.Sessions = touchSession(next.Sessions, next.SessionID, recv, next.JetStreamPublishErrorsTotal)
	if known {
		*prev = next
	} else {
		r.hosts[hostID] = &next
	}
	obs.rec = next.clone()
	return obs
}

// touchSession records one heartbeat of session id at recv. The touched entry moves to the
// front, so the list stays ordered by LastReceivedAt, newest first, in receive order; a new
// session beyond maxSessionsPerHost evicts the tail, the oldest LastReceivedAt (D8).
//
// publishErrors is field 13. A session's first heartbeat is its baseline; a later total above
// that same session's previous one is a rise at recv, and a lower total is a new baseline. Totals
// are compared per session because they reset with it (spec L1-M2-B05 D5).
func touchSession(sessions []Session, id string, recv time.Time, publishErrors uint64) []Session {
	i := slices.IndexFunc(sessions, func(s Session) bool { return s.ID == id })
	var s Session
	if i < 0 {
		s = Session{ID: id, FirstReceivedAt: recv}
		if len(sessions) == maxSessionsPerHost {
			sessions = sessions[:maxSessionsPerHost-1]
		}
		sessions = append(sessions, Session{})
		i = len(sessions) - 1
	} else {
		s = sessions[i]
		if publishErrors > s.PublishErrorsTotal {
			s.PublishErrorsRoseAt = recv
		}
	}
	s.PublishErrorsTotal = publishErrors
	s.LastReceivedAt = recv
	s.Heartbeats++
	copy(sessions[1:i+1], sessions[:i])
	sessions[0] = s
	return sessions
}

// clone is a deep copy: the returned record shares no memory with the registry.
func (l *Liveness) clone() Liveness {
	c := *l
	c.Sessions = slices.Clone(l.Sessions)
	return c
}

// clampIdentity cuts an agent-supplied string to maxIdentityBytes of valid UTF-8 (D6). A cut
// string is copied, so the record never pins a large payload string's backing memory.
func clampIdentity(s string) string {
	if len(s) <= maxIdentityBytes {
		return strings.ToValidUTF8(s, "")
	}
	return strings.Clone(strings.ToValidUTF8(s[:maxIdentityBytes], ""))
}
