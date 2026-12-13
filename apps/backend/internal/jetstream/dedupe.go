package jetstream

import (
	"container/list"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the backend's duplicate guard. The durable pull consumer is at-least-once by
// construction (ARCHITECTURE.md §6.10): a batch processed just before a lost ack is delivered
// again. The guard wraps the BatchHandler seam MVP-M2-B05 left behind and carries one of the
// six invariants (MVP_DESIGN.md §2).
//
// Invariant 5 — every async boundary is bounded. A seen-batch_id set and a per-container
// high-water map are both unbounded by default, so both are instances of one bounded store
// with a count cap (BACKEND_DEDUPE_MAX_ENTRIES) and a sliding window (BACKEND_DEDUPE_WINDOW):
// 🔶2's 10,000 entries / 5 minutes, bounded by count, not by time alone. The count is the hard
// bound; the window only releases entries early. Size is readable through SeenLen and MarkLen,
// which exist because the metric catalogue is closed (D-23, D10). They are a size accessor for
// tests and operators, never a metric source (R5).
//
// L1 invariant 9 — no shared serial budget across hosts. Since L1-M2-B11 each store is
// partitioned by the subject's verified host (hostStores): every host gets its own bounded store
// per store kind, each bounded by the count on its own, so a noisy host's distinct ids evict only
// its own entries (spec L1-M2-B11 D6-D8). The method above is unchanged; only the keys moved.
//
// D2 — the high-water comparison is on last_sequence and suppresses on <=. Presence is the
// map's ok, never a zero sentinel: sequence restarts at 0 for each generation, so 0 is a
// legitimate sequence. A partially overlapping batch (first_sequence <= mark < last_sequence)
// is accepted whole and advances the mark; entries are never filtered, because a batch_id must
// stay stable across a republish (D-34).
//
// D3, D4 — marks is keyed on (host_id, container_id) alone, with the generation carried in the
// value; the host is the partition (src.HostID) and the key within it the container_id. Generations are opaque and unordered (D-32), so any different generation is a reset:
// the stored mark is replaced and the batch is accepted from sequence 0. Keying on the
// generation too would add an entry per container restart and grow without limit.
//
// D9 — the guard is process-local and in-memory. MVP_SCOPE.md:353 cuts multiple backend
// replicas and scope beats architecture, so nothing shared is built here. It follows that
// backend dedupe alone is insufficient: a restart clears both stores, which is why
// MVP-M4-W04's browser-side dedupe is the second required layer (D-09).
//
// D12 — the batch_id is recorded and the mark advanced only after the wrapped handler returns
// nil. On its error nothing is recorded and the error is returned unchanged, so its class
// (jetstream.ErrTerminal or retryable) reaches the lane's settle intact and the redelivery is
// reprocessed rather than suppressed (spec L1-M2-B09 D8). Every suppression returns nil so the
// message acks: the duplicate is done, and MaxDeliver is bounded by BACKEND_JETSTREAM_MAX_DELIVER,
// so a suppressed-but-naked duplicate would burn every delivery and then be terminated.
//
// D14 — no sweeper goroutine. Expiry is lazy, reaped on touch, and the type has no Start and
// no Stop: MaxEntries is the hard bound regardless, so a second lifecycle would be cost with
// no benefit.

// The dedupe bounds, mirrored by BACKEND_DEDUPE_MAX_ENTRIES and BACKEND_DEDUPE_WINDOW
// (config.go, spec D13). The entry bound applies per host, per store (spec L1-M2-B11 D6). The
// window floor is DefaultAckWait, so a first redelivery always lands inside it.
const (
	MinDedupeEntries = 1
	MaxDedupeEntries = 1000000
	MinDedupeWindow  = 30 * time.Second
	MaxDedupeWindow  = 60 * time.Minute
)

// Sentinel errors from NewDedupe. A zero collaborator is an error, not a default.
var (
	ErrNilNextHandler      = errors.New("jetstream: dedupe requires a next handler")
	ErrInvalidMaxEntries   = errors.New("jetstream: dedupe max entries must be from 1 to 1000000")
	ErrInvalidDedupeWindow = errors.New("jetstream: dedupe window must be a duration from 30s to 60m")
)

// markSeparator separates a kind prefix from an id (events_dedupe.go). Ids are validated
// subject-safe upstream or agent-minted tokens, so none can contain a NUL byte.
const markSeparator = "\x00"

// storeEntry is one bounded-store element. touched carries a monotonic reading and is never
// rounded, truncated or marshalled, so a wall-clock jump cannot corrupt the window.
type storeEntry[V any] struct {
	key     string
	val     V
	touched time.Time
}

// boundedStore is an LRU with a sliding window: a hit or a write moves the entry to the front
// and resets its deadline, an entry untouched for window is expired, and the least recently
// touched entry is dropped once the store is over max. container/list is not generic, so
// Element.Value holds *storeEntry[V] and the assertion lives in one place, entryOf.
type boundedStore[V any] struct {
	mu     sync.Mutex
	max    int
	window time.Duration
	now    func() time.Time
	ll     *list.List
	idx    map[string]*list.Element
}

func newBoundedStore[V any](maxEntries int, window time.Duration, now func() time.Time) *boundedStore[V] {
	return &boundedStore[V]{
		max: maxEntries, window: window, now: now,
		ll: list.New(), idx: make(map[string]*list.Element),
	}
}

func entryOf[V any](e *list.Element) *storeEntry[V] { return e.Value.(*storeEntry[V]) } //nolint:forcetypeassert // the store is the only writer of Value

// get reports the stored value and slides its deadline, reaping expired entries first.
func (s *boundedStore[V]) get(key string) (V, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.reap(now)
	e, ok := s.idx[key]
	if !ok {
		var zero V
		return zero, false
	}
	ent := entryOf[V](e)
	ent.touched = now
	s.ll.MoveToFront(e)
	return ent.val, true
}

// put writes a value, reaps expired entries, then drops least-recently-touched entries until
// the store is back inside max.
func (s *boundedStore[V]) put(key string, v V) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.reap(now)
	if e, ok := s.idx[key]; ok {
		ent := entryOf[V](e)
		ent.val, ent.touched = v, now
		s.ll.MoveToFront(e)
		return
	}
	s.idx[key] = s.ll.PushFront(&storeEntry[V]{key: key, val: v, touched: now})
	for s.ll.Len() > s.max {
		s.dropBack()
	}
}

// len reports the live size, expired entries excluded.
func (s *boundedStore[V]) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reap(s.now())
	return s.ll.Len()
}

// reap drops expired entries from the back. The list is ordered by last touch, so the first
// unexpired entry ends the sweep. Called with mu held.
func (s *boundedStore[V]) reap(now time.Time) {
	for s.ll.Len() > 0 {
		e := s.ll.Back()
		if now.Sub(entryOf[V](e).touched) <= s.window {
			return
		}
		s.dropBack()
	}
}

// dropBack removes the least recently touched entry. Called with mu held.
func (s *boundedStore[V]) dropBack() {
	e := s.ll.Back()
	if e == nil {
		return
	}
	key := entryOf[V](e).key
	s.ll.Remove(e)
	delete(s.idx, key)
}

// hostStores partitions one dedupe store by verified host (spec L1-M2-B11 D6, D7). Each
// partition is a boundedStore[V] bounded by max and window on its own; the index is a sync.Map,
// whose Load is lock-free, so no lock is shared across hosts on the hot path (invariant 9,
// L1_DESIGN.md:74). Partitions are created on a host's first admitted message and released by the
// host reload's sweep (retain; spec L1-M3-B14 D6, D11). Their number is bounded by the registry:
// admission rejects an unregistered host before any lane (D-94), and a removed host's partition,
// even one a message admitted before the removal recreated, goes at the next sweep. Must not be
// copied.
type hostStores[V any] struct {
	max    int
	window time.Duration
	now    func() time.Time
	parts  sync.Map // string (src.HostID) → *boundedStore[V]
}

func newHostStores[V any](maxEntries int, window time.Duration, now func() time.Time) *hostStores[V] {
	return &hostStores[V]{max: maxEntries, window: window, now: now}
}

// of returns hostID's partition, creating it on first use. Load first, so the steady state
// allocates nothing; LoadOrStore settles a concurrent first touch on exactly one partition.
// Never Store: a racing first touch would orphan the loser's writes.
func (h *hostStores[V]) of(hostID string) *boundedStore[V] {
	if p, ok := h.parts.Load(hostID); ok {
		return p.(*boundedStore[V]) //nolint:forcetypeassert // the index is the only writer
	}
	p, _ := h.parts.LoadOrStore(hostID, newBoundedStore[V](h.max, h.window, h.now))
	return p.(*boundedStore[V]) //nolint:forcetypeassert // the index is the only writer
}

// lenOf reports hostID's live size, or 0 for a host never seen. It creates nothing.
func (h *hostStores[V]) lenOf(hostID string) int {
	p, ok := h.parts.Load(hostID)
	if !ok {
		return 0
	}
	return p.(*boundedStore[V]).len() //nolint:forcetypeassert // the index is the only writer
}

// retain deletes the partition of every host keep refuses and returns how many it deleted.
// sync.Map permits Delete during Range; a LoadOrStore racing it recreates the partition, which the
// next sweep deletes again (spec L1-M3-B14 D6, window b). No lock is added to the hot path.
func (h *hostStores[V]) retain(keep func(string) bool) int {
	n := 0
	h.parts.Range(func(id, _ any) bool {
		if hostID, _ := id.(string); !keep(hostID) {
			h.parts.Delete(id)
			n++
		}
		return true
	})
	return n
}

// len reports the live size summed over every partition. Range is not a snapshot; this is a
// test and operator accessor, never a metric source (D-23).
func (h *hostStores[V]) len() int {
	n := 0
	h.parts.Range(func(_, p any) bool {
		n += p.(*boundedStore[V]).len() //nolint:forcetypeassert // the index is the only writer
		return true
	})
	return n
}

// mark is one container's high-water state: the highest last_sequence accepted, and the
// generation that sequence belongs to (D3, D4).
type mark struct {
	generation string
	last       uint64
}

// DedupeConfig configures NewDedupe. Next and both bounds are required.
type DedupeConfig struct {
	Next       BatchHandler     // required — the handler the guard wraps (MVP-M2-B07 swaps its value)
	MaxEntries int              // required, 1..1000000, per host, per store (BACKEND_DEDUPE_MAX_ENTRIES; L1-M2-B11 D6)
	Window     time.Duration    // required, 30s..60m (BACKEND_DEDUPE_WINDOW)
	Logger     *slog.Logger     // nil → discard
	Now        func() time.Time // nil → time.Now (the window's test seam, D14)
}

// Dedupe is the process-local duplicate guard (D9), partitioned per verified host (L1-M2-B11).
// It starts no goroutine and has no Stop (D14).
type Dedupe struct {
	next  BatchHandler
	seen  *hostStores[struct{}] // per host: batch_id
	marks *hostStores[mark]     // per host: container_id → high-water mark (L1-M2-B11 D8)
	log   *slog.Logger
}

// NewDedupe validates the configuration and builds both partitioned stores. It performs no I/O
// and starts nothing.
func NewDedupe(cfg DedupeConfig) (*Dedupe, error) {
	switch {
	case cfg.Next == nil:
		return nil, ErrNilNextHandler
	case cfg.MaxEntries < MinDedupeEntries || cfg.MaxEntries > MaxDedupeEntries:
		return nil, ErrInvalidMaxEntries
	case cfg.Window < MinDedupeWindow || cfg.Window > MaxDedupeWindow:
		return nil, ErrInvalidDedupeWindow
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Dedupe{
		next:  cfg.Next,
		seen:  newHostStores[struct{}](cfg.MaxEntries, cfg.Window, now),
		marks: newHostStores[mark](cfg.MaxEntries, cfg.Window, now),
		log:   log,
	}, nil
}

// Handler returns Handle as a BatchHandler, for LogsConsumerConfig.Handler.
func (d *Dedupe) Handler() BatchHandler { return d.Handle }

// SeenLen reports how many batch ids are held, summed over every host. It carries the
// boundedness contract in tests because the metric catalogue is closed (D10); it is not a
// metric source (R5).
func (d *Dedupe) SeenLen() int { return d.seen.len() }

// MarkLen reports how many high-water marks are held, summed over every host. One entry per
// (host, container), whatever the generation count (D4).
func (d *Dedupe) MarkLen() int { return d.marks.len() }

// HostSeenLen reports how many batch ids one host's partition holds, each ≤ MaxEntries
// (L1-M2-B11 D6). It creates nothing.
func (d *Dedupe) HostSeenLen(hostID string) int { return d.seen.lenOf(hostID) }

// HostMarkLen reports how many high-water marks one host's partition holds.
func (d *Dedupe) HostMarkLen(hostID string) int { return d.marks.lenOf(hostID) }

// RetainHosts drops the seen and marks partitions of every host keep refuses and returns how many
// partitions it dropped; it is the host reload's hosts.Holder (spec L1-M3-B14 D11).
func (d *Dedupe) RetainHosts(keep func(hostID string) bool) int {
	return d.seen.retain(keep) + d.marks.retain(keep)
}

// Handle is a BatchHandler. A duplicate is suppressed and returns nil so the message acks
// (D12); anything else is delegated, and only a delegation that returned nil is recorded.
// md is read for nothing here and forwarded only to the wrapped handler: no JetStream stream
// or consumer sequence is stored or logged (ARCHITECTURE.md:959-961, :2551; D8). src, the
// subject's verified identity, is forwarded untouched and chooses the partition; no payload
// field does (L1 invariant 8; spec L1-M2-B11 D8).
func (d *Dedupe) Handle(ctx context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, md *natsjs.MsgMetadata) error {
	if b == nil {
		return d.next(ctx, src, b, md) // the guard adds no failure mode of its own
	}
	seen, marks := d.seen.of(src.HostID), d.marks.of(src.HostID)

	// An empty batch_id skips the LRU rather than collapsing every such batch onto one entry;
	// the high-water check still runs. D-34 makes it unreachable in practice.
	id := b.GetBatchId()
	if id != "" {
		if _, dup := seen.get(id); dup {
			d.suppressed(src, b, "batch_id", nil)
			return nil
		}
	}

	key := b.GetContainerId()
	m, known := marks.get(key)
	sameGeneration := known && m.generation == b.GetStreamGeneration()
	if sameGeneration && b.GetLastSequence() <= m.last {
		d.suppressed(src, b, "sequence", &m)
		return nil
	}

	if err := d.next(ctx, src, b, md); err != nil {
		return err // unchanged, and nothing recorded (D12)
	}

	if id != "" {
		seen.put(id, struct{}{})
	}
	last := b.GetLastSequence()
	if sameGeneration {
		last = max(m.last, last)
	}
	marks.put(key, mark{generation: b.GetStreamGeneration(), last: last})
	return nil
}

// suppressed records one suppression at debug. Ids and counts only: no batch content and no
// JetStream sequence may reach an operational log (MVP_DESIGN.md §6.6, D8). The host is the
// verified one that chose the partition (L1-M2-B11 D16).
func (d *Dedupe) suppressed(src subjects.Telemetry, b *messagingv1.LogBatch, reason string, m *mark) {
	count := len(b.GetEntries())
	attrs := []any{
		slog.String("reason", reason),
		logging.HostID(src.HostID),
		logging.BatchID(b.GetBatchId()),
		logging.ContainerID(b.GetContainerId()),
		logging.StreamGeneration(b.GetStreamGeneration()),
		slog.Int("entry_count", count),
		slog.Uint64("last_sequence", b.GetLastSequence()),
	}
	if m != nil {
		attrs = append(attrs, slog.Uint64("high_water", m.last))
	}
	d.log.Debug("duplicate log batch suppressed", attrs...)
}
