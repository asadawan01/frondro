package archive

import (
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

// markKey is one container stream of one host.
type markKey struct{ container, stream string }

// mark is a stream's high-water mark (spec §6.3, D9, D10): the key of the newest line the store
// holds or this run has sent. In-run sends set sub 999 ("line complete"); a seed keeps the
// store's sub, so a partly stored split line completes from the next piece.
type mark struct {
	set      bool         // false: the store holds no line of this stream; every entry is sent
	key      logstore.Key // T, Stream, Ord = ordinal×1000 + sub
	gen      uint64       // the gap generation already applied (§6.6)
	last     time.Time    // last send, for the idle eviction rule
	needSeed bool         // a reconcile wants it re-read from the store before its next use

	// floor is set by a reconcile seed: the store held these rows when read, but they may not be
	// durable yet (they may be a failed attempt's). An entry dropped against them inherits it, so
	// its batch is acked only after the durable wait from the read, under the same store epoch.
	floor time.Time

	// lo and stored are a reconcile's exact view of the suspect range (spec R2): lo is the lowest
	// unacked entry of the stream, and stored holds, for each line the store has in [lo, key], how
	// many of its pieces from sub 0 on it holds. A store crash can lose a middle chunk, not only
	// the newest rows, so inside that range only what is missing is resent.
	lo     logstore.Key
	haveLo bool
	stored map[lineKey]uint16
}

// lineKey is one line of a stream: (T, ordinal).
type lineKey struct {
	t   int64
	ord uint32
}

// pairLess orders (t, ord) pairs.
func pairLess(t1 int64, o1 uint32, t2 int64, o2 uint32) bool { return t1 < t2 || (t1 == t2 && o1 < o2) }

// inStored reports whether (t, ord) falls in the reconciled range [lo, key].
func (m *mark) inStored(t int64, ord uint32) bool {
	return m.stored != nil && m.set && !pairLess(m.key.TimeUnixNano, m.key.Ordinal(), t, ord) &&
		!pairLess(t, ord, m.lo.TimeUnixNano, m.lo.Ordinal())
}

// decide is spec §6.3's table for entry (t, ord), compared with the mark lexicographically.
func (m *mark) decide(t int64, ord uint32) (send bool, fromSub uint16) {
	if !m.set {
		return true, 0
	}
	mt, mo := m.key.TimeUnixNano, m.key.Ordinal()
	switch {
	case t < mt || (t == mt && ord < mo):
		return false, 0
	case t == mt && ord == mo:
		if sub := m.key.Sub(); sub < 999 {
			return true, sub + 1
		}
		return false, 0
	}
	return true, 0
}

// advance records an in-run send of (t, ord) as a complete line.
func (m *mark) advance(stream string, t int64, ord uint32, now time.Time) {
	m.set, m.key, m.last, m.floor = true, logstore.Key{TimeUnixNano: t, Stream: stream, Ord: logstore.OrdOf(ord, 999)}, now, time.Time{}
	m.stored, m.haveLo = nil, false
}

// markStore is one host's marks, bounded at max (invariant 5). Only a mark idle for
// markIdleEviction whose container has no unacked item is evicted; an evicted key re-seeds
// from the store with the current gap generation, and no other state.
type markStore struct {
	max     int
	m       map[markKey]*mark
	evicted map[markKey]struct{} // keys evicted this run, so a re-seed is told from a first sight; bounded by max
	unacked map[string]int       // container → unacked items holding it, which pins its marks
}

func newMarkStore(maxMarks int) *markStore {
	return &markStore{max: maxMarks, m: map[markKey]*mark{}, evicted: map[markKey]struct{}{}, unacked: map[string]int{}}
}

// seeded inserts the store's answer for a key not held: ok=false leaves the mark unset. A first
// sight takes gap generation 0, so a gap raised earlier this run still marks it; a re-seed after
// eviction takes curGen (spec §6.3).
func (s *markStore) seeded(k markKey, key logstore.Key, ok bool, curGen uint64, now time.Time) *mark {
	gen := uint64(0)
	if _, again := s.evicted[k]; again {
		gen = curGen
		delete(s.evicted, k)
	}
	if len(s.m) >= s.max {
		s.evictIdle(now)
	}
	m := &mark{set: ok, key: key, gen: gen, last: now}
	s.m[k] = m
	return m
}

// evictIdle evicts the least recently sent idle mark with no unacked item, if there is one. An
// over-cap host whose every mark is pinned keeps them all: the window bounds the pinned set.
func (s *markStore) evictIdle(now time.Time) {
	var victim markKey
	var oldest time.Time
	found := false
	for k, m := range s.m {
		if s.unacked[k.container] > 0 || now.Sub(m.last) < markIdleEviction || m.needSeed {
			continue
		}
		if !found || m.last.Before(oldest) {
			victim, oldest, found = k, m.last, true
		}
	}
	if !found {
		return
	}
	delete(s.m, victim)
	if len(s.evicted) >= s.max {
		clear(s.evicted) // conservative: a forgotten eviction re-seeds as a first sight (R4)
	}
	s.evicted[victim] = struct{}{}
}

// dropContainer forgets a removed container's marks once its marker is acked (spec §6.5).
func (s *markStore) dropContainer(container string) {
	for _, stream := range []string{"stdout", "stderr"} {
		delete(s.m, markKey{container, stream})
	}
}
