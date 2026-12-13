package natsclient

import (
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// latereply.go recognises the one permissions violation that is not misconfiguration: a reply
// the server refuses because the request's responses grant ({max 1, ttl 2m}) expired while the
// agent was frozen. It narrows MVP-M1-A01 D12 via D-25 (spec L1-M2-A03 D1, D7). An expired
// reply and a second reply get the same -ERR, so only the agent's own count of how often it
// answered tells them apart, and a double reply stays fatal (D2).

const (
	// replyLedgerCap bounds the answered-reply ledger: more than 3 × requestPendingMsgs × the
	// ten RPC subscriptions (spec L1-M2-A03 D6; invariant 5).
	replyLedgerCap = 1024
	// lateReplyLogInterval is the drop line's window (spec L1-M2-A03 D4; design §6.6).
	lateReplyLogInterval = time.Minute
	// pubViolationPrefix is nats-server v2.14.6's pubPermissionViolation text, followed by the
	// %q-quoted subject. Error text, not a subject (spec L1-M2-A03 §7 F4).
	pubViolationPrefix = "Permissions Violation for Publish to "
)

// replyLedger counts the answers sent per reply subject, FIFO-bounded at replyLedgerCap. The
// zero value is ready, and a nil ledger records nothing and reports 0 (spec L1-M2-A03 G4).
type replyLedger struct {
	mu   sync.Mutex
	n    map[string]int // made on first note
	ring []string       // insertion order, len ≤ replyLedgerCap
	next int            // the oldest slot, once ring is full
}

// note counts one answer to subject. A new subject takes a slot, evicting the oldest when full.
// An empty subject is never published, so it is not recorded.
func (l *replyLedger) note(subject string) {
	if l == nil || subject == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.n == nil {
		l.n = make(map[string]int)
	}
	if _, ok := l.n[subject]; ok {
		l.n[subject]++
		return
	}
	if len(l.ring) < replyLedgerCap {
		l.ring = append(l.ring, subject)
	} else {
		delete(l.n, l.ring[l.next])
		l.ring[l.next] = subject
		l.next = (l.next + 1) % replyLedgerCap
	}
	l.n[subject] = 1
}

// answers is how often subject was answered: 0 if it never was or has been evicted.
func (l *replyLedger) answers(subject string) int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.n[subject]
}

// lateReply reports whether err is the server refusing a publish to a reply subject this agent
// answered exactly once. The Subscription and Publish-with-Reply forms, unparsable text, a
// subject never answered or evicted, and a second answer are all false, so they stay fatal
// (spec L1-M2-A03 D1, D2, D5, D6). It never reads the subscription, which is nil here (G1).
func lateReply(err error, l *replyLedger) bool {
	if !errors.Is(err, nats.ErrPermissionViolation) {
		return false
	}
	_, rest, ok := strings.Cut(err.Error(), pubViolationPrefix)
	if !ok {
		return false
	}
	subject, uerr := strconv.Unquote(rest)
	return uerr == nil && l.answers(subject) == 1
}

// lateLog rate-limits the drop line under one key: the agent is one host (spec L1-M2-A03 D4).
type lateLog struct {
	mu      sync.Mutex
	last    time.Time
	pending uint64
}

// allow counts one drop and reports whether to log it now, with the drops since the previous
// line, this one included. The first drop logs at once; drops inside the window only count.
// There is no flush timer: the count rides on the first drop after the window.
func (g *lateLog) allow(now time.Time) (bool, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pending++
	if !g.last.IsZero() && now.Sub(g.last) < lateReplyLogInterval {
		return false, g.pending
	}
	n := g.pending
	g.pending, g.last = 0, now
	return true, n
}
