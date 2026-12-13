package natsclient

import (
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// L1-M2-A03 T3 — a subject answered once is a late reply only in the server's "Publish to" form:
// the other two forms, and an answer evicted from the bounded ledger, stay fatal (AC2, AC3; D5, D6).
func TestLateReplyClassify(t *testing.T) {
	s := nats.NewInbox()
	rows := []struct {
		name, form string // the server text between "for " and the quoted subject (spec §7 F4)
		later      int    // distinct subjects answered after s
	}{
		{"subscription_form_is_fatal", "Subscription to ", 0},
		{"publish_with_reply_form_is_fatal", "Publish with Reply of ", 0}, // a loose Contains("Publish") fails here
		{"evicted_reply_is_fatal", "Publish to ", replyLedgerCap},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			l := &replyLedger{}
			l.note(s)
			for range r.later {
				l.note(nats.NewInbox())
			}
			err := fmt.Errorf("%w: Permissions Violation for %s%q", nats.ErrPermissionViolation, r.form, s)
			if lateReply(err, l) {
				t.Errorf("lateReply(%q) = true, want false (fatal)", err)
			}
			if len(l.n) > replyLedgerCap || len(l.ring) > replyLedgerCap {
				t.Errorf("ledger holds %d subjects in %d slots, want at most %d", len(l.n), len(l.ring), replyLedgerCap)
			}
		})
	}
}

// L1-M2-A03 T4 — the first drop logs at once, drops inside the minute only count, and the first
// drop after it carries every drop since the previous line (AC3; D4).
func TestLateReplyLogLimiter(t *testing.T) {
	var g lateLog
	t0 := time.Unix(1_800_000_000, 0)
	for _, step := range []struct {
		at  time.Duration
		log bool
		n   uint64
	}{
		{0, true, 1}, {10 * time.Second, false, 0}, {30 * time.Second, false, 0}, {61 * time.Second, true, 3},
	} {
		if ok, n := g.allow(t0.Add(step.at)); ok != step.log || (ok && n != step.n) {
			t.Errorf("allow(t0+%v) = %v, %d; want %v, %d", step.at, ok, n, step.log, step.n)
		}
	}
}
