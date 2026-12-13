package natsclient

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/packages/subjects"
)

// MetricsPublisher is the agent's durable metrics transport (L2_SCOPE.md §3.3.3; spec L2-M1-A01
// D12): one JetStream publish per batch on MetricsStats(host), awaiting its PubAck. It never
// counts, logs or swallows a failure: the metrics publisher retries. Invariant 6: a batch leaves
// only through jetstream.PublishMsg, never Client.Publish. Invariants 7 and 8: the subject is built
// once from this agent's own host id, and a msgID naming another host is refused before anything
// is sent. Safe for concurrent use; publishing needs no $JS.API grant.
type MetricsPublisher struct {
	js       jetstream.JetStream
	subject  string // subjects.MetricsStats(hostID)
	idPrefix string // hostID + "."
}

// NewMetricsPublisher validates hostID through the subject constructor and binds the JetStream
// context. It performs no I/O.
func NewMetricsPublisher(c *Client, hostID string) (*MetricsPublisher, error) {
	if c == nil {
		return nil, errors.New("natsclient: metrics publisher needs a client")
	}
	subject, err := subjects.MetricsStats(hostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: metrics subject: %w", err)
	}
	js, err := jetstream.New(c.nc)
	if err != nil {
		return nil, fmt.Errorf("natsclient: jetstream context: %w", err)
	}
	return &MetricsPublisher{js: js, subject: subject, idPrefix: hostID + "."}, nil
}

// Publish sends data on MetricsStats(host) with Nats-Msg-Id = msgID, waiting at most
// DefaultPublishTimeout for the PubAck. Any PubAck is success, a duplicate included. Empty data,
// or a msgID that is not "<host>.<one or more decimal digits>", wraps ErrBatchMismatch and sends
// nothing. A parent ctx already done returns ctx.Err(). Anything else is returned wrapped
// ("natsclient: metrics publish: %w").
func (p *MetricsPublisher) Publish(ctx context.Context, data []byte, msgID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) == 0 {
		return fmt.Errorf("%w: empty metrics batch", ErrBatchMismatch)
	}
	if !p.ownID(msgID) {
		return fmt.Errorf("%w: metrics msg id %q is not %s<digits>", ErrBatchMismatch, msgID, p.idPrefix)
	}
	pctx, cancel := context.WithTimeout(ctx, DefaultPublishTimeout)
	defer cancel()
	if _, err := p.js.PublishMsg(pctx, &nats.Msg{Subject: p.subject, Data: data}, jetstream.WithMsgID(msgID)); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		return fmt.Errorf("natsclient: metrics publish: %w", err)
	}
	return nil
}

// ownID reports whether msgID is this host's prefix followed by one or more decimal digits.
func (p *MetricsPublisher) ownID(msgID string) bool {
	t, ok := strings.CutPrefix(msgID, p.idPrefix)
	if !ok || t == "" {
		return false
	}
	for i := 0; i < len(t); i++ {
		if t[i] < '0' || t[i] > '9' {
			return false
		}
	}
	return true
}
