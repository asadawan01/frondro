package docker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moby/moby/api/types/events"
	"github.com/moby/moby/client"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// This file is the third place Docker stops existing (logs.go and stats.go are the first two).
// Its subscription is not demand-driven: the forwarder's runs for the agent's whole lifetime,
// with no lease and no RPC behind it (MVP_SCOPE.md §3.3), and since L1-M5-A04 the stats sampler
// opens a second one, and stats streams with no lease behind them, when
// STATS_WINDOW_MAX_CONTAINERS is above 0 (🔶19).
//
// Invariant 1 — only this package speaks to Docker. The reconnect loop lives here rather than
// in the publisher because reopening cli.Events is SDK knowledge; the forwarder downstream
// receives a channel of normalized messages and holds no Engine at all, which is what makes
// "no polling loop over ContainerList in the event path" true by construction rather than by
// inspection (spec MVP-M3-A13 D10).
//
// Invariant 5 — every async boundary here is bounded: one goroutine with a named owner and a
// shutdown path, an eventsBuffer-deep emit channel that backpressures rather than grows, and a
// reopen delay that doubles from RetryMin to a RetryMax cap so a daemon that stays down costs
// one attempt per RetryMax, never a hot spin.
//
// event_id is *derived*, not random: events.Message carries no id of any kind, and
// telemetry.proto:75-76 requires the same daemon event to yield the same id when the agent
// reads it again after reconnecting. The same value is the Nats-Msg-Id, so the derivation is
// also what makes a resumed re-read idempotent inside OBS_EVENTS' duplicate_window (D4).

// Reconnect bounds and the emit bound. All three are constants by intent, not configuration:
// the house precedent is DefaultPublishTimeout (natsclient/publishers.go:46-49), and a key
// here would owe .env.example and a MVP_SCOPE.md §5.1 row for a value no operator tunes
// (spec MVP-M3-A13 D8).
const (
	DefaultEventsRetryMin = 1 * time.Second  // first reopen delay
	DefaultEventsRetryMax = 30 * time.Second // cap; doubling in between

	eventsBuffer   = 64 // bounded emit channel (invariant 5)
	nanosPerSecond = int64(time.Second)

	// eventIDDomain separates this hash's input space from every other derived id in the
	// tree. It is part of the wire contract: changing it changes every event_id. It is
	// deliberately *not* subject-shaped: a literal carrying the platform subject prefix is a
	// no-subject-literals finding wherever it appears, and this is a hash domain, not a
	// subject (invariant 4).
	eventIDDomain = "docker-event.v1"
)

// eventActions is the allowlist, and the only authority for it: MVP_SCOPE.md:229 and the task
// card list these seven, ARCHITECTURE.md §20 lists nine. Scope beats architecture, so pause
// and unpause are neither subscribed nor forwarded (spec MVP-M3-A13 D6). The daemon-side
// filter built from this list is an optimisation; the client-side match below is what decides.
var eventActions = []events.Action{
	events.ActionCreate,
	events.ActionStart,
	events.ActionStop,
	events.ActionDie,
	events.ActionDestroy,
	events.ActionRestart,
	events.ActionRename,
}

var eventActionSet = func() map[events.Action]bool {
	m := make(map[events.Action]bool, len(eventActions))
	for _, a := range eventActions {
		m[a] = true
	}
	return m
}()

// EventOptions configures OpenEvents. The retry bounds are a deterministic-test seam, not
// configuration: both are zero in production and take the defaults above (D8).
type EventOptions struct {
	HostID   string        // required; goes onto every event
	Since    string        // "" → live only; "<sec>.<nsec>" resumes from that daemon timestamp
	RetryMin time.Duration // 0 → DefaultEventsRetryMin
	RetryMax time.Duration // 0 → DefaultEventsRetryMax
}

// validate rejects the option set and applies the two defaults. It lives here, not at the call
// site, so Client and Fake cannot diverge (the logs.go:68-88 precedent).
func (o *EventOptions) validate() error {
	if strings.TrimSpace(o.HostID) == "" {
		return fmt.Errorf("%w: host id is empty", ErrInvalidEventOptions)
	}
	if o.RetryMin <= 0 {
		o.RetryMin = DefaultEventsRetryMin
	}
	if o.RetryMax <= 0 {
		o.RetryMax = DefaultEventsRetryMax
	}
	if o.RetryMax < o.RetryMin {
		o.RetryMax = o.RetryMin
	}
	return nil
}

// eventOpener opens one daemon subscription starting at since. It mirrors the SDK's
// EventsResult exactly (client@v0.6.0/system_events.go:22-26): messages is unbuffered and
// never closed, and errs carries at most one value and is then closed — so a consumer must
// select on both plus ctx, and must reopen rather than keep reading. Package-private, so no
// SDK type reaches an exported signature.
type eventOpener func(ctx context.Context, since string) (<-chan events.Message, <-chan error, error)

// waitFunc is the reopen delay. It returns false when ctx ended first, which is the loop's
// only exit. Package-private: a test records the delays instead of sleeping them.
type waitFunc func(ctx context.Context, d time.Duration) bool

// EventStream is the agent's daemon event subscription, normalized. Exactly one goroutine
// reads the daemon and it is the only writer of Events() and the only closer of it. The
// subscription survives a daemon restart: an ended subscription is reopened after a bounded
// delay, resuming from the last event observed, and the stream ends only when its context is
// cancelled or Close is called. Not safe to copy.
type EventStream struct {
	opts EventOptions
	open eventOpener
	wait waitFunc

	ctx    context.Context
	cancel context.CancelFunc
	events chan *messagingv1.DockerEvent
	done   chan struct{}

	mu  sync.Mutex
	err error
}

// OpenEvents starts the daemon event subscription and returns immediately. Unlike OpenLogs
// and OpenStats it costs no round trip here: the SDK's own goroutine performs the request,
// and a daemon that is down surfaces on the error channel, which the reopen loop absorbs.
func (c *Client) OpenEvents(ctx context.Context, opts EventOptions) (*EventStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	return newEventStream(ctx, opts, c.openDaemonEvents, nil), nil
}

// openDaemonEvents is the one SDK call in this file. The server-side filter narrows the
// daemon's own output to container events in the allowlist; the client-side match in
// eventFromSDK is authoritative and is what the tests drive.
func (c *Client) openDaemonEvents(ctx context.Context, since string) (<-chan events.Message, <-chan error, error) {
	f := make(client.Filters).Add("type", string(events.ContainerEventType))
	for _, a := range eventActions {
		f = f.Add("event", string(a))
	}
	res := c.sdk.Events(ctx, client.EventsListOptions{Since: since, Filters: f})
	return res.Messages, res.Err, nil
}

// bodyEventOpener adapts a scripted NDJSON body — one events.Message object per record,
// exactly as the daemon streams them — to the eventOpener shape, channel semantics included:
// messages unbuffered and never closed, errs buffered by one and closed after its single
// value. A nil source is an empty body, which EOFs at once and is reopened like any other.
func bodyEventOpener(next func() io.ReadCloser) eventOpener {
	return func(ctx context.Context, _ string) (<-chan events.Message, <-chan error, error) {
		body := io.NopCloser(strings.NewReader(""))
		if next != nil {
			body = next()
		}
		msgs := make(chan events.Message)
		errs := make(chan error, 1)
		go func() {
			defer close(errs)
			defer func() { _ = body.Close() }()
			dec := json.NewDecoder(body)
			for {
				var m events.Message
				if err := dec.Decode(&m); err != nil {
					errs <- err
					return
				}
				select {
				case msgs <- m:
				case <-ctx.Done():
					errs <- ctx.Err()
					return
				}
			}
		}()
		return msgs, errs, nil
	}
}

// newEventStream starts the one reader goroutine. It takes no SDK type, so Fake reuses it.
// wait is nil everywhere but in this package's own tests.
func newEventStream(ctx context.Context, opts EventOptions, open eventOpener, wait waitFunc) *EventStream {
	if wait == nil {
		wait = waitTimer
	}
	streamCtx, cancel := context.WithCancel(ctx)
	s := &EventStream{
		opts:   opts,
		open:   open,
		wait:   wait,
		ctx:    streamCtx,
		cancel: cancel,
		events: make(chan *messagingv1.DockerEvent, eventsBuffer),
		done:   make(chan struct{}),
	}
	go s.run()
	return s
}

// Events is the bounded emit channel, in daemon order. A full channel blocks the reader
// rather than dropping: a lifecycle event is inventory truth, and losing one silently is
// exactly what makes a backend's picture of the host wrong (ARCHITECTURE.md §20). Closed
// exactly once, when the stream ends.
func (s *EventStream) Events() <-chan *messagingv1.DockerEvent { return s.events }

// Err reports why the stream ended. Valid only after Events() is closed; it always wraps
// ErrStreamClosed, because a cancelled context is the stream's only ending — a daemon fault
// is a reopen, not an end.
func (s *EventStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close ends the subscription. It blocks until the reader goroutine has returned, is
// idempotent, and is safe to call concurrently with any other method.
func (s *EventStream) Close() error {
	s.cancel()
	<-s.done
	return s.Err()
}

// run is the one goroutine: open, consume until the subscription ends, back off, reopen. Its
// single defer is the teardown contract: publish err, then close Events(), then close Done().
func (s *EventStream) run() {
	defer func() {
		s.cancel()
		s.setErr(fmt.Errorf("%w: events stream: %v", ErrStreamClosed, s.ctx.Err()))
		close(s.events)
		close(s.done)
	}()
	since := s.opts.Since
	delay := s.opts.RetryMin
	for {
		if s.ctx.Err() != nil {
			return
		}
		msgs, errs, err := s.open(s.ctx, since)
		if err == nil {
			var read bool
			since, read = s.consume(msgs, errs, since)
			// A subscription that delivered something proves the daemon is back, so the next
			// interruption starts from RetryMin again rather than from a stale cap.
			if read {
				delay = s.opts.RetryMin
			}
		}
		if !s.wait(s.ctx, delay) {
			return
		}
		if delay < s.opts.RetryMax {
			if delay *= 2; delay > s.opts.RetryMax {
				delay = s.opts.RetryMax
			}
		}
	}
}

// consume reads one subscription to its end and returns the resume token to reopen with and
// whether anything was read. Any value on errs ends it — including the nil a *closed* errs
// channel yields, which is why this reopens rather than looping on the same channels.
func (s *EventStream) consume(msgs <-chan events.Message, errs <-chan error, since string) (string, bool) {
	read := false
	for {
		select {
		case <-s.ctx.Done():
			return since, read
		case <-errs:
			return since, read
		case m, ok := <-msgs:
			if !ok {
				return since, read
			}
			read = true
			// The token advances on every message with a usable timestamp, allowlisted or
			// not: everything up to it has been read, and Docker's since is inclusive, so the
			// last one is re-delivered and absorbed by its derived event_id rather than lost
			// (spec MVP-M3-A13 §7 gotcha 2).
			if ns, ok := eventTime(m); ok {
				since = eventSince(ns)
			}
			if e, ok := eventFromSDK(m, s.opts.HostID); ok {
				if !s.emit(e) {
					return since, read
				}
			}
		}
	}
}

func (s *EventStream) emit(e *messagingv1.DockerEvent) bool {
	select {
	case s.events <- e:
		return true
	case <-s.ctx.Done():
		return false
	}
}

func (s *EventStream) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// waitTimer is the production delay. It is the only place this file sleeps, and it wakes
// early on cancellation so Close never waits out a reopen delay.
func waitTimer(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// eventFromSDK normalizes one daemon message, or reports ok == false to drop it. Four things
// are dropped and none is an error: a non-container event, an action outside the allowlist,
// an actor id that is not a full 64-hex container id, and a message with no timestamp at all —
// the last because timestamp_unix_nano is an input to event_id, so without it there is no
// stable identity to publish (spec MVP-M3-A13 §6.1).
func eventFromSDK(m events.Message, hostID string) (*messagingv1.DockerEvent, bool) {
	if m.Type != events.ContainerEventType {
		return nil, false
	}
	// An exact match, never a prefix: health_status and exec_* actions are prefixes followed
	// by ": " and the command, so exact matching excludes them for free (§7).
	if !eventActionSet[m.Action] {
		return nil, false
	}
	if validateContainerID(m.Actor.ID) != nil {
		return nil, false
	}
	ts, ok := eventTime(m)
	if !ok {
		return nil, false
	}
	action := string(m.Action)
	return &messagingv1.DockerEvent{
		SchemaVersion:     1,
		EventId:           newEventID(hostID, m.Actor.ID, action, ts),
		HostId:            hostID,
		ContainerId:       m.Actor.ID,
		Action:            action,
		TimestampUnixNano: ts,
		// On a rename the daemon reports the *new* name in "name" and the old one in
		// "oldName", which is exactly what telemetry.proto:79 asks for. A container event's
		// name has no leading slash, unlike ContainerJSON.Name; TrimPrefix is kept so the
		// proto's guarantee does not depend on daemon behaviour (§7 gotcha 5).
		ContainerName: strings.TrimPrefix(m.Actor.Attributes["name"], "/"),
		Image:         m.Actor.Attributes["image"],
	}, true
}

// eventTime resolves the event's nanosecond timestamp: TimeNano, falling back to the
// second-resolution Time, and absent when both are zero.
func eventTime(m events.Message) (int64, bool) {
	if m.TimeNano != 0 {
		return m.TimeNano, true
	}
	if m.Time != 0 {
		return m.Time * nanosPerSecond, true
	}
	return 0, false
}

// eventSince formats a resume token the daemon reads back verbatim: EventsListOptions.Since
// (and ContainerLogsOptions.Until, for TailLogs) passes "<sec>.<nsec9>" through
// timestamp.GetTimestamp unchanged
// (client@v0.6.0/internal/timestamp/timestamp.go:22-93).
func eventSince(ns int64) string {
	if ns <= 0 {
		return ""
	}
	return fmt.Sprintf("%d.%09d", ns/nanosPerSecond, ns%nanosPerSecond)
}

// SinceToken is EventOptions.Since for t: the resume-token format is this package's knowledge,
// so a caller replaying a few seconds of events asks for it here (spec L1-M5-A04 D2, D19).
func SinceToken(t time.Time) string { return eventSince(t.UnixNano()) }

// newEventID derives DockerEvent.event_id from exactly the four identity fields the scope
// names, as 32 lower-case hex characters — the same shape as every other id in the tree, but
// deterministic rather than random (spec MVP-M3-A13 D4).
//
// container_name and image are deliberately excluded: a daemon that reports either
// differently on a re-read must not fork the id, or the Nats-Msg-Id dedupe that absorbs a
// resumed re-read would stop working.
func newEventID(hostID, containerID, action string, ts int64) string {
	h := sha256.New()
	for _, part := range []string{eventIDDomain, hostID, containerID, action} {
		_, _ = h.Write([]byte(part))
		_, _ = h.Write([]byte{0})
	}
	_, _ = h.Write([]byte(strconv.FormatInt(ts, 10)))
	return hex.EncodeToString(h.Sum(nil)[:16])
}
