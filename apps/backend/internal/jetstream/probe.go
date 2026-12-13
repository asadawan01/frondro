package jetstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
)

// Target is one stream and the backend durable readiness checks on it. An absent consumer
// passes unless RequireConsumer is set. Both durables are now created by the process itself —
// MVP-M2-B05's backend-realtime-logs and MVP-M3-B13's backend-realtime-events — and both flipped
// the flag when they did (spec MVP-M1-B01 D1, H1, H2). The field stays because a third stream
// could be probed before its consumer exists.
type Target struct {
	Stream, Consumer string
	RequireConsumer  bool
}

// DefaultTargets are the two backend durables. backend-realtime-logs is required as of
// MVP-M2-B05: the process starts LogsConsumer before the HTTP listener, so readiness that
// ignored a missing logs durable would report ready for a backend consuming nothing (D12).
// MVP-M3-B13 makes backend-realtime-events required for the same reason (D16): the process now
// starts EventsConsumer before the listener too.
func DefaultTargets() []Target {
	return []Target{
		{Stream: StreamLogs, Consumer: ConsumerLogs, RequireConsumer: true},
		{Stream: StreamEvents, Consumer: ConsumerEvents, RequireConsumer: true},
	}
}

// Prober checks JetStream access under the backend grant: account info, each stream's INFO
// and each durable's INFO. It only reads; it never creates, fetches or acks.
type Prober struct {
	js      natsjs.JetStream
	targets []Target
	log     *slog.Logger
}

// NewProber builds a prober on nc; it does no I/O (spec N1).
func NewProber(nc *nats.Conn, targets []Target, log *slog.Logger) (*Prober, error) {
	if nc == nil || len(targets) == 0 {
		return nil, errors.New("jetstream: a connection and at least one target are required")
	}
	js, err := natsjs.New(nc)
	if err != nil {
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Prober{js: js, targets: append([]Target(nil), targets...), log: log}, nil
}

// Probe returns nil only when every check is answered successfully. It returns the first
// failure wrapped with the stream or consumer name; natsjs sentinels stay errors.Is-matchable.
// The caller bounds it with ctx: a denied request surfaces as the ctx deadline (spec G2).
func (p *Prober) Probe(ctx context.Context) error {
	if _, err := p.js.AccountInfo(ctx); err != nil {
		return fmt.Errorf("jetstream: account info: %w", err)
	}
	seen := map[string]bool{}
	for _, t := range p.targets {
		if seen[t.Stream] {
			continue
		}
		seen[t.Stream] = true
		if _, err := p.js.Stream(ctx, t.Stream); err != nil {
			return fmt.Errorf("jetstream: stream %s: %w", t.Stream, err)
		}
	}
	for _, t := range p.targets {
		_, err := p.js.Consumer(ctx, t.Stream, t.Consumer)
		switch {
		case err == nil:
		case errors.Is(err, natsjs.ErrConsumerNotFound) && !t.RequireConsumer:
			p.log.Debug("jetstream consumer absent", slog.String("stream", t.Stream), slog.String("consumer", t.Consumer))
		default:
			return fmt.Errorf("jetstream: consumer %s on stream %s: %w", t.Consumer, t.Stream, err)
		}
	}
	return nil
}

// StreamFill is one stream's usage against its limits, from STREAM.INFO (spec L1-M9-W21 D3).
type StreamFill struct {
	Bytes, Msgs uint64
	MaxBytes    int64 // -1 = unlimited (the NATS convention)
	MaxAge      time.Duration
}

// ArchiveFill reads OBS_ARCHIVE's stream info under the backend's exact grant. It only reads,
// and sends no subjects_filter (spec §7 F12). The caller bounds it; a denied request surfaces as
// ctx's deadline.
func (p *Prober) ArchiveFill(ctx context.Context) (StreamFill, error) {
	return p.streamFill(ctx, StreamArchive)
}

// MetricsFill is ArchiveFill for OBS_METRICS, the Metrics status card's transport section (spec
// L2-M2-B05 D7f, D13).
func (p *Prober) MetricsFill(ctx context.Context) (StreamFill, error) {
	return p.streamFill(ctx, StreamMetrics)
}

func (p *Prober) streamFill(ctx context.Context, name string) (StreamFill, error) {
	s, err := p.js.Stream(ctx, name)
	if err != nil {
		return StreamFill{}, fmt.Errorf("jetstream: stream %s: %w", name, err)
	}
	i := s.CachedInfo()
	if i == nil {
		return StreamFill{}, fmt.Errorf("jetstream: stream %s: no info", name)
	}
	return StreamFill{Bytes: i.State.Bytes, Msgs: i.State.Msgs, MaxBytes: i.Config.MaxBytes, MaxAge: i.Config.MaxAge}, nil
}
