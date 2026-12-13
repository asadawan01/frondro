package docker

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// Fake is an in-memory Engine for tests that must not need a live daemon (MVP_DESIGN.md
// §8.1). It imports no Docker SDK, so its Engine assertion below proves that the Engine
// signatures carry no SDK type. It applies Client's id validation and sentinels and returns
// clones. Configure it before first use; it is read-only afterwards, so concurrent callers
// are safe.
type Fake struct {
	Info       *messagingv1.HostInfo          // nil → an empty HostInfo
	Containers []*messagingv1.ContainerDetail // GetContainer keys on Container.ContainerId; list order = slice order
	Down       bool                           // every data method fails wrapping ErrUnavailable; Probe → UNAVAILABLE
	Host       string                         // DaemonHost; "" → "fake://"

	LogTTY    bool                 // OpenLogs, TailLogs and the archive reads treat their source as a raw TTY stream (no frame headers)
	LogSource func() io.ReadCloser // one reader per OpenLogs or TailLogs call; nil → an empty, closed stream

	// ArchiveMeta is each container's archive metadata, keyed by id; an id absent here is
	// ErrContainerNotFound, as an inspect would be (spec L1-M8-A06 D11).
	ArchiveMeta map[string]*messagingv1.ArchiveContainer
	// Identities is each container's metrics identity, keyed by id (spec L2-M1-A01 D3). An id absent
	// here but present in Containers answers that summary's name with no compose labels; an id in
	// neither is ErrContainerNotFound, as an inspect would be.
	Identities map[string]*messagingv1.ContainerMetrics_Identity
	// ArchiveSource is the daemon's body for one archive read, given the since it asked for
	// (unix ns, 0 = from the first line) and whether it follows. The source applies the
	// daemon's one-time inclusive since gate itself. nil → an empty, closed body.
	ArchiveSource func(since int64, follow bool) io.ReadCloser
	// ArchiveSourceFor, when set, wins over ArchiveSource: one body per archive read of
	// containerID (spec L1-M8-A07 D21; the StatsSourceFor precedent). A FakeArchiveLog's Source
	// carries its own framing mode, which then wins over LogTTY.
	ArchiveSourceFor func(containerID string, since int64, follow bool) io.ReadCloser

	// StatsSource is the scripted Docker stats JSON body: one container.StatsResponse object
	// per record, exactly as the daemon streams them. One reader per OpenStats call; nil → an
	// empty, closed stream.
	StatsSource func() io.ReadCloser
	// StatsSourceFor, when set, wins over StatsSource: one reader per OpenStats call for that
	// container, so a test can script each container's stream apart (spec L1-M5-A04 D19).
	StatsSourceFor func(containerID string) io.ReadCloser

	// EventSource is the scripted Docker events NDJSON body: one daemon event object per
	// record. One reader per subscription — the stream reopens after a body ends, so this is
	// called again per reopen. nil → an empty body, which is an events stream that never
	// yields anything.
	EventSource func() io.ReadCloser
}

var _ Engine = (*Fake)(nil)

// HostInfo returns a clone of Info.
func (f *Fake) HostInfo(ctx context.Context) (*messagingv1.HostInfo, error) {
	if err := f.unavailable(ctx, "host info"); err != nil {
		return nil, err
	}
	if f.Info == nil {
		return &messagingv1.HostInfo{}, nil
	}
	return proto.Clone(f.Info).(*messagingv1.HostInfo), nil
}

// ListContainers returns a clone of each configured container's summary, in slice order.
func (f *Fake) ListContainers(ctx context.Context) (*messagingv1.ListContainersResponse, error) {
	if err := f.unavailable(ctx, "list containers"); err != nil {
		return nil, err
	}
	out := &messagingv1.ListContainersResponse{Containers: make([]*messagingv1.ContainerSummary, 0, len(f.Containers))}
	for _, d := range f.Containers {
		if s := d.GetContainer(); s != nil {
			out.Containers = append(out.Containers, proto.Clone(s).(*messagingv1.ContainerSummary))
		}
	}
	return out, nil
}

// GetContainer returns a clone of the configured detail whose container id is id.
func (f *Fake) GetContainer(ctx context.Context, id string) (*messagingv1.ContainerDetail, error) {
	if err := validateContainerID(id); err != nil {
		return nil, err
	}
	if err := f.unavailable(ctx, "get container "+id); err != nil {
		return nil, err
	}
	for _, d := range f.Containers {
		if d.GetContainer().GetContainerId() == id {
			return proto.Clone(d).(*messagingv1.ContainerDetail), nil
		}
	}
	return nil, fmt.Errorf("%w: get container %s", ErrContainerNotFound, id)
}

// ContainerIdentity returns a clone of Identities[id], else the configured summary's name with no
// compose labels, with Client's id rule and sentinels (spec L2-M1-A01 D3).
func (f *Fake) ContainerIdentity(ctx context.Context, id string) (*messagingv1.ContainerMetrics_Identity, error) {
	if err := validateContainerID(id); err != nil {
		return nil, err
	}
	if err := f.unavailable(ctx, "container identity "+id); err != nil {
		return nil, err
	}
	if v, ok := f.Identities[id]; ok && v != nil {
		return proto.Clone(v).(*messagingv1.ContainerMetrics_Identity), nil
	}
	for _, d := range f.Containers {
		if s := d.GetContainer(); s.GetContainerId() == id {
			return &messagingv1.ContainerMetrics_Identity{Name: s.GetName()}, nil
		}
	}
	return nil, fmt.Errorf("%w: container identity %s", ErrContainerNotFound, id)
}

// OpenLogs serves LogSource through the same reader the SDK-backed Client uses, so a test
// against the Fake exercises the real demultiplexer. It applies the same validation and the
// same sentinels; it imports no Docker SDK type (MVP-M1-A02 H3).
func (f *Fake) OpenLogs(ctx context.Context, opts LogOptions) (*LogStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if err := f.unavailable(ctx, "open logs "+opts.ContainerID); err != nil {
		return nil, err
	}
	key, seq, err := newStreamKey(opts)
	if err != nil {
		return nil, err
	}
	body := io.NopCloser(bytes.NewReader(nil))
	if f.LogSource != nil {
		body = f.LogSource()
	}
	return newLogStream(ctx, body, f.LogTTY, key, seq, opts.Buffer), nil
}

// TailLogs serves LogSource (LogTTY for the framing) through the same readTail the Client
// uses. Like the daemon's body, it is taken as already cut to tail and until; it ignores
// container state, as the tail must (spec MVP-M5-A14 D21).
func (f *Fake) TailLogs(ctx context.Context, opts TailOptions) (*messagingv1.TailLogsResponse, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if err := f.unavailable(ctx, "tail logs "+opts.ContainerID); err != nil {
		return nil, err
	}
	body := io.NopCloser(bytes.NewReader(nil))
	if f.LogSource != nil {
		body = f.LogSource()
	}
	return readTail(ctx, body, f.LogTTY, opts.TailLines)
}

// OpenArchiveLogs serves ArchiveSource (LogTTY for the framing) through the same reader and
// keyer the Client uses, with the same validation and sentinels.
func (f *Fake) OpenArchiveLogs(ctx context.Context, opts ArchiveReadOptions) (*ArchiveStream, error) {
	return f.openArchive(ctx, opts, true)
}

// DrainArchiveLogs is OpenArchiveLogs without follow; the source is told so.
func (f *Fake) DrainArchiveLogs(ctx context.Context, opts ArchiveReadOptions) (*ArchiveStream, error) {
	return f.openArchive(ctx, opts, false)
}

func (f *Fake) openArchive(ctx context.Context, opts ArchiveReadOptions, follow bool) (*ArchiveStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if err := f.unavailable(ctx, "archive logs "+opts.ContainerID); err != nil {
		return nil, err
	}
	meta, ok := f.ArchiveMeta[opts.ContainerID]
	if !ok {
		return nil, fmt.Errorf("%w: archive logs %s", ErrContainerNotFound, opts.ContainerID)
	}
	if meta == nil {
		meta = &messagingv1.ArchiveContainer{}
	} else {
		meta = proto.Clone(meta).(*messagingv1.ArchiveContainer)
	}
	body := io.NopCloser(bytes.NewReader(nil))
	switch {
	case f.ArchiveSourceFor != nil:
		body = f.ArchiveSourceFor(opts.ContainerID, opts.since(), follow)
	case f.ArchiveSource != nil:
		body = f.ArchiveSource(opts.since(), follow)
	}
	tty := f.LogTTY
	if s, ok := body.(*fakeArchiveSource); ok {
		tty = s.log.tty
	}
	return newArchiveStream(ctx, body, tty, meta, opts), nil
}

// OpenStats serves StatsSource through the same reader the SDK-backed Client uses, so a test
// against the Fake exercises the real decoder, the real pacer and the real derivation. It
// applies the same validation and the same sentinels; it imports no Docker SDK type.
func (f *Fake) OpenStats(ctx context.Context, opts StatsOptions) (*StatsStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if err := f.unavailable(ctx, "open stats "+opts.ContainerID); err != nil {
		return nil, err
	}
	body := io.NopCloser(bytes.NewReader(nil))
	switch {
	case f.StatsSourceFor != nil:
		body = f.StatsSourceFor(opts.ContainerID)
	case f.StatsSource != nil:
		body = f.StatsSource()
	}
	return newStatsStream(ctx, body, newStatsKey(opts), opts.Interval), nil
}

// OpenEvents serves EventSource through the same normalizer, the same action allowlist and
// the same reopen loop the SDK-backed Client uses, so a test against the Fake exercises the
// real decoder and the real event_id derivation. The NDJSON adapter lives in events.go, so
// this file still names no Docker SDK type.
func (f *Fake) OpenEvents(ctx context.Context, opts EventOptions) (*EventStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if err := f.unavailable(ctx, "open events"); err != nil {
		return nil, err
	}
	return newEventStream(ctx, opts, bodyEventOpener(f.EventSource), nil), nil
}

// Probe reports UNAVAILABLE when Down or when ctx is done, else CONNECTED.
func (f *Fake) Probe(ctx context.Context) messagingv1.DockerConnectivity {
	if f.Down || ctx.Err() != nil {
		return messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE
	}
	return messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED
}

// DaemonHost returns Host, or "fake://" when it is empty.
func (f *Fake) DaemonHost() string {
	if f.Host == "" {
		return "fake://"
	}
	return f.Host
}

// Close is a no-op.
func (f *Fake) Close() error { return nil }

// unavailable mirrors Client: a down daemon or a done ctx is ErrUnavailable (spec §6.3).
func (f *Fake) unavailable(ctx context.Context, op string) error {
	if f.Down {
		return fmt.Errorf("%w: %s: fake daemon down", ErrUnavailable, op)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrUnavailable, op, err)
	}
	return nil
}
