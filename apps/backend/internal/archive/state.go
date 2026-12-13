package archive

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// errBadDocument is a stored document that does not decode or names another host: the lane logs
// it and starts empty (D4).
var errBadDocument = errors.New("archive: stored state document is unusable")

type record = messagingv1.ArchiveState_ContainerRecord

// document is one host's OBS_ARCHIVE_STATE document as the lane holds it (spec §6.5, D4, D17,
// D19). It only ever holds acked data, so a publish never runs ahead of the store.
type document struct {
	host     string
	loaded   bool
	recs     map[string]*record
	dirty    bool
	lastPub  time.Time
	maxBytes int
}

func newDocument(host string, maxBytes int) *document {
	return &document{host: host, recs: map[string]*record{}, maxBytes: maxBytes}
}

// merge takes the stored document's records; it runs once, before any ack (D4).
func (d *document) merge(st *messagingv1.ArchiveState) {
	for _, r := range st.GetContainers() {
		if r.GetContainerId() != "" {
			d.recs[r.GetContainerId()] = r
		}
	}
	d.loaded = true
}

// cursorAfter reports whether (t, ord) is above c (or c is unset).
func cursorAfter(c *messagingv1.ArchiveState_Cursor, t int64, ord uint32) bool {
	return c == nil || t > c.GetTimestampUnixNano() || (t == c.GetTimestampUnixNano() && ord > c.GetOrdinal())
}

// applyBatch upserts a batch's container on ack: every entry counts, duplicates included, since
// the store holds them all.
func (d *document) applyBatch(container string, b *messagingv1.ArchiveLogBatch) {
	es := b.GetEntries()
	if len(es) == 0 {
		return
	}
	r, ok := d.recs[container]
	if !ok {
		minT := es[0].GetTimestampUnixNano()
		for _, e := range es {
			minT = min(minT, e.GetTimestampUnixNano())
		}
		r = &record{ContainerId: container, FirstArchivedUnixNano: minT}
		d.recs[container] = r
	}
	for _, e := range es {
		t, ord := e.GetTimestampUnixNano(), e.GetOrdinal()
		cur := &r.Stdout
		if e.GetStream() == messagingv1.LogEntry_STREAM_STDERR {
			cur = &r.Stderr
		}
		if cursorAfter(*cur, t, ord) {
			*cur = &messagingv1.ArchiveState_Cursor{TimestampUnixNano: t, Ordinal: ord}
		}
		r.LastArchivedUnixNano = max(r.LastArchivedUnixNano, t)
	}
	if b.GetContainer() != nil {
		r.Container = b.GetContainer()
	}
	d.dirty = true
}

// applyMarker sets removed_unix_nano once (A08 D4: a later marker never moves it). known is false
// for a container with no record: counted unknown_container and acked (D19).
func (d *document) applyMarker(container string, removed int64) (known bool) {
	r, ok := d.recs[container]
	if !ok {
		return false
	}
	if r.RemovedUnixNano == 0 {
		r.RemovedUnixNano = removed
		d.dirty = true
	}
	return true
}

// encode builds the whole document, trimming it to maxBytes first (D17): removed records oldest
// removal first, then live ones oldest last_archived first. It returns the counts trimmed.
func (d *document) encode(now time.Time) (data []byte, trimmedRemoved, trimmedLive int, err error) {
	recs := make([]*record, 0, len(d.recs))
	for _, r := range d.recs {
		recs = append(recs, r)
	}
	// Trim order: removed (oldest removal) before live (oldest last_archived); the tail is kept.
	slices.SortFunc(recs, func(a, b *record) int {
		ra, rb := a.GetRemovedUnixNano() != 0, b.GetRemovedUnixNano() != 0
		switch {
		case ra != rb:
			if ra {
				return -1
			}
			return 1
		case ra:
			return cmp.Or(cmp.Compare(a.GetRemovedUnixNano(), b.GetRemovedUnixNano()), cmp.Compare(a.GetContainerId(), b.GetContainerId()))
		}
		return cmp.Or(cmp.Compare(a.GetLastArchivedUnixNano(), b.GetLastArchivedUnixNano()), cmp.Compare(a.GetContainerId(), b.GetContainerId()))
	})
	st := &messagingv1.ArchiveState{SchemaVersion: 1, HostId: d.host, UpdatedUnixNano: now.UnixNano(), Containers: recs}
	for {
		data, err = proto.Marshal(st)
		if err != nil || len(data) <= d.maxBytes || len(st.Containers) == 0 {
			return data, trimmedRemoved, trimmedLive, err
		}
		gone := st.Containers[0]
		st.Containers = st.Containers[1:]
		delete(d.recs, gone.GetContainerId())
		if gone.GetRemovedUnixNano() != 0 {
			trimmedRemoved++
		} else {
			trimmedLive++
		}
	}
}

// loadDocument is the lane's first I/O job (D4): the bucket-wide direct get, last_by_subj the
// host's key, under ioTimeout. A Status 404 is no document. A transport failure is returned for a
// retry; an unusable document is errBadDocument.
func loadDocument(ctx context.Context, nc *nats.Conn, host string) (*messagingv1.ArchiveState, error) {
	key, err := subjects.ArchiveStateSubject(host)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]string{"last_by_subj": key})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	reply, err := nc.RequestWithContext(ctx, subjects.ArchiveStateDirectGetAll, body)
	if err != nil {
		return nil, fmt.Errorf("archive: state direct get: %w", err)
	}
	switch status := reply.Header.Get("Status"); status {
	case "":
	case "404":
		return &messagingv1.ArchiveState{}, nil
	default:
		return nil, fmt.Errorf("archive: state direct get: status %s", status)
	}
	var st messagingv1.ArchiveState
	if err := proto.Unmarshal(reply.Data, &st); err != nil {
		return nil, fmt.Errorf("%w: %d bytes do not decode", errBadDocument, len(reply.Data))
	}
	if st.GetHostId() != host {
		return nil, fmt.Errorf("%w: it names host %.64q", errBadDocument, st.GetHostId())
	}
	return &st, nil
}

// publishDocument replaces the host's document and awaits the PubAck (spec §6.5). A refusal,
// 10077 included, is returned: the lane keeps it dirty and retries at the next interval.
func publishDocument(ctx context.Context, js natsjs.JetStream, host string, data []byte) error {
	key, err := subjects.ArchiveStateSubject(host)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	if _, err := js.Publish(ctx, key, data); err != nil {
		return fmt.Errorf("archive: state publish: %w", err)
	}
	return nil
}
