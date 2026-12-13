package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// errBadDocument is a stored document that does not decode or names another host: the lane logs
// it, counts it store_errors{state} and starts empty (§6.6 rule 6).
var errBadDocument = errors.New("metrics-writer: stored state document is unusable")

type record = messagingv1.MetricsState_ContainerRecord

// document is one host's OBS_METRICS_STATE document as its lane holds it (spec §6.8). gen counts
// changes; publishedGen is the gen of the newest document the bucket acknowledged, so an item
// applied at gen g settles once publishedGen ≥ g (D3). It is the lane loop's alone.
type document struct {
	host                              string
	maxRecords                        int
	loaded                            bool
	records                           map[string]*record
	resolutionMs                      uint32
	newestSampleNs, rollupWatermarkNs int64
	gen, publishedGen                 uint64
	lastPub                           time.Time // the last publish attempt
}

func newDocument(host string, maxRecords int) *document {
	return &document{host: host, maxRecords: maxRecords, records: map[string]*record{}}
}

// load takes the stored document, once, before any item applies. The rollup watermark moves
// only through advanceWatermark, from the lane (L2-M1-B03 D-202); apply never touches it.
func (d *document) load(st *messagingv1.MetricsState) {
	for _, r := range st.GetContainers() {
		if id := r.GetContainerId(); id != "" {
			d.records[id] = &record{ContainerId: id, LastSeenUnixNano: r.GetLastSeenUnixNano(), RemovedUnixNano: r.GetRemovedUnixNano()}
		}
	}
	d.resolutionMs, d.newestSampleNs, d.rollupWatermarkNs = st.GetResolutionMs(), st.GetNewestSampleUnixNano(), st.GetRollupWatermarkUnixNano()
	d.loaded = true
}

// apply records one durable item (D12, D14): each imported part's newest sample as a maximum of
// last_seen, each removal marker once (a record is created for an unknown container), the host's
// newest sample as a maximum, and resolution_ms from the batch holding it. Records past maxRecords
// are evicted in D15's order (final, spec L2-M1-B04 D8). gen moves iff anything changed; it returns
// the evictions, and among them the removed, sampled records: their series stay in the stores
// where cleanup can no longer reach them (untracked).
func (d *document) apply(parts []part, newestNs int64, resolutionMs uint32) (evicted, untracked int) {
	changed := false
	get := func(id string) *record {
		r, ok := d.records[id]
		if !ok {
			r = &record{ContainerId: id}
			d.records[id] = r
			changed = true
		}
		return r
	}
	for _, p := range parts {
		if p.newestNs > 0 {
			if r := get(p.containerID); p.newestNs > r.LastSeenUnixNano {
				r.LastSeenUnixNano, changed = p.newestNs, true
			}
		}
		if p.removedNs > 0 {
			if r := get(p.containerID); r.RemovedUnixNano == 0 {
				r.RemovedUnixNano, changed = p.removedNs, true
			}
		}
	}
	if newestNs > 0 && newestNs >= d.newestSampleNs {
		if newestNs > d.newestSampleNs {
			d.newestSampleNs, changed = newestNs, true
		}
		if d.resolutionMs != resolutionMs {
			d.resolutionMs, changed = resolutionMs, true
		}
	}
	for len(d.records) > d.maxRecords {
		if v := d.evictOne(); v.GetRemovedUnixNano() > 0 && v.GetLastSeenUnixNano() > 0 {
			untracked++
		}
		evicted++
		changed = true
	}
	if changed {
		d.gen++
	}
	return evicted, untracked
}

// drop deletes id's record once cleanup deleted its series (spec L2-M1-B04 D7, D16) and bumps gen so
// the coalesced publish carries it; false when there is none.
func (d *document) drop(id string) bool {
	if _, ok := d.records[id]; !ok {
		return false
	}
	delete(d.records, id)
	d.gen++
	return true
}

// advanceWatermark moves rollup_watermark_unix_nano forward to ns, never back, and bumps gen so the
// coalesced publish carries it (L2-M1-B03 §6.6). A value > 0 means every window ending at or before
// it is final in the rollup tier: written, or skipped and counted (D27).
func (d *document) advanceWatermark(ns int64) bool {
	if ns <= d.rollupWatermarkNs {
		return false
	}
	d.rollupWatermarkNs = ns
	d.gen++
	return true
}

// evictOne drops the first record in D15's order: removed and never sampled, oldest removal
// first; then removed, oldest removal first; then live, oldest last_seen first. It returns the victim.
func (d *document) evictOne() *record {
	tier := func(r *record) (int, int64) {
		switch {
		case r.GetRemovedUnixNano() != 0 && r.GetLastSeenUnixNano() == 0:
			return 0, r.GetRemovedUnixNano()
		case r.GetRemovedUnixNano() != 0:
			return 1, r.GetRemovedUnixNano()
		}
		return 2, r.GetLastSeenUnixNano()
	}
	var victim *record
	for _, r := range d.records {
		if victim == nil {
			victim = r
			continue
		}
		rt, rk := tier(r)
		vt, vk := tier(victim)
		if c := cmp.Or(cmp.Compare(rt, vt), cmp.Compare(rk, vk), cmp.Compare(r.GetContainerId(), victim.GetContainerId())); c < 0 {
			victim = r
		}
	}
	delete(d.records, victim.GetContainerId())
	return victim
}

// encode is the whole document at the current gen (§6.8), records ordered by id.
func (d *document) encode(now time.Time) ([]byte, error) {
	recs := make([]*record, 0, len(d.records))
	for _, id := range slices.Sorted(maps.Keys(d.records)) {
		recs = append(recs, d.records[id])
	}
	return proto.Marshal(&messagingv1.MetricsState{SchemaVersion: schemaVersion, HostId: d.host, UpdatedUnixNano: now.UnixNano(),
		ResolutionMs: d.resolutionMs, NewestSampleUnixNano: d.newestSampleNs, RollupWatermarkUnixNano: d.rollupWatermarkNs, Containers: recs})
}

// loadDocument is the lane's first I/O job: the bucket-wide direct get, last_by_subj the host's
// key (P01 H3; never js.KeyValue, which is denied). Status 404 is no document; a transport failure
// or another status is returned for a retry; an unusable document is errBadDocument.
func loadDocument(ctx context.Context, nc *nats.Conn, host string, timeout time.Duration) (*messagingv1.MetricsState, error) {
	key, err := subjects.MetricsStateSubject(host)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]string{"last_by_subj": key})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	reply, err := nc.RequestWithContext(ctx, subjects.MetricsStateDirectGetAll, body)
	if err != nil {
		return nil, fmt.Errorf("metrics-writer: state direct get: %w", err)
	}
	switch status := reply.Header.Get("Status"); status {
	case "":
	case "404":
		return &messagingv1.MetricsState{}, nil
	default:
		return nil, fmt.Errorf("metrics-writer: state direct get: status %s", status)
	}
	var st messagingv1.MetricsState
	if err := proto.Unmarshal(reply.Data, &st); err != nil {
		return nil, fmt.Errorf("%w: %d bytes do not decode", errBadDocument, len(reply.Data))
	}
	if st.GetHostId() != host {
		return nil, fmt.Errorf("%w: it names another host", errBadDocument)
	}
	return &st, nil
}

// publishDocument replaces the host's document whole and awaits the PubAck. A refusal, 10077
// ("maximum bytes exceeded") included, is returned: the lane counts it and retries at the next
// interval with the document still ahead of its acks.
func publishDocument(ctx context.Context, js natsjs.JetStream, host string, data []byte, timeout time.Duration) error {
	key, err := subjects.MetricsStateSubject(host)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if _, err := js.Publish(ctx, key, data); err != nil {
		return fmt.Errorf("metrics-writer: state publish: %w", err)
	}
	return nil
}
