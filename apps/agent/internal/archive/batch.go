package archive

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The collector's own batcher (spec D7): one batch per container worker, cut on whichever limit
// fires first. Constants by intent, not §5.1 keys; stream/batching.go is the live path's and is
// untouched.
const (
	MaxBatchEntries = 500
	MaxBatchBytes   = 256 << 10   // encoded estimate: envelope + Σ(len(data) + entryOverhead)
	MaxBatchDelay   = time.Second // from the batch's first entry

	// entryOverhead bounds one ArchiveLogEntry's encoding beyond its data: the key varints, the
	// stream, the split flag, the data length and the repeated-field tag and length (≤ 28 B).
	entryOverhead = 32

	// msgIDDomain separates the Nats-Msg-Id hash from every other derived id in the tree. It is
	// deliberately not subject-shaped (the events.go eventIDDomain rule, invariant 4).
	msgIDDomain = "docker-observability archive batch v1"
)

// batch is one worker's pending ArchiveLogBatch: the entries, read in order, and their encoded
// estimate. The envelope (ids and container metadata) is sized once per read.
type batch struct {
	envelope int
	entries  []*messagingv1.ArchiveLogEntry
	estimate int // Σ(len(data) + entryOverhead)
}

func newBatch(hostID, containerID string, meta *messagingv1.ArchiveContainer) batch {
	return batch{envelope: proto.Size(&messagingv1.ArchiveLogBatch{
		SchemaVersion: schemaVersion, HostId: hostID, ContainerId: containerID, Container: meta,
	})}
}

// fits reports whether e can join without passing a limit. An empty batch takes any entry, so a
// maximal piece always goes out, alone (spec D12).
func (b *batch) fits(e *messagingv1.ArchiveLogEntry) bool {
	if len(b.entries) == 0 {
		return true
	}
	return len(b.entries) < MaxBatchEntries && b.envelope+b.estimate+len(e.GetData())+entryOverhead <= MaxBatchBytes
}

func (b *batch) add(e *messagingv1.ArchiveLogEntry) {
	b.entries = append(b.entries, e)
	b.estimate += len(e.GetData()) + entryOverhead
}

func (b *batch) reset() { b.entries, b.estimate = nil, 0 }

// msgID is the batch's Nats-Msg-Id (spec D17): lower-hex sha256 of the domain, the host, 0x00,
// the container, 0x00, then for stdout and for stderr a present byte and, when present, the
// stream's first and last keys (big-endian int64 timestamp, uint32 ordinal), then the entry
// count as a uint32. A retry sends the same id; a re-read with the same keys has the same content
// (A06's keys are exact), so JetStream answering it Duplicate is a true duplicate. A removal marker
// has no entries and its time is not hashed, so every marker of a container shares one id, which
// never equals a batch's: a batch has a present byte of 1 and a count ≥ 1 (spec L1-M8-A08 D3).
func msgID(b *messagingv1.ArchiveLogBatch) string {
	h := sha256.New()
	h.Write([]byte(msgIDDomain))
	h.Write([]byte(b.GetHostId()))
	h.Write([]byte{0})
	h.Write([]byte(b.GetContainerId()))
	h.Write([]byte{0})
	var key [12]byte
	writeKey := func(e *messagingv1.ArchiveLogEntry) {
		binary.BigEndian.PutUint64(key[:8], uint64(e.GetTimestampUnixNano())) //nolint:gosec // G115: the bit pattern is hashed, not interpreted
		binary.BigEndian.PutUint32(key[8:], e.GetOrdinal())
		h.Write(key[:])
	}
	for _, st := range []messagingv1.LogEntry_Stream{messagingv1.LogEntry_STREAM_STDOUT, messagingv1.LogEntry_STREAM_STDERR} {
		var first, last *messagingv1.ArchiveLogEntry
		for _, e := range b.GetEntries() {
			if e.GetStream() != st {
				continue
			}
			if first == nil {
				first = e
			}
			last = e
		}
		if first == nil {
			h.Write([]byte{0})
			continue
		}
		h.Write([]byte{1})
		writeKey(first)
		writeKey(last)
	}
	var count [4]byte
	binary.BigEndian.PutUint32(count[:], uint32(len(b.GetEntries()))) //nolint:gosec // G115: at most MaxBatchEntries
	h.Write(count[:])
	return hex.EncodeToString(h.Sum(nil))
}
