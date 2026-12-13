package natsclient

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the archive collector's transport (L1 🔶22; spec L1-M8-A07 D16). It holds the two
// things the agent does with the archive and nothing else: one JetStream publish per batch, which
// waits for its PubAck, and the raw direct get of this host's own OBS_ARCHIVE_STATE key.
//
// Unlike LogPublisher it never counts, logs or swallows a failure. The archive is lossless by
// backpressure, so every failure goes back to the collector, which keeps the batch and retries it
// while it stops reading Docker (invariant 5 as 🔶22 amends it). Invariant 6: a batch leaves only
// through jetstream.PublishMsg, never Client.Publish. Invariants 7 and 8: both subjects are built
// from this agent's own host id, and a batch for another host is refused before anything is sent.

// archiveRefusedCode is JetStream's err_code for a publish a full discard-new stream refuses,
// by max_bytes or by the per-subject cap (spec L1-M8-I11 §7 F8).
const archiveRefusedCode jetstream.ErrorCode = 10077

// archiveSchemaVersion is the only ArchiveState version this agent reads (archive.proto).
const archiveSchemaVersion = 1

// The headers of a status reply (nats.go keeps its own unexported; spec L1-M8-A07 §7 N4).
const (
	statusHeader      = "Status"
	descriptionHeader = "Description"
)

// ErrArchiveRefused means OBS_ARCHIVE refused the batch: JetStream err_code 10077, full by
// max_bytes or by the per-subject cap (discard new). Backpressure, never loss: the caller retries
// the same batch.
var ErrArchiveRefused = errors.New("natsclient: archive stream refused the batch")

// ErrArchiveStateMismatch means the state reply is not this host's document (host_id or
// schema_version).
var ErrArchiveStateMismatch = errors.New("natsclient: archive state document is not this host's")

// ArchivePublisher is the agent's archive transport (spec L1-M8-A07 D16): one JetStream publish
// per batch to ArchiveLogs(host, container), awaiting its PubAck, and the raw direct get of this
// host's own OBS_ARCHIVE_STATE key (I11 H1). It never counts, logs or swallows a failure: the
// collector retries. Safe for concurrent use. Publishing needs no $JS.API grant (jetstream.New
// reuses the inbox).
type ArchivePublisher struct {
	js           jetstream.JetStream
	nc           *nats.Conn
	hostID       string
	stateSubject string
}

// NewArchivePublisher validates hostID through the subject constructor and binds the JetStream
// context. It performs no I/O.
func NewArchivePublisher(c *Client, hostID string) (*ArchivePublisher, error) {
	if c == nil {
		return nil, errors.New("natsclient: archive publisher needs a client")
	}
	state, err := subjects.ArchiveStateDirectGet(hostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: archive state subject: %w", err)
	}
	js, err := jetstream.New(c.nc)
	if err != nil {
		return nil, fmt.Errorf("natsclient: jetstream context: %w", err)
	}
	return &ArchivePublisher{js: js, nc: c.nc, hostID: hostID, stateSubject: state}, nil
}

// Publish serializes b and publishes it to OBS_ARCHIVE on ArchiveLogs(host, b.container_id) with
// Nats-Msg-Id = msgID, waiting at most DefaultPublishTimeout for the PubAck. Any PubAck is
// success, a duplicate included: the stream already holds the batch.
//
// A nil batch, a batch for another host, a container id that is not 64 hex or an empty msgID wraps
// ErrBatchMismatch and sends nothing. A parent ctx already done returns ctx.Err(). A 10077
// refusal wraps ErrArchiveRefused. Anything else is returned wrapped.
func (p *ArchivePublisher) Publish(ctx context.Context, b *messagingv1.ArchiveLogBatch, msgID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch {
	case b == nil:
		return fmt.Errorf("%w: nil archive batch", ErrBatchMismatch)
	case msgID == "":
		return fmt.Errorf("%w: empty archive msg id", ErrBatchMismatch)
	case b.GetHostId() != p.hostID:
		return fmt.Errorf("%w: archive batch host_id %s", ErrBatchMismatch, b.GetHostId())
	}
	// archive.proto: container_id is the full 64-hex id, stricter than the subject token rule.
	if err := docker.ValidateContainerID(b.GetContainerId()); err != nil {
		return fmt.Errorf("%w: %w", ErrBatchMismatch, err)
	}
	subject, err := subjects.ArchiveLogs(p.hostID, b.GetContainerId())
	if err != nil {
		return fmt.Errorf("%w: archive subject: %w", ErrBatchMismatch, err)
	}
	data, err := proto.Marshal(b)
	if err != nil {
		return fmt.Errorf("natsclient: marshal archive batch: %w", err)
	}
	pctx, cancel := context.WithTimeout(ctx, DefaultPublishTimeout)
	defer cancel()
	if _, err := p.js.PublishMsg(pctx, &nats.Msg{Subject: subject, Data: data}, jetstream.WithMsgID(msgID)); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		var apiErr *jetstream.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode == archiveRefusedCode {
			return fmt.Errorf("%w: %w", ErrArchiveRefused, err)
		}
		return fmt.Errorf("natsclient: archive publish: %w", err)
	}
	return nil
}

// ReadState is the raw direct get of this host's own state key: an empty request on
// ArchiveStateDirectGet(host), answered from KV_OBS_ARCHIVE_STATE, bounded by
// DefaultPublishTimeout. A Status 404 reply is (nil, nil): no document yet. Any other status is an
// error naming the status and its description. A missing bucket is nats.ErrNoResponders, returned
// as an error; it is not a permissions violation, so the connection stays up. A document for
// another host or schema wraps ErrArchiveStateMismatch.
func (p *ArchivePublisher) ReadState(ctx context.Context) (*messagingv1.ArchiveState, error) {
	rctx, cancel := context.WithTimeout(ctx, DefaultPublishTimeout)
	defer cancel()
	msg, err := p.nc.RequestWithContext(rctx, p.stateSubject, nil)
	if err != nil {
		return nil, fmt.Errorf("natsclient: archive state read: %w", err)
	}
	if status := msg.Header.Get(statusHeader); status != "" {
		if status == "404" {
			return nil, nil
		}
		return nil, fmt.Errorf("natsclient: archive state read: status %s %q", status, msg.Header.Get(descriptionHeader))
	}
	var st messagingv1.ArchiveState
	if err := proto.Unmarshal(msg.Data, &st); err != nil {
		return nil, fmt.Errorf("natsclient: archive state does not decode: %w", err)
	}
	if st.GetHostId() != p.hostID || st.GetSchemaVersion() != archiveSchemaVersion {
		return nil, fmt.Errorf("%w: host_id %s, schema_version %d", ErrArchiveStateMismatch, st.GetHostId(), st.GetSchemaVersion())
	}
	return &st, nil
}
