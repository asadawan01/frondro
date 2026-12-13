package history

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// stateReadTimeout bounds one direct get (invariant 5).
const stateReadTimeout = 3 * time.Second

type natsState struct{ nc *nats.Conn }

// NewNATSState reads a host's document with the backend's one exact grant (D-146): a direct get on
// subjects.ArchiveStateDirectGetAll with the body {"last_by_subj": subjects.ArchiveStateSubject(h)},
// mirroring the archiver's read (archive/state.go loadDocument). Status "" decodes, "404" is an
// empty document, anything else is ErrStateUnavailable; so is a document that does not decode or
// names another host (invariant 8). One request per call: no cache and no lock (invariant 9).
func NewNATSState(nc *nats.Conn) StateSource { return natsState{nc: nc} }

func (s natsState) State(ctx context.Context, hostID string) (*messagingv1.ArchiveState, error) {
	key, err := subjects.ArchiveStateSubject(hostID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStateUnavailable, err)
	}
	body, err := json.Marshal(map[string]string{"last_by_subj": key})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStateUnavailable, err)
	}
	rctx, cancel := context.WithTimeout(ctx, stateReadTimeout)
	defer cancel()
	reply, err := s.nc.RequestWithContext(rctx, subjects.ArchiveStateDirectGetAll, body)
	if err != nil {
		if ctx.Err() != nil { // the caller's own cancel or deadline, returned as is
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: direct get: %v", ErrStateUnavailable, err) // %v: one sentinel to match on
	}
	switch status := reply.Header.Get("Status"); status {
	case "":
	case "404":
		return &messagingv1.ArchiveState{HostId: hostID}, nil
	default:
		return nil, fmt.Errorf("%w: direct get status %.8q", ErrStateUnavailable, status)
	}
	var st messagingv1.ArchiveState
	if err := proto.Unmarshal(reply.Data, &st); err != nil {
		return nil, fmt.Errorf("%w: %d bytes do not decode", ErrStateUnavailable, len(reply.Data))
	}
	if st.GetHostId() != hostID {
		return nil, fmt.Errorf("%w: the document names host %.64q", ErrStateUnavailable, st.GetHostId())
	}
	return &st, nil
}
