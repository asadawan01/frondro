// Package natsstate reads OBS_METRICS_STATE for the metrics history (spec L2-M2-B05 D1, D27). It
// is the NATS half of metricstore.StateSource, kept out of metricstore, which is HTTP only.
package natsstate

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// readTimeout bounds one direct get (invariant 5).
const readTimeout = 3 * time.Second

type natsState struct{ nc *nats.Conn }

// New reads a host's document with the backend's one exact grant (D-184): a direct get on
// subjects.MetricsStateDirectGetAll with the body {"last_by_subj": subjects.MetricsStateSubject(h)},
// mirroring history/state.go. Status "" decodes, "404" is an empty document naming the host,
// anything else is metricstore.ErrStateUnavailable; so is a document that does not decode or names
// another host (invariant 8). One request per call: no cache and no lock (invariant 9).
func New(nc *nats.Conn) metricstore.StateSource { return natsState{nc: nc} }

func (s natsState) MetricsState(ctx context.Context, hostID string) (*messagingv1.MetricsState, error) {
	key, err := subjects.MetricsStateSubject(hostID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", metricstore.ErrStateUnavailable, err)
	}
	body, err := json.Marshal(map[string]string{"last_by_subj": key})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", metricstore.ErrStateUnavailable, err)
	}
	rctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	reply, err := s.nc.RequestWithContext(rctx, subjects.MetricsStateDirectGetAll, body)
	if err != nil {
		if ctx.Err() != nil { // the caller's own cancel or deadline, returned as is
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: direct get: %v", metricstore.ErrStateUnavailable, err) // %v: one sentinel to match on
	}
	switch status := reply.Header.Get("Status"); status {
	case "":
	case "404":
		return &messagingv1.MetricsState{HostId: hostID}, nil
	default:
		return nil, fmt.Errorf("%w: direct get status %.8q", metricstore.ErrStateUnavailable, status)
	}
	var st messagingv1.MetricsState
	if err := proto.Unmarshal(reply.Data, &st); err != nil {
		return nil, fmt.Errorf("%w: %d bytes do not decode", metricstore.ErrStateUnavailable, len(reply.Data))
	}
	if st.GetHostId() != hostID {
		return nil, fmt.Errorf("%w: the document names host %.64q", metricstore.ErrStateUnavailable, st.GetHostId())
	}
	return &st, nil
}
