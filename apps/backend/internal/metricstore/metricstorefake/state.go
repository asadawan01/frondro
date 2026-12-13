package metricstorefake

import (
	"context"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// State is an in-memory metricstore.StateSource (spec L2-M2-B05 §6.8): one document per host, a
// scripted error per host, and a read count. Documents are cloned in and out.
type State struct {
	mu    sync.Mutex
	docs  map[string]*messagingv1.MetricsState
	errs  map[string]error
	reads int
}

var _ metricstore.StateSource = (*State)(nil)

// NewState is a state with no document: every host reads as an empty document naming it.
func NewState() *State {
	return &State{docs: map[string]*messagingv1.MetricsState{}, errs: map[string]error{}}
}

// Set stores a clone of doc as hostID's document.
func (s *State) Set(hostID string, doc *messagingv1.MetricsState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.docs[hostID] = proto.Clone(doc).(*messagingv1.MetricsState)
}

// Fail makes hostID's reads return err (nil clears it).
func (s *State) Fail(hostID string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs[hostID] = err
}

// Reads is the number of MetricsState calls so far.
func (s *State) Reads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

// MetricsState answers hostID's document, its scripted error, or an empty document naming it, as
// natsstate answers a "404"; a done ctx is its own error.
func (s *State) MetricsState(ctx context.Context, hostID string) (*messagingv1.MetricsState, error) {
	s.mu.Lock()
	s.reads++
	doc, err := s.docs[hostID], s.errs[hostID]
	s.mu.Unlock()
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case err != nil:
		return nil, err
	case doc == nil:
		return &messagingv1.MetricsState{HostId: hostID}, nil
	}
	return proto.Clone(doc).(*messagingv1.MetricsState), nil
}
