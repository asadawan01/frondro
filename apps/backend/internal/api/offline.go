package api

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// offline.go is the REST routes' offline fail-fast (spec L1-M2-B07 §6.1; L1_SCOPE.md §3.4.9). An
// OfflineGate decorates AgentRequests: a request to a host whose derived status is offline is
// refused at once with ErrHostOffline and sends nothing, while the first refusal of each interval
// starts one detached rpc.host_info probe that the gate owns. Every other status is asked as
// before (D1, D4). All state is per host and no lock is held across I/O (invariant 9). The gate
// writes no log line: Requests already logs each failed probe (R4).

// ErrHostOffline is a request refused, or asked and not answered, while the host is offline. It
// wraps natsclient.ErrHostUnavailable, so writeFailure matches it first (D12).
var ErrHostOffline = fmt.Errorf("%w: host offline", natsclient.ErrHostUnavailable)

// OfflineGateConfig is NewOfflineGate's input.
type OfflineGateConfig struct {
	Requests AgentRequests    // required: the *natsclient.Requests it decorates
	Status   HostStatusSource // required: *agents.Tracker
	Interval time.Duration    // the probe interval; <= 0 → natsclient.DefaultRequestTimeout (D3)
	Now      func() time.Time // nil → time.Now; a test seam
}

// OfflineGate implements AgentRequests. The binary passes it as Deps.Requests; demand and the
// reconciler keep the raw *natsclient.Requests (D1, D2; H3).
type OfflineGate struct {
	inner    AgentRequests
	status   HostStatusSource
	interval time.Duration
	now      func() time.Time

	ctx    context.Context // every probe's parent; cancelled by Stop
	cancel context.CancelFunc
	// mu orders a probe's wg.Add before Stop's Wait (spec §7: an Add racing a Wait at zero is a
	// misuse). Probe starts share the read lock, so hosts never serialise, and it guards no I/O.
	mu      sync.RWMutex
	stopped bool
	wg      sync.WaitGroup

	hosts sync.Map // hostID → *hostGate; only hosts read offline, dropped when they leave it
}

// hostGate is one offline host's episode: the last claimed probe and whether one answered (D5).
type hostGate struct {
	lastProbe atomic.Int64 // Now().UnixNano() of the last claimed probe; 0 = none this episode
	answered  atomic.Bool
}

var _ AgentRequests = (*OfflineGate)(nil)

// NewOfflineGate checks its collaborators and starts no goroutine. Probes run under ctx until Stop.
func NewOfflineGate(ctx context.Context, cfg OfflineGateConfig) (*OfflineGate, error) {
	if cfg.Requests == nil || cfg.Status == nil {
		return nil, errors.New("api: offline gate: Requests and Status are required")
	}
	g := &OfflineGate{inner: cfg.Requests, status: cfg.Status, interval: cfg.Interval, now: cfg.Now}
	if g.interval <= 0 {
		g.interval = natsclient.DefaultRequestTimeout
	}
	if g.now == nil {
		g.now = time.Now
	}
	g.ctx, g.cancel = context.WithCancel(ctx)
	return g, nil
}

// Stop is idempotent: no probe starts after it, and it cancels the running ones and waits for
// them. The gate still refuses and asks afterwards.
func (g *OfflineGate) Stop() {
	g.mu.Lock()
	g.stopped = true
	g.mu.Unlock()
	g.cancel()
	g.wg.Wait()
}

func (g *OfflineGate) GetHostInfo(ctx context.Context, hostID string) (*messagingv1.HostInfo, error) {
	return gated(g, hostID, func() (*messagingv1.HostInfo, error) { return g.inner.GetHostInfo(ctx, hostID) })
}

func (g *OfflineGate) ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error) {
	return gated(g, hostID, func() ([]*messagingv1.ContainerSummary, error) { return g.inner.ListContainers(ctx, hostID) })
}

func (g *OfflineGate) GetContainer(ctx context.Context, hostID, containerID string) (*messagingv1.ContainerDetail, error) {
	return gated(g, hostID, func() (*messagingv1.ContainerDetail, error) {
		return g.inner.GetContainer(ctx, hostID, containerID)
	})
}

func (g *OfflineGate) TailLogs(ctx context.Context, hostID, containerID string, lines uint32, until time.Time) (*messagingv1.TailLogsResponse, error) {
	return gated(g, hostID, func() (*messagingv1.TailLogsResponse, error) {
		return g.inner.TailLogs(ctx, hostID, containerID, lines, until)
	})
}

func (g *OfflineGate) StatsWindow(ctx context.Context, hostID, containerID string) (*messagingv1.GetStatsWindowResponse, error) {
	return gated(g, hostID, func() (*messagingv1.GetStatsWindowResponse, error) {
		return g.inner.StatsWindow(ctx, hostID, containerID)
	})
}

// gated is the §6.1 decision table, with the status read once. Every error comes with a nil
// payload (D-28).
func gated[T any](g *OfflineGate, hostID string, ask func() (T, error)) (T, error) {
	var zero T
	if g.status.Status(hostID).Status != agents.StatusOffline {
		g.hosts.Delete(hostID) // the episode ends when the host leaves offline
		return ask()
	}
	hg := g.host(hostID)
	if !hg.answered.Load() {
		g.claimProbe(hostID, hg)
		return zero, ErrHostOffline
	}
	v, err := ask()
	if unanswered(err) {
		hg.answered.Store(false)
		return zero, fmt.Errorf("%w: %w", ErrHostOffline, err)
	}
	return v, err
}

// RetainHosts drops the episode of every host keep refuses and returns how many it dropped: the
// host reload's hosts.Holder, so a removed offline host leaves no hostGate behind (spec L1-M3-B14
// D11; spec L1-M2-B07 R5). A probe already running for it finishes against its own hostGate.
func (g *OfflineGate) RetainHosts(keep func(hostID string) bool) int {
	n := 0
	g.hosts.Range(func(id, _ any) bool {
		if hostID, _ := id.(string); !keep(hostID) {
			g.hosts.Delete(id)
			n++
		}
		return true
	})
	return n
}

func (g *OfflineGate) host(hostID string) *hostGate {
	v, ok := g.hosts.Load(hostID)
	if !ok {
		v, _ = g.hosts.LoadOrStore(hostID, &hostGate{})
	}
	hg, _ := v.(*hostGate)
	return hg
}

// claimProbe starts a probe when none was claimed this interval; the CAS makes concurrent
// refusals claim it once.
func (g *OfflineGate) claimProbe(hostID string, hg *hostGate) {
	now := g.now().UnixNano()
	last := hg.lastProbe.Load()
	if last != 0 && now-last < int64(g.interval) {
		return
	}
	if !hg.lastProbe.CompareAndSwap(last, now) {
		return
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.stopped {
		return
	}
	g.wg.Add(1)
	go g.probe(hostID, hg)
}

// probe asks rpc.host_info once, bounded by the interval, so a host has at most one probe in
// flight (invariant 5). A cancelled probe proves nothing and leaves answered as it was.
func (g *OfflineGate) probe(hostID string, hg *hostGate) {
	defer g.wg.Done()
	pctx, cancel := context.WithTimeout(g.ctx, g.interval)
	defer cancel()
	_, err := g.inner.GetHostInfo(pctx, hostID)
	if err == nil || (!unanswered(err) && !errors.Is(err, context.Canceled)) {
		hg.answered.Store(true)
	}
}

// unanswered is a transport failure (timeout, no responder, not connected, closed). An agent
// reply, DOCKER_UNAVAILABLE included, is an answer; context.Canceled is neither.
func unanswered(err error) bool {
	return errors.Is(err, natsclient.ErrHostUnavailable) && !errors.Is(err, natsclient.ErrDockerUnavailable)
}
