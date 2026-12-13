// Package docker is the agent's only door to the Docker Engine and the only package in the
// tree that imports the Docker SDK (MVP_DESIGN.md §2 invariant 1; ARCHITECTURE.md §4.6). It
// speaks the Engine API through the SDK, never the CLI, and exposes a read-only surface of
// normalized control.proto models: no SDK type escapes it, neither in a signature nor through
// an error chain (ARCHITECTURE.md §5.1).
//
// DOCKER_HOST is read here, through the injected getenv: unset or blank selects the SDK's
// platform default, set selects exactly that endpoint (MVP_DESIGN.md §6.7). Every failure
// wraps exactly one package sentinel, which ErrorCode maps to the wire ErrorCode (spec
// MVP-M1-A02 D3).
package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/moby/moby/api/types/system"
	"github.com/moby/moby/client"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// Configuration key and bounds.
const (
	EnvHost               = "DOCKER_HOST"
	DefaultStartupTimeout = 5 * time.Second // Open's ping (spec D4)
	DefaultProbeTimeout   = 2 * time.Second // Probe's ping (spec D10)
)

// Sentinels: every error returned by this package wraps exactly one of them.
var (
	ErrInvalidHost         = errors.New("docker: invalid DOCKER_HOST")
	ErrUnavailable         = errors.New("docker: daemon unavailable")
	ErrContainerNotFound   = errors.New("docker: container not found")
	ErrInvalidContainerID  = errors.New("docker: invalid container id")
	ErrInvalidLogOptions   = errors.New("docker: invalid log options")
	ErrInvalidStatsOptions = errors.New("docker: invalid stats options")
	ErrInvalidEventOptions = errors.New("docker: invalid event options")
	ErrInvalidTailLines    = errors.New("docker: invalid tail lines")
	ErrLogFraming          = errors.New("docker: malformed log stream framing")
	ErrStreamClosed        = errors.New("docker: log stream closed")
)

// Engine is the agent's whole Docker surface: explicit and read-only (invariant 3).
// MVP-M2/M3 tasks extend it, and Fake, in the same change.
type Engine interface {
	HostInfo(ctx context.Context) (*messagingv1.HostInfo, error)
	ListContainers(ctx context.Context) (*messagingv1.ListContainersResponse, error)
	GetContainer(ctx context.Context, id string) (*messagingv1.ContainerDetail, error)

	// ContainerIdentity inspects one container for the metrics history's labels (spec L2-M1-A01
	// D3): its name without the leading slash and its compose project and service labels, "" when
	// absent. It is the inspect GetContainer makes, with GetContainer's id rule and sentinels.
	ContainerIdentity(ctx context.Context, id string) (*messagingv1.ContainerMetrics_Identity, error)

	// OpenLogs starts one follow stream for opts.ContainerID and returns immediately;
	// entries arrive on the returned LogStream. The caller closes it. ctx bounds the whole
	// stream: cancelling ctx ends it exactly as Close does (MVP_DESIGN.md §6.1).
	OpenLogs(ctx context.Context, opts LogOptions) (*LogStream, error)

	// TailLogs reads at most opts.TailLines of opts.ContainerID's most recent output once,
	// without following, and returns them oldest first inside the reply bounds. It opens no
	// stream, mints no generation and reads on the caller's goroutine; ctx bounds the whole
	// read (inspect, request, body). A stopped container is served (spec MVP-M5-A14 D13).
	TailLogs(ctx context.Context, opts TailOptions) (*messagingv1.TailLogsResponse, error)

	// OpenArchiveLogs starts one follow read of opts.ContainerID's whole log from opts'
	// cursors and returns immediately; keyed entries strictly after each stream's cursor
	// arrive on the stream. Read-only (invariant 3); ctx bounds the whole read
	// (spec L1-M8-A06).
	OpenArchiveLogs(ctx context.Context, opts ArchiveReadOptions) (*ArchiveStream, error)

	// DrainArchiveLogs is the same read without follow: Entries() closes at the log's current
	// end.
	DrainArchiveLogs(ctx context.Context, opts ArchiveReadOptions) (*ArchiveStream, error)

	// OpenStats starts one stats stream for opts.ContainerID and returns immediately;
	// normalized samples arrive on the returned StatsStream. The caller closes it. ctx bounds
	// the whole stream, exactly as it does for OpenLogs (MVP_DESIGN.md §6.1).
	OpenStats(ctx context.Context, opts StatsOptions) (*StatsStream, error)

	// OpenEvents starts the daemon lifecycle-event subscription and returns immediately;
	// normalized events arrive on the returned EventStream. Unlike the two above it is not
	// demand-driven: there is one per agent, it runs for the process lifetime, and it reopens
	// itself when the daemon goes away, resuming from the last event observed. ctx bounds the
	// whole stream: cancelling ctx ends it exactly as Close does (MVP_DESIGN.md §6.1).
	OpenEvents(ctx context.Context, opts EventOptions) (*EventStream, error)

	Probe(ctx context.Context) messagingv1.DockerConnectivity
	DaemonHost() string
	Close() error
}

// Client is the Engine backed by the Docker Engine SDK. Data methods apply no timeout of
// their own: the caller bounds ctx (MVP_DESIGN.md §6.1).
type Client struct {
	sdk          *client.Client
	probeTimeout time.Duration
}

var _ Engine = (*Client)(nil)

// Open builds the SDK client for DOCKER_HOST and pings the daemon, negotiating the API
// version, within DefaultStartupTimeout. It never returns a client that has not answered.
func Open(ctx context.Context, getenv func(string) string) (*Client, error) {
	sdk, err := newSDKClient(getenv)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, DefaultStartupTimeout)
	defer cancel()
	if _, err := sdk.Ping(pingCtx, client.PingOptions{NegotiateAPIVersion: true}); err != nil {
		host := sdk.DaemonHost()
		_ = sdk.Close()
		return nil, fmt.Errorf("%w at %s: %v", ErrUnavailable, host, err)
	}
	return &Client{sdk: sdk, probeTimeout: DefaultProbeTimeout}, nil
}

// newSDKClient resolves DOCKER_HOST without touching the network. The SDK's FromEnv is never
// used: it bypasses getenv and honours undocumented TLS and version keys (spec D5).
func newSDKClient(getenv func(string) string) (*client.Client, error) {
	host := strings.TrimSpace(getenv(EnvHost))
	var opts []client.Opt
	if host != "" {
		opts = append(opts, client.WithHost(host))
	}
	sdk, err := client.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("%w %q: %v", ErrInvalidHost, host, err)
	}
	return sdk, nil
}

// Probe pings the daemon within the probe timeout, derived from ctx. It never returns
// DOCKER_CONNECTIVITY_UNSPECIFIED, starts no goroutine and keeps no cache (spec D10).
func (c *Client) Probe(ctx context.Context) messagingv1.DockerConnectivity {
	pingCtx, cancel := context.WithTimeout(ctx, c.probeTimeout)
	defer cancel()
	if _, err := c.sdk.Ping(pingCtx, client.PingOptions{}); err != nil {
		return messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE
	}
	return messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED
}

// HostInfo returns the engine version, OS, architecture and container counts.
func (c *Client) HostInfo(ctx context.Context) (*messagingv1.HostInfo, error) {
	res, err := c.sdk.Info(ctx, client.InfoOptions{})
	if err != nil {
		return nil, fmt.Errorf("%w: host info: %v", ErrUnavailable, err)
	}
	return hostInfoFromSDK(&res.Info), nil
}

// DaemonHost is the endpoint the client speaks to.
func (c *Client) DaemonHost() string { return c.sdk.DaemonHost() }

// Close releases the SDK client's transport.
func (c *Client) Close() error { return c.sdk.Close() }

// ErrorCode classifies an error returned by an Engine for the metadata reply (D-17). Enums
// are open, so anything unrecognised is DOCKER_UNAVAILABLE.
func ErrorCode(err error) messagingv1.ErrorCode {
	switch {
	case err == nil:
		return messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	case errors.Is(err, ErrInvalidContainerID), errors.Is(err, ErrInvalidTailLines),
		errors.Is(err, ErrInvalidLogOptions), errors.Is(err, ErrInvalidStatsOptions),
		errors.Is(err, ErrInvalidEventOptions):
		return messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST
	case errors.Is(err, ErrContainerNotFound):
		return messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND
	case errors.Is(err, ErrUnavailable), errors.Is(err, ErrLogFraming), errors.Is(err, ErrStreamClosed):
		return messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE
	default:
		return messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE
	}
}

func hostInfoFromSDK(i *system.Info) *messagingv1.HostInfo {
	return &messagingv1.HostInfo{
		DockerVersion:     i.ServerVersion,
		Os:                i.OperatingSystem,
		Architecture:      i.Architecture,
		ContainersTotal:   clampUint32(i.Containers),
		ContainersRunning: clampUint32(i.ContainersRunning),
		ContainersPaused:  clampUint32(i.ContainersPaused),
		ContainersStopped: clampUint32(i.ContainersStopped),
	}
}

func clampUint32(v int) uint32 {
	switch n := int64(v); {
	case n <= 0:
		return 0
	case n >= math.MaxUint32:
		return math.MaxUint32
	default:
		return uint32(n)
	}
}

func clampInt32(v int) int32 {
	switch n := int64(v); {
	case n <= math.MinInt32:
		return math.MinInt32
	case n >= math.MaxInt32:
		return math.MaxInt32
	default:
		return int32(n)
	}
}
