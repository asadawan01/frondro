// Package metricstore is the only code that speaks to the metric stores, the raw and rollup
// VictoriaMetrics tiers (L2_SCOPE.md §3.4.9; spec L2-M1-B01; docs/l2/measurements.md §1). Client
// imports, queries, exports and reads Usage; Deleter deletes and force-merges, and only the writer
// and the backend build one.
//
// Every query, export and delete is scoped to exactly one {host_id, container_id}: every selector
// it holds is that one filter, written by selector (spec L2-M2-B08 D10). In a store without tenancy
// that label filter is the only access control, so no raw query text is accepted: MetricsQL
// is built only by this package from typed, validated inputs, and every reply series is checked
// against the scope it was asked for. Validation rejects and never clamps. Every reply is read
// under a cap and refused at it, never truncated. No reply body, secret or caller input value
// appears in an error, and the package logs nothing (D25). It is HTTP only and imports no Docker or
// NATS code. Reader joins the two tiers for one chart and reads the host's metrics state through the
// StateSource interface, whose NATS half is the natsstate subpackage (spec L2-M2-B05 D1). It is
// imported only by cmd/metrics-writer, the history API, MCP and the status card (L2_DESIGN.md §2
// invariant 14), and by cmd/server and natsstate, which wire them (spec L2-M2-B05 D20).
package metricstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/asadawan01/frondro/packages/subjects"
)

// The errors every call wraps with %w. None carries a reply body, a secret or an input value.
var (
	ErrUnavailable    = errors.New("metricstore: unavailable")           // network, 503, a status D1 does not list, a malformed or over-cap fixed-size reply, a non-search call's own deadline
	ErrAuth           = errors.New("metricstore: credentials refused")   // 401 after one counted retry (D2), or 403
	ErrBusy           = errors.New("metricstore: busy")                  // the tier's read pool or the caller's share is full; the store's search limiter (429)
	ErrQueryTimeout   = errors.New("metricstore: query timed out")       // QueryRange or Export hit its own METRICSTORE_QUERY_TIMEOUT deadline (D12)
	ErrInvalidRequest = errors.New("metricstore: invalid request")       // validation, 400/422, a request-sized reply over its cap
	ErrInvalidConfig  = errors.New("metricstore: invalid configuration") // FromEnv, New and NewDeleter only (D3)
)

// Tier is one of the two stores.
type Tier uint8

// The two tiers.
const (
	Raw    Tier = 1 // METRICSTORE_RAW_URL
	Rollup Tier = 2 // METRICSTORE_ROLLUP_URL
)

func (t Tier) String() string {
	switch t {
	case Raw:
		return "raw"
	case Rollup:
		return "rollup"
	}
	return fmt.Sprintf("tier(%d)", uint8(t))
}

// Validate is ErrInvalidRequest unless t is Raw or Rollup.
func (t Tier) Validate() error {
	if t != Raw && t != Rollup {
		return invalid("tier")
	}
	return nil
}

// Scope is the one container a query, an export or a delete names.
type Scope struct{ HostID, ContainerID string }

// Validate checks the host id with subjects.ValidateHostID and the container id as a full 64
// lowercase hex id (metrics.proto "full 64-hex id", D14).
func (s Scope) Validate() error {
	switch {
	case subjects.ValidateHostID(s.HostID) != nil:
		return invalid("scope host_id")
	case !isFullContainerID(s.ContainerID):
		return invalid("scope container_id is not 64 lowercase hex")
	}
	return nil
}

// Sample is one point: a millisecond Unix timestamp, the store's unit (D18).
type Sample struct {
	UnixMilli int64
	Value     float64
}

// Series is one stored series: __name__ = Name, host_id and container_id = Scope, plus Labels.
// On import Labels holds only the extra labels; on read it holds every label but those three, and
// is nil when there are none.
type Series struct {
	Name    string // "" on a read whose function dropped __name__ (rate)
	Scope   Scope
	Labels  map[string]string
	Samples []Sample
}

// Importer writes series to one tier.
type Importer interface {
	Import(ctx context.Context, tier Tier, series []Series) error
}

// Exporter reads one container's raw samples from one tier.
type Exporter interface {
	Export(ctx context.Context, tier Tier, scope Scope, from, to time.Time) ([]Series, error)
}

// Querier runs one typed range query on one tier under the tier's read pool.
type Querier interface {
	QueryRange(ctx context.Context, caller string, tier Tier, q RangeQuery) ([]Series, error)
}

// UsageReader reads one tier's disk and ingest figures from its /metrics.
type UsageReader interface {
	Usage(ctx context.Context, tier Tier) (Usage, error)
}

// Deleter deletes one container's series and force-merges a month, one tier per call (D11). It
// takes no read slot and sends the key only in a POST form body, never Basic Auth (D4).
type Deleter interface {
	Delete(ctx context.Context, tier Tier, scope Scope) error
	ForceMerge(ctx context.Context, tier Tier, month time.Time) error
	AuthRetries() uint64
}

var (
	_ Importer    = (*Client)(nil)
	_ Exporter    = (*Client)(nil)
	_ Querier     = (*Client)(nil)
	_ UsageReader = (*Client)(nil)
	_ Deleter     = (*deleter)(nil)
)

// invalid is a validation refusal naming the field, never its value.
func invalid(what string) error {
	return fmt.Errorf("%w: %s", ErrInvalidRequest, what)
}

// isFullContainerID is from logstore/key.go.
func isFullContainerID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if (id[i] < '0' || id[i] > '9') && (id[i] < 'a' || id[i] > 'f') {
			return false
		}
	}
	return true
}
