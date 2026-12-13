// Package metricstorefake is an in-memory metricstore for the unit tests of L2-M1-B02..L2-M2-B05
// (spec L2-M1-B01 D9). Import it only from *_test.go files (invariant 14). It validates exactly as
// metricstore does, through its exported validators, and touches no network.
package metricstorefake

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
)

// Call is one operation that passed validation, as recorded by Calls.
type Call struct {
	Op       string // "import" | "export" | "query" | "usage" | "delete" | "merge"
	Tier     metricstore.Tier
	Caller   string
	Scope    metricstore.Scope
	Query    metricstore.RangeQuery
	Series   []metricstore.Series
	From, To time.Time
	Prefix   string
}

// Store implements the five metricstore interfaces in memory, one series set per tier. It has no
// read pool: inject ErrBusy through Fail.
type Store struct {
	// Fail is consulted after validation, before the operation; a non-nil error is returned as is.
	Fail func(op string, tier metricstore.Tier) error
	// Range answers QueryRange after validation; nil answers no series.
	Range func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error)

	mu      sync.Mutex
	series  map[metricstore.Tier]map[string]*metricstore.Series // by canonical label set
	usage   map[metricstore.Tier]metricstore.Usage
	calls   []Call
	retries uint64
}

var (
	_ metricstore.Importer    = (*Store)(nil)
	_ metricstore.Exporter    = (*Store)(nil)
	_ metricstore.Querier     = (*Store)(nil)
	_ metricstore.UsageReader = (*Store)(nil)
	_ metricstore.Deleter     = (*Store)(nil)
)

// New is an empty store.
func New() *Store {
	return &Store{series: map[metricstore.Tier]map[string]*metricstore.Series{}, usage: map[metricstore.Tier]metricstore.Usage{}}
}

// begin records c and consults Fail; the caller holds no lock.
func (s *Store) begin(c Call) error {
	s.mu.Lock()
	s.calls = append(s.calls, c)
	fail := s.Fail
	s.mu.Unlock()
	if fail != nil {
		return fail(c.Op, c.Tier)
	}
	return nil
}

// Import stores series as the store would: an empty label value dropped, series keyed by their
// label set, and an equal timestamp keeping the larger value.
func (s *Store) Import(_ context.Context, tier metricstore.Tier, series []metricstore.Series) error {
	if err := tier.Validate(); err != nil {
		return err
	}
	for _, sr := range series {
		if err := sr.Validate(); err != nil {
			return err
		}
	}
	if len(series) == 0 {
		return nil
	}
	if err := s.begin(Call{Op: "import", Tier: tier, Series: copySeries(series)}); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.series[tier]
	if set == nil {
		set = map[string]*metricstore.Series{}
		s.series[tier] = set
	}
	for _, sr := range series {
		stored := copyOne(sr)
		for k, v := range stored.Labels {
			if v == "" {
				delete(stored.Labels, k)
			}
		}
		if len(stored.Labels) == 0 {
			stored.Labels = nil
		}
		k := metricstore.SeriesKey(stored)
		if old := set[k]; old != nil {
			stored.Samples = append(old.Samples, stored.Samples...)
		}
		stored.Samples = metricstore.MergeSamples(stored.Samples)
		set[k] = &stored
	}
	return nil
}

// Export returns scope's samples on tier in [from, to] inclusive, in milliseconds, sorted as the
// client sorts them.
func (s *Store) Export(_ context.Context, tier metricstore.Tier, scope metricstore.Scope, from, to time.Time) ([]metricstore.Series, error) {
	if err := tier.Validate(); err != nil {
		return nil, err
	}
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	if err := metricstore.ValidateWindow(from, to); err != nil {
		return nil, err
	}
	if err := s.begin(Call{Op: "export", Tier: tier, Scope: scope, From: from, To: to}); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	lo, hi := from.UnixMilli(), to.UnixMilli()
	out := []metricstore.Series{}
	for _, k := range slices.Sorted(maps.Keys(s.series[tier])) {
		sr := s.series[tier][k]
		if sr.Scope != scope {
			continue
		}
		got := copyOne(*sr)
		got.Samples = slices.DeleteFunc(got.Samples, func(p metricstore.Sample) bool { return p.UnixMilli < lo || p.UnixMilli > hi })
		if len(got.Samples) > 0 {
			out = append(out, got)
		}
	}
	return out, nil
}

// QueryRange validates as the client does, an empty caller included, and answers through Range.
func (s *Store) QueryRange(_ context.Context, caller string, tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
	if err := tier.Validate(); err != nil {
		return nil, err
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if caller == "" {
		return nil, fmt.Errorf("%w: no caller", metricstore.ErrInvalidRequest)
	}
	if err := s.begin(Call{Op: "query", Tier: tier, Caller: caller, Scope: q.Scope, Query: q}); err != nil {
		return nil, err
	}
	if s.Range == nil {
		return []metricstore.Series{}, nil
	}
	return s.Range(tier, q)
}

// Usage answers what SetUsage set for tier (a zero Usage if nothing).
func (s *Store) Usage(_ context.Context, tier metricstore.Tier) (metricstore.Usage, error) {
	if err := tier.Validate(); err != nil {
		return metricstore.Usage{}, err
	}
	if err := s.begin(Call{Op: "usage", Tier: tier}); err != nil {
		return metricstore.Usage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.usage[tier], nil
}

// Delete removes every series of scope on tier, and only there.
func (s *Store) Delete(_ context.Context, tier metricstore.Tier, scope metricstore.Scope) error {
	if err := tier.Validate(); err != nil {
		return err
	}
	if err := scope.Validate(); err != nil {
		return err
	}
	if err := s.begin(Call{Op: "delete", Tier: tier, Scope: scope}); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	maps.DeleteFunc(s.series[tier], func(_ string, sr *metricstore.Series) bool { return sr.Scope == scope })
	return nil
}

// ForceMerge records the month's PartitionPrefix.
func (s *Store) ForceMerge(_ context.Context, tier metricstore.Tier, month time.Time) error {
	if err := tier.Validate(); err != nil {
		return err
	}
	prefix, err := metricstore.PartitionPrefix(month)
	if err != nil {
		return err
	}
	return s.begin(Call{Op: "merge", Tier: tier, Prefix: prefix})
}

// AuthRetries is what SetAuthRetries set.
func (s *Store) AuthRetries() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retries
}

// SetUsage sets what Usage answers for tier.
func (s *Store) SetUsage(tier metricstore.Tier, u metricstore.Usage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usage[tier] = u
}

// SetAuthRetries sets what AuthRetries answers.
func (s *Store) SetAuthRetries(n uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retries = n
}

// Calls is every operation that passed validation, in order.
func (s *Store) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// Stored is a sorted snapshot of tier's series.
func (s *Store) Stored(tier metricstore.Tier) []metricstore.Series {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []metricstore.Series{}
	for _, k := range slices.Sorted(maps.Keys(s.series[tier])) {
		out = append(out, copyOne(*s.series[tier][k]))
	}
	return out
}

func copySeries(ss []metricstore.Series) []metricstore.Series {
	out := make([]metricstore.Series, len(ss))
	for i, s := range ss {
		out[i] = copyOne(s)
	}
	return out
}

func copyOne(s metricstore.Series) metricstore.Series {
	s.Labels = maps.Clone(s.Labels)
	s.Samples = slices.Clone(s.Samples)
	return s
}
