// Package logstore is the only code that speaks to the log store, VictoriaLogs (L1_SCOPE.md
// §3.4.18; spec L1-M8-B24; docs/l1/measurements.md §11.12). The Writer turns archive rows into
// bulk NDJSON, splitting any line over the store's 262,144-byte encoded limit into sub-rows; the
// Reader pages one container's history before, after, around and at a key under a scan budget,
// with search, a histogram, a streamed export and the newest key per stream. The Deleter starts
// the store's delete task for one stream (backend only; spec L1-M9-B28).
//
// User text reaches LogsQL only as a quoted literal (D9). Validation rejects and never clamps, and
// every bound is spec §6.8's, each with an explicit overflow: an error, a split, or a boundary
// cursor (invariant 5). No store reply body is ever logged or put in an error: the store echoes
// the query, and with it the user's search text (§7 gotcha 3). The package is HTTP only (invariant
// 6) and imports no Docker or NATS code (invariant 1).
package logstore

import (
	"context"
	"errors"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
)

// Writer stores rows. Write returns nil only when every body got a 2xx: accepted, not durable.
// It keeps no state, so a retry resends the same rows (spec §6.4).
type Writer interface {
	Write(ctx context.Context, rows []Row) error
}

// Reader reads one container's history (spec §6.7). Every call except Export holds one read slot
// and one LOGSTORE_QUERY_TIMEOUT deadline for its whole duration (D8, D16).
type Reader interface {
	Page(ctx context.Context, req PageRequest) (Page, error)
	Histogram(ctx context.Context, req HistogramRequest) (Histogram, error)
	Export(ctx context.Context, req ExportRequest, emit func(Entry) error) (n int, truncated bool, err error)
	Newest(ctx context.Context, caller string, scope Scope, stream string) (Key, bool, error)
}

// The errors every call wraps with %w. None carries a store reply body (§6.2).
var (
	ErrUnavailable    = errors.New("logstore: unavailable")           // network, 429, any non-2xx but 401/403, a malformed reply
	ErrAuth           = errors.New("logstore: credentials refused")   // 401/403: a configuration fault
	ErrBusy           = errors.New("logstore: busy")                  // the read pool or this caller's share is full
	ErrInvalidCursor  = errors.New("logstore: invalid cursor")        // DecodeCursor
	ErrInvalidRequest = errors.New("logstore: invalid request")       // validation: reject, never clamp
	ErrQueryTimeout   = errors.New("logstore: query timed out")       // the deadline came before any slice completed
	ErrRowTooLarge    = errors.New("logstore: row too large")         // a row's fields without _msg exceed the limit
	ErrInvalidConfig  = errors.New("logstore: invalid configuration") // FromEnv and the constructors
)

// Container is the metadata copied onto every row of a container (archive.proto ArchiveContainer).
type Container struct {
	Name, Image, ComposeProject, ComposeService string
	ComposeNumber                               uint32
}

// Row is one log line to store, keyed as A06 keys the wire entry (spec §6.4).
type Row struct {
	HostID, ContainerID string // packages/subjects validators
	TimeUnixNano        int64  // ≥ 0
	Stream              string // stdout | stderr
	Ordinal             uint32
	Message             string // stored with each run of invalid UTF-8 as one U+FFFD (D7)
	Level               loglevel.Level
	Split               bool   // the wire entry was a piece of a longer line
	Kind                string // "" | "gap"
	Container           Container
	FromSub             uint16 // omit the pieces with sub < FromSub; FromSub ≥ the piece count sends no line (L1-M8-B25 D10)
}

// Scope is the one container a read covers.
type Scope struct{ HostID, ContainerID string }

// Filter narrows a read. Q is matched as a literal substring; "" is no search.
type Filter struct {
	Q             string
	CaseSensitive bool
	Stream        string // "" for both
	MinLevel      loglevel.Level
}

// PageRequest asks for Limit rows in exactly one mode.
type PageRequest struct {
	Caller                string
	Scope                 Scope
	Filter                Filter
	Limit                 int // 1–1000
	Before, After, Around *Cursor
	At                    *time.Time
}

// Entry is one stored row as read back.
type Entry struct {
	Key     Key
	Message string
	Level   loglevel.Level
	Split   bool
	Kind    string
}

// Page is ascending in key order. A nil cursor means that end is exhausted; Scanned* means that
// side stopped early at a boundary cursor (scope's scannedTo).
type Page struct {
	Entries                    []Entry
	Older, Newer               *Cursor
	ReachedStart, ReachedEnd   bool
	ScannedOlder, ScannedNewer bool
}

// HistogramRequest counts rows in [From, To) into Buckets equal buckets (1–200).
type HistogramRequest struct {
	Caller   string
	Scope    Scope
	Filter   Filter
	From, To time.Time
	Buckets  int
}

// Histogram is zero-filled. ScannedTo is set when a search ran out of budget: rows older than it
// were not counted.
type Histogram struct {
	Step      time.Duration
	Buckets   []Bucket
	Total     uint64
	ScannedTo *Cursor
}

// Bucket counts one step's rows per stream.
type Bucket struct {
	Start          time.Time
	Stdout, Stderr uint64
}

// ExportRequest streams [From, To) oldest first.
type ExportRequest struct {
	Caller   string
	Scope    Scope
	Filter   Filter
	From, To time.Time
}
