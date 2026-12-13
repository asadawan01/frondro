package persistence

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// The MCP token store's bounds (L1_SCOPE.md §3.4.17; L1 🔶21 4a; spec L1-M7-B21 D5–D7). The record
// cap counts expired records too; the lifetime window is measured from the change.
const (
	MaxMCPTokens        = 20
	MinMCPTokenLifetime = time.Hour
	MaxMCPTokenLifetime = 2160 * time.Hour

	mcpTokensVersion = 1
)

// MCP token store errors (spec L1-M7-B21 §6.1, H1). None carries a token, a hash or an owner.
var (
	ErrTooManyMCPTokens = errors.New("persistence: the MCP token store holds its maximum of 20 records")
	ErrInvalidLabel     = errors.New("persistence: label must be 1-64 characters of A-Z a-z 0-9 space . _ -")
	ErrInvalidExpiry    = errors.New("persistence: expiry must be 1h-2160h from now")
	ErrInvalidRecord    = errors.New("persistence: invalid MCP token record")
)

var (
	labelPattern     = regexp.MustCompile(`^[A-Za-z0-9 ._-]{1,64}$`) // L1_SCOPE.md :225, literally
	tokenIDPattern   = regexp.MustCompile(`^[0-9a-f]{32}$`)
	sha256HexPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// MCPToken is a stored MCP token record (L1_SCOPE.md §3.4.17). SHA256 is the digest of the whole
// token string; the token itself is never stored (🔶21 2a).
type MCPToken struct {
	ID, Label, Owner     string
	CreatedAt, ExpiresAt time.Time // UTC, whole seconds
	SHA256               [32]byte
}

// Expired reports !now.Before(t.ExpiresAt): the expiry instant is already expired (D7).
func (t MCPToken) Expired(now time.Time) bool { return !now.Before(t.ExpiresAt) }

// MCPTokenInput is what a caller supplies to CreateMCPToken; the store assigns ID and CreatedAt.
type MCPTokenInput struct {
	Label, Owner string
	ExpiresAt    time.Time
	SHA256       [32]byte
}

// MCPTokens is the MCP token store seam; L2 adds a PostgreSQL implementation (L2_SCOPE.md D3).
// No error carries a token, a hash or an owner.
type MCPTokens interface {
	ListMCPTokens(ctx context.Context) ([]MCPToken, error)                                   // a fresh slice, creation order
	CreateMCPToken(ctx context.Context, in MCPTokenInput) (MCPToken, error)                  // ErrInvalidLabel, ErrInvalidExpiry, ErrInvalidRecord, ErrTooManyMCPTokens
	SetMCPTokenExpiry(ctx context.Context, id string, expiresAt time.Time) (MCPToken, error) // ErrInvalidExpiry, ErrNotFound
	DeleteMCPToken(ctx context.Context, id string) error                                     // ErrNotFound
	MCPTokenByHash(ctx context.Context, sum [32]byte) (MCPToken, error)                      // ErrNotFound; expired records are returned
}

// mcpTokensDoc is the file schema (D9). Timestamps and the digest are strings, so no decode error
// can quote a value; Version is a pointer so a missing version is a fault, not a zero.
type mcpTokensDoc struct {
	Version *int          `json:"version"`
	Tokens  []mcpTokenRow `json:"tokens"`
}

type mcpTokenRow struct {
	ID        string `json:"id"`
	Label     string `json:"label"`
	Owner     string `json:"owner"`
	CreatedAt string `json:"created_at"`
	ExpiresAt string `json:"expires_at"`
	SHA256    string `json:"sha256"`
}

// mcpTokenSnapshot is immutable once stored: readers load it without the mutex (D10).
type mcpTokenSnapshot struct {
	list   []MCPToken // creation order
	byHash map[[32]byte]int
}

func newMCPTokenSnapshot(list []MCPToken) *mcpTokenSnapshot {
	s := &mcpTokenSnapshot{list: list, byHash: make(map[[32]byte]int, len(list))}
	for i, t := range list {
		s.byHash[t.SHA256] = i
	}
	return s
}

// fileMCPTokens is the single-process file store (L2_SCOPE.md D3; spec L1-M7-B21 D10). mu
// serialises every mutation end to end; snap is swapped only after the file's rename succeeded.
type fileMCPTokens struct {
	path string
	now  func() time.Time
	mu   sync.Mutex
	snap atomic.Pointer[mcpTokenSnapshot]
}

// OpenMCPTokens opens the file store at path. now nil → time.Now. It creates path's directory
// (0700) if missing, probes it with CreateTemp+Remove, then reads path through ReadFile: missing
// → empty store; any other fault, oversize, or a parseMCPTokens fault → an error wrapping
// ErrInvalidFile (D3, D10, D23). The file is read here only; every later read is from memory.
func OpenMCPTokens(path string, now func() time.Time) (MCPTokens, error) {
	if now == nil {
		now = time.Now
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("%w: creating the MCP token store's directory: %w", ErrInvalidFile, err)
	}
	if err := probeDir(dir, filepath.Base(path)); err != nil {
		return nil, fmt.Errorf("%w: the MCP token store's directory is not writable: %w", ErrInvalidFile, err)
	}
	list := []MCPToken{}
	data, err := ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		if list, err = parseMCPTokens(path, data); err != nil {
			return nil, err
		}
	}
	s := &fileMCPTokens{path: path, now: now}
	s.snap.Store(newMCPTokenSnapshot(list))
	return s, nil
}

// parseMCPTokens validates data strictly (§6.1). Faults are joined, each wrapping ErrInvalidFile,
// and name version, tokens or tokens[i].<field>, never a value. The write path applies the same
// predicates (D5); the expiry window is a change rule, so load checks only that times parse (D7).
func parseMCPTokens(name string, data []byte) ([]MCPToken, error) {
	if len(data) > MaxFileBytes {
		return nil, fmt.Errorf("%w: %s is larger than %d bytes", ErrInvalidFile, name, MaxFileBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var doc mcpTokensDoc
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("%w: decoding %s: %w", ErrInvalidFile, name, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: %s has data after its top-level object", ErrInvalidFile, name)
	}

	var errs []error
	fault := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf("%w: "+format, append([]any{ErrInvalidFile}, args...)...))
	}
	switch {
	case doc.Version == nil:
		fault("version: required, want %d", mcpTokensVersion)
	case *doc.Version != mcpTokensVersion:
		fault("version: want %d", mcpTokensVersion)
	}
	if doc.Tokens == nil {
		fault("tokens: required")
	}
	if len(doc.Tokens) > MaxMCPTokens {
		fault("tokens: more than %d records", MaxMCPTokens)
	}
	list := make([]MCPToken, 0, len(doc.Tokens))
	firstID, firstSum := map[string]int{}, map[[32]byte]int{}
	for i, r := range doc.Tokens {
		t := MCPToken{ID: r.ID, Label: r.Label, Owner: r.Owner}
		if !tokenIDPattern.MatchString(r.ID) {
			fault("tokens[%d].id: want 32 lowercase hex characters", i)
		} else if j, dup := firstID[r.ID]; dup {
			fault("tokens[%d].id: duplicate of tokens[%d]", i, j)
		} else {
			firstID[r.ID] = i
		}
		if !labelPattern.MatchString(r.Label) {
			fault("tokens[%d].label: want 1-64 characters of [A-Za-z0-9 ._-]", i)
		}
		if !usernamePattern.MatchString(r.Owner) {
			fault("tokens[%d].owner: want 1-64 bytes of [A-Za-z0-9._@-]", i)
		}
		// time.Parse's error quotes its input, so it is never wrapped.
		var ok bool
		if t.CreatedAt, ok = parseRecordTime(r.CreatedAt); !ok {
			fault("tokens[%d].created_at: want an RFC 3339 time", i)
		}
		if t.ExpiresAt, ok = parseRecordTime(r.ExpiresAt); !ok {
			fault("tokens[%d].expires_at: want an RFC 3339 time", i)
		}
		if !sha256HexPattern.MatchString(r.SHA256) {
			fault("tokens[%d].sha256: want 64 lowercase hex characters", i)
		} else {
			_, _ = hex.Decode(t.SHA256[:], []byte(r.SHA256)) // the pattern admits only valid hex
			if t.SHA256 == ([32]byte{}) {
				fault("tokens[%d].sha256: all zeros", i)
			} else if j, dup := firstSum[t.SHA256]; dup {
				fault("tokens[%d].sha256: duplicate of tokens[%d]", i, j)
			} else {
				firstSum[t.SHA256] = i
			}
		}
		list = append(list, t)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return list, nil
}

// parseRecordTime parses an RFC 3339 time and returns it in UTC, whole seconds, as the store
// writes it; the zero time is refused.
func parseRecordTime(s string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil || t.IsZero() {
		return time.Time{}, false
	}
	return t.UTC().Truncate(time.Second), true
}

func marshalMCPTokens(list []MCPToken) ([]byte, error) {
	version := mcpTokensVersion
	doc := mcpTokensDoc{Version: &version, Tokens: make([]mcpTokenRow, 0, len(list))}
	for _, t := range list {
		doc.Tokens = append(doc.Tokens, mcpTokenRow{
			ID: t.ID, Label: t.Label, Owner: t.Owner,
			CreatedAt: t.CreatedAt.UTC().Format(time.RFC3339),
			ExpiresAt: t.ExpiresAt.UTC().Format(time.RFC3339),
			SHA256:    hex.EncodeToString(t.SHA256[:]),
		})
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func (s *fileMCPTokens) ListMCPTokens(context.Context) ([]MCPToken, error) {
	return slices.Clone(s.snap.Load().list), nil
}

func (s *fileMCPTokens) MCPTokenByHash(_ context.Context, sum [32]byte) (MCPToken, error) {
	snap := s.snap.Load()
	i, ok := snap.byHash[sum]
	if !ok {
		return MCPToken{}, ErrNotFound
	}
	return snap.list[i], nil
}

// CreateMCPToken checks label → expiry → owner and hash → cap (D22), then writes.
func (s *fileMCPTokens) CreateMCPToken(ctx context.Context, in MCPTokenInput) (MCPToken, error) {
	var created MCPToken
	err := s.mutate(ctx, func(list []MCPToken) ([]MCPToken, error) {
		if !labelPattern.MatchString(in.Label) {
			return nil, ErrInvalidLabel
		}
		now := s.now()
		expiresAt, err := checkExpiry(now, in.ExpiresAt)
		if err != nil {
			return nil, err
		}
		switch {
		case !usernamePattern.MatchString(in.Owner):
			return nil, fmt.Errorf("%w: owner must be 1-64 bytes of [A-Za-z0-9._@-]", ErrInvalidRecord)
		case in.SHA256 == [32]byte{}:
			return nil, fmt.Errorf("%w: the hash is all zeros", ErrInvalidRecord)
		case slices.ContainsFunc(list, func(t MCPToken) bool { return t.SHA256 == in.SHA256 }):
			return nil, fmt.Errorf("%w: the hash is already stored", ErrInvalidRecord)
		case len(list) >= MaxMCPTokens:
			return nil, ErrTooManyMCPTokens
		}
		id := newMCPTokenID()
		if slices.ContainsFunc(list, func(t MCPToken) bool { return t.ID == id }) {
			return nil, fmt.Errorf("%w: id collision", ErrInvalidRecord)
		}
		created = MCPToken{
			ID: id, Label: in.Label, Owner: in.Owner,
			CreatedAt: now.UTC().Truncate(time.Second), ExpiresAt: expiresAt, SHA256: in.SHA256,
		}
		return append(list, created), nil
	})
	if err != nil {
		return MCPToken{}, err
	}
	return created, nil
}

// SetMCPTokenExpiry checks expiry → id (D22); re-dating an expired record re-enables it (D7).
func (s *fileMCPTokens) SetMCPTokenExpiry(ctx context.Context, id string, expiresAt time.Time) (MCPToken, error) {
	var updated MCPToken
	err := s.mutate(ctx, func(list []MCPToken) ([]MCPToken, error) {
		exp, err := checkExpiry(s.now(), expiresAt)
		if err != nil {
			return nil, err
		}
		i := indexByID(list, id)
		if i < 0 {
			return nil, ErrNotFound
		}
		list[i].ExpiresAt = exp
		updated = list[i]
		return list, nil
	})
	if err != nil {
		return MCPToken{}, err
	}
	return updated, nil
}

func (s *fileMCPTokens) DeleteMCPToken(ctx context.Context, id string) error {
	return s.mutate(ctx, func(list []MCPToken) ([]MCPToken, error) {
		i := indexByID(list, id)
		if i < 0 {
			return nil, ErrNotFound
		}
		return slices.Delete(list, i, i+1), nil
	})
}

// mutate runs change on a clone of the snapshot under mu, writes the result and only then swaps
// the snapshot, so a refused change or a failed write leaves memory and the file as they were
// (§6.1; D10). ctx is checked once, before the write.
func (s *fileMCPTokens) mutate(ctx context.Context, change func([]MCPToken) ([]MCPToken, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next, err := change(slices.Clone(s.snap.Load().list))
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := marshalMCPTokens(next)
	if err != nil {
		return fmt.Errorf("persistence: encoding the MCP token store: %w", err)
	}
	if err := writeFileAtomic(s.path, data); err != nil {
		return fmt.Errorf("persistence: writing the MCP token store: %w", err)
	}
	s.snap.Store(newMCPTokenSnapshot(next))
	return nil
}

// checkExpiry converts t to UTC whole seconds and requires 1h ≤ t − now ≤ 2160h, inclusive, with
// no grace (D7).
func checkExpiry(now, t time.Time) (time.Time, error) {
	t = t.UTC().Truncate(time.Second)
	if d := t.Sub(now); d < MinMCPTokenLifetime || d > MaxMCPTokenLifetime {
		return time.Time{}, ErrInvalidExpiry
	}
	return t, nil
}

// indexByID returns the record's index, or -1; a malformed id simply matches nothing (D22).
func indexByID(list []MCPToken, id string) int {
	if !tokenIDPattern.MatchString(id) {
		return -1
	}
	return slices.IndexFunc(list, func(t MCPToken) bool { return t.ID == id })
}

// newMCPTokenID is 16 crypto/rand bytes as 32 lowercase hex characters, independent of the token
// (D9).
func newMCPTokenID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error (spec L1-M7-B21 §7)
	return hex.EncodeToString(b[:])
}

// writeFileAtomic replaces path with data: CreateTemp in path's own directory (mode 0600), write,
// Sync, Close, Rename, then Sync the directory, skipped on Windows, where a directory handle
// cannot be flushed. The temp file is removed on any error (D10).
func writeFileAtomic(path string, data []byte) (err error) {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	renamed := false
	defer func() {
		if err != nil && !renamed {
			_ = f.Close() // a no-op error if Close already ran
			_ = os.Remove(tmp)
		}
	}()
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	renamed = true
	return syncDir(dir)
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir) //nolint:gosec // G304: the directory of the operator's BACKEND_MCP_TOKEN_FILE
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// probeDir proves the directory writable by creating and removing a temp file with the store's
// pattern, so an unwritable mount stops the start instead of the first change (D10, D11).
func probeDir(dir, base string) error {
	f, err := os.CreateTemp(dir, base+".*.tmp")
	if err != nil {
		return err
	}
	closeErr := f.Close()
	if err := os.Remove(f.Name()); err != nil {
		return err
	}
	return closeErr
}
