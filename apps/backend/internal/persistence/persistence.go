// Package persistence is the backend's storage seam (MVP_SCOPE.md §4: PostgreSQL is cut, the
// interface and a config-file implementation are kept; MVP_DESIGN.md §5, §6.1). The users-and-
// hosts store is one JSON file. It is loaded at startup and its hosts are re-read by the host
// reload; the users-and-hosts file is loaded immutably, and a reload swaps in a new Store rather
// than mutating one (spec MVP-M1-B03 D4, D16; spec L1-M3-B14 D3). Users are read once, at
// startup. auth and hosts read only through Users and Hosts, so a Postgres Store replaces the
// file without changing either package. The one writable store is the MCP token file (L1 🔶21):
// single-process, written atomically, read once at open (spec L1-M7-B21 D10).
package persistence

import (
	"context"
	"errors"
)

// File and credential bounds (spec MVP-M1-B03 D16).
const (
	MaxFileBytes  = 1 << 20
	MinBcryptCost = 10
)

// Sentinel errors. Every ReadFile, Parse and LoadFile fault wraps ErrInvalidFile; no error
// carries a password hash.
var (
	ErrNotFound    = errors.New("persistence: not found")
	ErrInvalidFile = errors.New("persistence: invalid file")
)

// Roles a user may carry: L2's set (L2_DESIGN.md §6.4). Only RoleAdmin means anything in L1
// (L1_SCOPE.md §3.4.17; L1 🔶21 1a; spec L1-M7-B20 D1–D3).
const (
	RoleAdmin    = "admin"
	RoleOperator = "operator"
	RoleViewer   = "viewer"
)

// User is a stored user record. PasswordHash is a bcrypt verifier and never leaves auth. Role is
// RoleAdmin, RoleOperator or RoleViewer; a file user with no role is RoleViewer (spec L1-M7-B20
// D1).
type User struct{ Username, PasswordHash, Role string }

// Host is a stored host registration; HostID has passed subjects.ValidateHostID.
type Host struct{ HostID, Name, Description string }

// Users reads user records.
type Users interface {
	UserByName(ctx context.Context, username string) (User, error) // ErrNotFound
}

// Hosts reads host registrations.
type Hosts interface {
	ListHosts(ctx context.Context) ([]Host, error)             // a fresh slice, in file order
	HostByID(ctx context.Context, hostID string) (Host, error) // ErrNotFound
}

// UserCounter counts user records (spec L2-M4-W17 D5). It is read per request and never cached;
// the file store's records are those read at start. A PostgreSQL store answers it with one count.
type UserCounter interface {
	CountUsersExcept(ctx context.Context, username string) (int, error) // records whose Username != username
}

// Store is every record of the users-and-hosts file; MCP tokens live behind MCPTokens, a separate
// file (spec L1-M7-B21 D17).
type Store interface {
	Users
	Hosts
	UserCounter
}
