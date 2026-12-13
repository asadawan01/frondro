package persistence

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/crypto/bcrypt"

	"github.com/asadawan01/frondro/packages/subjects"
)

const (
	maxHostNameBytes        = 128
	maxHostDescriptionBytes = 512
)

var usernamePattern = regexp.MustCompile(`^[A-Za-z0-9._@-]{1,64}$`)

// fileDoc is the file schema, decoded strictly; _comment is declared so the committed dev file
// may carry its note (spec G3).
type fileDoc struct {
	Comment string     `json:"_comment"`
	Users   []fileUser `json:"users"`
	Hosts   []fileHost `json:"hosts"`
}

type fileUser struct {
	Username     string  `json:"username"`
	PasswordHash string  `json:"password_hash"` //nolint:gosec // G117: a bcrypt verifier read from the operator's file, never marshaled out
	Role         *string `json:"role"`          // nil: absent or null, so RoleViewer (spec L1-M7-B20 D2)
}

type fileHost struct {
	HostID      string `json:"host_id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

// fileStore is immutable once Parse returns it, so it is safe for concurrent use. The host reload
// builds a new one per accepted change rather than mutating this one (spec L1-M3-B14 D3).
type fileStore struct {
	users map[string]User
	hosts []Host
	byID  map[string]Host
}

// LoadFile reads and validates the persistence file at path: ReadFile, then Parse. Every fault is
// reported at once through errors.Join and wraps ErrInvalidFile; messages name users[i].field or
// hosts[i].field and never a hash (spec MVP-M1-B03 D16).
func LoadFile(path string) (Store, error) {
	data, err := ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(path, data)
}

// ReadFile reads path whole, bounded by MaxFileBytes. Every fault (open, read, oversize) wraps
// ErrInvalidFile. The host reload calls it on every tick and compares the bytes (spec L1-M3-B14
// D2, §6.2).
func ReadFile(path string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // G304: the operator's configured BACKEND_PERSISTENCE_FILE or BACKEND_MCP_TOKEN_FILE, read-only
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidFile, err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, MaxFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: reading %s: %w", ErrInvalidFile, path, err)
	}
	if len(data) > MaxFileBytes {
		return nil, fmt.Errorf("%w: %s is larger than %d bytes", ErrInvalidFile, path, MaxFileBytes)
	}
	return data, nil
}

// Parse validates data exactly as LoadFile does: a strict schema, at least one user and one host,
// a bcrypt verifier per user and subjects.ValidateHostID on every host_id. A user's optional role
// is admin, operator or viewer; absent or null is stored as RoleViewer, and any other value is a
// fault (spec L1-M7-B20 D1, D2). name labels the messages (the path). The returned Store is
// immutable and safe for concurrent use. A reload accepts exactly the files a restart would (spec
// L1-M3-B14 D3).
func Parse(name string, data []byte) (Store, error) {
	if len(data) > MaxFileBytes {
		return nil, fmt.Errorf("%w: %s is larger than %d bytes", ErrInvalidFile, name, MaxFileBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var doc fileDoc
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("%w: decoding %s: %w", ErrInvalidFile, name, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: %s has data after its top-level object", ErrInvalidFile, name)
	}

	s := &fileStore{users: map[string]User{}, byID: map[string]Host{}}
	var errs []error
	fault := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf("%w: "+format, append([]any{ErrInvalidFile}, args...)...))
	}

	if len(doc.Users) == 0 {
		fault("users: at least one user is required")
	}
	firstUser := map[string]int{}
	for i, u := range doc.Users {
		if !usernamePattern.MatchString(u.Username) {
			fault("users[%d].username: want 1-64 bytes of [A-Za-z0-9._@-]", i)
		} else if j, dup := firstUser[u.Username]; dup {
			fault("users[%d].username: duplicate of users[%d]", i, j)
		} else {
			firstUser[u.Username] = i
		}
		// bcrypt's own errors can quote hash bytes, so they are not wrapped.
		if cost, err := bcrypt.Cost([]byte(u.PasswordHash)); err != nil {
			fault("users[%d].password_hash: not a bcrypt hash", i)
		} else if cost < MinBcryptCost {
			fault("users[%d].password_hash: bcrypt cost %d is below %d", i, cost, MinBcryptCost)
		}
		// The fault names the index only: a role value can be anything the operator typed.
		role := RoleViewer
		if u.Role != nil {
			switch *u.Role {
			case RoleAdmin, RoleOperator, RoleViewer:
				role = *u.Role
			default:
				fault("users[%d].role: want admin, operator or viewer", i)
			}
		}
		s.users[u.Username] = User{Username: u.Username, PasswordHash: u.PasswordHash, Role: role}
	}

	if len(doc.Hosts) == 0 {
		fault("hosts: at least one host is required")
	}
	firstHost := map[string]int{}
	for i, h := range doc.Hosts {
		if err := subjects.ValidateHostID(h.HostID); err != nil {
			fault("hosts[%d].host_id: %w", i, err)
		} else if j, dup := firstHost[h.HostID]; dup {
			fault("hosts[%d].host_id: duplicate of hosts[%d]", i, j)
		} else {
			firstHost[h.HostID] = i
		}
		if strings.TrimSpace(h.Name) == "" || len(h.Name) > maxHostNameBytes {
			fault("hosts[%d].name: want 1-%d bytes, not blank", i, maxHostNameBytes)
		}
		if len(h.Description) > maxHostDescriptionBytes {
			fault("hosts[%d].description: longer than %d bytes", i, maxHostDescriptionBytes)
		}
		host := Host(h)
		s.hosts = append(s.hosts, host)
		s.byID[h.HostID] = host
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *fileStore) UserByName(_ context.Context, username string) (User, error) {
	u, ok := s.users[username]
	if !ok {
		return User{}, ErrNotFound
	}
	return u, nil
}

// CountUsersExcept counts the user records whose username is not exactly username (spec
// L2-M4-W17 D2, D5): the match is case-sensitive, as UserByName's is.
func (s *fileStore) CountUsersExcept(_ context.Context, username string) (int, error) {
	n := len(s.users)
	if _, ok := s.users[username]; ok {
		n--
	}
	return n, nil
}

func (s *fileStore) ListHosts(context.Context) ([]Host, error) {
	return slices.Clone(s.hosts), nil
}

func (s *fileStore) HostByID(_ context.Context, hostID string) (Host, error) {
	h, ok := s.byID[hostID]
	if !ok {
		return Host{}, ErrNotFound
	}
	return h, nil
}
