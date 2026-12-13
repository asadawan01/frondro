package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// Login input and CPU bounds (spec MVP-M1-B03 D15).
const (
	MaxUsernameBytes      = 64
	MaxPasswordBytes      = 72 // bcrypt ignores bytes past 72 (spec F2)
	DefaultAcquireTimeout = 5 * time.Second
)

// StaticConfig configures NewStaticProvider.
type StaticConfig struct {
	MaxConcurrent  int           // zero → runtime.GOMAXPROCS(0)
	AcquireTimeout time.Duration // zero → DefaultAcquireTimeout
}

type staticProvider struct {
	users          persistence.Users
	slots          chan struct{}
	acquireTimeout time.Duration
	dummyHash      []byte
}

// NewStaticProvider authenticates against users with bcrypt. An unknown user is compared
// against a random dummy hash at the minimum cost, so both failures cost the same work.
func NewStaticProvider(users persistence.Users, cfg StaticConfig) (AuthProvider, error) {
	if users == nil {
		return nil, errors.New("auth: NewStaticProvider needs a user store")
	}
	p := &staticProvider{users: users, acquireTimeout: cfg.AcquireTimeout}
	n := cfg.MaxConcurrent
	if n <= 0 {
		n = runtime.GOMAXPROCS(0)
	}
	p.slots = make(chan struct{}, n)
	if p.acquireTimeout <= 0 {
		p.acquireTimeout = DefaultAcquireTimeout
	}
	var seed [16]byte
	_, _ = rand.Read(seed[:]) // crypto/rand.Read never returns an error (Go ≥ 1.24)
	dummy, err := bcrypt.GenerateFromPassword([]byte(hex.EncodeToString(seed[:])), persistence.MinBcryptCost)
	if err != nil {
		return nil, fmt.Errorf("auth: building the dummy hash: %w", err)
	}
	p.dummyHash = dummy
	return p, nil
}

func (p *staticProvider) Authenticate(ctx context.Context, username, password string) (User, error) {
	if err := p.acquire(ctx); err != nil {
		return User{}, err
	}
	defer func() { <-p.slots }()

	if len(username) > MaxUsernameBytes || len(password) > MaxPasswordBytes {
		return User{}, ErrInvalidCredentials
	}
	rec, err := p.users.UserByName(ctx, username)
	switch {
	case errors.Is(err, persistence.ErrNotFound):
		_ = bcrypt.CompareHashAndPassword(p.dummyHash, []byte(password))
		return User{}, ErrInvalidCredentials
	case err != nil:
		return User{}, fmt.Errorf("auth: reading user: %w", err)
	}
	switch err := bcrypt.CompareHashAndPassword([]byte(rec.PasswordHash), []byte(password)); {
	case err == nil:
		return User{Username: rec.Username, Role: rec.Role}, nil
	case errors.Is(err, bcrypt.ErrMismatchedHashAndPassword):
		return User{}, ErrInvalidCredentials
	default:
		return User{}, fmt.Errorf("auth: comparing the stored hash: %w", err)
	}
}

// acquire takes a bcrypt slot within acquireTimeout: ctx's own error if ctx ends, else ErrBusy.
func (p *staticProvider) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	actx, cancel := context.WithTimeout(ctx, p.acquireTimeout)
	defer cancel()
	select {
	case p.slots <- struct{}{}:
		return nil
	case <-actx.Done():
		if err := ctx.Err(); err != nil {
			return err
		}
		return ErrBusy
	}
}

func (p *staticProvider) Lookup(ctx context.Context, username string) (User, error) {
	rec, err := p.users.UserByName(ctx, username)
	switch {
	case errors.Is(err, persistence.ErrNotFound):
		return User{}, ErrUnknownUser
	case err != nil:
		return User{}, fmt.Errorf("auth: reading user: %w", err)
	}
	return User{Username: rec.Username, Role: rec.Role}, nil
}
