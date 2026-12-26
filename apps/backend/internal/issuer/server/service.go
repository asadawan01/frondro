// Package server is the issuer service's operations and its HTTP handler (spec L2-M5-B11 §6.2, §6.6, §6.7).
// It signs nothing and reads no state file itself: all of that is internal/identitystate's. Every changing
// operation runs under the lock it shares with hostctl, decides only from what it reads there, and changes one
// file at a time, so that a stop at any point leaves a state that repeating the operation, or the way on that
// §6.7 names, completes.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/identitystate"
)

// The bounds of one operation (§6.6, D32). hostctl holds the lock for 12 s at most, and the longest hold here
// is 26 s: a dial, the answer before, a newer iat, the push, the read-back and the repair.
const (
	lockWait      = 15 * time.Second
	OperationTime = 45 * time.Second // the whole of one operation; also what a shutdown waits for
	maxWaiting    = 8
	secondLook    = 250 * time.Millisecond
)

// Config is what the operations need. Every file is read per operation, never kept (D29).
type Config struct {
	StateDir string // holds shared/, nats/, registry/ and issuer/

	OperatorSigningKeyFile, AgentSigningKeyFile, SystemCredsFile string

	Target    identitystate.PushTarget // the NATS server
	TokenTTL  time.Duration
	Multihost bool // compose runs the agent of host_02 itself (D3)
	Secret    issuer.Secret
	Log       *slog.Logger
}

// Service runs the operations, one changing one at a time.
type Service struct {
	cfg    Config
	places chan struct{} // the running operation and those that wait
	turn   chan struct{}
	now    func() time.Time
	step   func(name string) error // tests: called after every durable step; an error stops there, as a crash would
}

// New makes a Service. It reads nothing and connects to nothing.
func New(cfg Config) *Service {
	return &Service{cfg: cfg, places: make(chan struct{}, maxWaiting+1), turn: make(chan struct{}, 1), now: time.Now}
}

// ClearLock takes and frees the state's lock once. Taking it clears the owner file that this side left when it
// crashed, which nothing else may do (D6).
func (s *Service) ClearLock(ctx context.Context) error { return ClearLock(ctx, s.cfg.StateDir) }

// ClearLock is Service.ClearLock for `issuer unlock`.
func ClearLock(ctx context.Context, state string) error {
	session, err := identitystate.Begin(ctx, state, identitystate.Issuer, lockWait)
	if err != nil {
		return err
	}
	return session.End()
}

// failure is an error answer with what only the log line says about it.
type failure struct {
	answer issuer.Error
	attrs  []slog.Attr
}

func (f *failure) Error() string { return f.answer.Error() }

func refuse(code issuer.Code, format string, args ...any) error {
	return &failure{answer: issuer.Error{Code: code, Message: fmt.Sprintf(format, args...)}}
}

// refuseToken is the one answer to every token that is not good, byte for byte (AC3). The reason is for the
// issuer's own log.
func refuseToken(reason string) error {
	return &failure{answer: issuer.Error{Code: issuer.CodeTokenRefused, Message: "the enrollment token is not valid: ask for a new one"},
		attrs: []slog.Attr{slog.String("reason", reason)}}
}

// failureOf turns any error of an operation into its answer. changed says that a revocation was saved.
func failureOf(err error, changed bool) *failure {
	var f *failure
	if errors.As(err, &f) {
		return f
	}
	f = &failure{answer: issuer.Error{Changed: changed}}
	set := func(code issuer.Code, format string, args ...any) *failure {
		f.answer.Code, f.answer.Message = code, fmt.Sprintf(format, args...)
		return f
	}
	const repeat = "Repeat this to complete it"
	var locked *identitystate.LockedError
	var notApplied *identitystate.NotAppliedError
	switch {
	case errors.As(err, &locked):
		return set(issuer.CodeBusy, "%v", err)
	case errors.As(err, &notApplied):
		f.attrs = []slog.Attr{slog.Bool("repaired", notApplied.Repaired)}
		left := "Every host stays connected until then"
		if !notApplied.Repaired {
			left = "Do it before the server restarts by itself: it would then refuse every host"
		}
		return set(issuer.CodeNotApplied, "the revocation is saved, but the NATS server did not take it: it started before it trusted the issuer's key. "+
			"Run make down, then make up, then repeat this. %s", left)
	case errors.Is(err, identitystate.ErrUnconfirmed):
		return set(issuer.CodeUnconfirmed, "the revocation is saved, but the NATS server did not confirm it. %s", repeat)
	case errors.Is(err, identitystate.ErrSigningKeyNotListed):
		return set(issuer.CodeSigningKeyNotListed, "%v; nothing was changed", identitystate.ErrSigningKeyNotListed)
	case errors.Is(err, identitystate.ErrAccountUnknown):
		return set(issuer.CodeAccountNotLoaded, "%v; nothing was changed. Try again once the backend is connected", identitystate.ErrAccountUnknown)
	case errors.Is(err, identitystate.ErrStateBehind):
		return set(issuer.CodeStateBehind, "%v; nothing was changed. Restore the newest backup of the state directory", identitystate.ErrStateBehind)
	case errors.Is(err, identitystate.ErrNATS):
		return set(issuer.CodeNATSUnreachable, "%v; nothing was changed", err)
	case errors.Is(err, identitystate.ErrHalfSaved):
		f.answer.Changed = true
		return set(issuer.CodeInternal, "%v. %s", err, repeat)
	case changed:
		return set(issuer.CodeInternal, "the revocation is saved, but the rest failed: %v. %s", err, repeat)
	case errors.Is(err, identitystate.ErrState):
		return set(issuer.CodeStateInvalid, "%v; nothing was changed", err)
	}
	return set(issuer.CodeInternal, "the issuer failed: %v", err)
}

// change is one operation under the lock, with everything it decides from, read there.
type change struct {
	*Service
	session *identitystate.Session
	op      *identitystate.Operator
	reg     identitystate.Registry
	enr     identitystate.Enrollment
	saved   bool // a revocation is saved: repeating the operation completes it
}

// keys says which seeds an operation needs. It reads no other.
type keys struct{ operator, agent bool }

// change waits for its turn and for the lock, reads the state and runs do. The operation outlives its caller
// once it holds the lock (D28), and its result counts only after the lock is free again.
func (s *Service) change(ctx context.Context, need keys, do func(ctx context.Context, c *change) error) error {
	select {
	case s.places <- struct{}{}:
		defer func() { <-s.places }()
	default:
		return refuse(issuer.CodeBusy, "%d changes are already waiting; nothing was changed. Try again", maxWaiting)
	}
	start := time.Now()
	timer := time.NewTimer(lockWait)
	defer timer.Stop()
	select {
	case s.turn <- struct{}{}:
		defer func() { <-s.turn }()
	case <-timer.C:
		return refuse(issuer.CodeBusy, "the issuer is still busy with another change; nothing was changed. Try again")
	case <-ctx.Done():
		return refuse(issuer.CodeBusy, "the caller left before the change began; nothing was changed")
	}
	session, err := identitystate.Begin(ctx, s.cfg.StateDir, identitystate.Issuer, lockWait-time.Since(start))
	var locked *identitystate.LockedError
	switch {
	case errors.As(err, &locked):
		return err
	case ctx.Err() != nil && err != nil:
		return refuse(issuer.CodeBusy, "the caller left before the change began; nothing was changed")
	case err != nil:
		return fmt.Errorf("%w: %w", identitystate.ErrState, err)
	}
	defer func() {
		if err := session.End(); err != nil { // the change stands, and the next one clears the leftover
			s.cfg.Log.Warn("freeing the identity state's lock failed", slog.Any("error", err))
		}
	}()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), OperationTime-time.Since(start))
	defer cancel()

	c := &change{Service: s, session: session}
	var files identitystate.IssuerFiles
	if need.operator {
		files.OperatorSigner = s.cfg.OperatorSigningKeyFile
	}
	if need.agent {
		files.AgentSigner = s.cfg.AgentSigningKeyFile
	}
	if c.op, err = identitystate.LoadIssuer(s.cfg.StateDir, files); err != nil {
		return err
	}
	defer c.op.Wipe()
	if err := session.DeleteGarbage(c.op); err != nil {
		return err
	}
	if c.reg, c.enr, err = s.readLists(); err != nil {
		return err
	}
	if err := do(ctx, c); err != nil {
		return failureOf(err, c.saved)
	}
	return nil
}

func (s *Service) readLists() (reg identitystate.Registry, enr identitystate.Enrollment, err error) {
	if reg, err = identitystate.ReadRegistry(s.cfg.StateDir); err == nil {
		enr, err = identitystate.ReadEnrollment(s.cfg.StateDir)
	}
	if err != nil {
		err = fmt.Errorf("%w: %w", identitystate.ErrState, err)
	}
	return reg, enr, err
}

// done marks one durable step.
func (c *change) done(name string) error {
	if c.step == nil {
		return nil
	}
	return c.step(name)
}

// do runs one durable step and marks it.
func (c *change) do(name string, f func() error) error {
	if err := f(); err != nil {
		return err
	}
	return c.done(name)
}
