package auth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// fixturePassword is 72 bytes, so appending a byte still matches in bcrypt and only the length
// cap can refuse it (spec F2).
var fixturePassword = "b03-auth-password-" + strings.Repeat("p", 54)

// fixtureHash is generated once per package: a cost-10 bcrypt costs tens of ms (spec G1).
var fixtureHash = sync.OnceValue(func() string {
	h, err := bcrypt.GenerateFromPassword([]byte(fixturePassword), persistence.MinBcryptCost)
	if err != nil {
		panic(err)
	}
	return string(h)
})

type fakeUsers struct{ err error }

func (f fakeUsers) UserByName(_ context.Context, username string) (persistence.User, error) {
	switch {
	case f.err != nil:
		return persistence.User{}, f.err
	case username != "admin":
		return persistence.User{}, persistence.ErrNotFound
	}
	return persistence.User{Username: "admin", PasswordHash: fixtureHash(), Role: persistence.RoleOperator}, nil
}

// T6 — the static provider: the right password authenticates; a wrong one, an unknown user (at
// comparable cost) and a 73rd byte are all ErrInvalidCredentials; a saturated semaphore is
// ErrBusy within its bound, a cancelled caller its own error; a store failure is never
// mistaken for bad credentials; Authenticate and Lookup carry the stored role (spec MVP-M1-B03
// AC3, D15; spec L1-M7-B20 AC2, D1, D11).
func TestStaticProvider(t *testing.T) {
	if len(fixturePassword) != MaxPasswordBytes {
		t.Fatalf("fixture password is %d bytes, want %d", len(fixturePassword), MaxPasswordBytes)
	}
	ctx := context.Background()
	p, err := NewStaticProvider(fakeUsers{}, StaticConfig{})
	if err != nil {
		t.Fatalf("NewStaticProvider: %v", err)
	}
	want := User{Username: "admin", Role: persistence.RoleOperator}
	if u, err := p.Authenticate(ctx, "admin", fixturePassword); err != nil || u != want {
		t.Errorf("correct password: %v, %v; want %v", u, err, want)
	}
	start := time.Now()
	_, wrongErr := p.Authenticate(ctx, "admin", "wrong-password")
	wrong := time.Since(start)
	start = time.Now()
	_, unknownErr := p.Authenticate(ctx, "ghost", fixturePassword)
	unknown := time.Since(start)
	t.Logf("wrong password %v, unknown user %v", wrong, unknown)
	if !errors.Is(wrongErr, ErrInvalidCredentials) || !errors.Is(unknownErr, ErrInvalidCredentials) || unknown < wrong*3/10 {
		t.Errorf("wrong password %v in %v, unknown user %v in %v; want ErrInvalidCredentials for both and a dummy compare",
			wrongErr, wrong, unknownErr, unknown)
	}
	if _, err := p.Authenticate(ctx, "admin", fixturePassword+"x"); !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("73-byte password with the correct first 72: error %v, want %v", err, ErrInvalidCredentials)
	}
	if u, err := p.Lookup(ctx, "admin"); err != nil || u != want {
		t.Errorf("Lookup(admin) = %v, %v; want %v", u, err, want)
	}
	if _, err := p.Lookup(ctx, "ghost"); !errors.Is(err, ErrUnknownUser) {
		t.Errorf("Lookup(ghost) error %v, want %v", err, ErrUnknownUser)
	}

	busy, _ := NewStaticProvider(fakeUsers{}, StaticConfig{MaxConcurrent: 1, AcquireTimeout: 50 * time.Millisecond})
	busy.(*staticProvider).slots <- struct{}{}
	start = time.Now()
	if _, err := busy.Authenticate(ctx, "admin", fixturePassword); !errors.Is(err, ErrBusy) || time.Since(start) > 550*time.Millisecond {
		t.Errorf("saturated: error %v after %v, want %v within 550ms", err, time.Since(start), ErrBusy)
	}
	waiting, _ := NewStaticProvider(fakeUsers{}, StaticConfig{MaxConcurrent: 1, AcquireTimeout: 5 * time.Second})
	waiting.(*staticProvider).slots <- struct{}{}
	cctx, cancel := context.WithCancel(ctx)
	time.AfterFunc(20*time.Millisecond, cancel)
	start = time.Now()
	if _, err := waiting.Authenticate(cctx, "admin", fixturePassword); !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Errorf("cancelled while waiting: error %v after %v, want %v promptly", err, time.Since(start), context.Canceled)
	}

	down := errors.New("db down")
	failing, _ := NewStaticProvider(fakeUsers{err: down}, StaticConfig{})
	if _, err := failing.Authenticate(ctx, "admin", fixturePassword); !errors.Is(err, down) || errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("store failure: error %v, want it wrapped and not %v", err, ErrInvalidCredentials)
	}
	if _, err := NewStaticProvider(nil, StaticConfig{}); err == nil {
		t.Error("NewStaticProvider(nil) succeeded, want an error")
	}
}
