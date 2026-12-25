package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"

	"golang.org/x/crypto/bcrypt"

	"github.com/asadawan01/frondro/internal/identitystate"
)

// The install's admin password (L2-M4-X08 D2, D3): hostctl add generates it when it creates the
// registry, writes it to <state>/admin_password and stores only its bcrypt hash in the registry.
const (
	adminUser         = "admin"
	adminPasswordName = "admin_password"
	// adminBcryptCost is persistence.MinBcryptCost (apps/backend/internal/persistence), which hostctl
	// cannot import (R3), and the login's dummy-hash cost, so a known and an unknown username take the
	// same time (D3).
	adminBcryptCost = 10
)

var errTwoAdmins = errors.New(`users: more than one user "admin"`)

// registryUser is the lenient view of a user: the backend is the strict validator, and
// identitystate.ParseRegistry has already checked that every user is a JSON object.
type registryUser struct {
	Username     string `json:"username"`
	PasswordHash string `json:"password_hash"`
}

// adminIndex returns the index of the one user named admin, or -1 when there is none.
func adminIndex(users []json.RawMessage) (int, error) {
	at := -1
	for i, raw := range users {
		var u registryUser
		if err := json.Unmarshal(raw, &u); err != nil {
			return -1, fmt.Errorf("users[%d]: %w", i, err)
		}
		if u.Username != adminUser {
			continue
		}
		if at >= 0 {
			return -1, errTwoAdmins
		}
		at = i
	}
	return at, nil
}

// adminHash returns the password_hash of the one user named admin; ok is false when there is none.
func adminHash(users []json.RawMessage) (hash string, ok bool, err error) {
	i, err := adminIndex(users)
	if err != nil || i < 0 {
		return "", false, err
	}
	var u registryUser
	if err := json.Unmarshal(users[i], &u); err != nil {
		return "", false, fmt.Errorf("users[%d]: %w", i, err)
	}
	return u.PasswordHash, true, nil
}

// mintAdminPassword returns users with the one user named admin given a fresh password's bcrypt
// hash, and that password. Every other field and every other user is kept as is.
func mintAdminPassword(users []json.RawMessage) (out []json.RawMessage, password string, err error) {
	i, err := adminIndex(users)
	if err != nil {
		return nil, "", err
	}
	if i < 0 {
		return nil, "", fmt.Errorf("users: no user %q to give this install's generated password", adminUser)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(users[i], &fields); err != nil {
		return nil, "", fmt.Errorf("users[%d]: %w", i, err)
	}
	pw := rand.Text()
	h, err := bcrypt.GenerateFromPassword([]byte(pw), adminBcryptCost)
	if err != nil {
		return nil, "", errors.New("minting the admin password: hashing failed") // not wrapped: bcrypt errors can quote input
	}
	if fields["password_hash"], err = json.Marshal(string(h)); err != nil {
		return nil, "", fmt.Errorf("encoding the admin password hash: %w", err)
	}
	user, err := json.Marshal(fields)
	if err != nil {
		return nil, "", fmt.Errorf("encoding users[%d]: %w", i, err)
	}
	out = slices.Clone(users)
	out[i] = user
	return out, pw, nil
}

// seedPasswordKept reports whether an existing registry's admin still holds the seed's hash, an
// install created before L2-M4-X08 (D4). Best effort: any read or parse failure reports false.
func seedPasswordKept(reg identitystate.Registry, seedPath string) bool {
	data, err := os.ReadFile(seedPath) //nolint:gosec // G304: the repository's committed registry seed (-registry-seed), read-only
	if err != nil {
		return false
	}
	seed, err := identitystate.ParseRegistry(data)
	if err != nil {
		return false
	}
	regHash, regOK, regErr := adminHash(reg.Users)
	seedHash, seedOK, seedErr := adminHash(seed.Users)
	return regErr == nil && seedErr == nil && regOK && seedOK && regHash == seedHash
}
