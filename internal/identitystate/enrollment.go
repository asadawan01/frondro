package identitystate

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"time"

	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

// EnrollmentRel holds the pending hosts and the enrollment tokens' hashes (spec L2-M5-B11 §6.3). Only the
// issuer changes it, under the shared lock. It holds no key and no token.
const EnrollmentRel = SharedDir + "/enrollment.json"

// The file's bounds (D32).
const (
	MaxPendingHosts     = 50
	MaxEnrollmentTokens = 100

	enrollmentVersion = 1
	enrollmentTime    = "2006-01-02T15:04:05Z" // UTC, whole seconds, exactly
)

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// TokenKind says what redeeming a token does.
type TokenKind string

// The two kinds: a pending host's first identity, and a registered host's next one.
const (
	TokenEnroll TokenKind = "enroll"
	TokenRotate TokenKind = "rotate"
)

// PendingHost is a host that was added and has not enrolled yet.
type PendingHost struct {
	HostID, Name, Description string
	CreatedAt                 time.Time
}

// EnrollmentToken is the record of a token that was not used yet: its hash, never the token. A rotate token
// is only good while Identity, a public user key, is the host's own.
type EnrollmentToken struct {
	HostID              string
	Kind                TokenKind
	Identity            string
	SHA256              [32]byte
	IssuedAt, ExpiresAt time.Time
}

// Expired says whether the token has expired at now; the expiry instant itself is already expired.
func (t EnrollmentToken) Expired(now time.Time) bool { return !now.Before(t.ExpiresAt) }

// Enrollment is the file's content. A host has at most one token.
type Enrollment struct {
	Hosts  []PendingHost
	Tokens []EnrollmentToken
}

// Pending is hostID's pending entry, or nil.
func (e Enrollment) Pending(hostID string) *PendingHost {
	if i := slices.IndexFunc(e.Hosts, func(h PendingHost) bool { return h.HostID == hostID }); i >= 0 {
		return &e.Hosts[i]
	}
	return nil
}

// Token is hostID's token, or nil.
func (e Enrollment) Token(hostID string) *EnrollmentToken {
	if i := slices.IndexFunc(e.Tokens, func(t EnrollmentToken) bool { return t.HostID == hostID }); i >= 0 {
		return &e.Tokens[i]
	}
	return nil
}

// DropPending removes hostID's pending entry and says whether there was one.
func (e *Enrollment) DropPending(hostID string) bool {
	n := len(e.Hosts)
	e.Hosts = slices.DeleteFunc(e.Hosts, func(h PendingHost) bool { return h.HostID == hostID })
	return len(e.Hosts) != n
}

// DropToken removes hostID's token and says whether there was one.
func (e *Enrollment) DropToken(hostID string) bool {
	n := len(e.Tokens)
	e.Tokens = slices.DeleteFunc(e.Tokens, func(t EnrollmentToken) bool { return t.HostID == hostID })
	return len(e.Tokens) != n
}

// The file's schema. Times and digests are strings, so no decode error can quote a value, and version is a
// pointer, so a missing one is a fault.
type enrollmentDoc struct {
	Version *int       `json:"version"`
	Hosts   []hostRow  `json:"hosts"`
	Tokens  []tokenRow `json:"tokens"`
}

type hostRow struct {
	HostID      string `json:"host_id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	CreatedAt   string `json:"created_at"`
}

type tokenRow struct {
	HostID    string `json:"host_id"`
	Kind      string `json:"kind"`
	Identity  string `json:"identity,omitempty"`
	SHA256    string `json:"sha256"`
	IssuedAt  string `json:"issued_at"`
	ExpiresAt string `json:"expires_at"`
}

// ReadEnrollment reads the file strictly; a missing one is empty. An error names the field, never a value.
func ReadEnrollment(state string) (Enrollment, error) {
	data, ok, err := ReadFile(Path(state, EnrollmentRel), EnrollmentRel)
	if err != nil || !ok {
		return Enrollment{}, err
	}
	e, err := parseEnrollment(data)
	if err != nil {
		return Enrollment{}, fmt.Errorf("%s: %w; repair it, or delete it, which drops every pending host and token and nothing else",
			EnrollmentRel, err)
	}
	return e, nil
}

// parseEnrollmentTime accepts the one form this package writes; time.Parse alone would also take fractions.
func parseEnrollmentTime(text string) (time.Time, error) {
	t, err := time.Parse(enrollmentTime, text)
	if err == nil && t.Format(enrollmentTime) != text {
		err = errors.New("not in whole seconds")
	}
	return t, err
}

func parseEnrollment(data []byte) (Enrollment, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var doc enrollmentDoc
	if err := dec.Decode(&doc); err != nil {
		return Enrollment{}, errors.New("not the JSON this release writes")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return Enrollment{}, errors.New("data after the top-level object")
	}
	switch {
	case doc.Version == nil || *doc.Version != enrollmentVersion:
		return Enrollment{}, fmt.Errorf("version: want %d", enrollmentVersion)
	case len(doc.Hosts) > MaxPendingHosts:
		return Enrollment{}, fmt.Errorf("hosts: more than %d", MaxPendingHosts)
	case len(doc.Tokens) > MaxEnrollmentTokens:
		return Enrollment{}, fmt.Errorf("tokens: more than %d", MaxEnrollmentTokens)
	}
	var e Enrollment
	for i, r := range doc.Hosts {
		h := PendingHost{HostID: r.HostID, Name: r.Name, Description: r.Description}
		created, err := parseEnrollmentTime(r.CreatedAt)
		switch {
		case natsgrants.ValidateHost(r.HostID) != nil:
			return Enrollment{}, fmt.Errorf("hosts[%d].host_id: not a host id", i)
		case e.Pending(r.HostID) != nil:
			return Enrollment{}, fmt.Errorf("hosts[%d].host_id: a duplicate", i)
		case err != nil:
			return Enrollment{}, fmt.Errorf("hosts[%d].created_at: not a UTC time in whole seconds", i)
		}
		if err := CheckHostMeta(r.Name, r.Description); err != nil {
			return Enrollment{}, fmt.Errorf("hosts[%d].%w", i, err)
		}
		h.CreatedAt = created
		e.Hosts = append(e.Hosts, h)
	}
	for i, r := range doc.Tokens {
		t := EnrollmentToken{HostID: r.HostID, Kind: TokenKind(r.Kind), Identity: r.Identity}
		issued, issuedErr := parseEnrollmentTime(r.IssuedAt)
		expires, expiresErr := parseEnrollmentTime(r.ExpiresAt)
		bad := ""
		switch {
		case natsgrants.ValidateHost(r.HostID) != nil:
			bad = "host_id: not a host id"
		case e.Token(r.HostID) != nil:
			bad = "host_id: a duplicate"
		case t.Kind != TokenEnroll && t.Kind != TokenRotate:
			bad = "kind: neither enroll nor rotate"
		case t.Kind == TokenEnroll && r.Identity != "":
			bad = "identity: an enroll token has none"
		case t.Kind == TokenRotate && !nkeys.IsValidPublicUserKey(r.Identity):
			bad = "identity: not a public user key"
		case !sha256Hex.MatchString(r.SHA256):
			bad = "sha256: want 64 lower-case hex characters"
		case issuedErr != nil:
			bad = "issued_at: not a UTC time in whole seconds"
		case expiresErr != nil:
			bad = "expires_at: not a UTC time in whole seconds"
		case !expires.After(issued):
			bad = "expires_at: not after issued_at"
		}
		if bad != "" {
			return Enrollment{}, fmt.Errorf("tokens[%d].%s", i, bad)
		}
		sum, err := hex.DecodeString(r.SHA256)
		if err != nil || copy(t.SHA256[:], sum) != len(t.SHA256) {
			return Enrollment{}, fmt.Errorf("tokens[%d].sha256: want 64 lower-case hex characters", i)
		}
		if slices.ContainsFunc(e.Tokens, func(other EnrollmentToken) bool { return other.SHA256 == t.SHA256 }) {
			return Enrollment{}, fmt.Errorf("tokens[%d].sha256: a duplicate", i)
		}
		t.IssuedAt, t.ExpiresAt = issued, expires
		e.Tokens = append(e.Tokens, t)
	}
	return e, nil
}

// SaveEnrollment writes the file in its one order: hosts, then tokens, each by host id. What ReadEnrollment
// would refuse is not written.
func (s *Session) SaveEnrollment(e Enrollment) error {
	version := enrollmentVersion
	doc := enrollmentDoc{Version: &version, Hosts: []hostRow{}, Tokens: []tokenRow{}}
	for _, h := range e.Hosts {
		doc.Hosts = append(doc.Hosts, hostRow{h.HostID, h.Name, h.Description, h.CreatedAt.UTC().Format(enrollmentTime)})
	}
	for _, t := range e.Tokens {
		doc.Tokens = append(doc.Tokens, tokenRow{t.HostID, string(t.Kind), t.Identity, hex.EncodeToString(t.SHA256[:]),
			t.IssuedAt.UTC().Format(enrollmentTime), t.ExpiresAt.UTC().Format(enrollmentTime)})
	}
	slices.SortFunc(doc.Hosts, func(a, b hostRow) int { return cmp.Compare(a.HostID, b.HostID) })
	slices.SortFunc(doc.Tokens, func(a, b tokenRow) int { return cmp.Compare(a.HostID, b.HostID) })
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding %s: %w", EnrollmentRel, err)
	}
	if _, err := parseEnrollment(data); err != nil {
		return fmt.Errorf("refusing to write %s: %w", EnrollmentRel, err)
	}
	return s.Write(EnrollmentRel, append(data, '\n'), SecretMode)
}
