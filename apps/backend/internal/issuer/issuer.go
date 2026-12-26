// Package issuer is the backend's side of the issuer service (spec L2-M5-B11 §6.6): the wire types both
// ends share, and the client. It deliberately does not import internal/identitystate, so the backend binary
// holds no code that signs an identity; the operations are in the package server below it (D23).
package issuer

import (
	"errors"
	"time"
)

// SecretBytes is the length of the shared secret in bytes; its file holds twice as many hex characters.
const SecretBytes = 32

// TokenPrefix opens every enrollment token.
const TokenPrefix = "obs_enroll_" //nolint:gosec // G101: a public prefix, not a credential

// State is what a host's files say about it (§6.2). It is derived, never stored.
type State string

// The six states.
const (
	StatePending             State = "pending"
	StateActive              State = "active"
	StateRotationWaiting     State = "rotation_waiting"
	StateRotationInterrupted State = "rotation_interrupted"
	StateRemovalInterrupted  State = "removal_interrupted"
	StateNeedsCLI            State = "needs_cli"
)

// Action is something that may be done to a host now.
type Action string

// The actions, in the order Host.Actions lists them.
const (
	ActionEdit            Action = "edit"
	ActionNewToken        Action = "new_token"
	ActionRestartRotation Action = "restart_rotation"
	ActionCancelToken     Action = "cancel_token"
	ActionCancel          Action = "cancel"
	ActionFinish          Action = "finish"
	ActionRemove          Action = "remove"
)

// Protection says why a host cannot be rotated or removed (LastHost: only not removed); "" means it can.
type Protection string

// The reasons.
const (
	CentralAgent   Protection = "central_agent"
	MultihostAgent Protection = "multihost_agent"
	LastHost       Protection = "last_host"
)

// Kind says what a token is for.
type Kind string

// The two kinds.
const (
	KindEnroll Kind = "enroll"
	KindRotate Kind = "rotate"
)

// Host is one registered or pending host.
type Host struct {
	HostID           string     `json:"host_id"`
	Name             string     `json:"name"`
	Description      string     `json:"description"`
	State            State      `json:"state"`
	HoldsOwnKey      bool       `json:"holds_own_key"`
	Protected        Protection `json:"protected"`
	IdentityIssuedAt *time.Time `json:"identity_issued_at,omitempty"` // of the host's current identity; nil while pending
	Token            *TokenInfo `json:"token,omitempty"`              // nil when there is none, or a void one
	Actions          []Action   `json:"actions"`
	CLIHint          string     `json:"cli_hint"`         // set only in needs_cli
	PreviousRevoked  bool       `json:"previous_revoked"` // in rotation_waiting: a Finish has begun, its revocation is saved
}

// TokenInfo describes a token that was not used yet. The token itself is not known to anybody any more.
type TokenInfo struct {
	Kind      Kind      `json:"kind"`
	IssuedAt  time.Time `json:"issued_at"`
	ExpiresAt time.Time `json:"expires_at"`
	Expired   bool      `json:"expired"`
}

// HostList is every host: the registered ones in registry order, then the pending ones by id.
type HostList struct {
	Hosts           []Host `json:"hosts"`
	TokenTTLSeconds int64  `json:"token_ttl_seconds"`
}

// NewHost is a host to add.
type NewHost struct {
	HostID      string `json:"host_id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

// Issued is a token at the one moment it can be read. Host is set by Create, Kind by IssueToken.
type Issued struct {
	Host      *Host     `json:"host,omitempty"`
	Token     Token     `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
	Kind      Kind      `json:"kind,omitempty"`
}

// Finished is a finished rotation. RetiredFile is the file, relative to the state directory, whose key is
// revoked and that the next changing hostctl command deletes, or "".
type Finished struct {
	Host        Host   `json:"host"`
	RetiredFile string `json:"retired_file"`
}

// Removed is a removed host. RetiredFile is as in Finished.
type Removed struct {
	RetiredFile string `json:"retired_file"`
}

// Redeemed is what a token was exchanged for: the user JWT for the presented public key.
type Redeemed struct {
	HostID string `json:"host_id"`
	Kind   Kind   `json:"kind"`
	JWT    string `json:"jwt"`
}

// Code is why the issuer refused or failed.
type Code string

// Every code the issuer answers.
const (
	CodeInvalidRequest      Code = "invalid_request"
	CodeTokenRefused        Code = "token_refused"
	CodeNotFound            Code = "not_found"
	CodeExists              Code = "exists"
	CodeReserved            Code = "reserved"
	CodeLimitReached        Code = "limit_reached"
	CodeNotPending          Code = "not_pending"
	CodeNotAllowed          Code = "not_allowed"
	CodeProtected           Code = "protected"
	CodeLastHost            Code = "last_host"
	CodeNoRotation          Code = "no_rotation"
	CodeRotationWaiting     Code = "rotation_waiting"
	CodeNeedsCLI            Code = "needs_cli"
	CodeKeyInUse            Code = "key_in_use"
	CodeStateInvalid        Code = "state_invalid"
	CodeInternal            Code = "internal"
	CodeBusy                Code = "busy"
	CodeNATSUnreachable     Code = "nats_unreachable"
	CodeAccountNotLoaded    Code = "account_not_loaded"
	CodeStateBehind         Code = "state_behind"
	CodeSigningKeyNotListed Code = "signing_key_not_listed"
	CodeNotApplied          Code = "not_applied"
	CodeUnconfirmed         Code = "unconfirmed"
)

// statuses is the HTTP status of every code.
var statuses = map[Code]int{
	CodeInvalidRequest: 400,
	CodeTokenRefused:   403,
	CodeNotFound:       404,
	CodeExists:         409, CodeReserved: 409, CodeLimitReached: 409, CodeNotPending: 409, CodeNotAllowed: 409, CodeProtected: 409,
	CodeLastHost: 409, CodeNoRotation: 409, CodeRotationWaiting: 409, CodeNeedsCLI: 409, CodeKeyInUse: 409,
	CodeStateInvalid: 500, CodeInternal: 500,
	CodeBusy: 503, CodeNATSUnreachable: 503, CodeAccountNotLoaded: 503, CodeStateBehind: 503, CodeSigningKeyNotListed: 503,
	CodeNotApplied: 503, CodeUnconfirmed: 503,
}

// Status is the HTTP status c is answered with; an unknown code is an internal error.
func (c Code) Status() int {
	if s, ok := statuses[c]; ok {
		return s
	}
	return 500
}

// Error is the issuer's own refusal or failure. Message is plain English and holds no token, key or hash.
// Changed means that a revocation is saved and that repeating the call completes it.
type Error struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
	Changed bool   `json:"changed"`
}

func (e *Error) Error() string { return "issuer: " + string(e.Code) + ": " + e.Message }

// ErrorBody is the JSON body of every answer that is an Error.
type ErrorBody struct {
	Error Error `json:"error"`
}

// ErrUnavailable means that no usable answer came: no connection, a time limit, a refused secret, or an
// answer that is not the issuer's. A changing call may still have taken effect.
var ErrUnavailable = errors.New("issuer: unavailable")
