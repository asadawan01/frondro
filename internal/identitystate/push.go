package identitystate

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// The pusher (spec L1-M3-I09 §6.5). Its two subjects are nats-server's account-update API in the
// SYS account, not application subjects, so they live here beside its grants and never in
// packages/subjects or permissions.json (D10; fold-back owed to design invariant 4).
const (
	sysClaimsUpdate = "$SYS.REQ.CLAIMS.UPDATE" // nats-server server/events.go:46 accClaimsReqSubj (D10)
	pusherInbox     = "_INBOX.>"               // nats.go's default reply inbox
	pusherName      = "hostctl-pusher"
	pusherTTL       = 2 * time.Minute
	pushDialTimeout = 5 * time.Second
	pushTimeout     = 5 * time.Second
)

// PushTarget is where an account JWT is pushed: a tls:// URL and the CA that verifies it. Only
// NewPushTarget makes a usable one.
type PushTarget struct{ url, caFile string }

// URL is the server's address.
func (t PushTarget) URL() string { return t.url }

// ErrNotURL is NewPushTarget's error for text that does not parse at all; it is never quoted.
var ErrNotURL = errors.New("not a URL; want tls://host:port (TLS only, invariant 10)")

// NewPushTarget accepts only tls://host:port with no userinfo or path (invariant 10, D26).
func NewPushTarget(serverURL, caFile string) (PushTarget, error) {
	u, err := url.Parse(serverURL)
	if err != nil {
		return PushTarget{}, ErrNotURL
	}
	port, perr := strconv.Atoi(u.Port())
	if u.Scheme != "tls" || u.User != nil || u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
		u.Hostname() == "" || perr != nil || port < 1 || port > 65535 {
		return PushTarget{}, fmt.Errorf("%q: want tls://host:port with no userinfo or path (TLS only, invariant 10)", u.Redacted())
	}
	return PushTarget{url: serverURL, caFile: caFile}, nil
}

// mintPusher mints the per-run SYS user (D9): publish exactly $SYS.REQ.CLAIMS.UPDATE, subscribe
// exactly _INBOX.>, expiring pusherTTL from now, signed by the SYS key. Its JWT and seed live in
// memory only; the caller wipes the seed.
func mintPusher(sysKP nkeys.KeyPair) (token string, seed []byte, err error) {
	if err := needKey(sysKP, sysSeedFile, "minting the pusher"); err != nil {
		return "", nil, err
	}
	kp, err := nkeys.CreateUser()
	if err != nil {
		return "", nil, fmt.Errorf("creating the pusher key: %w", err)
	}
	defer kp.Wipe()
	pub, err := kp.PublicKey()
	if err != nil {
		return "", nil, fmt.Errorf("the pusher public key: %w", err)
	}
	uc := jwt.NewUserClaims(pub)
	uc.Name = pusherName
	uc.Pub.Allow = jwt.StringList{sysClaimsUpdate}
	uc.Sub.Allow = jwt.StringList{pusherInbox}
	uc.Expires = time.Now().Add(pusherTTL).Unix()
	if token, err = uc.Encode(sysKP); err != nil {
		return "", nil, fmt.Errorf("encoding the pusher: %w", err)
	}
	s, err := kp.Seed()
	if err != nil {
		return "", nil, fmt.Errorf("the pusher seed: %w", err)
	}
	return token, slices.Clone(s), nil // Seed returns the key's own buffer, which Wipe overwrites
}

// dialPusher connects once, with no retry and no reconnect, as a fresh pusher over TLS verified
// by t.caFile. A dial, TLS or auth failure is an error and nothing has been written.
func dialPusher(o *Operator, t PushTarget) (*nats.Conn, error) {
	if t.url == "" { // nats.go would dial its plaintext default
		return nil, errors.New("no push target")
	}
	token, seed, err := mintPusher(o.sysKP)
	if err != nil {
		return nil, err
	}
	defer clear(seed)
	nc, err := nats.Connect(t.url, nats.Name(pusherName), nats.UserJWTAndSeed(token, string(seed)),
		nats.RootCAs(t.caFile), nats.Timeout(pushDialTimeout), nats.NoReconnect())
	if err != nil {
		return nil, fmt.Errorf("connecting to %s as the pusher (CA %s): %w", t.url, t.caFile, err)
	}
	return nc, nil
}

// pushAPP sends o.appJWT, the bytes just saved to or loaded from shared/app.jwt (the push path never
// compares iat), and requires the server's code 200 for APP.
func pushAPP(nc *nats.Conn, o *Operator) error {
	msg, err := nc.Request(sysClaimsUpdate, []byte(o.appJWT), pushTimeout)
	switch {
	case errors.Is(err, nats.ErrNoResponders):
		return fmt.Errorf("no responder on %s: is the server's resolver type full?", sysClaimsUpdate)
	case err != nil:
		return fmt.Errorf("requesting %s: %w", sysClaimsUpdate, err)
	}
	return parsePushReply(msg.Data, o.appPub)
}

// pushReply is nats-server's ServerAPIClaimUpdateResponse (§7 F2), the fields hostctl reads.
type pushReply struct {
	Data *struct {
		Account string `json:"account"`
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"data"`
	Error *struct {
		Code        int    `json:"code"`
		Description string `json:"description"`
	} `json:"error"`
}

// parsePushReply succeeds only on data.code 200 for appPub with no error. No error quotes the
// request's JWT.
func parsePushReply(data []byte, appPub string) error {
	var r pushReply
	if err := json.Unmarshal(data, &r); err != nil {
		return errors.New("the server's reply is not JSON")
	}
	switch {
	case r.Error != nil:
		return fmt.Errorf("the server refused APP (code %d): %s", r.Error.Code, r.Error.Description)
	case r.Data == nil:
		return errors.New("the server's reply holds no data")
	case r.Data.Code != 200 || r.Data.Account != appPub:
		return fmt.Errorf("the server answered code %d for account %q (%s); want code 200 for APP %s",
			r.Data.Code, r.Data.Account, r.Data.Message, appPub)
	}
	return nil
}

// Revoke revokes every one of ids that APP does not revoke yet, by user public key, and saves app.jwt and
// the include. It returns those it revoked and whether the include was written.
func (s *Session) Revoke(o *Operator, ids ...*HostIdentity) (revoked []*HostIdentity, includeWritten bool, err error) {
	if err := s.held(); err != nil {
		return nil, false, err
	}
	if revoked, err = revokeIdentities(o, ids...); err != nil {
		return nil, false, err
	}
	includeWritten, err = s.saveApp(o)
	return revoked, includeWritten, err
}

// RevokeAndPush is the shared core of remove and rotate -finish: dial first, so an unreachable server
// changes nothing; then revoke ids and save app.jwt and the include; then push. All of it is under the
// session's lock, so an account JWT is never pushed without another writer's revocations (F2). report
// gets one line for each step as it lands. label opens each revocation line; rerun names the command
// that completes a failed push.
func (s *Session) RevokeAndPush(o *Operator, t PushTarget, report func(format string, args ...any), label, rerun string, ids ...*HostIdentity) error {
	if err := s.held(); err != nil {
		return err
	}
	nc, err := dialPusher(o, t)
	if err != nil {
		return err
	}
	defer nc.Close()
	revoked, written, err := s.Revoke(o, ids...)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if id == nil || seen[id.Pub] {
			continue
		}
		seen[id.Pub] = true
		verb := "already revoked"
		if slices.ContainsFunc(revoked, func(r *HostIdentity) bool { return r.Pub == id.Pub }) {
			verb = "revoked"
		}
		report("%s %s %s (%s)", label, id.Pub, verb, o.appFile)
	}
	includeVerb := "kept"
	if written {
		includeVerb = "written"
	}
	report("server include %s (%s)", includeVerb, IncludeRel)
	if err := pushAPP(nc, o); err != nil {
		return fmt.Errorf("%w; the revocation is stored in %s but the server has not applied it: re-run hostctl %s", err, o.appFile, rerun)
	}
	report("APP pushed to %s (code 200)", t.url)
	return nil
}
