package identitystate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
)

// Revoke and prove it (spec L2-M5-B11 §6.5). The server answers code 200 to a push that it stored and did
// not apply, as when it does not trust the signer, and would then refuse every host at its next start. So
// the issuer takes only the account JWT in the server's memory as proof, and puts back what it found there
// when the server demonstrably never applied the new one.

// What RevokeAndApply and DialSystem fail with, beside ErrState and ErrSigningKeyNotListed. Of these only the
// last three leave something changed: the revocation is then saved, and repeating the operation completes it.
var (
	ErrNATS           = errors.New("NATS was not reached or did not answer")
	ErrAccountUnknown = errors.New("the NATS server has not loaded the account APP: no client has connected since it started")
	ErrStateBehind    = errors.New("the NATS server revokes an identity that " + AppRel + " does not: the state is older than the server's")
	ErrNotApplied     = errors.New("the revocation is saved, but the NATS server did not take it")
	ErrUnconfirmed    = errors.New("the revocation is saved, but the NATS server did not confirm it")
	ErrHalfSaved      = errors.New("the revocation is saved, but not in every file")
)

const (
	issuerConnName  = "issuer"
	issuerPrefix    = "_INBOX_issuer" // of issuerInbox
	loadWait        = 5 * time.Second // for an account that no client has loaded yet
	loadPause       = 200 * time.Millisecond
	readBackLimit   = 5 * time.Second
	readBackPause   = 100 * time.Millisecond
	readBackMinimum = 500 * time.Millisecond // no read-back starts with less time to answer than this
)

// errNotLoaded is the server's own answer about an account it has not loaded.
var errNotLoaded = errors.New("does not exist")

// NotAppliedError is ErrNotApplied with what became of the repair.
type NotAppliedError struct {
	Repaired bool   // the server holds its earlier account JWT again
	reply    string // the push's own answer, which decides nothing
}

func (e *NotAppliedError) Error() string {
	text := ErrNotApplied.Error() + " (it answered: " + e.reply + ")"
	if !e.Repaired {
		text += "; its earlier account JWT could not be put back, so its next start would refuse every host until make down and make up"
	}
	return text
}

// Is makes the error an ErrNotApplied.
func (e *NotAppliedError) Is(target error) bool { return target == ErrNotApplied }

// SystemConn is the issuer's connection to the server's system account.
type SystemConn struct {
	nc *nats.Conn

	// Saved, when set, is called once RevokeAndApply has saved the revocation and before it pushes. From then
	// on repeating the operation completes it. An error stops there.
	Saved func() error
}

// DialSystem connects once, with no retry and no reconnect, as the user in credsFile, over TLS verified by
// t's CA. The caller dials before its operation's first write, so an unreachable server changes nothing.
func DialSystem(ctx context.Context, t PushTarget, credsFile string) (*SystemConn, error) {
	if t.url == "" { // nats.go would dial its plaintext default
		return nil, errors.New("no push target")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	creds, ok, err := ReadFile(credsFile, SystemCredsRel)
	switch {
	case err != nil:
		return nil, badState(err)
	case !ok:
		return nil, badState(errors.New(SystemCredsRel + " is missing: run make up"))
	}
	defer clear(creds)
	if _, _, err := readCreds(creds); err != nil {
		return nil, badState(fmt.Errorf("%s: %w", SystemCredsRel, err))
	}
	nc, err := nats.Connect(t.url, nats.Name(issuerConnName), nats.UserCredentialBytes(creds), nats.RootCAs(t.caFile),
		nats.CustomInboxPrefix(issuerPrefix), nats.Timeout(pushDialTimeout), nats.NoReconnect())
	if err != nil {
		return nil, fmt.Errorf("%w: connecting to %s: %w", ErrNATS, t.url, err)
	}
	return &SystemConn{nc: nc}, nil
}

// Close closes the connection.
func (c *SystemConn) Close() { c.nc.Close() }

func (c *SystemConn) request(ctx context.Context, subject, body string, limit time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	msg, err := c.nc.RequestWithContext(ctx, subject, []byte(body))
	if err != nil {
		return nil, fmt.Errorf("requesting %s: %w", subject, err)
	}
	return msg.Data, nil
}

// accountJWT asks for the JWT of the account appPub in the server's memory. errNotLoaded is the server's
// answer for an account that no client has loaded.
func (c *SystemConn) accountJWT(ctx context.Context, appPub string, limit time.Duration) (string, error) {
	data, err := c.request(ctx, fmt.Sprintf(sysAccountInfo, appPub), "", limit)
	if err != nil {
		return "", err
	}
	var r struct {
		Data *struct {
			JWT string `json:"jwt"`
		} `json:"data"`
		Error *struct {
			Code        int    `json:"code"`
			Description string `json:"description"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return "", errors.New("the server's account information is not JSON")
	}
	switch {
	case r.Error != nil && strings.Contains(r.Error.Description, errNotLoaded.Error()):
		return "", errNotLoaded
	case r.Error != nil:
		return "", fmt.Errorf("the server gave no account information (code %d)", r.Error.Code)
	case r.Data == nil || strings.TrimSpace(r.Data.JWT) == "":
		return "", errors.New("the server's account information holds no JWT")
	}
	return strings.TrimSpace(r.Data.JWT), nil
}

// push sends token as APP's JWT and says what the server answered.
func (c *SystemConn) push(ctx context.Context, appPub, token string) error {
	data, err := c.request(ctx, sysClaimsUpdate, token, pushTimeout)
	if err != nil {
		return err
	}
	return parsePushReply(data, appPub)
}

// RevokeAndApply revokes every one of ids that APP does not revoke yet, saves app.jwt and the include, and
// makes the server apply it. It returns nil only when the server's memory holds exactly the saved JWT, also
// when an earlier run saved it. All of it is under the session's lock.
func (s *Session) RevokeAndApply(ctx context.Context, o *Operator, c *SystemConn, ids ...*HostIdentity) error {
	if err := s.held(); err != nil {
		return err
	}
	if _, err := o.appSigner(); err != nil {
		return err
	}
	before, err := c.beforeChange(ctx, o)
	if err != nil {
		return err
	}
	if _, err := revokeIdentities(o, ids...); err != nil {
		return badState(err)
	}
	if _, err := s.saveApp(o); err != nil {
		if file, _, rerr := ReadFile(Path(s.state, AppRel), AppRel); rerr == nil && strings.TrimSpace(string(file)) == o.appJWT {
			return fmt.Errorf("%w: %w", ErrHalfSaved, err)
		}
		return err
	}
	if c.Saved != nil {
		if err := c.Saved(); err != nil {
			return err
		}
	}
	saved := strings.TrimSpace(o.appJWT)
	if before == saved {
		return nil
	}
	reply := "code 200"
	if err := c.push(ctx, o.appPub, saved); err != nil {
		reply = err.Error()
	}

	last, err := c.readBack(ctx, o.appPub, saved)
	switch {
	case err != nil:
		return fmt.Errorf("%w: %w", ErrUnconfirmed, err)
	case last == saved:
		return nil
	case last != before:
		return fmt.Errorf("%w: it holds an account JWT of somebody else", ErrUnconfirmed)
	}
	// The server has stored a JWT that it never applied. Its own earlier one, which it still holds in memory,
	// goes back, so that its next start accepts every host and a repeated push is tried again.
	return &NotAppliedError{Repaired: c.push(ctx, o.appPub, before) == nil, reply: reply}
}

// beforeChange is the JWT of APP that the server holds now. It refuses one that revokes more than o does:
// pushing o's would forget that revocation.
func (c *SystemConn) beforeChange(ctx context.Context, o *Operator) (string, error) {
	deadline := time.Now().Add(loadWait)
	before, err := c.accountJWT(ctx, o.appPub, pushTimeout)
	for errors.Is(err, errNotLoaded) {
		if !time.Now().Add(loadPause).Before(deadline) {
			return "", ErrAccountUnknown
		}
		if err := sleep(ctx, loadPause); err != nil {
			return "", err
		}
		before, err = c.accountJWT(ctx, o.appPub, pushTimeout)
	}
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrNATS, err)
	}
	server, err := jwt.DecodeAccountClaims(before)
	if err != nil || server.Subject != o.appPub {
		return "", fmt.Errorf("%w: its account information does not hold APP's JWT", ErrNATS)
	}
	for pub, at := range server.Revocations {
		if have, ok := o.app.Revocations[pub]; !ok || have < at {
			return "", ErrStateBehind
		}
	}
	return before, nil
}

// readBack asks for APP's JWT until it is want, for up to readBackLimit, and returns the last answer. It is an
// error when the last request got none: nothing is then known about the server.
func (c *SystemConn) readBack(ctx context.Context, appPub, want string) (string, error) {
	deadline := time.Now().Add(readBackLimit)
	for {
		last, err := c.accountJWT(ctx, appPub, time.Until(deadline))
		if err == nil && last == want || c.nc.IsClosed() || time.Until(deadline) < readBackMinimum+readBackPause {
			return last, err
		}
		if err := sleep(ctx, readBackPause); err != nil {
			return "", err
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
