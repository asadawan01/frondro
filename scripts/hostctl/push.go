package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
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
	natsClientPort  = "4222"
)

// pushTarget is where remove and rotate -finish push APP: a tls:// URL and the CA that verifies it.
type pushTarget struct{ url, caFile string }

// resolvePushTarget applies D8: -server defaults to tls://<NATS_PUBLISH_ADDR or 127.0.0.1>:4222, the
// address `make up` provisions through, and must be tls://host:port with no userinfo or path
// (invariant 10, which no gate covers for hostctl); -tls-ca defaults to <state>/pki/ca.crt. Every
// error is invalid local input (exit 2).
func resolvePushTarget(env lookupEnv, state, serverFlag, caFlag string) (pushTarget, error) {
	t := pushTarget{url: serverFlag, caFile: caFlag}
	if t.url == "" {
		addr, err := parseNATSPublishAddr(env(natsPublishAddrEnv))
		if err != nil {
			return pushTarget{}, err
		}
		t.url = "tls://" + net.JoinHostPort(addr.String(), natsClientPort)
	}
	u, err := url.Parse(t.url)
	if err != nil {
		return pushTarget{}, errors.New("-server: not a URL; want tls://host:port (TLS only, invariant 10)")
	}
	port, perr := strconv.Atoi(u.Port())
	if u.Scheme != "tls" || u.User != nil || u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
		u.Hostname() == "" || perr != nil || port < 1 || port > 65535 {
		return pushTarget{}, fmt.Errorf("-server %q: want tls://host:port with no userinfo or path (TLS only, invariant 10)", u.Redacted())
	}
	if t.caFile == "" {
		t.caFile = filepath.Join(state, pkiDirName, caCertFile)
	}
	return t, nil
}

// mintPusher mints the per-run SYS user (D9): publish exactly $SYS.REQ.CLAIMS.UPDATE, subscribe
// exactly _INBOX.>, expiring pusherTTL from now, signed by the SYS key. Its JWT and seed live in
// memory only; the caller wipes the seed.
func mintPusher(sysKP nkeys.KeyPair) (token string, seed []byte, err error) {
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
// by t.caFile. A dial, TLS or auth failure is an error and nothing has been written (D6).
func dialPusher(st *operatorState, t pushTarget) (*nats.Conn, error) {
	token, seed, err := mintPusher(st.sysKP)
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

// pushAPP sends st.appJWT, the bytes just persisted to or loaded from operator/app.jwt (§7 F5: the
// push path never compares iat), and requires the server's code 200 for APP.
func pushAPP(nc *nats.Conn, st *operatorState) error {
	msg, err := nc.Request(sysClaimsUpdate, []byte(st.appJWT), pushTimeout)
	switch {
	case errors.Is(err, nats.ErrNoResponders):
		return fmt.Errorf("no responder on %s: is the server's resolver type full?", sysClaimsUpdate)
	case err != nil:
		return fmt.Errorf("requesting %s: %w", sysClaimsUpdate, err)
	}
	return parsePushReply(msg.Data, st.appPub)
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
