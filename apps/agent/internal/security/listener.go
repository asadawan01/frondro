package security

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// The bounds of one attempt (spec L2-M5-A02 §6.3). Central's own limit for an answer is 30 s.
const (
	dialTimeout      = 10 * time.Second
	handshakeTimeout = 10 * time.Second
	headerTimeout    = 35 * time.Second
	attemptTimeout   = 60 * time.Second
	maxHeaderBytes   = 16 << 10
	maxReplyBytes    = 64 << 10
)

const (
	enrollPath = "/api/v1/agents/enroll"
	pinPrefix  = "sha256//"
	// replyVersion is the version of the listener's answers that this command understands.
	replyVersion = 1
	// maxRetryAfter bounds, in seconds, the wait that an answer may ask for.
	maxRetryAfter = 60
)

var (
	errWrongPin    = errors.New("the server's key does not match the pin")
	errNoCert      = errors.New("the server presented no certificate")
	errReplyTooBig = errors.New("the answer is too large")
)

// keyPin is the SHA-256 of the listener's public key (DER SubjectPublicKeyInfo): all that a new host knows
// about central (D-395).
type keyPin [sha256.Size]byte

// parsePin reads the form that central shows and curl's --pinnedpubkey takes, one pin only.
func parsePin(text string) (pin keyPin, ok bool) {
	rest, ok := strings.CutPrefix(text, pinPrefix)
	raw, err := base64.StdEncoding.Strict().DecodeString(rest)
	if !ok || err != nil || len(raw) != len(pin) || strings.ContainsAny(rest, "\r\n") {
		return keyPin{}, false
	}
	return keyPin(raw), true
}

// parseBase accepts https://<address>:<port> and nothing else, and returns <address>:<port>.
func parseBase(text string) (address string, ok bool) {
	u, err := url.Parse(text)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" ||
		u.ForceQuery || strings.Contains(text, "#") {
		return "", false
	}
	if port, err := strconv.ParseUint(u.Port(), 10, 16); err != nil || port == 0 {
		return "", false
	}
	return u.Host, true
}

// listener is central's enrollment port as this host knows it: an address and a pin.
type listener struct {
	address string
	pin     keyPin
}

// verify is the whole check of the server, inside the TLS handshake: the pin, and no name, date or issuer
// (D-395). When it fails, no byte of a request has been sent.
func (l listener) verify(state tls.ConnectionState) error {
	if len(state.PeerCertificates) == 0 {
		return errNoCert
	}
	if sha256.Sum256(state.PeerCertificates[0].RawSubjectPublicKeyInfo) != l.pin {
		return errWrongPin
	}
	return nil
}

// reply is one complete HTTP answer.
type reply struct {
	status     int
	retryAfter string
	body       []byte
}

// exchange sends the token and the public key once, on a connection of its own. connected says whether a
// verified connection was made: until then nothing of the request can have been sent. After it, no text of err
// may be printed (D23). The transport is used without http.Client, which would follow redirects, and without
// a proxy (D18, D25).
func (l listener) exchange(ctx context.Context, t token, publicKey string) (r reply, connected bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	body, err := json.Marshal(map[string]string{"token": t.reveal(), "publicKey": publicKey})
	if err != nil {
		return reply{}, false, err
	}
	var gotConn atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { gotConn.Store(true) }})
	target := url.URL{Scheme: "https", Host: l.address, Path: enrollPath}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return reply{}, false, err
	}
	req.Header.Set("Content-Type", "application/json")

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	transport := &http.Transport{
		Proxy:                  nil,
		Protocols:              protocols,
		DisableKeepAlives:      true,
		DisableCompression:     true,
		DialContext:            (&net.Dialer{Timeout: dialTimeout}).DialContext,
		TLSHandshakeTimeout:    handshakeTimeout,
		ResponseHeaderTimeout:  headerTimeout,
		MaxResponseHeaderBytes: maxHeaderBytes,
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true, //nolint:gosec // G402: verify checks the pinned key instead, on every connection
			VerifyConnection:   l.verify,
		},
	}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return reply{}, gotConn.Load(), err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxReplyBytes+1))
	if err == nil && len(data) > maxReplyBytes {
		err = errReplyTooBig
	}
	if err != nil {
		return reply{}, true, err
	}
	return reply{status: resp.StatusCode, retryAfter: resp.Header.Get("Retry-After"), body: data}, true, nil
}

// refusal is what an answer other than 200 means. The zero value is an answer that this command does not
// understand: the token counts as used.
type refusal struct {
	status      int
	code        string
	tokenUnused bool
	retryAfter  time.Duration // above 0: central asks for another attempt, and the token still works
}

func (r reply) refusal() refusal {
	var body struct {
		Version     int    `json:"version"`
		Error       string `json:"error"`
		TokenUnused bool   `json:"tokenUnused"`
	}
	if json.Unmarshal(r.body, &body) != nil || body.Version != replyVersion || body.Error == "" {
		return refusal{status: r.status}
	}
	out := refusal{status: r.status, code: body.Error, tokenUnused: body.TokenUnused}
	if seconds, err := strconv.ParseUint(r.retryAfter, 10, 8); err == nil && out.tokenUnused && seconds >= 1 && seconds <= maxRetryAfter {
		out.retryAfter = time.Duration(seconds) * time.Second //nolint:gosec // G115: at most 60
	}
	return out
}

// sentence says what happened. A code is printed only when it is one of these: no text from the network is
// ever repeated (D23).
func (r refusal) sentence() string {
	switch r.code {
	case "token_refused":
		return "Central refused the token: it is wrong, used, expired or cancelled."
	case "central_not_set_up":
		return "Central is not set up for remote hosts yet. Its admin finds the steps in the operator runbook, section 1."
	case "outcome_unknown":
		return "Central could not tell whether the enrollment worked."
	case "rate_limited", "busy", "issuer_unavailable":
		return "Central is still busy, or its issuer service does not answer. Try again in a few minutes."
	case "bad_request", "unsupported_media_type", "invalid_public_key", "key_in_use", "not_found", "method_not_allowed":
		return fmt.Sprintf("Central did not accept the request (%s). This agent image and central may be of different versions.", r.code)
	}
	return fmt.Sprintf("Central gave an answer that this agent does not understand (HTTP %d).", r.status)
}
