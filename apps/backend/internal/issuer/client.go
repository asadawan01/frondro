package issuer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/asadawan01/frondro/packages/subjects"
)

// The client's bounds. An operation has 45 s in the issuer, so a slow one answers before the client gives up.
const (
	callLimit     = 50 * time.Second
	shortLimit    = 20 * time.Second // List and Redeem, which never wait for NATS
	maxAnswer     = 1 << 20
	requestHeader = "X-Request-ID"
)

// Client calls the issuer service. It is safe for concurrent use.
type Client struct {
	base   string
	secret Secret
	http   *http.Client
}

// CheckURL accepts only http://host:port, with nothing after it.
func CheckURL(baseURL string) error {
	u, err := url.Parse(baseURL)
	if err != nil {
		return errors.New("want http://host:port")
	}
	port, perr := strconv.Atoi(u.Port())
	if u.Scheme != "http" || u.Hostname() == "" || perr != nil || port < 1 || port > 65535 || u.User != nil || u.Opaque != "" ||
		u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.New("want http://host:port with no userinfo or path")
	}
	return nil
}

// New makes a client of the issuer at baseURL. It connects to nothing.
func New(baseURL string, secret Secret) (*Client, error) {
	if err := CheckURL(baseURL); err != nil {
		return nil, fmt.Errorf("issuer: the address: %w", err)
	}
	if secret.Reveal() == "" {
		return nil, errors.New("issuer: no shared secret")
	}
	return &Client{base: baseURL, secret: secret, http: &http.Client{
		Transport:     &http.Transport{Proxy: nil, MaxIdleConnsPerHost: 4, IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

type requestIDKey struct{}

// WithRequestID makes a call carry id into the issuer's log line, so the two services' lines can be joined.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// List returns every host with what may be done to it now.
func (c *Client) List(ctx context.Context) (HostList, error) {
	return fetch[HostList](ctx, c, call{limit: shortLimit, method: http.MethodGet, path: "/v1/hosts", want: http.StatusOK})
}

// Create adds a pending host and returns its first token.
func (c *Client) Create(ctx context.Context, h NewHost) (Issued, error) {
	return fetch[Issued](ctx, c, call{limit: callLimit, method: http.MethodPost, path: "/v1/hosts", body: h, want: http.StatusCreated})
}

// Edit changes a host's name and description.
func (c *Client) Edit(ctx context.Context, hostID, name, description string) (Host, error) {
	body := map[string]string{"name": name, "description": description}
	out, err := onHost[struct {
		Host Host `json:"host"`
	}](ctx, c, http.MethodPatch, hostID, "", body, http.StatusOK)
	return out.Host, err
}

// IssueToken replaces the host's token. restartRotation is needed while a rotation waits, whose new identity
// it revokes first.
func (c *Client) IssueToken(ctx context.Context, hostID string, restartRotation bool) (Issued, error) {
	body := map[string]bool{"restart_rotation": restartRotation}
	return onHost[Issued](ctx, c, http.MethodPost, hostID, "/token", body, http.StatusCreated)
}

// CancelToken drops the host's token, if it has one.
func (c *Client) CancelToken(ctx context.Context, hostID string) error {
	_, err := onHost[none](ctx, c, http.MethodDelete, hostID, "/token", nil, http.StatusNoContent)
	return err
}

// Cancel drops a pending host and its token.
func (c *Client) Cancel(ctx context.Context, hostID string) error {
	_, err := onHost[none](ctx, c, http.MethodPost, hostID, "/cancel", nil, http.StatusNoContent)
	return err
}

// Finish revokes the previous identity of a waiting rotation.
func (c *Client) Finish(ctx context.Context, hostID string) (Finished, error) {
	return onHost[Finished](ctx, c, http.MethodPost, hostID, "/finish", nil, http.StatusOK)
}

// Remove revokes every identity of a registered host and forgets it.
func (c *Client) Remove(ctx context.Context, hostID string) (Removed, error) {
	return onHost[Removed](ctx, c, http.MethodDelete, hostID, "", nil, http.StatusOK)
}

// Redeem exchanges a token and a public key for the host's user JWT.
func (c *Client) Redeem(ctx context.Context, token, publicKey string) (Redeemed, error) {
	body := map[string]string{"token": token, "public_key": publicKey}
	return fetch[Redeemed](ctx, c, call{limit: shortLimit, method: http.MethodPost, path: "/v1/redeem", body: body, want: http.StatusOK})
}

// call is one request and the status of its success.
type call struct {
	limit        time.Duration
	method, path string
	body         any
	want         int
}

// none is the answer of a call that has no body.
type none struct{}

// onHost calls a route of one host. An id that is no host id is refused here: it could name another route.
func onHost[T any](ctx context.Context, c *Client, method, hostID, action string, body any, want int) (T, error) {
	if subjects.ValidateHostID(hostID) != nil {
		var zero T
		return zero, &Error{Code: CodeInvalidRequest, Message: "host_id: not a host id"}
	}
	return fetch[T](ctx, c, call{callLimit, method, "/v1/hosts/" + hostID + action, body, want})
}

func fetch[T any](ctx context.Context, c *Client, r call) (T, error) {
	var out, zero T
	data, err := c.do(ctx, r)
	if err != nil {
		return zero, err
	}
	if r.want != http.StatusNoContent && json.Unmarshal(data, &out) != nil {
		return zero, fmt.Errorf("%w: status %d with an answer that is not the issuer's", ErrUnavailable, r.want)
	}
	return out, nil
}

// do sends one request and returns the body of its success. An error is an *Error or wraps ErrUnavailable, and neither quotes a body.
func (c *Client) do(ctx context.Context, r call) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, r.limit)
	defer cancel()
	var payload io.Reader
	if r.body != nil {
		data, err := json.Marshal(r.body)
		if err != nil {
			return nil, fmt.Errorf("%w: encoding the request", ErrUnavailable)
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, c.base+r.path, payload)
	if err != nil {
		return nil, fmt.Errorf("%w: making the request", ErrUnavailable)
	}
	req.Header.Set("Authorization", "Bearer "+c.secret.Reveal())
	if r.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if id, ok := ctx.Value(requestIDKey{}).(string); ok && id != "" {
		req.Header.Set(requestHeader, id)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w: reading the answer: %w", ErrUnavailable, err)
	case len(data) > maxAnswer:
		return nil, fmt.Errorf("%w: the answer is too large", ErrUnavailable)
	case resp.StatusCode == http.StatusUnauthorized:
		return nil, fmt.Errorf("%w: it refused the shared secret", ErrUnavailable)
	case resp.StatusCode == r.want:
		return data, nil
	}
	var failed ErrorBody
	if json.Unmarshal(data, &failed) != nil || statuses[failed.Error.Code] != resp.StatusCode {
		return nil, fmt.Errorf("%w: status %d with an answer that is not the issuer's", ErrUnavailable, resp.StatusCode)
	}
	return nil, &failed.Error
}
