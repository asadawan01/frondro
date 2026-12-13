package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/demand"
	"github.com/asadawan01/frondro/packages/logging"
)

// POST /centrifugo/subscribe — the Centrifugo subscribe proxy hook, and MVP_DESIGN.md §2
// invariant 2's enforcement point: no browser subscribes to a channel this handler did not
// authorize. One path, in order (spec MVP-M3-B10 §6.4, L1-M1-B03 D6): shared-secret check, bounded
// body decode, non-empty user, channel parse, registry membership, authorization by kind, demand
// acquisition, expiring allow. Steps 4-7 all precede step 8, so every refusal happens before any
// NATS traffic exists, and a channel naming an unregistered host is refused before the authorizer
// or the demand manager is asked anything.
//
// The hook carries no token and no cookie and Centrifugo forwards no client header, so the caller
// is authenticated by a secret Centrifugo attaches server-side (D7) and the user is the `sub` of
// the connection token this backend minted, verified by Centrifugo against the shared HMAC secret
// and therefore trusted transitively (D8).

const (
	// HeaderProxySecret is the header channel.proxy.subscribe.http.static_headers sets. It is a
	// server-set header: no client can forge it, unlike a forwarded or emulated one (§7 G5).
	HeaderProxySecret = "X-Obs-Proxy-Secret" //nolint:gosec // G101: a header name, not a credential

	// defaultSubscriptionTTL is E, the subscription lifetime the allow reply carries. 15 s is the
	// measured value (docs/centrifugo-proxy-findings.md): at Centrifugo's product defaults it
	// yields sub_refresh every ~54 s, comfortably inside BACKEND_DEMAND_ENTRY_TTL's 120 s floor.
	// It is a constant plus the struct seam below rather than an env key, because the safe band is
	// derived from Centrifugo's own presence interval and this deployment configures neither (D11).
	defaultSubscriptionTTL = 15 * time.Second

	// maxProxyBodyBytes bounds the inbound hook body: the measured body is ~200 bytes (invariant 5).
	maxProxyBodyBytes = 4096

	// proxyReleaseTimeout bounds the compensating Release on a failed Acquire (D12).
	proxyReleaseTimeout = 2 * time.Second
)

// The one refusal Centrifugo shows a client. Every denial — unparseable channel, invalid id,
// empty user, authorization false — answers exactly this, and the reason is distinguished in the
// log line only, never on the wire (D10). 403 is inside Centrifugo's 400-1999 custom range.
const (
	proxyRefusedCode    uint32 = 403
	proxyRefusedMessage        = "forbidden"
)

// The outcome of one hook call, as logged (§6.7). outcomeExpired is the refresh's own refusal:
// the subscription ends rather than being told "no" (MVP-M3-B11 D3).
const (
	outcomeAllowed     = "allowed"
	outcomeRefused     = "refused"
	outcomeExpired     = "expired"
	outcomeUnavailable = "unavailable"
)

// The refusal reasons, logged instead of being told to the client. reasonRevoked is a refresh
// whose authorization no longer holds; reasonDemandLapsed marks the entry that expired under a
// live viewer and had to be re-acquired (MVP-M3-B11 D6).
const (
	reasonEmptyUser      = "empty_user"
	reasonInvalidChannel = "invalid_channel"
	reasonForbidden      = "forbidden"
	reasonRevoked        = "revoked"
	reasonDemandLapsed   = "demand_lapsed"
	// reasonUnregisteredHost is a well-formed channel whose host the registry does not hold
	// (L1-M1-B03 D6). Like the others it reaches the log line only, never the wire.
	reasonUnregisteredHost = "unregistered_host"
)

// Wiring faults, answered as transient at request time so a zero Deps still builds a handler
// (the realtime.go:98-100 convention), and the seam fault D15 forbids emitting as an allow.
var (
	errNoProxyAuthorizer = errors.New("api: no authorizer configured for the subscribe proxy")
	errNoDemandManager   = errors.New("api: no demand manager configured for the subscribe proxy")
	errNoProxyRegistry   = errors.New("api: no host registry configured for the subscribe proxy")
	errNonPositiveTTL    = errors.New("api: non-positive subscription ttl")
	// errDegenerateRefresh is the guard behind writeRefresh: a refresh result carrying neither
	// field marshals to {"result":{}}, which is the one body this endpoint may never emit (D11).
	errDegenerateRefresh = errors.New("api: refresh result carries neither expire_at nor expired")
)

// DemandManager is the consumer-side view of *demand.Manager, mirroring the AgentRequests seam
// (resources.go:21-25): api never holds the concrete manager. Release takes its own context
// because it runs on the refusal path, where the request context is often already dead (D12).
// Renew takes none at all: it refreshes an entry's TTL under a mutex and performs no I/O
// (demand.go:216-230; spec MVP-M3-B11 §6.1).
type DemandManager interface {
	Acquire(ctx context.Context, k demand.Key) error
	Renew(k demand.Key) error
	Release(ctx context.Context, k demand.Key)
}

// HostMembership is the consumer-side view of the host registry (L1-M1-B03 D3), mirroring
// DemandManager. *hosts.Registry satisfies it; L1-M3-B14's reload changes its answers, not this
// site. (false, nil) is "not registered"; an error is a registry failure, answered as transient
// and never as a refusal (D4).
type HostMembership interface {
	Registered(ctx context.Context, hostID string) (bool, error)
}

// subscribeRequest is the measured hook body (§6.1). Unknown fields are ignored on purpose: a
// later Centrifugo may add one, and rejecting it would break every subscribe. Only User and
// Channel drive behaviour; Client is logged to correlate with Centrifugo's own logs.
type subscribeRequest struct {
	Client    string `json:"client"`
	Transport string `json:"transport"`
	Protocol  string `json:"protocol"`
	Encoding  string `json:"encoding"`
	User      string `json:"user"`
	Channel   string `json:"channel"`
}

// proxyResult is the allow. ExpireAt carries no omitempty, deliberately: {"result":{}} makes the
// subscription non-expiring, which silently kills the sub_refresh heartbeat while everything
// still looks healthy from the outside (D15, §7 F-4/G1).
type proxyResult struct {
	ExpireAt int64 `json:"expire_at"`
}

type proxyError struct {
	Code    uint32 `json:"code"`
	Message string `json:"message"`
}

type proxyReply struct {
	Result *proxyResult `json:"result,omitempty"`
	Error  *proxyError  `json:"error,omitempty"`
}

// refreshResult is the sub_refresh reply, and exactly one of its fields is ever set: an allow
// carries expire_at, an ended subscription carries expired. Both tags carry omitempty — the
// opposite of proxyResult above, and deliberate (MVP-M3-B11 D11): the two bodies must go out
// byte-for-byte as the spike measured them, and without omitempty the expired reply would carry
// an expire_at:0 no spike ever observed. The safety omitempty costs is bought back by
// writeRefresh, which is the only place either body reaches the wire.
type refreshResult struct {
	ExpireAt int64 `json:"expire_at,omitempty"`
	Expired  bool  `json:"expired,omitempty"`
}

type refreshReply struct {
	Result *refreshResult `json:"result"`
}

// writeRefresh is that single writer. A result with neither field set marshals to exactly
// {"result":{}} — measured to make the subscription non-expiring, so no further refresh is ever
// requested and the heartbeat dies silently under a live viewer while everything still looks
// healthy (§7 R-5/G-a). It is unrepresentable on the wire: the caller gets an error here and
// answers transient instead, which keeps the subscription and retries.
func writeRefresh(w http.ResponseWriter, res refreshResult) error {
	if res.ExpireAt == 0 && !res.Expired {
		return errDegenerateRefresh
	}
	writeJSON(w, http.StatusOK, refreshReply{Result: &res})
	return nil
}

// centrifugoProxy serves the hook. ttl and now are seams: zero ttl is a fault, never a default,
// so no path can answer an allow that does not expire.
type centrifugoProxy struct {
	log        *slog.Logger
	authorizer authz.Authorizer
	demand     DemandManager
	hosts      HostMembership // nil → transient at request time (L1-M1-B03 D4)
	ttl        time.Duration
	now        func() time.Time
}

// proxySecret is the first thing on the route: it compares the static header with the configured
// secret in constant time and answers 401 with an empty body — before any body read, parse,
// authorization or demand call — when it is absent, empty or wrong. An unset backend secret
// authenticates nobody (D7). The secret is never logged; only whether a header arrived.
func proxySecret(log *slog.Logger, secret string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		presented := r.Header.Get(HeaderProxySecret)
		if secret == "" || subtle.ConstantTimeCompare([]byte(presented), []byte(secret)) != 1 {
			log.LogAttrs(r.Context(), slog.LevelWarn, "centrifugo proxy secret rejected",
				logging.RequestID(RequestIDFromContext(r.Context())),
				slog.Bool("header_present", presented != ""), slog.Bool("secret_configured", secret != ""))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// subscribe runs the ordered path of §6.4 on r.Context(): Centrifugo's own 6 s proxy timeout sits
// above the backend's 5 s NATS bound, so a slow agent produces a real answer rather than a
// timeout, and if Centrifugo does give up the cancelled context fails Acquire into D12's Release.
func (p *centrifugoProxy) subscribe(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req subscribeRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxProxyBodyBytes)).Decode(&req); err != nil {
		p.log.LogAttrs(ctx, slog.LevelWarn, "centrifugo subscribe body rejected",
			logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if req.User == "" {
		p.refuse(ctx, w, req, centrifugo.Channel{}, reasonEmptyUser, nil)
		return
	}
	channel, err := centrifugo.ParseChannel(req.Channel)
	if err != nil {
		p.refuse(ctx, w, req, centrifugo.Channel{}, reasonInvalidChannel, err)
		return
	}

	// Membership is a fact about the channel, not the user, so it is final before authz is asked:
	// an unregistered host is refused even while the authorizer is erroring (L1-M1-B03 D6).
	switch registered, err := p.registered(ctx, channel); {
	case err != nil:
		p.unavailable(ctx, w, req, channel, err)
		return
	case !registered:
		p.refuse(ctx, w, req, channel, reasonUnregisteredHost, nil)
		return
	}

	if p.authorizer == nil {
		p.unavailable(ctx, w, req, channel, errNoProxyAuthorizer)
		return
	}
	user := auth.User{Username: req.User}
	var allowed bool
	if channel.Kind == centrifugo.KindEvents {
		allowed, err = p.authorizer.CanViewHost(ctx, user, channel.HostID)
	} else {
		allowed, err = p.authorizer.CanViewContainer(ctx, user, channel.HostID, channel.ContainerID)
	}
	switch {
	case err != nil:
		p.unavailable(ctx, w, req, channel, err)
		return
	case !allowed:
		p.refuse(ctx, w, req, channel, reasonForbidden, nil)
		return
	}

	// events:<host_id> names no container and no agent stream, so it acquires no demand of any
	// kind and demand.StreamType stays closed at its two members (D13).
	var key demand.Key
	acquired := false
	if streamType, ok := streamTypeFor(channel.Kind); ok {
		if p.demand == nil {
			p.unavailable(ctx, w, req, channel, errNoDemandManager)
			return
		}
		key = demand.Key{HostID: channel.HostID, ContainerID: channel.ContainerID, StreamType: streamType}
		if err := p.demand.Acquire(ctx, key); err != nil {
			// Every Acquire error releases: a failed first Start* leaves a pending entry the
			// renewal loop would keep alive for a browser that never subscribed (D12; B09 H1).
			p.release(ctx, key)
			p.unavailable(ctx, w, req, channel, err)
			return
		}
		acquired = true
	}

	ttl := p.ttl
	if ttl <= 0 {
		// Refusing after acquiring is the one case that must hand the demand back (D12, D15).
		if acquired {
			p.release(ctx, key)
		}
		p.unavailable(ctx, w, req, channel, errNonPositiveTTL)
		return
	}
	now := p.now
	if now == nil {
		now = time.Now
	}
	expireAt := now().Add(ttl).Unix()
	writeJSON(w, http.StatusOK, proxyReply{Result: &proxyResult{ExpireAt: expireAt}})
	p.log.LogAttrs(ctx, slog.LevelInfo, "centrifugo subscribe allowed",
		append(p.attrs(ctx, req, channel), slog.String("outcome", outcomeAllowed),
			slog.Int64("expire_at", expireAt))...)
}

// POST /centrifugo/sub_refresh — the second hook, and the whole demand-down mechanism
// (MVP-M3-B11). Centrifugo calls it roughly every 54 s for as long as a browser holds a
// subscription whose subscribe reply carried an expire_at; when the browser vanishes the calls
// simply stop, the demand entry expires on its TTL, renewal stops, the agent lease expires, idle
// grace elapses and the Docker stream closes. No unsubscribe hook is relied upon.
//
// It runs the same ordered path as subscribe with one difference that matters: authorization is
// re-decided first, before any demand call, so a user revoked mid-session never renews (D5).
// Registry membership is decided before that, and an unregistered host's refresh calls no demand
// method at all — no Renew, no re-Acquire, no Release (L1-M1-B03 D6). Two wire shapes only (D3):
// this subscription must end → 200 {"result":{"expired":true}}; try again later → non-200 with an
// empty body, which keeps the subscription alive.
func (p *centrifugoProxy) subRefresh(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req subscribeRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxProxyBodyBytes)).Decode(&req); err != nil {
		p.log.LogAttrs(ctx, slog.LevelWarn, "centrifugo sub refresh body rejected",
			logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if req.User == "" {
		p.expire(ctx, w, req, centrifugo.Channel{}, reasonEmptyUser, nil)
		return
	}
	// The one untrusted string. Nothing builds a demand.Key before this returns, so both ids are
	// subject-safe by the time one exists (MVP_DESIGN.md §2 invariant 4).
	channel, err := centrifugo.ParseChannel(req.Channel)
	if err != nil {
		p.expire(ctx, w, req, centrifugo.Channel{}, reasonInvalidChannel, err)
		return
	}

	// Before authz and every demand call: after a restart demand is empty, so without this an
	// unregistered refresh would reach the ErrNoDemand branch and re-Acquire (L1-M1-B03 D6).
	switch registered, err := p.registered(ctx, channel); {
	case err != nil:
		p.refreshUnavailable(ctx, w, req, channel, err) // the subscription is kept (D4)
		return
	case !registered:
		p.expire(ctx, w, req, channel, reasonUnregisteredHost, nil)
		return
	}

	if p.authorizer == nil {
		p.refreshUnavailable(ctx, w, req, channel, errNoProxyAuthorizer)
		return
	}
	user := auth.User{Username: req.User}
	var allowed bool
	if channel.Kind == centrifugo.KindEvents {
		allowed, err = p.authorizer.CanViewHost(ctx, user, channel.HostID)
	} else {
		allowed, err = p.authorizer.CanViewContainer(ctx, user, channel.HostID, channel.ContainerID)
	}
	if err != nil {
		p.refreshUnavailable(ctx, w, req, channel, err)
		return
	}

	// events:<host_id> holds no demand, so it neither renews nor releases (B10 D13).
	streamType, holdsDemand := streamTypeFor(channel.Kind)
	key := demand.Key{HostID: channel.HostID, ContainerID: channel.ContainerID, StreamType: streamType}
	if holdsDemand && p.demand == nil {
		p.refreshUnavailable(ctx, w, req, channel, errNoDemandManager)
		return
	}

	if !allowed {
		// The one release on this path, and the only one (D2, §6.2). It is for the key this
		// channel names and nothing wider: a key-wide drop would tear down a co-viewer's Docker
		// stream. Centrifugo calls this hook only for a subscription whose subscribe acquired
		// exactly one reference, and the refusal ends that subscription, so no second refusal
		// exists to release it twice.
		if holdsDemand {
			p.release(ctx, key)
		}
		p.expire(ctx, w, req, channel, reasonRevoked, nil)
		return
	}

	lapsed := false
	if holdsDemand {
		switch err := p.demand.Renew(key); {
		case err == nil:
		case errors.Is(err, demand.ErrNoDemand):
			// The entry expired under a live viewer: a missed refresh or a stalled backend, which
			// D6 surfaces at warn. Re-acquiring is the self-healing branch — one inline Start*,
			// bounded by the NATS request timeout, which Centrifugo's 6 s proxy timeout sits above.
			if err := p.demand.Acquire(ctx, key); err != nil {
				p.release(ctx, key) // the compensating release for this handler's own Acquire (B10 D12)
				p.refreshUnavailable(ctx, w, req, channel, err)
				return
			}
			lapsed = true
		default:
			p.refreshUnavailable(ctx, w, req, channel, err)
			return
		}
	}

	ttl := p.ttl
	if ttl <= 0 {
		// Unlike subscribe, this path releases nothing even when it has just re-acquired: a
		// non-200 keeps the subscription, so the reference belongs to a viewer who is still
		// there, and handing it back would tear down a live stream (§6.2).
		p.refreshUnavailable(ctx, w, req, channel, errNonPositiveTTL)
		return
	}
	now := p.now
	if now == nil {
		now = time.Now
	}
	expireAt := now().Add(ttl).Unix()
	if err := writeRefresh(w, refreshResult{ExpireAt: expireAt}); err != nil {
		p.refreshUnavailable(ctx, w, req, channel, err)
		return
	}
	// An allowed refresh is a zero-information heartbeat at ~1,600 lines a day per subscription,
	// so it is debug; a lapse that had to re-acquire is what an operator wants to see (D6).
	level, attrs := slog.LevelDebug, append(p.attrs(ctx, req, channel),
		slog.String("outcome", outcomeAllowed), slog.Int64("expire_at", expireAt))
	if lapsed {
		level, attrs = slog.LevelWarn, append(attrs, slog.String("reason", reasonDemandLapsed))
	}
	p.log.LogAttrs(ctx, level, "centrifugo sub refresh allowed", attrs...)
}

// expire ends the subscription: HTTP 200 carrying {"result":{"expired":true}}, which Centrifugo
// turns into a 2501 unsubscribe push ~6 ms later while the connection stays open. The reason
// reaches the log line only, never the wire (D3, D10).
func (p *centrifugoProxy) expire(ctx context.Context, w http.ResponseWriter, req subscribeRequest,
	channel centrifugo.Channel, reason string, cause error,
) {
	if err := writeRefresh(w, refreshResult{Expired: true}); err != nil {
		p.refreshUnavailable(ctx, w, req, channel, err)
		return
	}
	attrs := append(p.attrs(ctx, req, channel), slog.String("outcome", outcomeExpired),
		slog.String("reason", reason))
	if cause != nil {
		attrs = append(attrs, slog.Any("error", cause))
	}
	p.log.LogAttrs(ctx, slog.LevelInfo, "centrifugo sub refresh expired", attrs...)
}

// refreshUnavailable is the transient answer: a non-200 with an empty body. Centrifugo keeps the
// subscription, substitutes its own expire_at and calls back — so a backend blip costs a viewer a
// delay, never their stream, and nothing here releases demand they still hold (D3, §6.2).
func (p *centrifugoProxy) refreshUnavailable(ctx context.Context, w http.ResponseWriter, req subscribeRequest,
	channel centrifugo.Channel, cause error,
) {
	w.WriteHeader(http.StatusServiceUnavailable)
	p.log.LogAttrs(ctx, slog.LevelError, "centrifugo sub refresh unavailable",
		append(p.attrs(ctx, req, channel), slog.String("outcome", outcomeUnavailable),
			slog.Any("error", cause))...)
}

// registered asks the host registry about the channel's parsed host (L1-M1-B03 D3). A missing
// registry is a wiring fault, answered as an error so both hooks turn it into their transient
// reply, never a refusal (D4).
func (p *centrifugoProxy) registered(ctx context.Context, channel centrifugo.Channel) (bool, error) {
	if p.hosts == nil {
		return false, errNoProxyRegistry
	}
	return p.hosts.Registered(ctx, channel.HostID)
}

// streamTypeFor maps a channel kind to the demand stream behind it. events: maps to nothing.
func streamTypeFor(kind centrifugo.ChannelKind) (demand.StreamType, bool) {
	switch kind {
	case centrifugo.KindLogs:
		return demand.StreamTypeLogs, true
	case centrifugo.KindStats:
		return demand.StreamTypeStats, true
	}
	return "", false
}

// release hands one acquired-or-pending reference back on a context that outlives a cancelled
// request — the refusal path is often reached because the request context died — bounded at 2 s.
// Release for an unknown key is a documented no-op, so it is safe on every error (D12).
func (p *centrifugoProxy) release(ctx context.Context, key demand.Key) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), proxyReleaseTimeout)
	defer cancel()
	p.demand.Release(rctx, key)
}

// refuse is the one denial: HTTP 200 carrying Centrifugo's error object. The reason reaches the
// log line only (D10).
func (p *centrifugoProxy) refuse(ctx context.Context, w http.ResponseWriter, req subscribeRequest,
	channel centrifugo.Channel, reason string, cause error,
) {
	writeJSON(w, http.StatusOK, proxyReply{Error: &proxyError{Code: proxyRefusedCode, Message: proxyRefusedMessage}})
	attrs := append(p.attrs(ctx, req, channel), slog.String("outcome", outcomeRefused),
		slog.String("reason", reason))
	if cause != nil {
		attrs = append(attrs, slog.Any("error", cause))
	}
	p.log.LogAttrs(ctx, slog.LevelInfo, "centrifugo subscribe refused", attrs...)
}

// unavailable is the transient answer: a non-200 with an empty body, which the SDK sees as a
// temporary error and retries — the right signal for "the agent is down" and the wrong one for
// "you may not view this" (D10).
func (p *centrifugoProxy) unavailable(ctx context.Context, w http.ResponseWriter, req subscribeRequest,
	channel centrifugo.Channel, cause error,
) {
	w.WriteHeader(http.StatusServiceUnavailable)
	p.log.LogAttrs(ctx, slog.LevelError, "centrifugo subscribe unavailable",
		append(p.attrs(ctx, req, channel), slog.String("outcome", outcomeUnavailable),
			slog.Any("error", cause))...)
}

// attrs are the fields every outcome line carries. The username is never one of them (B08's
// precedent); an unparsed channel is named by its truncated text instead of by ids it has none of.
func (p *centrifugoProxy) attrs(ctx context.Context, req subscribeRequest, channel centrifugo.Channel) []slog.Attr {
	attrs := []slog.Attr{
		logging.RequestID(RequestIDFromContext(ctx)),
		slog.String("centrifugo_client", req.Client),
	}
	if channel.Kind == 0 {
		return append(attrs, slog.String("channel", truncate(req.Channel, maxLoggedChannel)))
	}
	attrs = append(attrs, slog.String("channel_kind", channel.Kind.String()), logging.HostID(channel.HostID))
	if channel.ContainerID != "" {
		attrs = append(attrs, logging.ContainerID(channel.ContainerID))
	}
	if streamType, ok := streamTypeFor(channel.Kind); ok {
		attrs = append(attrs, slog.String("stream_type", string(streamType)))
	}
	return attrs
}

// maxLoggedChannel bounds how much of an unparseable channel name reaches a log line.
const maxLoggedChannel = 96

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
