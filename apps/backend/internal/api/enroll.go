package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// enroll.go serves the enrollment listener (L2_SCOPE.md §3.1.5; spec L2-M5-B12 §6.3): the one surface of the
// backend that an unauthenticated peer on the network can reach. It has its own exact-path table: the enroll
// route below, and the three downloads of install.go. No route of NewHandler is reachable here, and these are
// reachable nowhere else.
//
// POST /api/v1/agents/enroll exchanges a one-time token and a public key for the host's identity. Statuses —
// the documentation of record. First match wins. Every body from row 2 on says whether the token still works,
// and Retry-After is there exactly when trying again can help.
//
//	                                                   answer                       tokenUnused  Retry-After
//	 1 another path / another method on a path         404 not_found / 405          —            —
//	 2 the address is over its rate                    429 rate_limited             true         3
//	 3 not application/json / a bad body               415 / 400 bad_request        true         —
//	 4 remote hosts cannot reach central               409 central_not_set_up       true         —
//	 5 a bad token, whatever is wrong with it          403 token_refused            false        —
//	 6 too many redemptions at once                    503 busy                     true         5
//	 7 the issuer refuses the public key               400 invalid_public_key       true         —
//	 8 the key was used before                         409 key_in_use               true         —
//	 9 the issuer is busy / was never reached          503 busy, issuer_unavailable true         5
//	10 anything else                                   503 outcome_unknown          false        —
//
// Row 5 is one body, byte for byte. Rows 4 to 10 and a success write the one `host management` line. No
// answer holds a text of the issuer's, and no line a token, a key or a JWT.

// enrollPath is the route that spends a token.
const enrollPath = "/api/v1/agents/enroll"

// maxRedemptions is how many redemptions run at once, for all peers together: it leaves the issuer's queue
// room for the page's own calls (D12).
const maxRedemptions = 4

// Retry-After values in seconds.
const (
	noRetry       = 0
	retryRate     = 3
	retryWorkload = 5
)

// EnrollDeps are the enrollment listener's collaborators; Issuer and Enrollment are required. InstallDir holds
// the files of install.go; empty, the listener has none to offer.
type EnrollDeps struct {
	Logger     *slog.Logger
	Issuer     *issuer.Client
	Enrollment *enrollment.Central
	InstallDir string
}

// NewEnrollHandler serves the enrollment listener: the enroll route, the three downloads, and 404 for every
// other path.
func NewEnrollHandler(d EnrollDeps) http.Handler { return newEnroller(d).listener() }

// enrollRoute is one entry of the listener's table. path is compared byte for byte, so no path is cleaned,
// redirected or matched by prefix (D5).
type enrollRoute struct {
	method, path string
	serve        func(w *enrollResponse, r *http.Request)
}

// enrollResponse records the status, and whether the handler wrote the request's action line.
type enrollResponse struct {
	statusRecorder
	acted bool
}

// enrollListener routes and wraps every request of the listener. It never logs a path, a query, a header or a
// method: a token sent in the wrong place would be in it (D19).
type enrollListener struct {
	log    *slog.Logger
	routes []enrollRoute
}

func (l *enrollListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := newRequestID()
	w.Header().Set(HeaderRequestID, id)
	w.Header().Set("Cache-Control", "no-store")
	ctx := context.WithValue(r.Context(), requestIDKey{}, id)
	rec := &enrollResponse{statusRecorder: statusRecorder{ResponseWriter: w, status: http.StatusOK}}
	l.route(rec, r.WithContext(ctx))
	if !rec.acted {
		l.log.LogAttrs(ctx, slog.LevelDebug, "enrollment request", logging.RequestID(id), slog.Int("status", rec.status))
	}
}

func (l *enrollListener) route(w *enrollResponse, r *http.Request) {
	known := false
	for _, route := range l.routes {
		if r.URL.Path != route.path {
			continue
		}
		if r.Method == route.method {
			route.serve(w, r)
			return
		}
		known = true
		w.Header().Add("Allow", route.method)
	}
	if known {
		writeError(w, http.StatusMethodNotAllowed, codeMethodNotAllowed)
		return
	}
	writeError(w, http.StatusNotFound, codeNotFound)
}

// enroller serves the enroll route, and holds the downloads beside it.
type enroller struct {
	files   *installFiles
	log     *slog.Logger
	issuer  *issuer.Client
	central *enrollment.Central
	rate    *addressLimiter
	places  chan struct{} // one for each redemption that may run now
}

func newEnroller(d EnrollDeps) *enroller {
	log := d.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &enroller{files: newInstallFiles(log, d), log: log, issuer: d.Issuer, central: d.Enrollment, rate: newAddressLimiter(), places: make(chan struct{}, maxRedemptions)}
}

func (e *enroller) listener() *enrollListener {
	return &enrollListener{log: e.log, routes: append([]enrollRoute{{http.MethodPost, enrollPath, e.enroll}}, e.files.routes()...)}
}

type enrollErrorBody struct {
	Version     int    `json:"version"`
	Error       string `json:"error"`
	TokenUnused bool   `json:"tokenUnused"`
}

type enrolledBody struct {
	Version  int            `json:"version"`
	HostID   string         `json:"hostId"`
	Kind     issuer.Kind    `json:"kind"`
	JWT      string         `json:"jwt"` //nolint:gosec // G117: the reply that delivers the identity; the host keeps its seed
	CACert   string         `json:"caCrt"`
	Settings enrollSettings `json:"settings"`
}

// enrollSettings are the values of the host's agent.env that central decides, as named values: a wrong answer
// cannot add a line (D3).
type enrollSettings struct {
	NATSURL                string `json:"natsUrl"`
	NATSTLSServerName      string `json:"natsTlsServerName"`
	AgentHeartbeatInterval string `json:"agentHeartbeatInterval"`
	LogLevel               string `json:"logLevel"`
}

func writeEnrollError(w http.ResponseWriter, status int, code string, tokenUnused bool, retryAfter int) {
	if retryAfter != noRetry {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	}
	writeJSON(w, status, enrollErrorBody{Version: ResponseVersion, Error: code, TokenUnused: tokenUnused})
}

func (e *enroller) enroll(w *enrollResponse, r *http.Request) {
	peer := peerAddress(r.RemoteAddr)
	if !e.rate.allow(peer) { // before the body is read
		writeEnrollError(w, http.StatusTooManyRequests, codeRateLimited, true, retryRate)
		return
	}
	var req struct {
		Token     *string `json:"token"`
		PublicKey *string `json:"publicKey"`
	}
	status, code := readJSONBody(w, r, MaxHostBodyBytes, &req)
	if code == "" && (req.Token == nil || req.PublicKey == nil) {
		status, code = http.StatusBadRequest, codeBadRequest
	}
	if code != "" {
		writeEnrollError(w, status, code, true, noRetry)
		return
	}

	w.acted = true // every way on from here writes the action line
	a := &hostAction{ctx: r.Context(), log: e.log, op: opRedeem, by: slog.String(keyRemoteAddr, peer.String())}
	refuse := func(status int, code string, tokenUnused bool, retryAfter int) {
		a.write(hostOutcomeRefused, code, false, nil)
		writeEnrollError(w, status, code, tokenUnused, retryAfter)
	}
	if e.central.Problem != "" {
		refuse(http.StatusConflict, codeCentralNotSetUp, true, noRetry)
		return
	}
	refuseToken := func() { refuse(http.StatusForbidden, codeTokenRefused, false, noRetry) }
	token, err := issuer.ParseToken(*req.Token)
	if err != nil {
		refuseToken()
		return
	}
	select {
	case e.places <- struct{}{}:
		defer func() { <-e.places }()
	default:
		refuse(http.StatusServiceUnavailable, codeBusy, true, retryWorkload)
		return
	}

	out, err := e.redeem(r.Context(), token, *req.PublicKey)
	if err == nil {
		a.hostID, a.kind = out.HostID, out.Kind
		a.ok()
		s := e.central.Settings
		writeJSON(w, http.StatusOK, enrolledBody{Version: ResponseVersion, HostID: out.HostID, Kind: out.Kind, JWT: out.JWT, CACert: e.central.CACert,
			Settings: enrollSettings{NATSURL: s.NATSURL, NATSTLSServerName: s.NATSTLSServerName, AgentHeartbeatInterval: s.AgentHeartbeatInterval, LogLevel: s.LogLevel}})
		return
	}
	var answered *issuer.Error
	if errors.As(err, &answered) {
		switch answered.Code {
		case issuer.CodeTokenRefused:
			refuseToken()
			return
		case issuer.CodeInvalidRequest: // the token's form was checked above, so it is the key's
			refuse(http.StatusBadRequest, codeInvalidPublicKey, true, noRetry)
			return
		case issuer.CodeKeyInUse:
			refuse(http.StatusConflict, codeKeyInUse, true, noRetry)
			return
		case issuer.CodeBusy:
			refuse(http.StatusServiceUnavailable, codeBusy, true, retryWorkload)
			return
		}
		err = fmt.Errorf("issuer: %s", answered.Code) // its message stays out of the line
	} else if neverSent(err) {
		a.write(hostOutcomeFailed, codeIssuerUnavailable, false, err)
		writeEnrollError(w, http.StatusServiceUnavailable, codeIssuerUnavailable, true, retryWorkload)
		return
	}
	// The token may be used up: a failure after it was consumed looks like any other (row 10).
	a.write(hostOutcomeUnknown, codeOutcomeUnknown, false, err)
	writeEnrollError(w, http.StatusServiceUnavailable, codeOutcomeUnknown, false, noRetry)
}

// redeem outlives the peer, bounded by the client's own 20 s: an exchange that was sent is not abandoned.
func (e *enroller) redeem(ctx context.Context, token issuer.Token, publicKey string) (issuer.Redeemed, error) {
	ctx = issuer.WithRequestID(context.WithoutCancel(ctx), RequestIDFromContext(ctx))
	out, err := e.issuer.Redeem(ctx, token.Reveal(), publicKey)
	if err == nil && (subjects.ValidateHostID(out.HostID) != nil || out.JWT == "") {
		err = errIncompleteAnswer
	}
	return out, err
}
