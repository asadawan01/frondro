package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/packages/logging"
)

const maxBody = 16 << 10

// livePath is the only thing that answers without the shared secret.
const livePath = "/health/live"

var requestID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// answer is what a route returns: a status, and a body unless it is nil.
type answer struct {
	status int
	body   any
}

// route is one entry of the table every authorized request goes through.
type route struct {
	method, path string
	op           string // the operation's name in the log line
	quiet        bool   // it changes nothing: logged only when it fails
	serve        func(ctx context.Context, r *http.Request, about func(hostID string)) (answer, error)
}

// routes is the whole interface (§6.6).
func (s *Service) routes() []route {
	id := func(r *http.Request, about func(string)) string {
		hostID := r.PathValue("id")
		if checkID(hostID) == nil {
			about(hostID)
		}
		return hostID
	}
	return []route{
		{http.MethodGet, "/v1/hosts", "list", true, func(ctx context.Context, _ *http.Request, _ func(string)) (answer, error) {
			out, err := s.List(ctx)
			return answer{http.StatusOK, out}, err
		}},
		{http.MethodPost, "/v1/hosts", "create", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			var in issuer.NewHost
			if err := decode(r, &in); err != nil {
				return answer{}, err
			}
			if checkID(in.HostID) == nil {
				about(in.HostID)
			}
			out, err := s.Create(ctx, in)
			return answer{http.StatusCreated, issued{out.Host, out.Token.Reveal(), out.ExpiresAt, out.Kind}}, err
		}},
		{http.MethodPatch, "/v1/hosts/{id}", "edit", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			var in struct {
				Name        *string `json:"name"`
				Description *string `json:"description"`
			}
			hostID := id(r, about)
			if err := decode(r, &in); err != nil {
				return answer{}, err
			}
			if in.Name == nil || in.Description == nil {
				return answer{}, refuse(issuer.CodeInvalidRequest, "name and description are both required")
			}
			out, err := s.Edit(ctx, hostID, *in.Name, *in.Description)
			return answer{http.StatusOK, map[string]issuer.Host{"host": out}}, err
		}},
		{http.MethodPost, "/v1/hosts/{id}/token", "new_token", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			var in struct {
				Restart bool `json:"restart_rotation"`
			}
			hostID := id(r, about)
			if err := decode(r, &in); err != nil {
				return answer{}, err
			}
			out, err := s.IssueToken(ctx, hostID, in.Restart)
			return answer{http.StatusCreated, issued{nil, out.Token.Reveal(), out.ExpiresAt, out.Kind}}, err
		}},
		{http.MethodDelete, "/v1/hosts/{id}/token", "cancel_token", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			return answer{status: http.StatusNoContent}, s.CancelToken(ctx, id(r, about))
		}},
		{http.MethodPost, "/v1/hosts/{id}/cancel", "cancel", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			return answer{status: http.StatusNoContent}, s.Cancel(ctx, id(r, about))
		}},
		{http.MethodPost, "/v1/hosts/{id}/finish", "finish", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			out, err := s.Finish(ctx, id(r, about))
			return answer{http.StatusOK, out}, err
		}},
		{http.MethodDelete, "/v1/hosts/{id}", "remove", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			out, err := s.Remove(ctx, id(r, about))
			return answer{http.StatusOK, out}, err
		}},
		{http.MethodPost, "/v1/redeem", "redeem", false, func(ctx context.Context, r *http.Request, about func(string)) (answer, error) {
			var in struct {
				Token     string `json:"token"`
				PublicKey string `json:"public_key"`
			}
			if err := decode(r, &in); err != nil {
				return answer{}, err
			}
			out, err := s.Redeem(ctx, in.Token, in.PublicKey, about)
			return answer{http.StatusOK, out}, err
		}},
	}
}

// issued is issuer.Issued with the token in clear: the one place that writes it.
type issued struct {
	Host      *issuer.Host `json:"host,omitempty"`
	Token     string       `json:"token"`
	ExpiresAt time.Time    `json:"expires_at"`
	Kind      issuer.Kind  `json:"kind,omitempty"`
}

// Handler serves liveness to anybody and every route to the holder of the shared secret.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, rt := range s.routes() {
		mux.HandleFunc(rt.method+" "+rt.path, s.serve(rt))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == livePath:
			writeJSON(w, answer{http.StatusOK, map[string]string{"status": "ok"}})
		case !s.authorized(r): // around the whole table, before anything of the request is read or logged
			w.WriteHeader(http.StatusUnauthorized)
		default:
			mux.ServeHTTP(w, r)
		}
	})
}

// authorized compares the bearer secret in constant time, whatever its length.
func (s *Service) authorized(r *http.Request) bool {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return false
	}
	given, ok := strings.CutPrefix(values[0], "Bearer ")
	got, want := sha256.Sum256([]byte(given)), sha256.Sum256([]byte(s.cfg.Secret.Reveal()))
	return subtle.ConstantTimeCompare(got[:], want[:]) == 1 && ok && s.cfg.Secret.Reveal() != ""
}

// serve runs one route and writes its one log line, which holds no value of the request but the host id.
func (s *Service) serve(rt route) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := r.Header.Get("X-Request-ID")
		if !requestID.MatchString(reqID) {
			reqID = newRequestID()
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		hostID := ""
		out, err := rt.serve(r.Context(), r, func(id string) { hostID = id })

		outcome, level, attrs := "ok", slog.LevelInfo, []slog.Attr(nil)
		if err != nil {
			f := failureOf(err, false)
			outcome, attrs = string(f.answer.Code), f.attrs
			out = answer{f.answer.Code.Status(), issuer.ErrorBody{Error: f.answer}}
			if out.status >= http.StatusInternalServerError {
				level = slog.LevelWarn
			}
		}
		if err != nil || !rt.quiet {
			line := []slog.Attr{slog.String("op", rt.op)}
			if hostID != "" {
				line = append(line, logging.HostID(hostID))
			}
			line = append(line, slog.String("outcome", outcome), logging.RequestID(reqID), slog.Int64("duration_ms", time.Since(start).Milliseconds()))
			s.cfg.Log.LogAttrs(r.Context(), level, "host operation", append(line, attrs...)...)
		}
		writeJSON(w, out)
	}
}

func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // never fails: it stops the process instead
	return hex.EncodeToString(b[:])
}

// decode reads a request's one JSON object strictly. Its error names a field at most, never a value.
func decode(r *http.Request, into any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(into)
	if err == nil {
		if err = dec.Decode(&struct{}{}); errors.Is(err, io.EOF) {
			return nil
		}
		err = errors.New("more than one value")
	}
	var tooLarge *http.MaxBytesError
	var wrongType *json.UnmarshalTypeError
	switch {
	case errors.As(err, &tooLarge):
		return refuse(issuer.CodeInvalidRequest, "the request is larger than %d bytes", maxBody)
	case errors.As(err, &wrongType) && wrongType.Field != "":
		return refuse(issuer.CodeInvalidRequest, "%s: the wrong type", wrongType.Field)
	}
	return refuse(issuer.CodeInvalidRequest, "the body is not the expected JSON object")
}

func writeJSON(w http.ResponseWriter, a answer) {
	if a.body == nil {
		w.WriteHeader(a.status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(a.status)
	_ = json.NewEncoder(w).Encode(a.body)
}
