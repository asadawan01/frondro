package api

import (
	"cmp"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/mcp"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// apiRoute is one authenticated /api/ route. pattern is a full ServeMux pattern, because apiMux
// receives the whole path (spec G5); its wildcards decide the authz guard.
type apiRoute struct {
	pattern string
	handler http.Handler
}

// protectedRoutes is the only place an /api/ route is declared (spec MVP-M1-B03 D1). A row's
// pattern decides its guard (scopeOf): {hostId}, {hostId} then {containerId}, or the admin subtree
// /api/v1/admin, which may carry one {…Id}, or hosts/{hostId}, or hosts/{hostId}/containers/{containerId}
// as data the handler validates (spec L1-M9-B28 D1; spec L2-M5-B12 D10); any other wildcard set makes NewHandler panic (spec
// L1-M7-B20 D6, D7). Every GET row is the read-only resource surface (spec MVP-M1-B04 §6.1, D9),
// including the one-shot log tail (spec MVP-M5-B14), the stats window (spec L1-M5-B15) and the four
// history rows, which read the log store and the archive state, never an agent (spec L1-M9-B26), and
// the two cross-container history rows, whose authorization is history.Service's per-host and
// per-record cut (spec L1-M9-W22 D6). The
// non-GET rows change backend-local state only and reach no agent: the realtime row mints a
// credential for the caller's own session (spec MVP-M2-B08 D1, D7), and the four admin rows
// manage the MCP token store (spec L1-M7-B22 D12), so invariant 3 is intact. The admin archive
// status row reads the store, the archive state, OBS_ARCHIVE's stream info and the heartbeats,
// never an agent (spec L1-M9-W21). The admin history-delete rows read the archive state and start
// or read the store's delete task, never an agent, so invariant 3 is intact (spec L1-M9-B28 D2,
// D3). The stats-history row reads the metric stores and the metrics state, never an agent, so an
// offline host's history is served (spec L2-M2-B05 §6.10); the admin metrics status row reads the
// stores, the metrics state, the writer's /metrics, OBS_METRICS' stream info and the heartbeats;
// and the admin history-delete rows now also reach the metric tiers and the metrics state (spec
// L2-M2-B05 §6.11, §6.12), so invariant 3 is intact. The users-count row reads the user store only,
// never an agent, so invariant 3 is intact (spec L2-M4-W17 D4). The eight admin host rows call the
// issuer service, which changes identities and the registry and never reaches an agent, so invariant
// 3 is intact (spec L2-M5-B12 §6.1). A nil collaborator fails at request time, never here.
func protectedRoutes(d Deps) []apiRoute {
	log := d.Logger
	if log == nil { // NewHandler calls this before newHandler defaults the logger (G4)
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	h := &resources{log: log, hosts: d.Hosts, requests: d.Requests, authorizer: d.Authorizer,
		status: d.HostStatus, records: d.AgentRecords, users: d.Users,
		centralVersion: cmp.Or(d.CentralVersion, unstampedVersion)} // spec L2-M4-W19 D3
	rt := &realtimeHandlers{log: log, tokens: d.RealtimeTokens}
	mt := &mcpTokenHandlers{log: log, tokens: d.MCPTokens, enabled: d.MCPEnabled}
	hh := &historyHandlers{log: log, hosts: d.Hosts, history: d.History}
	as := &archiveStatusHandlers{log: log, hosts: d.Hosts, agents: d.AgentRecords, src: d.ArchiveStatus, now: time.Now}
	hd := &historyDeleteHandlers{h: hh, deleter: d.HistoryDelete, metrics: d.MetricsHistory, metricsDelete: d.MetricsDelete}
	mh := &metricsHistoryHandlers{log: log, hosts: d.Hosts, reader: d.MetricsHistory, archive: d.History, now: time.Now}
	ms := &metricsStatusHandlers{log: log, hosts: d.Hosts, agents: d.AgentRecords, src: d.MetricsStatus, now: time.Now}
	ah := &adminHostHandlers{log: log, issuer: d.Issuer, central: d.Enrollment, agents: d.AgentRecords}
	return []apiRoute{
		{"GET /api/v1/me", http.HandlerFunc(h.me)},
		{"GET /api/v1/users/count", http.HandlerFunc(h.userCount)},
		{"GET /api/v1/hosts", http.HandlerFunc(h.listHosts)},
		{"GET /api/v1/hosts/{hostId}", http.HandlerFunc(h.getHost)},
		{"GET /api/v1/hosts/{hostId}/containers", http.HandlerFunc(h.listContainers)},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}", http.HandlerFunc(h.getContainer)},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/tail", http.HandlerFunc(h.tailLogs)},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/window", http.HandlerFunc(h.statsWindow)},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/history", http.HandlerFunc(mh.history)},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs", http.HandlerFunc(hh.page)},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/histogram", http.HandlerFunc(hh.histogram)},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/export", http.HandlerFunc(hh.export)},
		{"GET /api/v1/hosts/{hostId}/archived-containers", http.HandlerFunc(hh.archived)},
		{"GET /api/v1/logs/search", http.HandlerFunc(hh.search)},
		{"GET /api/v1/logs/histogram", http.HandlerFunc(hh.searchHistogram)},
		{"POST /api/v1/realtime/token", http.HandlerFunc(rt.issueToken)},
		{"GET /api/v1/admin/mcp-tokens", http.HandlerFunc(mt.list)},
		{"POST /api/v1/admin/mcp-tokens", http.HandlerFunc(mt.create)},
		{"PATCH /api/v1/admin/mcp-tokens/{tokenId}", http.HandlerFunc(mt.redate)},
		{"DELETE /api/v1/admin/mcp-tokens/{tokenId}", http.HandlerFunc(mt.remove)},
		{"GET /api/v1/admin/archive/status", http.HandlerFunc(as.status)},
		{"GET /api/v1/admin/metrics/status", http.HandlerFunc(ms.status)},
		{"DELETE /api/v1/admin/hosts/{hostId}/containers/{containerId}/logs", http.HandlerFunc(hd.remove)},
		{"GET /api/v1/admin/hosts/{hostId}/containers/{containerId}/logs", http.HandlerFunc(hd.status)},
		{"GET /api/v1/admin/hosts", http.HandlerFunc(ah.list)},
		{"POST /api/v1/admin/hosts", http.HandlerFunc(ah.create)},
		{"PATCH /api/v1/admin/hosts/{hostId}", http.HandlerFunc(ah.edit)},
		{"DELETE /api/v1/admin/hosts/{hostId}", http.HandlerFunc(ah.remove)},
		{"POST /api/v1/admin/hosts/{hostId}/token", http.HandlerFunc(ah.newToken)},
		{"DELETE /api/v1/admin/hosts/{hostId}/token", http.HandlerFunc(ah.cancelToken)},
		{"POST /api/v1/admin/hosts/{hostId}/cancel", http.HandlerFunc(ah.cancel)},
		{"POST /api/v1/admin/hosts/{hostId}/finish", http.HandlerFunc(ah.finish)},
	}
}

type routeScope int

const (
	scopeNone routeScope = iota
	scopeHost
	scopeContainer
	scopeAdmin // every path equal to or under adminPrefix (spec L1-M7-B20 D6)
)

// adminPrefix is the admin subtree, matched segment-exactly: the path itself or anything under
// adminPrefix+"/" (spec L1-M7-B20 D6). L1 🔶21: only the admin role reaches it.
const adminPrefix = "/api/v1/admin"

// adminWildcard is the one wildcard an admin pattern may carry; {hostId} and {containerId} are
// excluded explicitly, so the admin scope never overlaps the view scopes (spec L1-M7-B20 D7). The two
// exceptions are the exact shapes of adminContainer and adminHost, whose guard is still adminGuard alone
// (spec L1-M9-B28 D1; spec L2-M5-B12 D10).
var adminWildcard = regexp.MustCompile(`^\{[a-z][A-Za-z0-9]*Id\}$`)

// scopeOf derives a route's authz scope from its path: the admin subtree, else its wildcards
// (none, {hostId}, or {hostId} then {containerId}). A path outside /api/, or any other wildcard
// set, is an error. So is a path with a % or a wildcard among its first three segments: ServeMux
// unescapes pattern literals and lets wildcards and short subtrees match any segment, so either
// could serve an admin URL from a pattern not spelled under adminPrefix (spec L1-M7-B20 D9, §7).
// scopeOf therefore never returns scopeNone for a pattern that can match an admin URL.
func scopeOf(pattern string) (routeScope, error) {
	path := pattern
	if _, rest, ok := strings.Cut(pattern, " "); ok {
		path = strings.TrimLeft(rest, " \t")
	}
	if !strings.HasPrefix(path, "/api/") {
		return scopeNone, fmt.Errorf("path %q is not under /api/", path)
	}
	if strings.Contains(path, "%") {
		return scopeNone, fmt.Errorf("path %q contains %%: an escaped literal can hide an admin path", path)
	}
	segments := strings.Split(path[1:], "/")
	if len(segments) < 3 || !literal(segments[0]) || !literal(segments[1]) || !literal(segments[2]) {
		return scopeNone, fmt.Errorf("path %q: want three literal segments first, /api/<version>/<resource>", path)
	}
	var wildcards []string
	for _, segment := range segments {
		if strings.ContainsAny(segment, "{}") {
			wildcards = append(wildcards, segment)
		}
	}
	if path == adminPrefix || strings.HasPrefix(path, adminPrefix+"/") {
		if len(wildcards) == 0 || (len(wildcards) == 1 && adminWildcard.MatchString(wildcards[0]) &&
			wildcards[0] != "{hostId}" && wildcards[0] != "{containerId}") || adminContainer(segments, wildcards) || adminHost(segments, wildcards) {
			return scopeAdmin, nil
		}
		return scopeNone, fmt.Errorf("wildcards %q under %s/: want none, one {…Id} other than {hostId} and {containerId}, hosts/{hostId} with at most one literal segment after it, or hosts/{hostId}/containers/{containerId}", wildcards, adminPrefix)
	}
	switch strings.Join(wildcards, "/") {
	case "":
		return scopeNone, nil
	case "{hostId}":
		return scopeHost, nil
	case "{hostId}/{containerId}":
		return scopeContainer, nil
	}
	return scopeNone, fmt.Errorf("wildcards %q: want none, {hostId}, or {hostId} then {containerId}", wildcards)
}

// adminContainer is the one admin shape that names a container (spec L1-M9-B28 D1): the view
// routes' hosts/{hostId}/containers/{containerId} directly under adminPrefix, as data the handler
// validates. The guard is still adminGuard alone.
func adminContainer(segments, wildcards []string) bool {
	return len(segments) >= 7 && segments[3] == "hosts" && segments[4] == "{hostId}" &&
		segments[5] == "containers" && segments[6] == "{containerId}" &&
		slices.Equal(wildcards, []string{"{hostId}", "{containerId}"})
}

// adminHost is the one admin shape that names a host (spec L2-M5-B12 D10): hosts/{hostId} directly under
// adminPrefix, alone or with exactly one literal segment after it, and no other wildcard. The handler
// validates the id; the guard is still adminGuard alone.
func adminHost(segments, wildcards []string) bool {
	return (len(segments) == 5 || len(segments) == 6 && literal(segments[5])) &&
		segments[3] == "hosts" && segments[4] == "{hostId}" && len(wildcards) == 1
}

// literal reports whether a path segment is a non-empty literal.
func literal(segment string) bool { return segment != "" && !strings.ContainsAny(segment, "{}") }

// guard runs in front of every scoped row, after the session (401). An admin row gets adminGuard.
// A host or container row runs, in order (spec MVP-M1-B03 D13): hostId validation (400),
// containerId validation (400), then authz — an error is 500 and logged, false is 403, true runs
// next. A nil authorizer denies.
func guard(log *slog.Logger, authorizer authz.Authorizer, scope routeScope, next http.Handler) http.Handler {
	switch scope {
	case scopeNone:
		return next
	case scopeAdmin:
		return adminGuard(log, authorizer, next)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hostID, containerID := r.PathValue("hostId"), ""
		if subjects.ValidateHostID(hostID) != nil {
			writeError(w, http.StatusBadRequest, codeInvalidHostID)
			return
		}
		if scope == scopeContainer {
			containerID = r.PathValue("containerId")
			if subjects.ValidateContainerID(containerID) != nil {
				writeError(w, http.StatusBadRequest, codeInvalidContainerID)
				return
			}
		}
		if authorizer == nil {
			writeError(w, http.StatusForbidden, codeForbidden)
			return
		}

		ctx := r.Context()
		user, _ := auth.UserFromContext(ctx)
		var allowed bool
		var err error
		if scope == scopeHost {
			allowed, err = authorizer.CanViewHost(ctx, user, hostID)
		} else {
			allowed, err = authorizer.CanViewContainer(ctx, user, hostID, containerID)
		}
		switch {
		case err != nil:
			attrs := []slog.Attr{logging.RequestID(RequestIDFromContext(ctx)), logging.HostID(hostID)}
			if scope == scopeContainer {
				attrs = append(attrs, logging.ContainerID(containerID))
			}
			log.LogAttrs(ctx, slog.LevelError, "authorization check failed", append(attrs, slog.Any("error", err))...)
			writeError(w, http.StatusInternalServerError, codeInternal)
		case !allowed:
			writeError(w, http.StatusForbidden, codeForbidden)
		default:
			next.ServeHTTP(w, r)
		}
	})
}

// adminGuard runs in front of every admin row (spec L1-M7-B20 D8, D10): a nil authorizer denies,
// then exactly one CanAdminister call with the session user — an error is 500 and logged with the
// request id only (no username, design §6.6), false is 403, true runs next. It reads no path
// value: the handler owns its id's format and its 404.
func adminGuard(log *slog.Logger, authorizer authz.Authorizer, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if authorizer == nil {
			writeError(w, http.StatusForbidden, codeForbidden)
			return
		}
		ctx := r.Context()
		user, _ := auth.UserFromContext(ctx)
		allowed, err := authorizer.CanAdminister(ctx, user)
		switch {
		case err != nil:
			log.LogAttrs(ctx, slog.LevelError, "authorization check failed",
				logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
			writeError(w, http.StatusInternalServerError, codeInternal)
		case !allowed:
			writeError(w, http.StatusForbidden, codeForbidden)
		default:
			next.ServeHTTP(w, r)
		}
	})
}

// NewHandler returns the root mux wrapped in request logging (Go 1.22 method patterns; GET also
// answers HEAD). Health, metrics, login and logout are open; everything else under /api/ runs
// behind the session (spec MVP-M1-B03 §6.1).
func NewHandler(d Deps) http.Handler { return newHandler(d, protectedRoutes(d)) }

// newHandler panics when a row's pattern derives no scope, so no route can escape the guard and no
// pattern that can match an admin URL is registered without the admin check (spec L1-M7-B20 D9).
func newHandler(d Deps, routes []apiRoute) http.Handler {
	log := d.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	timeout := d.ReadyTimeout
	if timeout <= 0 {
		timeout = DefaultReadyTimeout
	}

	apiMux := http.NewServeMux()
	for _, rt := range routes {
		scope, err := scopeOf(rt.pattern)
		if err != nil {
			panic(fmt.Sprintf("api: route %q: %v", rt.pattern, err))
		}
		apiMux.Handle(rt.pattern, guard(log, d.Authorizer, scope, rt.handler))
	}

	h := &health{log: log, natsConnected: d.NATSConnected, jetStream: d.JetStream, centrifugo: d.Centrifugo, timeout: timeout}
	a := &authHandlers{log: log, provider: d.Auth, sessions: d.Sessions}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", h.live)
	mux.HandleFunc("GET /health/ready", h.ready)
	mux.Handle("GET /metrics", d.Metrics)
	mux.HandleFunc("POST /api/v1/auth/login", a.login)
	mux.HandleFunc("POST /api/v1/auth/logout", a.logout)
	// The two Centrifugo proxy hooks sit on the root mux, deliberately not under /api/:
	// Centrifugo holds no obs_session cookie and must never be given one, so withSession would
	// 401 every call. Their caller is authenticated by the shared secret proxySecret compares
	// before anything else runs, and neither is in protectedRoutes by construction (spec
	// MVP-M3-B10 D6, D7). The method in the pattern is what answers 405 to a non-POST.
	// subscribe is demand up; sub_refresh is the heartbeat that keeps it up and the only thing
	// that takes it down again (spec MVP-M3-B11 §6.1). One proxy serves both.
	// The registry is joined nil-safely: a nil *hosts.Registry stored in the interface would be a
	// non-nil HostMembership that panics on its first call (spec L1-M1-B03 §7 gotcha 1).
	var members HostMembership
	if d.Hosts != nil {
		members = d.Hosts
	}
	p := &centrifugoProxy{log: log, authorizer: d.Authorizer, demand: d.Demand, hosts: members, ttl: defaultSubscriptionTTL}
	mux.Handle("POST /centrifugo/subscribe", proxySecret(log, d.CentrifugoProxySecret, http.HandlerFunc(p.subscribe)))
	mux.Handle("POST /centrifugo/sub_refresh", proxySecret(log, d.CentrifugoProxySecret, http.HandlerFunc(p.subRefresh)))
	// The read-only MCP endpoint (L1 🔶20) sits on the root mux, outside /api/, because its
	// credential is an MCP bearer token and never the obs_session cookie: RequireBearer
	// authenticates it, and it is not a protectedRoutes row. Disabled, it is not registered at
	// all, so every method gets ServeMux's own 404; enabled, the method in the pattern answers
	// 405 to a non-POST before authentication (spec L1-M6-B18 §6.1, D11, D17). The tools read
	// the same registry, gated requests, authorizer and status as the REST routes.
	if d.MCPEnabled {
		var reg mcp.HostRegistry // nil-safe, as members above
		if d.Hosts != nil {
			reg = d.Hosts
		}
		mux.Handle("POST /mcp", mcp.RequireBearer(log, d.MCPTokens, d.Auth, RequestIDFromContext, nil, mcp.NewHandler(mcp.Config{
			Logger: log, Hosts: reg, Requests: d.Requests, Authorizer: d.Authorizer,
			Status: d.HostStatus, Records: d.AgentRecords, RequestID: RequestIDFromContext,
			CallBudget: WriteTimeout - 5*time.Second, History: d.History, MetricsHistory: d.MetricsHistory,
		})))
	}
	mux.Handle("/api/", withSession(log, d.Sessions, d.Auth, apiMux))
	return withRequestLogging(log, mux)
}
