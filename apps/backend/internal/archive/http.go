package archive

import (
	"encoding/json"
	"net/http"

	"github.com/asadawan01/frondro/packages/metrics"
)

// Handler serves /health/live, /health/ready and /metrics (spec §6.12). The readiness body
// carries check states only, never error text.
func Handler(a *Archiver, reg *metrics.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "live"})
	})
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, _ *http.Request) {
		ok, checks := a.Ready()
		body := struct {
			Status string            `json:"status"`
			Checks map[string]string `json:"checks"`
		}{Status: "ready", Checks: checks}
		code := http.StatusOK
		switch {
		case ok:
		case checks["consumer"] == checkStarting:
			body.Status, code = checkStarting, http.StatusServiceUnavailable
		default:
			body.Status, code = "not_ready", http.StatusServiceUnavailable
		}
		writeJSON(w, code, body)
	})
	mux.Handle("GET /metrics", reg.Handler())
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
