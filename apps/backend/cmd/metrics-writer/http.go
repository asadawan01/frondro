package main

import (
	"encoding/json"
	"net/http"

	"github.com/asadawan01/frondro/packages/metrics"
)

// readiness is what handler asks of the writer.
type readiness interface {
	Ready() (bool, map[string]string)
}

// handler serves /health/live, /health/ready and /metrics (spec §6.1). The readiness body carries
// check states only, never error text.
func handler(w readiness, reg *metrics.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(rw http.ResponseWriter, _ *http.Request) {
		writeJSON(rw, http.StatusOK, map[string]string{"status": "live"})
	})
	mux.HandleFunc("GET /health/ready", func(rw http.ResponseWriter, _ *http.Request) {
		ok, checks := w.Ready()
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
		writeJSON(rw, code, body)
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
