package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// Readiness check states (spec MVP-M1-B01 §6.3).
const (
	checkOK      = "ok"
	checkFail    = "fail"
	checkSkipped = "skipped"
)

var errNATSDisconnected = errors.New("nats: not connected")

type readyChecks struct {
	Config     string `json:"config"`
	NATS       string `json:"nats"`
	JetStream  string `json:"jetstream"`
	Centrifugo string `json:"centrifugo"`
}

type health struct {
	log                   *slog.Logger
	natsConnected         func() bool
	jetStream, centrifugo func(context.Context) error
	timeout               time.Duration
}

func (h *health) live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "live"})
}

// ready reports each dependency truthfully (spec D17). config is always ok because the handler
// exists only after config.Load. JetStream is skipped while NATS is down; JetStream and
// Centrifugo run concurrently under one deadline derived from the request, and the handler
// owns both goroutines. The body carries check states only, never error text (invariant 2).
func (h *health) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()

	checks := readyChecks{Config: checkOK, NATS: checkOK, JetStream: checkSkipped}
	var jsErr, cfErr error
	var wg sync.WaitGroup
	natsUp := h.natsConnected()
	if natsUp {
		wg.Add(1)
		go func() {
			defer wg.Done()
			jsErr = h.jetStream(ctx)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		cfErr = h.centrifugo(ctx)
	}()
	wg.Wait()

	ready := true
	record := func(check string, err error, state *string) {
		if err == nil {
			*state = checkOK
			return
		}
		*state, ready = checkFail, false
		h.log.WarnContext(ctx, "readiness check failed", slog.String("check", check), slog.Any("error", err))
	}
	if natsUp {
		record("jetstream", jsErr, &checks.JetStream)
	} else {
		record("nats", errNATSDisconnected, &checks.NATS)
	}
	record("centrifugo", cfErr, &checks.Centrifugo)

	body := struct {
		Status string      `json:"status"`
		Checks readyChecks `json:"checks"`
	}{Status: "ready", Checks: checks}
	status := http.StatusOK
	if !ready {
		body.Status, status = "not_ready", http.StatusServiceUnavailable
	}
	writeJSON(w, status, body)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
