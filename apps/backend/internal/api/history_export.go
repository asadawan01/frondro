package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history"
)

// history_export.go serves GET …/containers/{containerId}/logs/export (spec L1-M9-B26 §6.6): the
// chain's rows oldest first as text or NDJSON, bounded by LOGSTORE_EXPORT_MAX_LINES across the
// chain and by the 15-minute cap, each ending with a truncation marker (🔶22 9a; invariant 5). The
// statuses are history.go's until the first row; the headers go out with the first row, or at the
// end, so an error before any row is its JSON status. After them, a failure aborts the transfer
// (http.ErrAbortHandler): the client sees an incomplete download, never a file that looks whole.
// HEAD resolves the chain and the range and writes the headers without a Reader call.
//
// The export outlives the server's WriteTimeout: every write to the connection first moves this
// response's write deadline exportWriteWindow ahead (http.ResponseController), so only a client
// that stops reading for that long ends it.

const (
	exportBufferBytes = 64 << 10
	exportWriteWindow = 30 * time.Second
	exportFlushRows   = 1000
)

// deadlineWriter extends the response's write deadline before each write it passes on, so every
// flush of the buffer in front of it gets a fresh window.
type deadlineWriter struct {
	w  io.Writer
	rc *http.ResponseController
}

func (d deadlineWriter) Write(p []byte) (int, error) {
	if err := extendWriteDeadline(d.rc); err != nil {
		return 0, err
	}
	return d.w.Write(p)
}

func extendWriteDeadline(rc *http.ResponseController) error {
	if err := rc.SetWriteDeadline(time.Now().Add(exportWriteWindow)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

// exportMarker is the last line of a truncated export.
func exportMarker(format, reason string) string {
	if format == formatNDJSON {
		return `{"kind":"truncated","reason":"` + reason + `"}` + "\n"
	}
	return "--- export truncated (" + reason + ") ---\n"
}

func (h *historyHandlers) export(w http.ResponseWriter, r *http.Request) {
	hq, user, ok := h.begin(w, r, historyRouteFile)
	if !ok {
		return
	}
	ctx := r.Context()
	prep, err := h.history.PrepareExport(ctx, user, history.ExportRequest{Query: hq.query(r), From: hq.from, To: hq.to})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	ctype, ext := "text/plain; charset=utf-8", ".log"
	if hq.format == formatNDJSON {
		ctype, ext = "application/x-ndjson", ".ndjson"
	}
	// From ids and instants only, never a container name.
	name := fmt.Sprintf("%s-%d-%d%s", prep.ContainerID[:12], prep.From.Unix(), prep.To.Unix(), ext)
	header := func() {
		w.Header().Set("Content-Type", ctype)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": name}))
		w.WriteHeader(http.StatusOK)
	}
	if r.Method == http.MethodHead {
		header()
		return
	}

	rc := http.NewResponseController(w)
	out := bufio.NewWriterSize(deadlineWriter{w: w, rc: rc}, exportBufferBytes)
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)
	started, rows := false, 0
	flush := func() error {
		if err := out.Flush(); err != nil {
			return err
		}
		if err := extendWriteDeadline(rc); err != nil {
			return err
		}
		if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		return nil
	}
	start := func() error { // the headers, sent at once so the download begins
		if started {
			return nil
		}
		started = true
		if err := extendWriteDeadline(rc); err != nil {
			return err
		}
		header()
		return flush()
	}
	res, err := prep.Run(ctx, func(l history.Line) error {
		if err := start(); err != nil {
			return err
		}
		v := newLineView(l, false)
		if hq.format == formatNDJSON {
			if err := enc.Encode(v); err != nil {
				return err
			}
		} else if _, err := out.WriteString(v.Timestamp + " " + v.Stream + " " + v.Message + "\n"); err != nil {
			return err
		}
		if rows++; rows%exportFlushRows == 0 {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = start()
	}
	if err == nil && res.Truncated != "" {
		_, err = out.WriteString(exportMarker(hq.format, res.Truncated))
	}
	if err == nil {
		err = flush()
	}
	switch {
	case err == nil:
	case !started:
		h.fail(w, r, err)
	default:
		if !errors.Is(err, context.Canceled) {
			h.logFailure(r, slog.LevelWarn, "log history export aborted", err)
		}
		panic(http.ErrAbortHandler) // no terminating chunk: the client sees an unexpected EOF
	}
}
