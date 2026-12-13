package logging

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T4 — one record carries slog's built-in keys and the seven MVP_SCOPE.md §3.7 fields, plus
// L1's agent_session_id (spec L1-M2-B04 D11), by their scope names, on a single JSON line.
func TestLoggerStandardFields(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, slog.LevelInfo).Info("started",
		HostID("h1"), ContainerID("c1"), AgentID("a1"), RequestID("r1"),
		RequesterID("u1"), StreamGeneration("g1"), BatchID("b1"), AgentSessionID("s1"))

	if n := strings.Count(buf.String(), "\n"); n != 1 {
		t.Fatalf("want one JSON line, got %d newlines: %q", n, buf.String())
	}
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("output is not JSON: %v\n%s", err, buf.String())
	}
	if _, ok := rec["time"]; !ok {
		t.Errorf("no time key: %s", buf.String())
	}
	want := map[string]string{
		"level": "INFO", "msg": "started",
		"host_id": "h1", "container_id": "c1", "agent_id": "a1", "request_id": "r1",
		"requester_id": "u1", "stream_generation": "g1", "batch_id": "b1", "agent_session_id": "s1",
	}
	for k, v := range want {
		if rec[k] != v {
			t.Errorf("%s = %v, want %q\n%s", k, rec[k], v, buf.String())
		}
	}
}

// T5 — container log content never reaches the output (MVP_DESIGN.md §6.6): raw bytes and
// proto messages are redacted with their keys kept, whether logged directly, as a stray
// positional argument, or through With.
func TestContentValuesRedacted(t *testing.T) {
	const token = "container-secret-line-7f3a"
	entry := &messagingv1.LogEntry{Data: []byte(token)}
	batch := &messagingv1.LogBatch{BatchId: "b1", Entries: []*messagingv1.LogEntry{entry}}

	var buf bytes.Buffer
	logger := New(&buf, slog.LevelInfo)
	stray := []any{entry.Data} // the planted log.Info("line", entry.Data) shape; spread so go vet's slog check allows it
	logger.With(slog.Any("batch", batch)).Info("line", stray...)
	logger.Info("x", slog.Any("e", entry))

	out := buf.String()
	for _, leak := range []string{token, base64.StdEncoding.EncodeToString([]byte(token))} {
		if strings.Contains(out, leak) {
			t.Errorf("log content %q reached the output:\n%s", leak, out)
		}
	}
	for _, want := range []string{`"batch":"[redacted]"`, `"!BADKEY":"[redacted]"`, `"e":"[redacted]"`} {
		if !strings.Contains(out, want) {
			t.Errorf("want %s in the output:\n%s", want, out)
		}
	}
}

// T6, T7 — LOG_LEVEL accepts exactly the four names in any case; empty means info, and
// slog's own offset syntax is refused.
func TestParseLevel(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		for in, want := range map[string]slog.Level{
			"": slog.LevelInfo, "DEBUG": slog.LevelDebug, " warn ": slog.LevelWarn, "Error": slog.LevelError,
		} {
			if got, err := ParseLevel(in); err != nil || got != want {
				t.Errorf("ParseLevel(%q) = %v, %v; want %v, nil", in, got, err, want)
			}
		}
		if got, err := LevelFromEnv(func(string) string { return "" }); err != nil || got != slog.LevelInfo {
			t.Errorf("unset LOG_LEVEL = %v, %v; want INFO, nil", got, err)
		}
	})
	t.Run("rejected", func(t *testing.T) {
		for _, in := range []string{"verbose", "WARN+2"} {
			if _, err := ParseLevel(in); !errors.Is(err, ErrInvalidLevel) {
				t.Errorf("ParseLevel(%q) error = %v, want ErrInvalidLevel", in, err)
			}
		}
		_, err := LevelFromEnv(func(k string) string { return map[string]string{"LOG_LEVEL": "verbose"}[k] })
		if !errors.Is(err, ErrInvalidLevel) || !strings.Contains(err.Error(), "LOG_LEVEL") {
			t.Errorf("LevelFromEnv error = %v, want ErrInvalidLevel naming LOG_LEVEL", err)
		}
	})
}
