package api

import (
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

var tailPath = "/api/v1/hosts/host_01/containers/" + containerID + "/logs/tail"

func keysOf[V any](m map[string]V) []string { return slices.Sorted(maps.Keys(m)) }

// T3 — a 200 body is exactly {version, entries, truncated, until}: entries in reply order, each
// entry's timestamp/stream/message byte-identical to LogBatchEnvelope's rendering of the same
// bytes, dataTruncated per entry, [] for an empty or nil reply, no-store, and no subject, id or
// error_message (spec MVP-M5-B14 AC1, AC3; D8, D10, D14). The default sends a zero until and
// echoes the largest positive entry stamp, else the backend's now (L1-M2-B12 D2–D4).
func TestTailLogsBody(t *testing.T) {
	rf := newResourceFixture(t)
	// Out of timestamp order on purpose: the body keeps reply order and never sorts (D14).
	tail := []*messagingv1.TailEntry{
		{TimestampUnixNano: 1_790_000_000_123_456_000, Stream: messagingv1.LogEntry_STREAM_STDERR, Data: []byte("bad \xff\xfe <b>&\x01"), DataTruncated: true},
		{TimestampUnixNano: 0, Stream: messagingv1.LogEntry_STREAM_UNSPECIFIED, Data: []byte("no timestamp")},
		{TimestampUnixNano: 1_790_000_000_000_000_000, Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte("héllo")},
	}
	batch := &messagingv1.LogBatch{}
	for _, e := range tail {
		batch.Entries = append(batch.Entries, &messagingv1.LogEntry{TimestampUnixNano: e.GetTimestampUnixNano(), Stream: e.GetStream(), Data: e.GetData()})
	}
	live := centrifugo.LogBatchEnvelope(batch).Entries

	for _, r := range []struct {
		name  string
		reply *messagingv1.TailLogsResponse
		cut   int64 // the echoed until: the first (largest) stamp, not the last; 0 = the backend's now
	}{
		{"entries", &messagingv1.TailLogsResponse{ErrorMessage: "leak-me", Entries: tail, Truncated: true}, 1_790_000_000_123_456_000},
		{"empty", &messagingv1.TailLogsResponse{ErrorMessage: "leak-me"}, 0},
		{"nil", nil, 0},
	} {
		rf.agent.script(agentScript{tail: r.reply})
		before := time.Now()
		res, body := rf.get(rf.deps, tailPath)
		after := time.Now()
		calls := rf.agent.take()
		reqID := res.Header.Get(HeaderRequestID)
		if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-store" || len(calls) != 1 {
			t.Fatalf("%s: %d (Cache-Control %q) after %d agent calls, want 200 no-store after 1\n%s", r.name, res.StatusCode, res.Header.Get("Cache-Control"), len(calls), body)
		}
		c := calls[0]
		if c.method != "logs.tail" || c.hostID != "host_01" || c.containerID != containerID || c.requestID != reqID || c.lines != 0 ||
			!c.until.IsZero() {
			t.Errorf("%s: agent call %+v, want logs.tail on host_01/%s, X-Request-ID, lines 0 and a zero until", r.name, c, containerID)
		}

		var top map[string]json.RawMessage
		if err := json.Unmarshal([]byte(body), &top); err != nil {
			t.Fatalf("%s: decoding %s: %v", r.name, body, err)
		}
		var until string
		_ = json.Unmarshal(top["until"], &until)
		cut, err := time.Parse(time.RFC3339Nano, until)
		wantUntil, okUntil := "the backend's now", err == nil && strings.HasSuffix(until, "Z") && !cut.Before(before) && !cut.After(after)
		if r.cut != 0 {
			wantUntil = time.Unix(0, r.cut).UTC().Format(time.RFC3339Nano)
			okUntil = until == wantUntil
		}
		if got := keysOf(top); !slices.Equal(got, []string{"entries", "truncated", "until", "version"}) ||
			string(top["version"]) != "1" || !okUntil || string(top["truncated"]) != strconv.FormatBool(r.reply.GetTruncated()) {
			t.Errorf("%s: body %s, want exactly version 1, entries, truncated %v and until %s", r.name, body, r.reply.GetTruncated(), wantUntil)
		}
		var entries []map[string]json.RawMessage
		if err := json.Unmarshal(top["entries"], &entries); err != nil || entries == nil || len(entries) != len(r.reply.GetEntries()) {
			t.Errorf("%s: entries %s, want %d (never null)", r.name, top["entries"], len(r.reply.GetEntries()))
			continue
		}
		for i, e := range entries {
			ts, _ := json.Marshal(live[i].Timestamp)
			stream, _ := json.Marshal(live[i].Stream)
			message, _ := json.Marshal(live[i].Message)
			if !slices.Equal(keysOf(e), []string{"dataTruncated", "message", "stream", "timestamp"}) ||
				string(e["timestamp"]) != string(ts) || string(e["stream"]) != string(stream) || string(e["message"]) != string(message) ||
				string(e["dataTruncated"]) != strconv.FormatBool(tail[i].GetDataTruncated()) {
				t.Errorf("%s: entry %d = %v, want the live entry %s %s %s with dataTruncated %v", r.name, i, e, ts, stream, message, tail[i].GetDataTruncated())
			}
		}
		subject, _ := subjects.AgentRPCLogsTail("host_01")
		for _, leak := range []string{"leak-me", subject, reqID, "request", "subject"} {
			if strings.Contains(body, leak) {
				t.Errorf("%s: body carries %q\n%s", r.name, leak, body)
			}
		}
	}
}

// T4 — the query: lines omitted sends 0, 1..5000 pass through, anything else is 400
// invalid_lines, checked before until (spec MVP-M5-B14 AC2; D9). until in (epoch, 2262 max] is
// sent and echoed exactly, unclamped, an offset echoed as UTC; omitted sends a zero until; anything
// else is 400 invalid_until; every 400 reads no registry and calls no agent (L1-M2-B12 D2–D4).
func TestTailQuery(t *testing.T) {
	rf := newResourceFixture(t)
	rf.agent.script(agentScript{tail: &messagingv1.TailLogsResponse{}})
	const past, maxUntil = "2024-05-06T07:08:09.123456789Z", "2262-04-11T23:47:16.854775807Z"
	for _, r := range []struct {
		query string
		code  string // "" = accepted
		lines uint32
		until string // accepted: the exact echo; "" = omitted (a zero until sent, now echoed)
	}{
		{"", "", 0, ""},
		{"?lines=1", "", 1, ""},
		{"?lines=5000", "", 5000, ""},
		{"?lines=0", codeInvalidLines, 0, ""},
		{"?lines=5001", codeInvalidLines, 0, ""},
		{"?lines=-1", codeInvalidLines, 0, ""},
		{"?lines=%2B5", codeInvalidLines, 0, ""},
		{"?lines=abc", codeInvalidLines, 0, ""},
		{"?lines=", codeInvalidLines, 0, ""},
		{"?lines=0&until=garbage", codeInvalidLines, 0, ""},
		{"?until=" + past, "", 0, past},
		{"?lines=7&until=2024-05-06T12:08:09%2B05:00", "", 7, "2024-05-06T07:08:09Z"},
		{"?until=" + maxUntil, "", 0, maxUntil},
		{"?until=2999-01-01T00:00:00Z", codeInvalidUntil, 0, ""},
		{"?until=2262-04-11T23:47:16.854775808Z", codeInvalidUntil, 0, ""},
		{"?until=1970-01-01T00:00:00Z", codeInvalidUntil, 0, ""},
		{"?until=1969-12-31T23:59:59Z", codeInvalidUntil, 0, ""},
		{"?until=garbage", codeInvalidUntil, 0, ""},
		{"?until=2024-05-06t07:08:09Z", codeInvalidUntil, 0, ""},
	} {
		before := time.Now()
		res, body := rf.get(rf.deps, tailPath+r.query)
		after := time.Now()
		reads, calls := rf.store.take(), rf.agent.take()
		if r.code != "" {
			if want := `{"version":1,"error":"` + r.code + `"}`; res.StatusCode != http.StatusBadRequest || strings.TrimSpace(body) != want || reads != 0 || len(calls) != 0 {
				t.Errorf("%q: %d %s after %d registry reads and agent calls %v; want 400 %s and neither", r.query, res.StatusCode, body, reads, calls, want)
			}
			continue
		}
		var got struct {
			Until string `json:"until"`
		}
		if err := json.Unmarshal([]byte(body), &got); err != nil || res.StatusCode != http.StatusOK || len(calls) != 1 || calls[0].lines != r.lines {
			t.Errorf("%q: %d %s after agent calls %+v; want 200 after one call with lines %d", r.query, res.StatusCode, body, calls, r.lines)
			continue
		}
		sent := calls[0].until
		if r.until == "" {
			echo, err := time.Parse(time.RFC3339Nano, got.Until)
			if !sent.IsZero() || err != nil || echo.Before(before) || echo.After(after) {
				t.Errorf("%q: sent until %v and echoed %q, want a zero until and the backend's now", r.query, sent, got.Until)
			}
			continue
		}
		if echo := sent.UTC().Format(time.RFC3339Nano); echo != r.until || got.Until != r.until || sent.UnixNano() <= 0 {
			t.Errorf("%q: sent %q and echoed %q, want %q for both", r.query, echo, got.Until, r.until)
		}
	}
}
