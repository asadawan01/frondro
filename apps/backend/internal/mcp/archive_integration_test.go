//go:build integration

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore/logstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T15 of spec L1-M9-B27 (AC1, AC2, AC4): the Done-when against the pinned VictoriaLogs, through
// the go-sdk client. Rows go in through logstore.Writer; the archive document is the in-memory
// fake. A missing Docker or image skips as blocked, which is not a pass.

var itStore struct {
	once    sync.Once
	s       *logstoretest.Store
	blocked string
	err     error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if itStore.s != nil {
		itStore.s.Remove()
	}
	os.Exit(code)
}

// docker drives the CLI for logstoretest from a test file (docker-sdk-only Rule C).
func docker(timeout time.Duration, args ...string) (string, error) {
	if _, err := exec.LookPath("docker"); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: a fixed docker argv in a test
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out.String(), nil
}

func TestArchiveDoneWhen(t *testing.T) {
	itStore.once.Do(func() { itStore.s, itStore.blocked, itStore.err = logstoretest.Start(docker, "b27-mcp-it") })
	switch {
	case itStore.blocked != "":
		t.Skip("blocked: " + itStore.blocked)
	case itStore.err != nil:
		t.Fatalf("starting the store: %v", itStore.err)
	}
	cfg, err := logstore.FromEnv(itStore.s.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	w, err := logstore.NewWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r, err := logstore.NewReader(cfg)
	if err != nil {
		t.Fatal(err)
	}

	c0, c1 := logstoretest.RandomHex(32), logstoretest.RandomHex(32) // 64 hex characters
	base := time.Now().Add(-time.Hour).Truncate(time.Second).UnixNano()
	c1At, c0At := base, base+int64(10*time.Minute)
	msg := func(m, i int) string {
		if m == 1 && i == 199 { // 6,300 rows from the newest
			return fmt.Sprintf("C1 row %04d ÉCHEC needle ", i) + strings.Repeat("z", 270)
		}
		return fmt.Sprintf("C%d row %04d ", m, i) + strings.Repeat("z", 280)
	}
	meta := logstore.Container{Name: "web", Image: "img", ComposeProject: "p", ComposeService: "web", ComposeNumber: 1}
	seed := func(id string, at int64, m, n int) {
		rows := make([]logstore.Row, 0, n)
		for i := range n {
			rows = append(rows, logstore.Row{HostID: "h1", ContainerID: id, TimeUnixNano: at + int64(i)*ms, Stream: "stdout",
				Ordinal: uint32(i), Message: msg(m, i), Container: meta}) //nolint:gosec // G115: i < 3,500
		}
		if err := w.Write(t.Context(), rows); err != nil {
			t.Fatal(err)
		}
	}
	seed(c1, c1At, 1, 3000)
	seed(c0, c0At, 0, 3500)
	if err := itStore.s.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, m := range []struct {
		id string
		n  uint64
	}{{c1, 3000}, {c0, 3500}} {
		var total uint64
		for deadline := time.Now().Add(30 * time.Second); total != m.n && time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			h, err := r.Histogram(t.Context(), logstore.HistogramRequest{Caller: "it", Scope: logstore.Scope{HostID: "h1", ContainerID: m.id},
				From: time.Unix(0, 0), To: time.Now().Add(time.Hour), Buckets: 1})
			if err == nil {
				total = h.Total
			}
		}
		if total != m.n {
			t.Fatalf("the store shows %d rows of %d", total, m.n)
		}
	}

	f := newToolServer(t, func(f *toolFixture) {
		state := historytest.NewState()
		state.Put("h1", archived(c1, "web", c1At-1, c1At, c1At+2999*ms, c1At+3000*ms), archived(c0, "web", c0At-1, c0At, c0At+3499*ms, 0))
		svc, err := history.New(history.Config{Reader: r, State: state, Authorizer: f.authz, QueryTimeout: cfg.QueryTimeout, ExportMaxLines: cfg.ExportMaxLines})
		if err != nil {
			t.Fatal(err)
		}
		f.cfg.History = svc
		tail := &messagingv1.TailLogsResponse{}
		for i := 3200; i < 3500; i++ {
			tail.Entries = append(tail.Entries, &messagingv1.TailEntry{TimestampUnixNano: c0At + int64(i)*ms, Stream: streamOut, Data: []byte(msg(0, i))})
		}
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(c0, "web", running, "img")}
		f.agent.tails["h1"] = tail
	})
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "b27-it", Version: "1"}, nil)
	cs, err := client.Connect(t.Context(), &mcpsdk.StreamableClientTransport{Endpoint: f.srv.URL,
		HTTPClient: &http.Client{Transport: bearerTransport{f.token}}, DisableStandaloneSSE: true, MaxRetries: -1}, nil)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = cs.Close() }()
	call := func(tool string, args map[string]any, v any) {
		t.Helper()
		res, err := cs.CallTool(t.Context(), &mcpsdk.CallToolParams{Name: tool, Arguments: args})
		if err != nil || res.IsError {
			t.Fatalf("%s %v: %v %+v", tool, args, err, res)
		}
		raw, err := json.Marshal(res.StructuredContent)
		if err != nil || len(raw) > maxReplyBytes || json.Unmarshal(raw, v) != nil {
			t.Fatalf("%s %v: %d bytes (%v); want a structuredContent of at most %d", tool, args, len(raw), err, maxReplyBytes)
		}
	}

	var def logsOut
	call("get_container_logs", map[string]any{"container": "web"}, &def)
	if def.Source != sourceTail || def.Archive != archiveArchived || def.OlderCursor == nil {
		t.Fatalf("default: source %q, archive %q, older %v; want the tail, archived, a seam", def.Source, def.Archive, def.OlderCursor)
	}
	seen := map[string]int{}
	for _, l := range def.Lines {
		seen[l.Message]++
	}
	dividers, pages, cur := 0, 0, *def.OlderCursor
	var page logsOut
	for ; pages < 200; pages++ {
		page = logsOut{}
		call("get_container_logs", map[string]any{"container": "web", "before": cur, "lines": 1000}, &page)
		for _, l := range page.Lines {
			if l.Kind == kindDivider {
				dividers++
			} else {
				seen[l.Message]++
			}
		}
		if page.OlderCursor == nil {
			break
		}
		cur = *page.OlderCursor
	}
	twins := 0
	for m, n := range seen {
		switch {
		case n == 2 && m == msg(0, 3400):
			twins++
		case n != 1:
			t.Errorf("%.16q seen %d times", m, n)
		}
	}
	if len(seen) != 6500 || twins != 1 || dividers != 1 || page.StartReason != string(history.ReasonContainerStart) {
		t.Errorf("paging over %d pages: %d distinct rows, %d seam twins, %d dividers, ends %q; want 6500, 1, 1, container-start",
			pages, len(seen), twins, dividers, page.StartReason)
	}

	var s searchOut
	call("search_container_logs", map[string]any{"container": "web", "query": "échec"}, &s)
	// The search follows the chain from C0, so C0's end and the crossing come back as the divider.
	if len(s.Matches) != 2 || !strings.HasPrefix(s.Matches[0].Message, "C1 row 0199 ÉCHEC needle") || s.Matches[1].Kind != kindDivider ||
		s.TotalMatches == nil || *s.TotalMatches != 1 {
		var total any = s.TotalMatches
		if s.TotalMatches != nil {
			total = *s.TotalMatches
		}
		t.Fatalf("search échec: %q, total %v; want C1 row 0199 then the divider, and totalMatches 1", messages(s.Matches), total)
	}
	var c contextOut
	call("get_log_context", map[string]any{"container": "web", "cursor": s.Matches[0].Cursor, "lines_before": 2, "lines_after": 2}, &c)
	if got := messages(c.Lines); len(got) != 5 || c.Anchor != 2 || !strings.HasPrefix(got[0], "C1 row 0197 ") || !strings.HasPrefix(got[4], "C1 row 0201 ") {
		t.Errorf("context: %d lines, anchor %d; want C1 rows 197–201 with the match at 2", len(got), c.Anchor)
	}
	var h histogramOut
	call("get_log_histogram", map[string]any{"container": "web"}, &h)
	if h.Total != 6500 {
		t.Errorf("histogram total %d; want 6500", h.Total)
	}
}
