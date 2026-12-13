package mcp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	subscriptionIDKey = "io.modelcontextprotocol/subscriptionId"
	// listenModern carries the _meta triple a real 2026-07-28 listen carries, so it reaches the
	// handler; without it the request fails at once and passes vacuously (spec L1-M7-B23 §7 gotcha 1).
	listenModern = `{"jsonrpc":"2.0","id":"b23-listen","method":"subscriptions/listen","params":{` +
		`"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}},` +
		`"notifications":{"toolsListChanged":true,"promptsListChanged":true,"resourcesListChanged":true,` +
		`"resourceSubscriptions":["file:///b23"]}}}`
	listenLegacy = `{"jsonrpc":"2.0","id":"b23-listen","method":"subscriptions/listen","params":{` +
		`"notifications":{"toolsListChanged":true}}}`
)

// post sends one raw POST through RequireBearer + NewHandler and reads the whole body, all within
// 1 s: a held request fails here instead of hanging the suite (§7 gotcha 4).
func (f *toolFixture) post(t *testing.T, version, method, body string) (int, string, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.srv.URL, strings.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", version)
	if method != "" {
		req.Header.Set("Mcp-Method", method)
	}
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := f.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("held: not answered within 1 s, B23 D1 (%v)", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("held: %d %q answered, but the body did not end within 1 s, B23 D1 (%v); read %q",
			resp.StatusCode, resp.Header.Get("Content-Type"), err, b)
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), b
}

// ssePayloads is the non-empty data: payloads, in order; priming and close frames are skipped (gotcha 3).
func ssePayloads(body []byte) []string {
	var out []string
	for _, line := range strings.Split(string(body), "\n") {
		if p, ok := strings.CutPrefix(strings.TrimRight(line, "\r"), "data:"); ok && strings.TrimSpace(p) != "" {
			out = append(out, strings.TrimSpace(p))
		}
	}
	return out
}

// B23-T1a/b/c — every subscriptions/listen is answered within 1 s, never parked: (a) and (c) get an ack
// agreeing nothing, then the result, and the stream ends; (b) gets the SDK's -32020. Rows (a) and (c)
// fail on the pre-fix handler, which agreed toolsListChanged and parked (spec L1-M7-B23 AC2, AC1; D1, D3, D9).
func TestListenAnsweredAtOnce(t *testing.T) {
	f := newToolServer(t, nil)
	for _, tc := range []struct {
		name, version, method, body string
		status                      int
		ctype                       string
	}{
		{"a_2026-07-28_with_Mcp-Method", "2026-07-28", "subscriptions/listen", listenModern, http.StatusOK, "text/event-stream"},
		{"b_2026-07-28_without_Mcp-Method", "2026-07-28", "", listenModern, http.StatusBadRequest, "application/json"},
		{"c_2025-11-25_without_Mcp-Method", "2025-11-25", "", listenLegacy, http.StatusOK, "text/event-stream"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, ctype, body := f.post(t, tc.version, tc.method, tc.body)
			if status != tc.status || !strings.HasPrefix(ctype, tc.ctype) {
				t.Fatalf("%d %q %s; want %d %s", status, ctype, body, tc.status, tc.ctype)
			}
			if tc.status == http.StatusBadRequest {
				var e struct {
					ID    json.RawMessage `json:"id"`
					Error *struct {
						Code int64 `json:"code"`
					} `json:"error"`
				}
				if json.Unmarshal(body, &e) != nil || e.Error == nil || e.Error.Code != -32020 || string(e.ID) != `"b23-listen"` {
					t.Errorf("body %s; want JSON-RPC error -32020 for id b23-listen", body)
				}
				return
			}
			frames := ssePayloads(body)
			if len(frames) != 2 {
				t.Fatalf("data payloads %q; want exactly [ack, result]", frames)
			}
			var ack struct {
				Method string `json:"method"`
				Params struct {
					Meta          map[string]any  `json:"_meta"`
					Notifications json.RawMessage `json:"notifications"`
				} `json:"params"`
			}
			var agreed map[string]any
			if json.Unmarshal([]byte(frames[0]), &ack) != nil || ack.Method != "notifications/subscriptions/acknowledged" ||
				ack.Params.Meta[subscriptionIDKey] != "b23-listen" ||
				json.Unmarshal(ack.Params.Notifications, &agreed) != nil || agreed == nil || len(agreed) != 0 {
				t.Errorf("ack %s; want subscriptions/acknowledged for b23-listen agreeing nothing ({})", frames[0])
			}
			var res struct {
				ID     json.RawMessage `json:"id"`
				Result *struct {
					Meta map[string]any `json:"_meta"`
				} `json:"result"`
				Error json.RawMessage `json:"error"`
			}
			if json.Unmarshal([]byte(frames[1]), &res) != nil || string(res.ID) != `"b23-listen"` || res.Error != nil ||
				res.Result == nil || res.Result.Meta[subscriptionIDKey] != "b23-listen" {
				t.Errorf("result %s; want the listen result for id b23-listen, no error", frames[1])
			}
		})
	}
}

// recordingTransport is bearerTransport plus a log of each request's Mcp-Method header and the
// Content-Type a tools/call got back.
type recordingTransport struct {
	bearerTransport
	mu         sync.Mutex
	methods    []string
	callCTypes []string
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	method := req.Header.Get("Mcp-Method")
	resp, err := r.bearerTransport.RoundTrip(req)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.methods = append(r.methods, method)
	if method == "tools/call" && resp != nil {
		r.callCTypes = append(r.callCTypes, resp.Header.Get("Content-Type"))
	}
	return resp, err
}

// wantCapabilities is the handshake's capability set on the wire, both handshakes (spec §6.1).
func wantCapabilities() map[string]any {
	return map[string]any{"logging": map[string]any{}, "tools": map[string]any{}}
}

// capabilitiesJSON is c as it goes on the wire, decoded generically.
func capabilitiesJSON(t *testing.T, c *mcpsdk.ServerCapabilities) map[string]any {
	t.Helper()
	raw, err := json.Marshal(c)
	var m map[string]any
	if err != nil || json.Unmarshal(raw, &m) != nil {
		t.Fatalf("capabilities %+v: %v", c, err)
	}
	return m
}

// B23-T2, T3 — the handshake is unchanged apart from tools.listChanged (D6, D8): the legacy initialize
// and the modern server/discover both advertise {"logging":{},"tools":{}}, and a client that would
// follow listChanged opens no listen, then lists and calls the eleven tools (spec L1-M7-B23 AC3, AC1).
// B09-T1, T2 — both paths name frondro, title frondro, with the one SVG data: icon (spec L2-M4-B09 AC1).
func TestHandshakeUnchanged(t *testing.T) {
	f := newToolServer(t, nil)
	t.Run("initialize_2025-11-25", func(t *testing.T) {
		status, ctype, body := f.post(t, "2025-11-25", "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":`+
			`{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"b23","version":"1"}}}`)
		if status != http.StatusOK || !strings.HasPrefix(ctype, "application/json") {
			t.Fatalf("%d %q %s; want 200 application/json", status, ctype, body)
		}
		var env struct {
			Result *struct {
				ProtocolVersion string         `json:"protocolVersion"`
				ServerInfo      map[string]any `json:"serverInfo"`
				Capabilities    map[string]any `json:"capabilities"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &env); err != nil || env.Result == nil {
			t.Fatalf("body %s: %v; want an initialize result", body, err)
		}
		r := env.Result
		if r.ProtocolVersion != "2025-11-25" || r.ServerInfo["name"] != "frondro" || r.ServerInfo["title"] != "frondro" ||
			r.ServerInfo["version"] != serverVersion {
			t.Errorf("protocolVersion %q, serverInfo %v; want 2025-11-25, frondro titled frondro %s", r.ProtocolVersion, r.ServerInfo, serverVersion)
		}
		wantIcons := []any{map[string]any{"src": markIconSrc, "mimeType": "image/svg+xml", "sizes": []any{"any"}}}
		if !reflect.DeepEqual(r.ServerInfo["icons"], wantIcons) || !strings.HasPrefix(markIconSrc, "data:image/svg+xml;base64,") {
			t.Errorf("serverInfo.icons %.200v; want exactly one SVG data: icon, sizes [any], no theme", r.ServerInfo["icons"])
		}
		if !reflect.DeepEqual(r.Capabilities, wantCapabilities()) {
			t.Errorf("capabilities %v; want exactly %v", r.Capabilities, wantCapabilities())
		}
	})
	t.Run("discover_2026-07-28", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		rt := &recordingTransport{bearerTransport: bearerTransport{f.token}}
		client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "b23-test", Version: "1"},
			&mcpsdk.ClientOptions{ToolListChangedHandler: func(context.Context, *mcpsdk.ToolListChangedRequest) {}})
		cs, err := client.Connect(ctx, &mcpsdk.StreamableClientTransport{Endpoint: f.srv.URL,
			HTTPClient: &http.Client{Transport: rt}, DisableStandaloneSSE: true, MaxRetries: -1}, nil)
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer func() { _ = cs.Close() }()
		ir := cs.InitializeResult()
		if ir == nil || ir.ProtocolVersion != "2026-07-28" || ir.ServerInfo == nil ||
			ir.ServerInfo.Name != serverName || ir.ServerInfo.Version != serverVersion {
			t.Fatalf("discover result %+v; want 2026-07-28 from %s %s", ir, serverName, serverVersion)
		}
		wantIcons := []mcpsdk.Icon{{Source: markIconSrc, MIMEType: "image/svg+xml", Sizes: []string{"any"}}}
		if ir.ServerInfo.Name != "frondro" || ir.ServerInfo.Title != "frondro" || !reflect.DeepEqual(ir.ServerInfo.Icons, wantIcons) {
			t.Errorf("serverInfo %q titled %q, %d icons; want frondro titled frondro with the one SVG data: icon",
				ir.ServerInfo.Name, ir.ServerInfo.Title, len(ir.ServerInfo.Icons))
		}
		if got := capabilitiesJSON(t, ir.Capabilities); !reflect.DeepEqual(got, wantCapabilities()) {
			t.Errorf("capabilities %v; want exactly %v", got, wantCapabilities())
		}
		list, err := cs.ListTools(ctx, nil)
		if err != nil {
			t.Fatalf("ListTools: %v", err)
		}
		var names []string
		for _, tool := range list.Tools {
			names = append(names, tool.Name)
		}
		slices.Sort(names)
		if !slices.Equal(names, []string{"get_container", "get_container_logs", "get_container_stats", "get_container_stats_history",
			"get_host", "get_log_context", "get_log_histogram", "list_containers", "list_hosts", "search_container_logs", "search_logs"}) {
			t.Errorf("tools %v; want exactly the eleven read tools (spec L2-M2-B06)", names)
		}
		if res, err := cs.CallTool(ctx, &mcpsdk.CallToolParams{Name: toolListHosts}); err != nil || res.IsError {
			t.Fatalf("CallTool(list_hosts): %v, %+v", err, res)
		}
		rt.mu.Lock()
		defer rt.mu.Unlock()
		if !slices.Contains(rt.methods, "server/discover") || slices.Contains(rt.methods, "subscriptions/listen") {
			t.Errorf("Mcp-Method sent %q; want server/discover and no subscriptions/listen", rt.methods)
		}
		if len(rt.callCTypes) != 1 || !strings.HasPrefix(rt.callCTypes[0], "application/json") {
			t.Errorf("tools/call Content-Type %q; want application/json", rt.callCTypes)
		}
	})
}
