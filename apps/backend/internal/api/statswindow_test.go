package api

import (
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

var windowPath = "/api/v1/hosts/host_01/containers/" + containerID + "/stats/window"

// T2 — a 200 body is exactly {version, samples, truncated}: samples in reply order, each
// byte-identical to the live stats envelope of the same sample (absent rate null, present zero
// 0), [] for an empty or nil reply, no-store, and no subject, id or error_message (spec
// L1-M5-B15 AC1, AC2; D1, D5, D11; invariant 2).
func TestStatsWindowBody(t *testing.T) {
	rf := newResourceFixture(t)
	// Out of timestamp order on purpose: the body keeps reply order and never sorts (D11).
	samples := []*messagingv1.ContainerStats{
		{HostId: "host_01", ContainerId: containerID, TimestampUnixNano: 1_790_000_001_500_000_001, MemoryUsedBytes: 1_050_000,
			MemoryLimitBytes: 2_147_483_648, CpuPercent: proto.Float64(12.5), NetworkRxBytesPerSecond: proto.Float64(0),
			NetworkTxBytesPerSecond: proto.Float64(40.25), NetworkRxBytesTotal: 9, MemoryPercent: 0.05},
		{HostId: "host_01", ContainerId: containerID, TimestampUnixNano: 0, MemoryUsedBytes: 1_048_576},
		{HostId: "host_01", ContainerId: containerID, TimestampUnixNano: 1_790_000_000_500_000_000, MemoryUsedBytes: 1_049_000},
	}
	tenKeys := []string{"containerId", "cpuPercent", "hostId", "memoryLimitBytes", "memoryUsedBytes",
		"networkRxBytesPerSecond", "networkTxBytesPerSecond", "timestamp", "type", "version"}

	for _, r := range []struct {
		name  string
		reply *messagingv1.GetStatsWindowResponse
	}{
		{"samples", &messagingv1.GetStatsWindowResponse{ErrorMessage: "leak-me", Samples: samples, Truncated: true}},
		{"empty", &messagingv1.GetStatsWindowResponse{ErrorMessage: "leak-me"}},
		{"nil", nil},
	} {
		rf.agent.script(agentScript{window: r.reply})
		res, body := rf.get(rf.deps, windowPath)
		calls := rf.agent.take()
		reqID := res.Header.Get(HeaderRequestID)
		if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-store" || len(calls) != 1 {
			t.Fatalf("%s: %d (Cache-Control %q) after %d agent calls, want 200 no-store after 1\n%s", r.name, res.StatusCode, res.Header.Get("Cache-Control"), len(calls), body)
		}
		if c := calls[0]; c != (agentCall{method: "stats.window", hostID: "host_01", containerID: containerID, requestID: reqID}) {
			t.Errorf("%s: agent call %+v, want stats.window on host_01/%s with X-Request-ID", r.name, c, containerID)
		}

		var top map[string]json.RawMessage
		if err := json.Unmarshal([]byte(body), &top); err != nil {
			t.Fatalf("%s: decoding %s: %v", r.name, body, err)
		}
		if got := keysOf(top); !slices.Equal(got, []string{"samples", "truncated", "version"}) ||
			string(top["version"]) != "1" || string(top["truncated"]) != strconv.FormatBool(r.reply.GetTruncated()) {
			t.Errorf("%s: body %s, want exactly version 1, samples and truncated %v", r.name, body, r.reply.GetTruncated())
		}
		var raw []json.RawMessage
		if err := json.Unmarshal(top["samples"], &raw); err != nil || raw == nil || len(raw) != len(r.reply.GetSamples()) {
			t.Errorf("%s: samples %s, want %d (never null)", r.name, top["samples"], len(r.reply.GetSamples()))
			continue
		}
		for i, got := range raw {
			want, _ := json.Marshal(centrifugo.StatsEnvelope(r.reply.GetSamples()[i]))
			var keys map[string]json.RawMessage
			_ = json.Unmarshal(got, &keys)
			if string(got) != string(want) || !slices.Equal(keysOf(keys), tenKeys) {
				t.Errorf("%s: sample %d = %s, want the live envelope %s (ten keys)", r.name, i, got, want)
			}
		}
		if r.name == "samples" && (!strings.Contains(string(raw[0]), `"networkRxBytesPerSecond":0,`) || !strings.Contains(string(raw[1]), `"cpuPercent":null`)) {
			t.Errorf("present zero must be 0 and absent null: %s / %s", raw[0], raw[1])
		}
		subject, _ := subjects.AgentRPCStatsWindow("host_01")
		for _, leak := range []string{"leak-me", subject, reqID, "request", "subject"} {
			if strings.Contains(body, leak) {
				t.Errorf("%s: body carries %q\n%s", r.name, leak, body)
			}
		}
	}
}
