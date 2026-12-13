package natsclient

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/sampler"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// rpc.stats.window through the wire: an in-process nats-server, the real handler and pool, and
// a fake StatsWindow, so the reply, the cut and the in-flight bound are read off the doubles.

// fakeWindow serves fixed per-container windows. A non-nil gate holds every read until it
// closes; reads counts every call, so "no window read" is observed rather than assumed.
type fakeWindow struct {
	samples map[string][]*messagingv1.ContainerStats
	gate    chan struct{}
	reads   atomic.Int32
}

func (f *fakeWindow) Window(id string) []*messagingv1.ContainerStats {
	f.reads.Add(1)
	if f.gate != nil {
		<-f.gate
	}
	if s := f.samples[id]; s != nil {
		return append([]*messagingv1.ContainerStats(nil), s...) // fresh: cutWindow sub-slices it
	}
	return nil
}

// windowSamples is n samples for id with timestamps 1..n, oldest first; hostPad > 0 makes each
// one fat (a host_id of that many bytes) so the byte bound binds before the count does.
func windowSamples(id string, n, hostPad int) []*messagingv1.ContainerStats {
	host := testHost
	if hostPad > 0 {
		host = strings.Repeat("h", hostPad)
	}
	out := make([]*messagingv1.ContainerStats, n)
	for i := range out {
		out[i] = &messagingv1.ContainerStats{HostId: host, ContainerId: id, TimestampUnixNano: int64(i + 1),
			MemoryUsedBytes: uint64(1000 + i), MemoryLimitBytes: 1 << 30, OnlineCpus: 2}
	}
	return out
}

func windowReq(id string) []byte {
	b, _ := proto.Marshal(&messagingv1.GetStatsWindowRequest{RequestId: "r-window", RequesterId: "viewer-1", ContainerId: id})
	return b
}

func decodeWindow(t *testing.T, data []byte) *messagingv1.GetStatsWindowResponse {
	t.Helper()
	var resp messagingv1.GetStatsWindowResponse
	if err := proto.Unmarshal(data, &resp); err != nil {
		t.Fatalf("reply does not decode as GetStatsWindowResponse: %v", err)
	}
	return &resp
}

func withWindow(w StatsWindow) func(*RequestsConfig) {
	return func(cfg *RequestsConfig) { cfg.StatsWindow = w }
}

// L1-M5-A05 T1 — one reply per request: a sampled container's window oldest first; unsampled, a
// nil source and a typed-nil *sampler.Sampler all answer empty without a panic; a malformed id
// or an undecodable request is INVALID_REQUEST with no read and the id kept out of the log; no
// reply subject reads nothing. No row opens a stream or leaves a generation (AC1, AC3, AC4).
func TestStatsWindowReply(t *testing.T) {
	three := windowSamples(runningID, 3, 0)
	fake := func(f *fakeWindow) StatsWindow { return f }
	rows := []struct {
		name    string
		source  func(*fakeWindow) StatsWindow
		ids     []string
		raw     []byte // non-nil replaces the encoded request
		noReply bool
		code    messagingv1.ErrorCode
		message string
		want    []*messagingv1.ContainerStats
		reads   int32 // fake reads expected; -1 when the source is not the fake
		check   func(t *testing.T, logs string)
	}{
		{name: "sampled", source: fake, ids: []string{runningID}, want: three, reads: 1, check: func(t *testing.T, logs string) {
			if !logged(logs, "rpc handled", `"container_id":"`+runningID+`"`, `"sample_count":3`, `"truncated":false`) {
				t.Errorf("no rpc handled line with the id, sample_count 3 and truncated false\n%s", logs)
			}
		}},
		{name: "unsampled", source: fake, ids: []string{absentID}, reads: 1},
		{name: "nil_source", source: func(*fakeWindow) StatsWindow { return nil }, ids: []string{runningID}, reads: -1},
		{name: "typed_nil_sampler", source: func(*fakeWindow) StatsWindow { return (*sampler.Sampler)(nil) },
			ids: []string{runningID}, reads: -1},
		{name: "malformed_id", source: fake, ids: []string{"ABC", strings.Repeat("AB", 32)}, reads: 0,
			code: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, message: "invalid request",
			check: func(t *testing.T, logs string) {
				for _, id := range []string{"ABC", strings.Repeat("AB", 32)} {
					if strings.Contains(logs, id) {
						t.Errorf("malformed id %q reached the log\n%s", id, logs)
					}
				}
			}},
		{name: "undecodable", source: fake, ids: []string{runningID}, raw: []byte{0xff}, reads: 0,
			code: messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, message: "invalid request"},
		{name: "no_reply_subject", source: fake, ids: []string{runningID}, noReply: true, reads: 0,
			check: func(t *testing.T, logs string) {
				if !logged(logs, "rpc request without reply subject", `"request_id":"r-window"`, `"level":"WARN"`) {
					t.Errorf("no Warn line for r-window\n%s", logs)
				}
			}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			f := &fakeWindow{samples: map[string][]*messagingv1.ContainerStats{runningID: three}}
			opener, statsOpener := &countingOpener{}, &countingStatsOpener{}
			reg := newTestRegistry(t, opener, statsOpener)
			c, _, requester, logs := agentWithRequests(t, &docker.Fake{}, 0, withWindow(r.source(f)),
				func(cfg *RequestsConfig) { cfg.Registry = reg })
			subject := rpcSubject(t, subjects.AgentRPCStatsWindow, testHost)
			for _, id := range r.ids {
				payload := r.raw
				if payload == nil {
					payload = windowReq(id)
				}
				if r.noReply {
					if err := requester.Publish(subject, payload); err != nil {
						t.Fatalf("publish: %v", err)
					}
					eventually(t, 2*time.Second, "no-reply warning logged", func() bool {
						return logged(logs.String(), "rpc request without reply subject")
					})
					continue
				}
				start := time.Now()
				msg, err := requester.Request(subject, payload, 2*time.Second)
				if elapsed := time.Since(start); err != nil || elapsed > time.Second {
					t.Fatalf("request for %q: %v after %v, want a reply within 1s\n%s", id, err, elapsed, logs)
				}
				got := decodeWindow(t, msg.Data)
				if got.GetErrorCode() != r.code || got.GetErrorMessage() != r.message || got.GetTruncated() {
					t.Errorf("reply for %q: %v, %q, truncated %v; want %v, %q, false", id, got.GetErrorCode(),
						got.GetErrorMessage(), got.GetTruncated(), r.code, r.message)
				}
				if len(got.GetSamples()) != len(r.want) {
					t.Fatalf("reply for %q has %d samples, want %d", id, len(got.GetSamples()), len(r.want))
				}
				for i, s := range got.GetSamples() {
					if !proto.Equal(s, r.want[i]) {
						t.Errorf("sample %d is %v, want %v (oldest first)", i, s, r.want[i])
					}
				}
			}
			if r.reads >= 0 {
				if n := f.reads.Load(); n != r.reads {
					t.Errorf("source read %d times, want %d", n, r.reads)
				}
			}
			key := stream.LogicalKey{HostID: testHost, ContainerID: runningID, StreamType: stream.StreamTypeStats}
			if n, m := opener.opens(), len(statsOpener.recorded()); n != 0 || m != 0 {
				t.Errorf("registry opened %d log and %d stats stream(s), want 0: the window opens no stream", n, m)
			}
			if g, live := reg.Generation(key); live {
				t.Errorf("registry holds generation %q after a window read, want none", g)
			}
			if r.check != nil {
				r.check(t, logs.String())
			}
			assertNoFatal(t, c)
		})
	}
}

// L1-M5-A05 T2 — the reply is bounded in count and bytes: past either bound the newest samples
// are kept, oldest first, truncated is set, and the encoded reply stays within 768 KiB, so it
// still fits max_payload and arrives (AC1, AC2; D7).
func TestStatsWindowReplyIsBounded(t *testing.T) {
	rows := []struct {
		name    string
		samples []*messagingv1.ContainerStats
		wantN   int // 0: the byte bound decides, so only 0 < n < len is pinned
	}{
		{"count", windowSamples(runningID, 650, 0), 600},
		{"bytes", windowSamples(runningID, 600, 2<<10), 0},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			f := &fakeWindow{samples: map[string][]*messagingv1.ContainerStats{runningID: r.samples}}
			c, _, requester, logs := agentWithRequests(t, &docker.Fake{}, 0, withWindow(f))
			msg, err := requester.Request(rpcSubject(t, subjects.AgentRPCStatsWindow, testHost), windowReq(runningID), 3*time.Second)
			if err != nil {
				t.Fatalf("request: %v (an oversize reply is never sent)\n%s", err, logs)
			}
			if len(msg.Data) > 768<<10 {
				t.Errorf("encoded reply is %d bytes, want at most %d", len(msg.Data), 768<<10)
			}
			got := decodeWindow(t, msg.Data)
			n := len(got.GetSamples())
			if got.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || !got.GetTruncated() {
				t.Errorf("reply %v, truncated %v; want UNSPECIFIED and truncated", got.GetErrorCode(), got.GetTruncated())
			}
			if (r.wantN > 0 && n != r.wantN) || n == 0 || n >= len(r.samples) {
				t.Fatalf("kept %d of %d samples, want %d (0 = strictly between)", n, len(r.samples), r.wantN)
			}
			for i, s := range got.GetSamples() {
				if want := int64(len(r.samples) - n + i + 1); s.GetTimestampUnixNano() != want {
					t.Fatalf("sample %d has timestamp %d, want %d: the newest suffix, oldest first", i, s.GetTimestampUnixNano(), want)
				}
			}
			assertNoFatal(t, c)
		})
	}
}

// L1-M5-A05 T3 — cutWindow's two edges: an exact fit on both bounds keeps everything, and one
// byte less drops the oldest sample, not the newest. The byte total is the encoded response's
// own size, independent of the cut's arithmetic (AC2; D7).
func TestCutWindow(t *testing.T) {
	samples := windowSamples(runningID, 5, 0)
	samples[2].HostId = strings.Repeat("h", 300) // unequal sizes, so a cost slip shows
	total := proto.Size(&messagingv1.GetStatsWindowResponse{Samples: samples})
	rows := []struct {
		name      string
		maxBytes  int
		wantFirst int
		truncated bool
	}{
		{"exact_fit", total, 0, false},
		{"one_byte_short", total - 1, 1, true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			kept, truncated := cutWindow(samples, len(samples), r.maxBytes)
			if truncated != r.truncated || len(kept) != len(samples)-r.wantFirst {
				t.Fatalf("kept %d, truncated %v; want %d, %v", len(kept), truncated, len(samples)-r.wantFirst, r.truncated)
			}
			for i, s := range kept {
				if s != samples[r.wantFirst+i] {
					t.Errorf("kept[%d] is not samples[%d]: the cut must drop the oldest", i, r.wantFirst+i)
				}
			}
		})
	}
}

// L1-M5-A05 T4 — invariant 5 on the new boundary: with windowConcurrency reads held the next
// request is refused at once with LIMIT_EXCEEDED, a tail still succeeds because the pools are
// separate, and every slot is free again by the time its requester has the reply (AC1, AC4; D4).
func TestStatsWindowConcurrencyIsBounded(t *testing.T) {
	f := &fakeWindow{samples: map[string][]*messagingv1.ContainerStats{runningID: windowSamples(runningID, 1, 0)},
		gate: make(chan struct{})}
	e := &testEngine{Fake: &docker.Fake{LogTTY: true, LogSource: ttySource}}
	c, _, requester, logs := agentWithRequests(t, e, 5*time.Second, withWindow(f))
	release := sync.OnceFunc(func() { close(f.gate) })
	t.Cleanup(release) // a failing case must not leave four workers parked on the gate
	subject := rpcSubject(t, subjects.AgentRPCStatsWindow, testHost)

	held := make([]*nats.Subscription, 0, windowConcurrency)
	for i := 0; i < windowConcurrency; i++ {
		inbox := nats.NewInbox() // one inbox per request: allow_responses admits one reply each (F9)
		sub, err := requester.SubscribeSync(inbox)
		if err != nil {
			t.Fatalf("subscribe %s: %v", inbox, err)
		}
		held = append(held, sub)
		if err := requester.PublishRequest(subject, inbox, windowReq(runningID)); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	eventually(t, 2*time.Second, "windowConcurrency reads in flight", func() bool { return f.reads.Load() == windowConcurrency })

	start := time.Now()
	msg, err := requester.Request(subject, windowReq(runningID), 2*time.Second)
	if elapsed := time.Since(start); err != nil || elapsed > time.Second {
		t.Fatalf("request past the bound: %v after %v, want an immediate reply\n%s", err, elapsed, logs)
	}
	if over := decodeWindow(t, msg.Data); over.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED ||
		over.GetErrorMessage() != "stream limit exceeded" || len(over.GetSamples()) != 0 {
		t.Errorf("reply past the bound %v, want LIMIT_EXCEEDED, its fixed text and no samples", over)
	}
	if n := f.reads.Load(); n != windowConcurrency {
		t.Errorf("source saw %d reads, want %d: the refused request must not read", n, windowConcurrency)
	}
	tail, err := requester.Request(rpcSubject(t, subjects.AgentRPCLogsTail, testHost), tailReq(stoppedID, 0), 2*time.Second)
	if err != nil {
		t.Fatalf("rpc.logs.tail while windows are held: %v\n%s", err, logs)
	}
	if r := decodeTail(t, tail.Data); r.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		t.Errorf("rpc.logs.tail answered %v while windows were held, want UNSPECIFIED: the pools are separate", r)
	}

	release()
	for i, sub := range held {
		m, err := sub.NextMsg(2 * time.Second)
		if err != nil {
			t.Fatalf("held request %d: %v", i, err)
		}
		if r := decodeWindow(t, m.Data); r.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || len(r.GetSamples()) != 1 {
			t.Errorf("held request %d answered %v, want UNSPECIFIED with 1 sample", i, r)
		}
	}
	msg, err = requester.Request(subject, windowReq(runningID), 2*time.Second)
	if err != nil {
		t.Fatalf("fresh request after release: %v", err)
	}
	if r := decodeWindow(t, msg.Data); r.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		t.Errorf("fresh request answered %v first try, want UNSPECIFIED: every slot is released before its reply", r)
	}
	assertNoFatal(t, c)
}
