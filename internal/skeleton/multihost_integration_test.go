//go:build integration

package skeleton

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// requireRunningService returns the id of the one running container of service in the
// docker-observability project, or skips as blocked: no test starts the stack or picks its
// profile (spec L1-M1-I07 D14; L1-M1-X05 reuses it, H1).
func requireRunningService(t *testing.T, service string) string {
	t.Helper()
	requireTool(t, "docker")
	// oneoff=False: a `compose run` container of the same service (L1-M2-X07's duplicate agent) never
	// makes the lookup ambiguous (spec L1-M2-X07 D12).
	out, code := runCmd(t, repoRoot(t), nil, "docker", "ps", "-q",
		"--filter", "label=com.docker.compose.project=docker-observability", "--filter", "label=com.docker.compose.service="+service,
		"--filter", "label=com.docker.compose.oneoff=False")
	id := strings.TrimSpace(out)
	if code != 0 || id == "" || strings.ContainsAny(id, " \n") {
		t.Skipf("blocked: no single running %s container of the docker-observability project — make up first (agent_02: COMPOSE_PROFILES=multihost make up)", service)
	}
	return id
}

// T11 (L1-M1-I07 AC4, D6, D7; invariant 7): on the multihost stack each agent is connected on its
// own user key with its own host: tag, every connection is in APP, and each host's containers.list
// subject is subscribed by exactly one connection, its own agent's. Only derived names and counts
// are printed, never the connz body (G3).
func TestMultihostAgentsConnectLive(t *testing.T) {
	hosts := []string{"host_01", "host_02"}
	ids, subject := map[string]liveIdentity{}, map[string]string{}
	for _, h := range hosts {
		ids[h] = credsIdentity(t, natstest.LiveCreds(t, "agent-"+h))
		s, err := subjects.AgentRPCContainersList(h)
		if err != nil {
			t.Fatalf("building %s's containers.list subject: %v", h, err)
		}
		subject[h] = s
	}
	requireRunningService(t, "agent_02")
	nats := requireRunningService(t, "nats")
	if ids["host_01"].user == ids["host_02"].user || ids["host_01"].account != ids["host_02"].account {
		t.Fatal("agent-host_01.creds and agent-host_02.creds must carry distinct user keys in one account: is HOSTCTL_STATE_DIR one hostctl state? run make up")
	}
	type conn struct {
		AuthorizedUser string   `json:"authorized_user"`
		Account        string   `json:"account"`
		Tags           []string `json:"tags"`
		Subscriptions  []string `json:"subscriptions_list"` // connz subs=1 (spec §7 F11)
	}
	var conns []conn
	var report []string
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		body, code := runCmd(t, repoRoot(t), nil, "docker", "exec", nats, "wget", "-q", "-O", "-", "http://127.0.0.1:8222/connz?auth=true&subs=1&limit=1024")
		start := strings.Index(body, "{")
		var connz struct {
			Connections []conn `json:"connections"`
		}
		if code != 0 || start < 0 || json.Unmarshal([]byte(body[start:]), &connz) != nil {
			t.Fatalf("reading connz in the nats container failed (exit %d); its body is never printed", code)
		}
		conns = connz.Connections
		pass, inApp := true, true
		report = report[:0]
		for _, c := range conns {
			inApp = inApp && c.Account == ids["host_01"].account
		}
		for _, h := range hosts {
			own, subscribers, ownSubscribes := 0, 0, false
			for _, c := range conns {
				mine := c.AuthorizedUser == ids[h].user && slices.Contains(c.Tags, "host:"+h)
				if mine {
					own++
				}
				if slices.Contains(c.Subscriptions, subject[h]) {
					subscribers++
					ownSubscribes = ownSubscribes || mine
				}
			}
			pass = pass && own == 1 && subscribers == 1 && ownSubscribes
			report = append(report, fmt.Sprintf("agent-%s: %d own connection(s), %d containers.list subscriber(s), own agent among them %v", h, own, subscribers, ownSubscribes))
		}
		report = append(report, fmt.Sprintf("all %d connections in APP %v", len(conns), inApp))
		if (pass && inApp) || time.Now().After(deadline) {
			if !pass || !inApp {
				t.Fatalf("connz: %s; want each agent on exactly one connection with its own key and host: tag, the only subscriber to its containers.list, all in APP",
					strings.Join(report, "; "))
			}
			break
		}
	}
	t.Logf("connz: %s", strings.Join(report, "; "))
}

// rejectedLine is the backend's "telemetry rejected" JSON line, this suite's live observable for a
// counted rejection (spec L1-M1-X05 D7). telemetry_rejected_total (L1-M2-X06) carries the same
// counts; L1-M5-X12 checks scope §6.1 against the metric (spec L1-M2-X06 D13).
type rejectedLine struct {
	Msg           string `json:"msg"`
	HostID        string `json:"host_id"`
	Kind          string `json:"kind"`
	Reason        string `json:"reason"`
	Rejected      uint64 `json:"rejected"`
	RejectedTotal uint64 `json:"rejected_total"`
}

// daemonNow is the Docker daemon's clock in RFC 3339, so a docker logs --since window has no
// host/VM skew (spec D8, §7 F7).
func daemonNow(t *testing.T) string {
	t.Helper()
	out, code := runCmd(t, repoRoot(t), nil, "docker", "info", "--format", "{{.SystemTime}}")
	for _, line := range strings.Split(out, "\n") { // CombinedOutput: skip any stderr warning line
		s := strings.TrimSpace(line)
		if _, err := time.Parse(time.RFC3339Nano, s); code == 0 && err == nil {
			return s
		}
	}
	t.Fatalf("docker info printed no daemon SystemTime (exit %d)", code)
	return ""
}

// backendRejections returns the "telemetry rejected" lines the backend container id logged since
// the daemon time since. Only the parsed fields are ever used; no other line is printed.
func backendRejections(t *testing.T, id, since string) []rejectedLine {
	t.Helper()
	out, code := runCmd(t, repoRoot(t), nil, "docker", "logs", "--since", since, id)
	if code != 0 {
		t.Fatalf("docker logs of the backend failed (exit %d)", code)
	}
	var lines []rejectedLine
	for _, s := range strings.Split(out, "\n") {
		var l rejectedLine
		if i := strings.Index(s, "{"); i >= 0 && json.Unmarshal([]byte(s[i:]), &l) == nil && l.Msg == "telemetry rejected" {
			lines = append(lines, l)
		}
	}
	return lines
}

// centrifugoHistory reads channel's history through Centrifugo's server API: the publication count
// (limit 10, since limit 0 returns none) and the stream offset (spec D9, §7 F1, F2). A transport
// failure is returned; an HTTP or API error is fatal. Neither the key nor a body is printed (G3).
func centrifugoHistory(t *testing.T, base, key, channel string) (pubs int, offset uint64, err error) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"channel": channel, "limit": 10})
	if err != nil {
		t.Fatalf("encoding a history request: %v", err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/history", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("building a history request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", key)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	var r struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
		Result struct {
			Publications []json.RawMessage `json:"publications"`
			Offset       uint64            `json:"offset"`
		} `json:"result"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&r) != nil {
		t.Fatalf("Centrifugo history: HTTP %d or an unreadable body (never printed); is CENTRIFUGO_API_KEY this stack's?", resp.StatusCode)
	}
	if r.Error != nil {
		t.Fatalf("Centrifugo history: API error %d %q (101: the API key; 108: a namespace without history)", r.Error.Code, r.Error.Message)
	}
	return len(r.Result.Publications), r.Result.Offset, nil
}

// x05LogBatch is a one-entry LogBatch whose batch and entry name hostID and cid.
func x05LogBatch(t *testing.T, hostID, cid, generation string) []byte {
	t.Helper()
	now := time.Now().UnixNano()
	data, err := proto.Marshal(&messagingv1.LogBatch{
		SchemaVersion: 1, BatchId: "x05-" + randomHex(t, 8), HostId: hostID, ContainerId: cid,
		StreamGeneration: generation, IngestTimestampUnixNano: now,
		Entries: []*messagingv1.LogEntry{{
			Sequence: 0, ContainerId: cid, TimestampUnixNano: now, Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte("x05"),
		}},
	})
	if err != nil {
		t.Fatalf("marshalling a LogBatch: %v", err)
	}
	return data
}

// T3 (L1-M1-X05 AC4, AC6; invariant 8) — a rogue payload. agent-host_02's own identity publishes a
// LogBatch naming host_01 on host_02's own logs subject: NATS accepts it (a PubAck; grants cannot
// see payloads), the live backend rejects it as host_mismatch and logs the count under host_02, the
// sender, and neither the claimed nor the subject's channel holds it, while an honest host_02 batch
// does reach its channel (spec D7–D9). The rogue batch is resent every 5s for up to 75s, which
// waits out the backend's once-a-minute log limiter on a re-run (D8).
func TestRoguePayloadRejectedLive(t *testing.T) {
	const sender, claimed = "host_02", "host_01"
	creds, ca := natstest.LiveCreds(t, "agent-"+sender), natstest.LiveCA(t)
	requireRunningService(t, "agent_02")
	backend := requireRunningService(t, "backend")
	key := natstest.LiveEnv(t, "CENTRIFUGO_API_KEY")
	if key == "" {
		t.Skip("blocked: no CENTRIFUGO_API_KEY in the env or .env — cp .env.example .env, then make up")
	}
	addr := natstest.LiveEnv(t, "PUBLISH_ADDR")
	if addr == "" {
		addr = "127.0.0.1"
	}
	api := "http://" + net.JoinHostPort(addr, "8000") + "/api"
	channel := func(h, cid string) string { return "logs:" + h + ":" + cid } // a Centrifugo channel, not a NATS subject
	cidR, cidC := randomHex(t, 32), randomHex(t, 32)
	if _, _, err := centrifugoHistory(t, api, key, channel(sender, cidC)); err != nil {
		t.Skipf("blocked: Centrifugo's server API on %s:8000 is unreachable — make up first (%v)", addr, err)
	}
	inbox, err := subjects.InboxPrefix(sender)
	if err != nil {
		t.Fatalf("building %s's inbox prefix: %v", sender, err)
	}
	rogueSubject, err := subjects.TelemetryLogs(sender, cidR)
	if err != nil {
		t.Fatalf("building the rogue subject: %v", err)
	}
	honestSubject, err := subjects.TelemetryLogs(sender, cidC)
	if err != nil {
		t.Fatalf("building the honest subject: %v", err)
	}
	nc, err := nats.Connect(natstest.LiveURL, nats.Name("x05-rogue"), nats.UserCredentials(creds), nats.RootCAs(ca),
		nats.CustomInboxPrefix(inbox), nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatalf("connecting as agent-%s: %v", sender, err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	gen := "x05-" + randomHex(t, 8)
	rogue, honest := x05LogBatch(t, claimed, cidR, gen), x05LogBatch(t, sender, cidC, gen)
	publish := func(subject string, data []byte, what string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := js.Publish(ctx, subject, data); err != nil {
			t.Fatalf("publishing the %s batch on %s's own logs subject: %v; want a PubAck", what, sender, err)
		}
	}

	t0, start, sent := daemonNow(t), time.Now(), 0
	var got *rejectedLine
	for next := start; ; time.Sleep(time.Second) {
		if !time.Now().Before(next) {
			publish(rogueSubject, rogue, "rogue")
			sent, next = sent+1, time.Now().Add(5*time.Second)
		}
		for _, l := range backendRejections(t, backend, t0) {
			if l.HostID == sender && l.Kind == "logs" && l.Reason == "host_mismatch" && l.Rejected >= 1 && l.RejectedTotal >= l.Rejected {
				got = &l
			}
		}
		if got != nil {
			break
		}
		if time.Since(start) > 75*time.Second {
			t.Fatalf("no \"telemetry rejected\" line with host_id=%s kind=logs reason=host_mismatch within 75s of %d rogue publish(es)", sender, sent)
		}
	}
	waited := time.Since(start).Round(time.Second)

	publish(honestSubject, honest, "honest")
	controlPubs := 0
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		n, _, err := centrifugoHistory(t, api, key, channel(sender, cidC))
		if err != nil {
			t.Fatalf("Centrifugo history: %v", err)
		}
		if controlPubs = n; n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the honest %s batch never reached logs:%s:<control cid> within 10s, so an empty rogue channel would prove nothing", sender, sender)
		}
	}
	for _, pause := range []time.Duration{0, 2 * time.Second} { // the re-check catches a resend still in flight (R4)
		time.Sleep(pause)
		for _, h := range []string{claimed, sender} {
			n, off, err := centrifugoHistory(t, api, key, channel(h, cidR))
			if err != nil {
				t.Fatalf("Centrifugo history: %v", err)
			}
			if n != 0 || off != 0 {
				t.Errorf("logs:%s:<rogue cid> holds %d publication(s) at offset %d; want none", h, n, off)
			}
		}
	}
	t.Logf("%d rogue publish(es), each PubAcked; \"telemetry rejected\" host_id=%s reason=host_mismatch rejected=%d rejected_total=%d after %v; honest control: %d publication(s); rogue channels empty",
		sent, got.HostID, got.Rejected, got.RejectedTotal, waited, controlPubs)
}
