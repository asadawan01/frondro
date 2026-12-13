package jetstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/lanes"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Every case here runs the in-process JetStream server of probe_test.go: an admin that
// provisions OBS_LOGS with its real subject filter and duplicate_window, a backend user
// carrying exactly users.backend's JetStream grants, and a user with no $JS.API grant. No
// compose, no Docker, no network (spec MVP-M2-B05 §10).
const (
	testHost      = "host_01"
	testContainer = "b1c2d3e4f5a60718293a4b5c6d7e8f90b1c2d3e4f5a60718293a4b5c6d7e8f90"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// records counts the JSON log lines whose msg field is want.
func records(logs *syncBuffer, want string) int {
	n := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `"msg":"`+want+`"`) {
			n++
		}
	}
	return n
}

func logsSubject(t *testing.T) string {
	t.Helper()
	s, err := subjects.TelemetryLogs(testHost, testContainer)
	if err != nil {
		t.Fatalf("building the logs subject: %v", err)
	}
	return s
}

// logBatch builds a LogBatch of n entries as the agent's batcher would emit it.
func logBatch(id string, n int) *messagingv1.LogBatch {
	b := &messagingv1.LogBatch{
		SchemaVersion: 1, BatchId: id, HostId: testHost, ContainerId: testContainer,
		StreamGeneration: "gen-01", FirstSequence: 0, LastSequence: uint64(n - 1), //nolint:gosec // G115: test fixture
		IngestTimestampUnixNano: time.Unix(1_700_000_000, 0).UnixNano(),
	}
	for i := 0; i < n; i++ {
		b.Entries = append(b.Entries, &messagingv1.LogEntry{
			Sequence: uint64(i), ContainerId: testContainer, //nolint:gosec // G115: test fixture
			Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte(fmt.Sprintf("%s-line-%d", id, i)),
		})
	}
	return b
}

func publishRaw(t *testing.T, js natsjs.JetStream, data []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.Publish(ctx, logsSubject(t), data); err != nil {
		t.Fatalf("publishing to %s: %v", StreamLogs, err)
	}
}

func publishBatch(t *testing.T, js natsjs.JetStream, id string, entries int) {
	t.Helper()
	data, err := proto.Marshal(logBatch(id, entries))
	if err != nil {
		t.Fatalf("marshalling %s: %v", id, err)
	}
	publishRaw(t, js, data)
}

// backendConn connects as user through natsclient, so the custom inbox prefix the grant
// covers is the one the pull consumer replies on.
func backendConn(t *testing.T, s *authServer, user string) *nats.Conn {
	t.Helper()
	c, err := natsclient.Connect(context.Background(), natsclient.Options{
		URLs: []string{s.ClientURL()}, CredsFile: s.creds[user], RequesterID: "backend-test",
	})
	if err != nil {
		t.Fatalf("natsclient.Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	for deadline := time.Now().Add(5 * time.Second); !c.Connected(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("natsclient did not connect")
		}
	}
	return c.Conn()
}

// membership is a map-backed admission.Membership, so these cases need not import internal/hosts
// (spec L1-M1-B03 §7 gotcha 6). Its first failFirst calls answer a registry failure (D4).
type membership struct {
	mu        sync.Mutex
	hosts     map[string]bool
	failFirst int
}

var errRegistryDown = errors.New("registry unavailable")

func (m *membership) Registered(_ context.Context, hostID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failFirst > 0 {
		m.failFirst--
		return false, errRegistryDown
	}
	return m.hosts[hostID], nil
}

// registeredOnly is every harness's default registry: host_01 alone, so host_02 stays
// unregistered everywhere and B02's spoof rows still guard the Match-first order (D8).
func registeredOnly() *membership { return &membership{hosts: map[string]bool{testHost: true}} }

// twoHosts registers host_01 and host_02, for spec L1-M2-B09's isolation cases.
func twoHosts() *membership {
	return &membership{hosts: map[string]bool{testHost: true, spoofHost: true}}
}

// laneDefaults fills the three lane bounds both harnesses require (spec L1-M2-B09 §8 step 6):
// 8 lanes, MaxDeliver 20 and a 200ms NakDelay.
func laneDefaults(hostLanes, maxDeliver *int, nakDelay *time.Duration) {
	if *hostLanes == 0 {
		*hostLanes = 8
	}
	if *maxDeliver == 0 {
		*maxDeliver = 20
	}
	if *nakDelay == 0 {
		*nakDelay = 200 * time.Millisecond
	}
}

// publishBatchFor publishes a one-entry batch on host's own logs subject (host_02 with
// spoofContainer) and returns its stream sequence.
func publishBatchFor(t *testing.T, js natsjs.JetStream, host, id string) uint64 {
	t.Helper()
	container := testContainer
	if host == spoofHost {
		container = spoofContainer
	}
	b := logBatch(id, 1)
	b.HostId, b.ContainerId, b.Entries[0].ContainerId = host, container, container
	subject, err := subjects.TelemetryLogs(host, container)
	if err != nil {
		t.Fatalf("building %s's logs subject: %v", host, err)
	}
	return publishSeq(t, js, subject, b)
}

// requireSeparateLanes is every two-host case's precondition (spec L1-M2-B09 D3).
func requireSeparateLanes(t *testing.T, n int) {
	t.Helper()
	if a, b := lanes.Index(testHost, n), lanes.Index(spoofHost, n); a == b {
		t.Fatalf("precondition: %s and %s share lane %d of %d", testHost, spoofHost, a, n)
	}
}

// harness starts the server, provisions OBS_LOGS and builds a LogsConsumer over the backend
// grant. Zero-valued cfg fields take test defaults; Metrics, Pending and Logger are supplied.
func harness(t *testing.T, cfg LogsConsumerConfig) (*LogsConsumer, *metrics.Backend, natsjs.JetStream, *syncBuffer) {
	t.Helper()
	s := startJetStream(t, true)
	js := admin(t, s)
	createStream(t, js, StreamLogs, subjects.TelemetryLogsAll)

	m, logs := metrics.NewBackend(), &syncBuffer{}
	if cfg.Handler == nil {
		cfg.Handler = func(context.Context, subjects.Telemetry, *messagingv1.LogBatch, *natsjs.MsgMetadata) error {
			return nil
		}
	}
	if cfg.MaxAckPending == 0 {
		cfg.MaxAckPending = 16
	}
	if cfg.PullMaxMessages == 0 {
		cfg.PullMaxMessages = 8
	}
	laneDefaults(&cfg.HostLanes, &cfg.MaxDeliver, &cfg.NakDelay)
	cfg.Metrics, cfg.Pending = m, NewPendingTracker(m.JetStreamConsumerPending)
	cfg.Logger = logging.New(logs, slog.LevelDebug)
	cfg.Rejections = admission.NewRejections(admission.RejectionsConfig{Logger: cfg.Logger})
	if cfg.Membership == nil {
		cfg.Membership = registeredOnly()
	}
	c, err := NewLogsConsumer(backendConn(t, s, backendUser), cfg)
	if err != nil {
		t.Fatalf("NewLogsConsumer: %v", err)
	}
	return c, m, js, logs
}

func startConsumer(t *testing.T, c *LogsConsumer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
}

func stopConsumer(t *testing.T, c *LogsConsumer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Stop(ctx); err != nil {
		t.Errorf("Stop: %v", err)
	}
}

func consumerInfo(t *testing.T, js natsjs.JetStream) *natsjs.ConsumerInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cons, err := js.Consumer(ctx, StreamLogs, ConsumerLogs)
	if err != nil {
		t.Fatalf("consumer lookup: %v", err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	return info
}

func awaitInfo(t *testing.T, js natsjs.JetStream, within time.Duration, what string, ok func(*natsjs.ConsumerInfo) bool) {
	t.Helper()
	var last *natsjs.ConsumerInfo
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if last = consumerInfo(t, js); ok(last) {
			return
		}
	}
	t.Fatalf("%s: not true within %v (num_pending %d, num_ack_pending %d)", what, within, last.NumPending, last.NumAckPending)
}

func await(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("%s: not true within %v", what, within)
}

// ownedGoroutines counts the live goroutines whose stack belongs to LogsConsumer or to a lane
// Set, whose workers it starts and joins (spec L1-M2-B09 §6.3). The embedded nats-server keeps
// its own per-consumer goroutines alive for as long as the durable exists, so a raw
// runtime.NumGoroutine() delta cannot measure this package's ownership.
func ownedGoroutines() int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	count := 0
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, "jetstream.(*LogsConsumer)") || strings.Contains(g, "lanes.(*Set)") {
			count++
		}
	}
	return count
}

func receive[T any](t *testing.T, ch <-chan T, within time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(within):
		t.Fatalf("%s: nothing received within %v", what, within)
		var zero T
		return zero
	}
}

// T1 — the constructor validates its collaborators and does no I/O: a rejected configuration
// leaves no durable behind (spec AC2, AC4; D3, D15).
func TestNewLogsConsumerValidation(t *testing.T) {
	s := startJetStream(t, true)
	js := admin(t, s)
	createStream(t, js, StreamLogs, subjects.TelemetryLogsAll)
	conn := backendConn(t, s, backendUser)
	m := metrics.NewBackend()
	valid := LogsConsumerConfig{
		Handler: NewLogHandler(nil), Metrics: m, Pending: NewPendingTracker(m.JetStreamConsumerPending),
		Rejections: admission.NewRejections(admission.RejectionsConfig{}), Membership: registeredOnly(),
		MaxAckPending: 8, PullMaxMessages: 4, HostLanes: 8, MaxDeliver: 20, NakDelay: time.Second,
	}

	for _, row := range []struct {
		name   string
		nc     *nats.Conn
		mutate func(*LogsConsumerConfig)
	}{
		{"nil_connection", nil, func(*LogsConsumerConfig) {}},
		{"nil_handler", conn, func(c *LogsConsumerConfig) { c.Handler = nil }},
		// spec L1-M2-B09 D18: each lane bound is required, with no default.
		{"host_lanes_zero", conn, func(c *LogsConsumerConfig) { c.HostLanes = 0 }},
		{"max_deliver_one", conn, func(c *LogsConsumerConfig) { c.MaxDeliver = 1 }},
		{"nak_delay_zero", conn, func(c *LogsConsumerConfig) { c.NakDelay = 0 }},
	} {
		t.Run(row.name, func(t *testing.T) {
			cfg := valid
			row.mutate(&cfg)
			c, err := NewLogsConsumer(row.nc, cfg)
			if err == nil || c != nil {
				t.Fatalf("NewLogsConsumer = %v, %v; want a validation error and no consumer", c, err)
			}
		})
	}

	if _, err := NewLogsConsumer(conn, valid); err != nil {
		t.Fatalf("NewLogsConsumer rejected the valid configuration: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.Consumer(ctx, StreamLogs, ConsumerLogs); !errors.Is(err, natsjs.ErrConsumerNotFound) {
		t.Errorf("consumer lookup after the rejected constructions: %v, want ErrConsumerNotFound", err)
	}
}

// T2 — the durable is created under exactly the committed backend grant, with explicit acks,
// deliver-all and no filter subject. The elapsed check is the D5 evidence: a non-empty
// FilterSubject makes CONSUMER.CREATE seven tokens, which the grant denies by returning
// nothing at all, so the create would burn the whole context instead of failing (spec AC2, AC3).
func TestStartCreatesDurableUnderBackendGrant(t *testing.T) {
	c, _, js, _ := harness(t, LogsConsumerConfig{MaxAckPending: 7, PullMaxMessages: 3})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start under the backend grant: %v", err)
	}
	elapsed := time.Since(start)
	defer stopConsumer(t, c)

	info := consumerInfo(t, js)
	if info.Name != ConsumerLogs || info.Stream != StreamLogs ||
		info.Config.AckPolicy != natsjs.AckExplicitPolicy || info.Config.DeliverPolicy != natsjs.DeliverAllPolicy ||
		info.Config.FilterSubject != "" || len(info.Config.FilterSubjects) != 0 || info.Config.MaxAckPending != 7 {
		t.Errorf("consumer %+v, want %s on %s with explicit ack, deliver-all, no filter and max_ack_pending 7",
			info.Config, ConsumerLogs, StreamLogs)
	}
	if elapsed > time.Second || elapsed > DefaultSetupTimeout {
		t.Errorf("Start took %v, want well inside DefaultSetupTimeout (%v)", elapsed, DefaultSetupTimeout)
	}
}

// T3 — Start is an upsert: a restart keeps the durable's creation time and its stored
// position, which is what makes the outage replay of AC1 resume rather than re-read (D8).
func TestStartIsIdempotent(t *testing.T) {
	seen := make(chan string, 4)
	c, _, js, _ := harness(t, LogsConsumerConfig{Handler: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
		seen <- b.GetBatchId()
		return nil
	}})

	startConsumer(t, c)
	publishBatch(t, js, "batch-1", 1)
	if id := receive(t, seen, 10*time.Second, "the first batch"); id != "batch-1" {
		t.Fatalf("handler saw %q, want batch-1", id)
	}
	awaitInfo(t, js, 10*time.Second, "the first batch acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	before := consumerInfo(t, js)
	stopConsumer(t, c)

	startConsumer(t, c)
	defer stopConsumer(t, c)
	after := consumerInfo(t, js)
	if !after.Created.Equal(before.Created) || after.Delivered.Stream != before.Delivered.Stream ||
		after.Delivered.Consumer != before.Delivered.Consumer || after.AckFloor.Stream != before.AckFloor.Stream {
		t.Errorf("after a restart created %v delivered %+v ack floor %+v; want %v / %+v / %+v unchanged",
			after.Created, after.Delivered, after.AckFloor, before.Created, before.Delivered, before.AckFloor)
	}
}

// T4 — the Done-when clause's first half: batches are decoded, handed to the handler in
// publish order with their entries intact, and acked explicitly (spec AC1, AC4).
func TestConsumeDecodesAndAcksInOrder(t *testing.T) {
	got := make(chan *messagingv1.LogBatch, 8)
	c, _, js, _ := harness(t, LogsConsumerConfig{Handler: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
		got <- b
		return nil
	}})
	startConsumer(t, c)
	defer stopConsumer(t, c)

	ids := []string{"batch-1", "batch-2", "batch-3"}
	for i, id := range ids {
		publishBatch(t, js, id, i+1)
	}
	for i, want := range ids {
		b := receive(t, got, 10*time.Second, "batch "+want)
		entries := b.GetEntries()
		if b.GetBatchId() != want || len(entries) != i+1 || b.GetContainerId() != testContainer ||
			string(entries[0].GetData()) != want+"-line-0" {
			t.Fatalf("delivery %d: batch %q with %d entries, want %q with %d and its payload intact",
				i, b.GetBatchId(), len(entries), want, i+1)
		}
	}
	awaitInfo(t, js, 10*time.Second, "all three batches acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
}

// T5 — a handler error is retried after the delay: the same batch_id comes back as delivery 2 no
// sooner than NakDelay after the first call returned (spec L1-M2-B09 AC1 "redelivered after the
// delay"), the redelivery counter moves once (from per-message NumDelivered, never from
// ConsumerInfo.NumRedelivered), and the retry is acked (spec AC4, AC5; D4, D7).
func TestHandlerErrorRedeliversAndCounts(t *testing.T) {
	const nakDelay = 500 * time.Millisecond
	type delivery struct {
		id      string
		n       uint64
		entered time.Time
	}
	deliveries := make(chan delivery, 8)
	var calls atomic.Int32
	var firstReturned atomic.Int64
	c, m, js, _ := harness(t, LogsConsumerConfig{
		AckWait: 5 * time.Second, NakDelay: nakDelay,
		Handler: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, md *natsjs.MsgMetadata) error {
			deliveries <- delivery{b.GetBatchId(), md.NumDelivered, time.Now()}
			if calls.Add(1) == 1 {
				firstReturned.Store(time.Now().UnixNano())
				return errors.New("handler refused the first delivery")
			}
			return nil
		},
	})
	startConsumer(t, c)
	defer stopConsumer(t, c)

	publishBatch(t, js, "batch-redelivered", 2)
	first := receive(t, deliveries, 10*time.Second, "the first delivery")
	second := receive(t, deliveries, 10*time.Second, "the redelivery")
	if first.id != "batch-redelivered" || first.n != 1 || second.id != first.id || second.n != 2 {
		t.Errorf("deliveries %+v then %+v, want the same batch_id with num_delivered 1 then 2", first, second)
	}
	if gap := second.entered.Sub(time.Unix(0, firstReturned.Load())); gap < nakDelay-50*time.Millisecond {
		t.Errorf("the redelivery entered %v after the failure returned, want at least NakDelay %v", gap, nakDelay)
	}
	awaitInfo(t, js, 10*time.Second, "the redelivery acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	if got := m.JetStreamConsumerRedeliveriesTotal.Value(); got != 1 {
		t.Errorf("jetstream_consumer_redeliveries_total = %d, want exactly 1", got)
	}
}

// T6 — an undecodable payload is terminal: the handler never sees it, it is logged once, it is
// not redelivered after AckWait, and the durable keeps moving (spec AC4; D4, R2).
func TestUndecodableBatchIsTerminated(t *testing.T) {
	seen := make(chan string, 8)
	c, _, js, logs := harness(t, LogsConsumerConfig{
		AckWait: 500 * time.Millisecond,
		Handler: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			seen <- b.GetBatchId()
			return nil
		},
	})
	startConsumer(t, c)
	defer stopConsumer(t, c)

	publishRaw(t, js, []byte{0xff, 0xff, 0xff, 0xff, 0xff}) // never a LogBatch: the tag varint overflows
	publishBatch(t, js, "batch-after-poison", 1)

	if id := receive(t, seen, 10*time.Second, "the batch after the poison message"); id != "batch-after-poison" {
		t.Fatalf("handler saw %q, want only batch-after-poison", id)
	}
	// Two AckWait windows: a Term that did not take would have redelivered and logged again.
	time.Sleep(1500 * time.Millisecond)
	if n := records(logs, "undecodable log batch terminated"); n != 1 {
		t.Errorf("%d undecodable-batch error records after two AckWait windows, want exactly 1", n)
	}
	select {
	case id := <-seen:
		t.Errorf("handler was called again with %q; an undecodable payload must never reach it", id)
	default:
	}
	awaitInfo(t, js, 10*time.Second, "the stream fully consumed", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
}

// T7 — AC1's outage clause as D9 reads it: everything published while the consumer was down is
// delivered from the stored position after a restart, and nothing already acked comes back.
// MaxAckPending 64 over 8 lanes queues 8 per lane, so the 5-batch replay fits host_01's lane: a
// burst beyond a lane's depth overflows and is redelivered at the tail (spec L1-M2-B09 D5, D6).
func TestOutageReplayFromStoredPosition(t *testing.T) {
	seen := make(chan string, 16)
	c, _, js, _ := harness(t, LogsConsumerConfig{MaxAckPending: 64, Handler: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
		seen <- b.GetBatchId()
		return nil
	}})

	startConsumer(t, c)
	for _, id := range []string{"pre-1", "pre-2"} {
		publishBatch(t, js, id, 1)
		if got := receive(t, seen, 10*time.Second, id); got != id {
			t.Fatalf("before the outage the handler saw %q, want %q", got, id)
		}
	}
	awaitInfo(t, js, 10*time.Second, "both pre-outage batches acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	stopConsumer(t, c)

	want := []string{"out-1", "out-2", "out-3", "out-4", "out-5"}
	for _, id := range want {
		publishBatch(t, js, id, 1)
	}
	startConsumer(t, c)
	defer stopConsumer(t, c)
	for _, id := range want {
		if got := receive(t, seen, 15*time.Second, "outage batch "+id); got != id {
			t.Fatalf("after the restart the handler saw %q, want %q in publish order", got, id)
		}
	}
	time.Sleep(300 * time.Millisecond)
	select {
	case id := <-seen:
		t.Errorf("an already-acked batch %q was redelivered after the restart", id)
	default:
	}
}

// peakAdd adds d to n and raises peak to the result, lock-free.
func peakAdd(n, peak *atomic.Int32, d int32) {
	v := n.Add(d)
	for old := peak.Load(); v > old && !peak.CompareAndSwap(old, v); old = peak.Load() {
	}
}

// J4 (spec L1-M2-B09; replaces MVP-M2-B05 T8) — serial per host, parallel across hosts, and
// invariant 5 still measured: two hosts on separate lanes, ten batches each, interleaved. Each
// host's batches run one at a time in publish order (AC1's order leg) while both lanes run at
// once, and with every call held the server never has more than MaxAckPending unacked while a
// backlog remains (AC1, AC2; D4, D6, D14). MaxAckPending 2 over 2 lanes gives a depth of 1, so a
// lane holds its whole share of the window and no batch can overflow and be reordered.
func TestLanesSerialPerHostParallelAcrossHosts(t *testing.T) {
	const maxAckPending, hostLanes, perHost = 2, 2, 10
	requireSeparateLanes(t, hostLanes)
	release, entered := make(chan struct{}), make(chan struct{}, 4*perHost)
	var mu sync.Mutex
	order := map[string][]string{}
	var global, globalPeak atomic.Int32
	inFlight := map[string]*[2]atomic.Int32{testHost: {}, spoofHost: {}} // [in flight, peak]
	c, _, js, _ := harness(t, LogsConsumerConfig{
		MaxAckPending: maxAckPending, PullMaxMessages: maxAckPending, HostLanes: hostLanes, Membership: twoHosts(),
		Handler: func(_ context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			host := inFlight[src.HostID]
			peakAdd(&host[0], &host[1], 1)
			peakAdd(&global, &globalPeak, 1)
			mu.Lock()
			order[src.HostID] = append(order[src.HostID], b.GetBatchId())
			mu.Unlock()
			entered <- struct{}{}
			<-release
			host[0].Add(-1)
			global.Add(-1)
			return nil
		},
	})
	startConsumer(t, c)
	defer stopConsumer(t, c)
	var want []string
	for i := range perHost {
		want = append(want, fmt.Sprintf("b-%02d", i))
		publishBatchFor(t, js, testHost, want[i])
		publishBatchFor(t, js, spoofHost, want[i])
	}
	receive(t, entered, 10*time.Second, "the first lane's call")
	receive(t, entered, 10*time.Second, "the second lane's call, while the first is held")

	peakAck, sawBacklog := 0, false
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		info := consumerInfo(t, js)
		peakAck = max(peakAck, info.NumAckPending)
		sawBacklog = sawBacklog || info.NumPending > 0
	}
	if peakAck > maxAckPending || !sawBacklog {
		t.Errorf("peak num_ack_pending %d with a backlog observed = %v; want at most %d while messages are still pending",
			peakAck, sawBacklog, maxAckPending)
	}
	close(release)
	awaitInfo(t, js, 15*time.Second, "all twenty batches acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	mu.Lock()
	defer mu.Unlock()
	for _, host := range []string{testHost, spoofHost} {
		if !slices.Equal(order[host], want) {
			t.Errorf("%s's batches ran in %v, want publish order %v", host, order[host], want)
		}
		if p := inFlight[host][1].Load(); p != 1 {
			t.Errorf("%s's peak concurrency %d, want 1: one host's batches are never in flight together", host, p)
		}
	}
	if p := globalPeak.Load(); p != 2 {
		t.Errorf("global peak concurrency %d, want 2: the two hosts' lanes run in parallel", p)
	}
}

// T9 — jetstream_consumer_pending reflects real backlog: positive while a backlog published
// before the consumer existed is draining, back to 0 once caught up (spec AC1, AC5; D6).
func TestPendingGaugeReflectsBacklog(t *testing.T) {
	release := make(chan struct{})
	done := make(chan string, 16)
	c, m, js, _ := harness(t, LogsConsumerConfig{
		MaxAckPending: 1, PullMaxMessages: 1, InfoInterval: 100 * time.Millisecond,
		Handler: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			<-release
			done <- b.GetBatchId()
			return nil
		},
	})
	for i := 0; i < 5; i++ {
		publishBatch(t, js, fmt.Sprintf("backlog-%d", i), 1)
	}

	startConsumer(t, c)
	await(t, 10*time.Second, "jetstream_consumer_pending positive while the backlog drains",
		func() bool { return m.JetStreamConsumerPending.Value() > 0 })
	close(release)
	for i := 0; i < 5; i++ {
		receive(t, done, 15*time.Second, fmt.Sprintf("backlog batch %d", i))
	}
	await(t, 15*time.Second, "jetstream_consumer_pending back to 0 once caught up",
		func() bool { return m.JetStreamConsumerPending.Value() == 0 })
	stopConsumer(t, c)
}

// T10 — the gauge is a sum across registered consumers, so MVP-M3-B13's events consumer adds
// to this one's reading instead of clobbering it (spec AC5; D6).
func TestPendingTrackerSumsConsumers(t *testing.T) {
	g := metrics.NewBackend().JetStreamConsumerPending
	tr := NewPendingTracker(g)
	for _, row := range []struct {
		consumer string
		pending  int64
		want     int64
	}{
		{ConsumerLogs, 3, 3},
		{ConsumerEvents, 4, 7},
		{ConsumerLogs, 0, 4},
	} {
		tr.Report(row.consumer, row.pending)
		if got := g.Value(); got != row.want {
			t.Errorf("after Report(%s, %d) the gauge is %d, want %d", row.consumer, row.pending, got, row.want)
		}
	}
}

// T11 — Stop drains rather than discards: it waits for the in-flight handler and, since
// L1-M2-B09 D17, for the two batches queued behind it on the host's lane; all three end acked in
// order instead of naked, the run context is cancelled (which is what makes a delivery during
// shutdown return unacked), nothing is consumed afterwards and no consumer or lane goroutine is
// left behind (spec AC4; D15; L1-M2-B09 AC7).
func TestStopDrainsAndJoins(t *testing.T) {
	release, entered, exited := make(chan struct{}), make(chan string, 8), make(chan struct{}, 8)
	var mu sync.Mutex
	var handlerCtx context.Context
	c, _, js, _ := harness(t, LogsConsumerConfig{Handler: func(ctx context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
		mu.Lock()
		handlerCtx = ctx
		mu.Unlock()
		entered <- b.GetBatchId()
		<-release
		exited <- struct{}{}
		return nil
	}})

	startConsumer(t, c)
	publishBatch(t, js, "in-flight", 1)
	receive(t, entered, 10*time.Second, "the in-flight handler call")
	if running := ownedGoroutines(); running == 0 {
		t.Fatal("no LogsConsumer goroutine is running while a handler is blocked in one")
	}
	publishBatch(t, js, "queued-1", 1)
	publishBatch(t, js, "queued-2", 1)
	awaitInfo(t, js, 10*time.Second, "both queued batches delivered behind the blocked one", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 3 && i.NumPending == 0
	})

	stopped := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		stopped <- c.Stop(ctx)
	}()
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned (%v) while the handler was still running; it must drain", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	for range 3 {
		receive(t, exited, 10*time.Second, "a drained handler call to return")
	}
	if err := receive(t, stopped, 15*time.Second, "Stop to return"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := drain(entered); !slices.Equal(got, []string{"queued-1", "queued-2"}) {
		t.Errorf("after the in-flight batch the handler saw %v, want the two queued batches in order", got)
	}

	awaitInfo(t, js, 10*time.Second, "the drained messages acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	mu.Lock()
	ctxErr := handlerCtx.Err()
	mu.Unlock()
	if ctxErr == nil {
		t.Error("the handler's context is still live after Stop; a delivery during shutdown would not return unacked")
	}

	publishBatch(t, js, "after-stop", 1)
	time.Sleep(500 * time.Millisecond)
	select {
	case id := <-entered:
		t.Errorf("batch %s, published after Stop, was delivered to the handler", id)
	default:
	}
	awaitInfo(t, js, 10*time.Second, "the post-stop batch left pending and unacked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumPending == 1 && i.NumAckPending == 0
	})
	await(t, 10*time.Second, "every LogsConsumer goroutine joined", func() bool { return ownedGoroutines() == 0 })
}

// T12 — a denied $JS.API request returns nothing at all, so the create runs to the deadline.
// DefaultSetupTimeout is what keeps that from hanging startup, and the failure is fatal to the
// caller rather than a silently idle consumer (spec AC2; D13).
func TestStartUnderDeniedGrantFailsInsideDeadline(t *testing.T) {
	s := startJetStream(t, true)
	js := admin(t, s)
	createStream(t, js, StreamLogs, subjects.TelemetryLogsAll)
	m := metrics.NewBackend()
	c, err := NewLogsConsumer(backendConn(t, s, deniedUser), LogsConsumerConfig{
		Handler: NewLogHandler(nil), Metrics: m, Pending: NewPendingTracker(m.JetStreamConsumerPending),
		Rejections: admission.NewRejections(admission.RejectionsConfig{}), Membership: registeredOnly(),
		MaxAckPending: 4, PullMaxMessages: 2, HostLanes: 8, MaxDeliver: 20, NakDelay: time.Second,
	})
	if err != nil {
		t.Fatalf("NewLogsConsumer: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = c.Start(ctx)
	if err == nil || time.Since(start) > 2*time.Second {
		t.Errorf("Start under a denied grant returned %v after %v, want an error inside the deadline", err, time.Since(start))
	}
	lookup, lcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer lcancel()
	if _, err := js.Consumer(lookup, StreamLogs, ConsumerLogs); !errors.Is(err, natsjs.ErrConsumerNotFound) {
		t.Errorf("consumer lookup after a denied create: %v, want ErrConsumerNotFound", err)
	}
}

// T12 (spec MVP-M2-B06) — the guard in its real position. The same batch is published twice
// under distinct Nats-Msg-Ids, so the stream's own publish-side duplicate_window cannot mask
// the test (B06 D6): the consumer delivers two messages, the guard delegates one and suppresses
// the other, and both ack rather than spending deliveries of the bounded MaxDeliver
// (spec MVP-M2-B06 AC1, AC2; D1, D12).
func TestDedupeSuppressesARedeliveredBatch(t *testing.T) {
	const batchID = "batch-published-twice"
	var calls atomic.Int32
	seen := make(chan string, 4)
	g, err := NewDedupe(DedupeConfig{
		Next: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			calls.Add(1)
			seen <- b.GetBatchId()
			return nil
		},
		MaxEntries: 128, Window: time.Minute,
	})
	if err != nil {
		t.Fatalf("NewDedupe: %v", err)
	}
	c, m, js, _ := harness(t, LogsConsumerConfig{Handler: g.Handler(), AckWait: 500 * time.Millisecond})
	startConsumer(t, c)
	defer stopConsumer(t, c)

	data, err := proto.Marshal(logBatch(batchID, 3))
	if err != nil {
		t.Fatalf("marshalling %s: %v", batchID, err)
	}
	for _, msgID := range []string{"publish-1", "publish-2"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := js.Publish(ctx, logsSubject(t), data, natsjs.WithMsgID(msgID))
		cancel()
		if err != nil {
			t.Fatalf("publishing %s: %v", msgID, err)
		}
	}

	if id := receive(t, seen, 10*time.Second, "the first delivery"); id != batchID {
		t.Fatalf("handler saw %q, want %q", id, batchID)
	}
	awaitInfo(t, js, 10*time.Second, "both messages consumed and acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0 && i.Delivered.Consumer >= 2
	})
	// Two AckWait windows: a suppression that naked instead of acking would come back here.
	time.Sleep(1500 * time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Errorf("wrapped handler called %d times, want exactly 1", n)
	}
	if got := m.JetStreamConsumerRedeliveriesTotal.Value(); got != 0 {
		t.Errorf("jetstream_consumer_redeliveries_total = %d, want 0: a suppressed duplicate acks", got)
	}
	if g.SeenLen() != 1 || g.MarkLen() != 1 {
		t.Errorf("SeenLen %d, MarkLen %d; want one entry in each", g.SeenLen(), g.MarkLen())
	}
	awaitInfo(t, js, 5*time.Second, "the durable still fully consumed", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
}

// The spoofing identity of spec L1-M1-B02 §10: host_02's own subject and container, while the
// legitimate traffic is host_01's.
const spoofHost = "host_02"

var spoofContainer = strings.Repeat("2", 64)

// spoofSubject builds host_02's subject with build. With refused it gains a sixth token: the
// stream filter and the agent grant still admit it, and the parser refuses it (spec L1-M1-B02
// §7 gotcha 3).
func spoofSubject(t *testing.T, build func(hostID, containerID string) (string, error), refused bool) string {
	t.Helper()
	s, err := build(spoofHost, spoofContainer)
	if err != nil {
		t.Fatalf("building the spoof subject: %v", err)
	}
	if refused {
		s += ".x"
	}
	return s
}

// publishSeq publishes m without a Nats-Msg-Id and returns its stream sequence.
func publishSeq(t *testing.T, js natsjs.JetStream, subject string, m proto.Message) uint64 {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("marshalling: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ack, err := js.Publish(ctx, subject, data)
	if err != nil {
		t.Fatalf("publishing to %s: %v", subject, err)
	}
	return ack.Sequence
}

// termAdvisories subscribes, as the unrestricted admin, to one durable's MSG_TERMINATED
// advisories and flushes first, so none is missed. It tells Term from Ack (no advisory) and
// from Nak-then-Term (deliveries == 2), which NumAckPending alone cannot (spec B02 §7 gotcha 1).
func termAdvisories(t *testing.T, js natsjs.JetStream, stream, consumer string) <-chan server.JSConsumerDeliveryTerminatedAdvisory {
	t.Helper()
	return advisories[server.JSConsumerDeliveryTerminatedAdvisory](t, js, server.JSAdvisoryConsumerMsgTerminatedPre, stream, consumer)
}

// advisories subscribes, as the admin, to one durable's advisories under prefix (MSG_NAKED,
// MAX_DELIVERIES, MSG_TERMINATED) and flushes first, so none is missed (spec L1-M2-B09 §7
// gotcha 5).
func advisories[T any](t *testing.T, js natsjs.JetStream, prefix, stream, consumer string) <-chan T {
	t.Helper()
	ch := make(chan T, 64)
	sub, err := js.Conn().Subscribe(prefix+"."+stream+"."+consumer, func(m *nats.Msg) {
		var a T
		if json.Unmarshal(m.Data, &a) == nil {
			ch <- a
		}
	})
	if err != nil {
		t.Fatalf("subscribing to %s: %v", prefix, err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := js.Conn().Flush(); err != nil {
		t.Fatalf("flushing the advisory subscription: %v", err)
	}
	return ch
}

// drain returns everything already buffered on ch.
func drain[T any](ch <-chan T) []T {
	var out []T
	for {
		select {
		case v := <-ch:
			out = append(out, v)
		default:
			return out
		}
	}
}

// rejectedLines decodes the "telemetry rejected" lines written so far.
func rejectedLines(logs *syncBuffer) []map[string]any {
	var out []map[string]any
	for _, line := range strings.Split(logs.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && m["msg"] == "telemetry rejected" {
			out = append(out, m)
		}
	}
	return out
}

// assertRejected is spec B02 §10's shared JetStream assertion for the message at seq: exactly
// one MSG_TERMINATED advisory with deliveries == 1, nothing pending or redelivered after two
// AckWait windows, the rejection counted under (host, reason) and nowhere under host_01, and
// one "telemetry rejected" line saying so.
func assertRejected(t *testing.T, adv <-chan server.JSConsumerDeliveryTerminatedAdvisory, seq uint64,
	info func() *natsjs.ConsumerInfo, r *admission.Rejections, logs *syncBuffer, host string, reason admission.Reason) {
	t.Helper()
	a := receive(t, adv, 10*time.Second, "the MSG_TERMINATED advisory")
	if a.StreamSeq != seq || a.Deliveries != 1 {
		t.Errorf("advisory for stream_seq %d after %d deliveries, want %d after exactly 1", a.StreamSeq, a.Deliveries, seq)
	}
	time.Sleep(1200 * time.Millisecond) // two 500ms AckWait windows
	select {
	case extra := <-adv:
		t.Errorf("a second MSG_TERMINATED advisory %+v: the rejection was delivered again", extra)
	default:
	}
	if i := info(); i.NumAckPending != 0 || i.NumRedelivered != 0 || i.NumPending != 0 {
		t.Errorf("num_ack_pending %d, num_redelivered %d, num_pending %d; want all 0", i.NumAckPending, i.NumRedelivered, i.NumPending)
	}
	if got := r.Count(host, reason); got != 1 {
		t.Errorf("Count(%q, %s) = %d, want 1", host, reason, got)
	}
	for _, rr := range admission.Reasons() {
		if got := r.Count(testHost, rr); got != 0 {
			t.Errorf("Count(%s, %s) = %d, want 0: the spoof is never counted under the host it names", testHost, rr, got)
		}
	}
	if lines := rejectedLines(logs); len(lines) != 1 || lines[0][logging.KeyHostID] != host || lines[0]["reason"] != string(reason) {
		t.Errorf("telemetry rejected lines %v, want exactly one with host_id %q and reason %s", lines, host, reason)
	}
}

// assertAcked is spec L1-M1-B03 §10's shared JetStream assertion for a consistent message from
// unregistered host_02: no MSG_TERMINATED advisory across two AckWait windows (not a Term),
// nothing redelivered (not a Nak) and nothing pending (not unsettled), so exactly one Ack by
// elimination (B03 §7 row 1); counted as unregistered_host under host_02 alone, never under a
// B02 reason and never under host_01; and one "telemetry rejected" line saying so (D1, D2, D5).
func assertAcked(t *testing.T, adv <-chan server.JSConsumerDeliveryTerminatedAdvisory,
	info func() *natsjs.ConsumerInfo, r *admission.Rejections, logs *syncBuffer) {
	t.Helper()
	time.Sleep(1200 * time.Millisecond) // two 500ms AckWait windows
	select {
	case a := <-adv:
		t.Errorf("a MSG_TERMINATED advisory %+v: an unregistered host is Acked, never Termed", a)
	default:
	}
	if i := info(); i.NumAckPending != 0 || i.NumRedelivered != 0 || i.NumPending != 0 {
		t.Errorf("num_ack_pending %d, num_redelivered %d, num_pending %d; want all 0", i.NumAckPending, i.NumRedelivered, i.NumPending)
	}
	for _, rr := range admission.Reasons() {
		want := uint64(0)
		if rr == admission.ReasonUnregisteredHost {
			want = 1
		}
		if got := r.Count(spoofHost, rr); got != want {
			t.Errorf("Count(%s, %s) = %d, want %d", spoofHost, rr, got, want)
		}
		if got := r.Count(testHost, rr); got != 0 {
			t.Errorf("Count(%s, %s) = %d, want 0", testHost, rr, got)
		}
	}
	if lines := rejectedLines(logs); len(lines) != 1 || lines[0][logging.KeyHostID] != spoofHost ||
		lines[0]["reason"] != string(admission.ReasonUnregisteredHost) {
		t.Errorf("telemetry rejected lines %v, want exactly one with host_id %q and reason %s", lines, spoofHost, admission.ReasonUnregisteredHost)
	}
}

// T2 (spec L1-M1-B02) — invariant 8 on OBS_LOGS: a batch whose ids disagree with its subject, or
// whose subject the parser refuses, is counted and Termed once before any handler, and the
// durable moves on to the next legitimate batch (AC1, AC2, AC4; D1, D2, D4, D6).
func TestRejectedBatchIsTerminatedAndCounted(t *testing.T) {
	for _, row := range []struct {
		name   string
		extra  bool // the parser refuses the subject
		mut    func(*messagingv1.LogBatch)
		host   string
		reason admission.Reason
	}{
		{"payload_names_another_host", false, func(b *messagingv1.LogBatch) { b.HostId = testHost },
			spoofHost, admission.ReasonHostMismatch},
		{"payload_names_another_container", false, func(b *messagingv1.LogBatch) { b.ContainerId = testContainer },
			spoofHost, admission.ReasonContainerMismatch},
		{"one_entry_names_another_container", false, func(b *messagingv1.LogBatch) { b.Entries[1].ContainerId = testContainer },
			spoofHost, admission.ReasonContainerMismatch},
		{"subject_the_parser_refuses", true, func(*messagingv1.LogBatch) {},
			admission.Unattributed, admission.ReasonInvalidSubject},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := make(chan subjects.Telemetry, 4)
			c, _, js, logs := harness(t, LogsConsumerConfig{AckWait: 500 * time.Millisecond,
				Handler: func(_ context.Context, src subjects.Telemetry, _ *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
					got <- src
					return nil
				}})
			startConsumer(t, c)
			defer stopConsumer(t, c)
			adv := termAdvisories(t, js, StreamLogs, ConsumerLogs)

			spoof := logBatch("b-spoof", 2)
			spoof.HostId, spoof.ContainerId = spoofHost, spoofContainer
			for _, e := range spoof.Entries {
				e.ContainerId = spoofContainer
			}
			row.mut(spoof)
			seq := publishSeq(t, js, spoofSubject(t, subjects.TelemetryLogs, row.extra), spoof)
			publishBatch(t, js, "b-legit", 1)

			want := subjects.Telemetry{Kind: subjects.KindLogs, HostID: testHost, ContainerID: testContainer}
			if src := receive(t, got, 10*time.Second, "the legitimate batch"); src != want {
				t.Errorf("the handler's first call carried src %+v, want the legitimate %+v", src, want)
			}
			assertRejected(t, adv, seq, func() *natsjs.ConsumerInfo { return consumerInfo(t, js) },
				c.cfg.Rejections, logs, row.host, row.reason)
			select {
			case src := <-got:
				t.Errorf("the handler was called again with %+v: a rejection never reaches it", src)
			default:
			}
		})
	}
}

// T4 (spec L1-M1-B03) — a consistent batch from unregistered host_02 is counted and settled by
// exactly one Ack before any handler, and the durable moves on to the next legitimate batch, the
// only one the handler ever sees (AC1, AC2; D1, D2, D5).
func TestUnregisteredBatchIsAckedAndCounted(t *testing.T) {
	got := make(chan subjects.Telemetry, 4)
	c, _, js, logs := harness(t, LogsConsumerConfig{AckWait: 500 * time.Millisecond,
		Handler: func(_ context.Context, src subjects.Telemetry, _ *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			got <- src
			return nil
		}})
	startConsumer(t, c)
	defer stopConsumer(t, c)
	adv := termAdvisories(t, js, StreamLogs, ConsumerLogs)

	b := logBatch("b-unregistered", 2)
	b.HostId, b.ContainerId = spoofHost, spoofContainer
	for _, e := range b.Entries {
		e.ContainerId = spoofContainer
	}
	publishSeq(t, js, spoofSubject(t, subjects.TelemetryLogs, false), b)
	publishBatch(t, js, "b-legit", 1)

	want := subjects.Telemetry{Kind: subjects.KindLogs, HostID: testHost, ContainerID: testContainer}
	if src := receive(t, got, 10*time.Second, "the legitimate batch"); src != want {
		t.Errorf("the handler's first call carried src %+v, want the legitimate %+v", src, want)
	}
	assertAcked(t, adv, func() *natsjs.ConsumerInfo { return consumerInfo(t, js) }, c.cfg.Rejections, logs)
	select {
	case src := <-got:
		t.Errorf("the handler was called again with %+v: unregistered telemetry never reaches it", src)
	default:
	}
}

// T5 (spec L1-M1-B03) — a registry failure is never "unregistered": the batch is left
// unsettled, reaches the handler on its redelivery once the registry answers, is never Termed and
// is counted under no reason (AC3; D4).
func TestRegistryFailureLeavesBatchUnsettled(t *testing.T) {
	delivered := make(chan uint64, 4)
	members := registeredOnly()
	members.failFirst = 1
	c, _, js, logs := harness(t, LogsConsumerConfig{AckWait: 500 * time.Millisecond, Membership: members,
		Handler: func(_ context.Context, _ subjects.Telemetry, _ *messagingv1.LogBatch, md *natsjs.MsgMetadata) error {
			delivered <- md.NumDelivered
			return nil
		}})
	startConsumer(t, c)
	defer stopConsumer(t, c)
	adv := termAdvisories(t, js, StreamLogs, ConsumerLogs)

	publishBatch(t, js, "b-registry-down", 1)
	if n := receive(t, delivered, 10*time.Second, "the batch after the registry recovered"); n != 2 {
		t.Errorf("the handler saw delivery %d, want 2: the first was left unsettled and redelivered", n)
	}
	awaitInfo(t, js, 5*time.Second, "the redelivered batch acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	select {
	case a := <-adv:
		t.Errorf("a MSG_TERMINATED advisory %+v: a registry failure is transient", a)
	default:
	}
	if snap := c.cfg.Rejections.Snapshot(); len(snap) != 0 {
		t.Errorf("rejections %v, want none: a registry failure is never counted", snap)
	}
	if n := records(logs, "host registry check failed, left unsettled"); n != 1 {
		t.Errorf("%d registry-failure lines, want 1", n)
	}
}

// J1 (spec L1-M2-B09) — the Done-when clause's isolation leg: while host_02's handler is stuck,
// host_01's batches are handled and acked, and host_02's later batches wait in its own lane
// without overflowing; once released they run in order and nothing was redelivered (AC1, AC2;
// invariant 9).
func TestSlowHostDelaysOnlyItsOwnLane(t *testing.T) {
	requireSeparateLanes(t, 8)
	gate := make(chan struct{})
	host1, host2 := make(chan string, 8), make(chan string, 8)
	c, m, js, _ := harness(t, LogsConsumerConfig{Membership: twoHosts(), // MaxAckPending 16 over 8 lanes: depth 2
		Handler: func(_ context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			if src.HostID == spoofHost {
				host2 <- b.GetBatchId()
				<-gate
				return nil
			}
			host1 <- b.GetBatchId()
			return nil
		}})
	startConsumer(t, c)
	defer stopConsumer(t, c)
	naks := advisories[server.JSConsumerDeliveryNakAdvisory](t, js, server.JSAdvisoryConsumerMsgNakPre, StreamLogs, ConsumerLogs)

	publishBatchFor(t, js, spoofHost, "b1")
	receive(t, host2, 10*time.Second, "host_02's first batch, which blocks")
	publishBatchFor(t, js, spoofHost, "b2")
	publishBatchFor(t, js, spoofHost, "b3")
	for _, id := range []string{"a1", "a2", "a3"} {
		publishBatchFor(t, js, testHost, id)
	}
	for _, want := range []string{"a1", "a2", "a3"} {
		if id := receive(t, host1, 10*time.Second, "host_01's "+want); id != want {
			t.Fatalf("host_01's handler saw %s, want %s", id, want)
		}
	}
	awaitInfo(t, js, 10*time.Second, "host_01's three batches acked while host_02's three wait", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 3 && i.NumPending == 0
	})
	if extra := drain(host2); len(extra) != 0 {
		t.Errorf("host_02's handler entered again (%v) while its first call was blocked", extra)
	}
	close(gate)
	for _, want := range []string{"b2", "b3"} {
		if id := receive(t, host2, 10*time.Second, "host_02's "+want); id != want {
			t.Errorf("host_02's handler saw %s, want %s in publish order", id, want)
		}
	}
	awaitInfo(t, js, 10*time.Second, "every batch acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	if n := drain(naks); len(n) != 0 || m.JetStreamConsumerRedeliveriesTotal.Value() != 0 {
		t.Errorf("%d MSG_NAKED advisories and %d redeliveries, want none: a slow lane queues, it does not overflow",
			len(n), m.JetStreamConsumerRedeliveriesTotal.Value())
	}
}

// J2 (spec L1-M2-B09) — poison on host_02 is bounded and counted under host_02 alone. A terminal
// error is Termed on its first delivery as publish_rejected; a retryable one is retried after the
// delay and, on the delivery that reaches MaxDeliver, Termed by the backend as delivery_exhausted,
// never left to the server's uncounted MAX_DELIVERIES drop. host_01's batches are acked meanwhile
// (AC1, AC4; D7–D10).
func TestPoisonIsTerminatedAndCountedPerHost(t *testing.T) {
	requireSeparateLanes(t, 8)
	const nakDelay = 100 * time.Millisecond
	for _, row := range []struct {
		name                   string
		maxDeliver, deliveries int
		err                    error
		reason                 admission.Reason
	}{
		{"terminal", 20, 1, fmt.Errorf("%w: %w", ErrTerminal, errors.New("centrifugo refused the publish")),
			admission.ReasonPublishRejected},
		{"exhausted", 3, 3, errors.New("centrifugo unavailable"), admission.ReasonDeliveryExhausted},
	} {
		t.Run(row.name, func(t *testing.T) {
			type call struct {
				n       uint64
				entered time.Time
			}
			calls, host1 := make(chan call, 32), make(chan string, 8)
			c, _, js, logs := harness(t, LogsConsumerConfig{Membership: twoHosts(), MaxDeliver: row.maxDeliver, NakDelay: nakDelay,
				Handler: func(_ context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, md *natsjs.MsgMetadata) error {
					if src.HostID == spoofHost {
						calls <- call{md.NumDelivered, time.Now()}
						return row.err
					}
					host1 <- b.GetBatchId()
					return nil
				}})
			startConsumer(t, c)
			defer stopConsumer(t, c)
			terms := termAdvisories(t, js, StreamLogs, ConsumerLogs)
			maxed := advisories[server.JSConsumerDeliveryExceededAdvisory](t, js,
				server.JSAdvisoryConsumerMaxDeliveryExceedPre, StreamLogs, ConsumerLogs)

			seq := publishBatchFor(t, js, spoofHost, "poison")
			publishBatchFor(t, js, testHost, "a1")
			publishBatchFor(t, js, testHost, "a2")
			var prev time.Time
			for i := uint64(1); i <= uint64(row.deliveries); i++ { //nolint:gosec // G115: a small row constant
				got := receive(t, calls, 10*time.Second, fmt.Sprintf("delivery %d of the poison batch", i))
				if got.n != i {
					t.Errorf("handler call %d saw num_delivered %d", i, got.n)
				}
				if i > 1 && got.entered.Sub(prev) < nakDelay-10*time.Millisecond {
					t.Errorf("delivery %d entered %v after delivery %d, want at least NakDelay %v", i, got.entered.Sub(prev), i-1, nakDelay)
				}
				prev = got.entered
			}
			a := receive(t, terms, 10*time.Second, "the poison batch's MSG_TERMINATED")
			if a.StreamSeq != seq || a.Deliveries != uint64(row.deliveries) { //nolint:gosec // G115: a small row constant
				t.Errorf("MSG_TERMINATED for stream_seq %d after %d deliveries, want %d after %d", a.StreamSeq, a.Deliveries, seq, row.deliveries)
			}
			for _, want := range []string{"a1", "a2"} {
				if id := receive(t, host1, 10*time.Second, "host_01's "+want); id != want {
					t.Errorf("host_01's handler saw %s, want %s", id, want)
				}
			}
			awaitInfo(t, js, 10*time.Second, "everything settled", func(i *natsjs.ConsumerInfo) bool {
				return i.NumAckPending == 0 && i.NumPending == 0
			})
			time.Sleep(3 * nakDelay) // an absence window: a message that escaped settle would come back inside it
			if extra, more, maxedOut := drain(calls), drain(terms), drain(maxed); len(extra)+len(more)+len(maxedOut) != 0 {
				t.Errorf("after the Term: %d more handler calls, %d more MSG_TERMINATED, %d MAX_DELIVERIES; want none",
					len(extra), len(more), len(maxedOut))
			}
			r := c.cfg.Rejections
			if got := r.Count(spoofHost, row.reason); got != 1 {
				t.Errorf("Count(%s, %s) = %d, want 1", spoofHost, row.reason, got)
			}
			for _, rr := range admission.Reasons() {
				if got := r.Count(testHost, rr); got != 0 {
					t.Errorf("Count(%s, %s) = %d, want 0: host_02's poison moved host_01's count", testHost, rr, got)
				}
			}
			if lines := rejectedLines(logs); len(lines) != 1 || lines[0][logging.KeyHostID] != spoofHost || lines[0]["reason"] != string(row.reason) {
				t.Errorf("telemetry rejected lines %v, want exactly one with host_id %s and reason %s", lines, spoofHost, row.reason)
			}
		})
	}
}

// J5 (spec L1-M2-B09) — a full lane delays, never sheds, and rejections never reach a lane. With
// MaxAckPending 8 over 8 lanes each lane queues one batch: host_02's third and fourth batches
// overflow and are NakWithDelay'd, logged once for the lane; host_01 is acked meanwhile; a batch
// spoofed onto host_02's subject is still Termed on its first delivery, before any lane. On the
// final permitted delivery an overflow is Termed and counted (AC1, AC3, AC4; D2, D5; invariant 8).
func TestFullLaneDelaysAndKeepsRejectionsOffLanes(t *testing.T) {
	requireSeparateLanes(t, 8)
	setup := func(t *testing.T, maxDeliver int, nakDelay time.Duration) (*LogsConsumer, natsjs.JetStream, *syncBuffer,
		chan struct{}, chan string, chan string) {
		gate, host1, host2 := make(chan struct{}), make(chan string, 8), make(chan string, 64)
		c, _, js, logs := harness(t, LogsConsumerConfig{Membership: twoHosts(), MaxAckPending: 8, PullMaxMessages: 8,
			MaxDeliver: maxDeliver, NakDelay: nakDelay,
			Handler: func(_ context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
				if src.HostID == spoofHost {
					host2 <- b.GetBatchId()
					<-gate
					return nil
				}
				host1 <- b.GetBatchId()
				return nil
			}})
		startConsumer(t, c)
		t.Cleanup(func() { stopConsumer(t, c) })
		return c, js, logs, gate, host1, host2
	}

	t.Run("overflow_delayed", func(t *testing.T) {
		c, js, logs, gate, host1, host2 := setup(t, 20, 500*time.Millisecond)
		naks := advisories[server.JSConsumerDeliveryNakAdvisory](t, js, server.JSAdvisoryConsumerMsgNakPre, StreamLogs, ConsumerLogs)
		terms := termAdvisories(t, js, StreamLogs, ConsumerLogs)

		b1 := publishBatchFor(t, js, spoofHost, "b1")
		receive(t, host2, 10*time.Second, "host_02's first batch, which blocks")
		b2 := publishBatchFor(t, js, spoofHost, "b2")
		b3 := publishBatchFor(t, js, spoofHost, "b3")
		b4 := publishBatchFor(t, js, spoofHost, "b4")
		for naked := map[uint64]bool{}; !naked[b3] || !naked[b4]; {
			naked[receive(t, naks, 10*time.Second, "the overflow MSG_NAKED advisories").StreamSeq] = true
		}
		a1 := publishBatchFor(t, js, testHost, "a1")
		receive(t, host1, 10*time.Second, "host_01's batch while host_02's lane is full")
		spoof := logBatch("spoof", 1)
		spoof.HostId, spoof.ContainerId, spoof.Entries[0].ContainerId = testHost, spoofContainer, spoofContainer
		spoofSeq := publishSeq(t, js, spoofSubject(t, subjects.TelemetryLogs, false), spoof)
		if a := receive(t, terms, 10*time.Second, "the spoof's MSG_TERMINATED"); a.StreamSeq != spoofSeq || a.Deliveries != 1 {
			t.Errorf("MSG_TERMINATED for stream_seq %d after %d deliveries, want the spoof %d after 1", a.StreamSeq, a.Deliveries, spoofSeq)
		}
		awaitInfo(t, js, 10*time.Second, "host_01 acked and the spoof Termed while host_02's four wait", func(i *natsjs.ConsumerInfo) bool {
			return i.NumAckPending == 4 && i.NumPending == 0
		})
		close(gate)
		awaitInfo(t, js, 15*time.Second, "host_02's four batches acked once released", func(i *natsjs.ConsumerInfo) bool {
			return i.NumAckPending == 0 && i.NumPending == 0
		})
		if got := slices.Sorted(slices.Values(drain(host2))); !slices.Equal(got, []string{"b2", "b3", "b4"}) {
			t.Errorf("after the release host_02's handler saw %v, want b2, b3 and b4", got)
		}
		for _, a := range drain(naks) {
			if a.StreamSeq == b1 || a.StreamSeq == b2 || a.StreamSeq == a1 || a.StreamSeq == spoofSeq {
				t.Errorf("MSG_NAKED for stream_seq %d: only the overflowed b3 (%d) and b4 (%d) are ever naked", a.StreamSeq, b3, b4)
			}
		}
		r := c.cfg.Rejections
		if r.Count(spoofHost, admission.ReasonHostMismatch) != 1 || r.Count(spoofHost, admission.ReasonDeliveryExhausted) != 0 {
			t.Errorf("host_02 counts host_mismatch %d, delivery_exhausted %d; want 1 and 0",
				r.Count(spoofHost, admission.ReasonHostMismatch), r.Count(spoofHost, admission.ReasonDeliveryExhausted))
		}
		var full []map[string]any
		for _, line := range strings.Split(logs.String(), "\n") {
			var l map[string]any
			if json.Unmarshal([]byte(line), &l) == nil && l["msg"] == "host lane full, redelivery delayed" {
				full = append(full, l)
			}
		}
		if len(full) != 1 || full[0]["lane"] != float64(lanes.Index(spoofHost, 8)) || full[0][logging.KeyHostID] != spoofHost {
			t.Errorf("lane-full lines %v, want exactly one for host_02's lane %d", full, lanes.Index(spoofHost, 8))
		}
	})

	t.Run("overflow_on_final_delivery", func(t *testing.T) {
		c, js, _, gate, _, host2 := setup(t, 2, 100*time.Millisecond)
		terms := termAdvisories(t, js, StreamLogs, ConsumerLogs)
		maxed := advisories[server.JSConsumerDeliveryExceededAdvisory](t, js,
			server.JSAdvisoryConsumerMaxDeliveryExceedPre, StreamLogs, ConsumerLogs)

		publishBatchFor(t, js, spoofHost, "b1")
		receive(t, host2, 10*time.Second, "host_02's first batch, which blocks")
		publishBatchFor(t, js, spoofHost, "b2")
		b3 := publishBatchFor(t, js, spoofHost, "b3")
		if a := receive(t, terms, 10*time.Second, "b3's MSG_TERMINATED"); a.StreamSeq != b3 || a.Deliveries != 2 {
			t.Errorf("MSG_TERMINATED for stream_seq %d after %d deliveries, want b3 %d after 2", a.StreamSeq, a.Deliveries, b3)
		}
		if got := c.cfg.Rejections.Count(spoofHost, admission.ReasonDeliveryExhausted); got != 1 {
			t.Errorf("Count(%s, delivery_exhausted) = %d, want 1", spoofHost, got)
		}
		close(gate)
		awaitInfo(t, js, 10*time.Second, "b1 and b2 acked once released", func(i *natsjs.ConsumerInfo) bool {
			return i.NumAckPending == 0 && i.NumPending == 0
		})
		if n := drain(maxed); len(n) != 0 {
			t.Errorf("%d MAX_DELIVERIES advisories, want none: the backend Terms on the final delivery", len(n))
		}
	})
}
