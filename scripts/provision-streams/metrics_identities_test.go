package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natsgrants"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// TestMetricsIdentitiesOnCommittedStreams (L2-M1-P01 T4-T6; AC1, AC5; invariant 7): the committed
// permissions.json grants, minted for host_01 and host_02 on a TLS operator-mode server holding the
// committed streams, let each identity do exactly its durable-metrics role; the server refuses the
// rest. The subtests run in order: T5 reads T4's batches, T6 reads T5's documents.
func TestMetricsIdentitiesOnCommittedStreams(t *testing.T) {
	isolateEnv(t)
	s, op, pki := tlsOperatorServer(t)
	admin := dialIdentity(t, s, op, pki, "admin", "", nil)
	configs, _, err := loadDefinitions(committedDir, os.Getenv) // isolateEnv has neutralised the shell (G2)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range configs {
		if result, err := reconcile(t.Context(), admin.js, c); err != nil || result != "created" {
			t.Fatalf("reconcile %s: %q, %v", c.Name, result, err)
		}
	}

	file, err := natsgrants.Load("../../" + natsgrants.Path)
	if err != nil {
		t.Fatal(err)
	}
	hosts := []string{"host_01", "host_02"}
	other := map[string]string{hosts[0]: hosts[1], hosts[1]: hosts[0]}
	agents := map[string]*identity{}
	for _, h := range hosts {
		g, err := file.RenderAgent(h)
		if err != nil {
			t.Fatal(err)
		}
		inbox, err := subjects.InboxPrefix(h)
		if err != nil {
			t.Fatal(err)
		}
		agents[h] = dialIdentity(t, s, op, pki, "agent-"+h, inbox, &g)
	}
	writerGrants, backendGrants := file.Users["metrics-writer"], file.Users["backend"]
	writer := dialIdentity(t, s, op, pki, "metrics-writer", "_INBOX_metrics-writer", &writerGrants)
	backend := dialIdentity(t, s, op, pki, "backend", "_INBOX_backend", &backendGrants)

	must := func(s string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	const cid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const stateGetAll, stateInfo = subjects.MetricsStateDirectGetAll, "$JS.API.STREAM.INFO.KV_OBS_METRICS_STATE"
	stats := func(h string) string { return must(subjects.MetricsStats(h)) }
	stateKey := func(h string) string { return must(subjects.MetricsStateSubject(h)) }
	lastBySubj := func(h string) []byte { return []byte(`{"last_by_subj":"` + stateKey(h) + `"}`) }
	batch := func(h string) proto.Message {
		return &messagingv1.ContainerMetricsBatch{SchemaVersion: 1, HostId: h, ResolutionMs: 1000,
			Containers: []*messagingv1.ContainerMetrics{{ContainerId: cid, Identity: &messagingv1.ContainerMetrics_Identity{Name: "c"},
				Samples: []*messagingv1.ContainerMetrics_Sample{{TimestampUnixNano: 1, CpuUsageNanosecondsTotal: 1}}}}}
	}
	document := func(h string) proto.Message {
		return &messagingv1.MetricsState{SchemaVersion: 1, HostId: h, UpdatedUnixNano: time.Now().UnixNano(), ResolutionMs: 1000}
	}
	consumer := func(id *identity, stream string, cfg jetstream.ConsumerConfig) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			cfg.AckPolicy = jetstream.AckExplicitPolicy
			_, err := id.js.CreateOrUpdateConsumer(ctx, stream, cfg)
			return err
		}
	}
	writerCreate := "$JS.API.CONSUMER.CREATE.OBS_METRICS.metrics-writer"
	var reply *nats.Msg

	t.Run("agents_publish_only_their_own_host", func(t *testing.T) {
		for _, h := range hosts {
			a := agents[h]
			for i, wantDup := range []bool{false, true} { // the identical re-publish is deduplicated (spec F3)
				a.allow(t, fmt.Sprintf("metrics publish %d", i), func(ctx context.Context) error {
					data, err := proto.Marshal(batch(h))
					if err != nil {
						return err
					}
					ack, err := a.js.Publish(ctx, stats(h), data, jetstream.WithMsgID(h+".1"))
					if err == nil && (ack.Stream != "OBS_METRICS" || ack.Duplicate != wantDup) {
						err = fmt.Errorf("ack %+v; want OBS_METRICS with duplicate %v", ack, wantDup)
					}
					return err
				})
			}
			a.deny(t, "the other host's metrics publish", stats(other[h]), a.publish(stats(other[h]), batch(h)))
			a.deny(t, "a write to its own metrics state key", stateKey(h), a.publish(stateKey(h), document(h)))
			a.deny(t, "the metrics state read", stateGetAll, a.request(stateGetAll, lastBySubj(h), &reply))
			a.deny(t, "OBS_METRICS stream info", "$JS.API.STREAM.INFO.OBS_METRICS", func(ctx context.Context) error {
				_, err := a.js.Stream(ctx, "OBS_METRICS")
				return err
			})
			a.deny(t, "the metrics-writer consumer", writerCreate, consumer(a, "OBS_METRICS", jetstream.ConsumerConfig{Durable: "metrics-writer"}))
		}
		stream, err := admin.js.Stream(t.Context(), "OBS_METRICS")
		if err != nil {
			t.Fatal(err)
		}
		info, err := stream.Info(t.Context(), jetstream.WithSubjectFilter(">"))
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range hosts {
			if got := info.State.Subjects[stats(h)]; got != 1 {
				t.Errorf("OBS_METRICS holds %d messages on %s; want exactly 1 (one stored, one deduplicated, none cross-host)", got, stats(h))
			}
		}
	})

	t.Run("metrics_writer_binds_its_durable_and_writes_state", func(t *testing.T) {
		var cons jetstream.Consumer
		writer.allow(t, "create metrics-writer", func(ctx context.Context) (err error) {
			cons, err = writer.js.CreateOrUpdateConsumer(ctx, "OBS_METRICS", jetstream.ConsumerConfig{Durable: "metrics-writer",
				AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy, MaxAckPending: 16})
			return err
		})
		if cons == nil {
			t.Fatal("no metrics-writer consumer")
		}
		var got []string
		writer.allow(t, "fetch and double-ack", func(ctx context.Context) error {
			msgs, err := cons.Fetch(2, jetstream.FetchMaxWait(2*time.Second))
			if err != nil {
				return err
			}
			for msg := range msgs.Messages() {
				parsed, err := subjects.ParseMetrics(msg.Subject())
				if err != nil {
					return err
				}
				var b messagingv1.ContainerMetricsBatch
				if err := proto.Unmarshal(msg.Data(), &b); err != nil || b.GetHostId() != parsed.HostID {
					return fmt.Errorf("batch on %s decodes to host %q (%v)", msg.Subject(), b.GetHostId(), err)
				}
				got = append(got, parsed.HostID)
				if err := msg.DoubleAck(ctx); err != nil {
					return err
				}
			}
			return msgs.Error()
		})
		if len(got) != 2 || got[0] == got[1] {
			t.Errorf("metrics-writer fetched batches from %q; want one from each host (T4's)", got)
		}
		for _, h := range hosts {
			writer.allow(t, "state write for "+h, func(ctx context.Context) error {
				data, err := proto.Marshal(document(h))
				if err != nil {
					return err
				}
				ack, err := writer.js.Publish(ctx, stateKey(h), data)
				if err == nil && ack.Stream != "KV_OBS_METRICS_STATE" {
					err = errors.New("acked by " + ack.Stream)
				}
				return err
			})
			writer.allow(t, "bucket-wide read of "+h, writer.request(stateGetAll, lastBySubj(h), &reply))
			var doc messagingv1.MetricsState
			if reply == nil || proto.Unmarshal(reply.Data, &doc) != nil || doc.GetHostId() != h || reply.Header.Get("Nats-Subject") != stateKey(h) {
				t.Errorf("metrics-writer read of %s's state: %v; want %s's document", h, reply, h)
			}
		}
		writer.deny(t, "another durable", "$JS.API.CONSUMER.CREATE.OBS_METRICS.other",
			consumer(writer, "OBS_METRICS", jetstream.ConsumerConfig{Durable: "other"}))
		writer.deny(t, "its durable with a filter (spec F2)", writerCreate+"."+stats(hosts[0]),
			consumer(writer, "OBS_METRICS", jetstream.ConsumerConfig{Durable: "metrics-writer", FilterSubject: stats(hosts[0])}))
		writer.deny(t, "an OBS_ARCHIVE consumer", "$JS.API.CONSUMER.CREATE.OBS_ARCHIVE.log-archiver",
			consumer(writer, "OBS_ARCHIVE", jetstream.ConsumerConfig{Durable: "log-archiver"}))
		writer.deny(t, "account info", "$JS.API.INFO", func(ctx context.Context) error {
			_, err := writer.js.AccountInfo(ctx)
			return err
		})
		writer.deny(t, "OBS_METRICS stream info", "$JS.API.STREAM.INFO.OBS_METRICS", func(ctx context.Context) error {
			_, err := writer.js.Stream(ctx, "OBS_METRICS")
			return err
		})
		writer.deny(t, "js.KeyValue", stateInfo, func(ctx context.Context) error {
			_, err := writer.js.KeyValue(ctx, "OBS_METRICS_STATE")
			return err
		})
		writer.deny(t, "stream admin", "$JS.API.STREAM.CREATE.WRITER_TEST", func(ctx context.Context) error {
			_, err := writer.js.CreateStream(ctx, jetstream.StreamConfig{Name: "WRITER_TEST", Subjects: []string{"writer-test.>"}})
			return err
		})
		writer.deny(t, "a metrics publish", stats(hosts[0]), writer.publish(stats(hosts[0]), batch(hosts[0])))
		archiveKey := must(subjects.ArchiveStateSubject(hosts[0]))
		writer.deny(t, "an archive state write", archiveKey, writer.publish(archiveKey, document(hosts[0])))
		writer.deny(t, "the archive state read", subjects.ArchiveStateDirectGetAll,
			writer.request(subjects.ArchiveStateDirectGetAll, []byte(`{"last_by_subj":"`+archiveKey+`"}`), &reply))
	})

	t.Run("backend_reads_state_only", func(t *testing.T) {
		for _, h := range hosts {
			backend.allow(t, "bucket-wide read of "+h, backend.request(stateGetAll, lastBySubj(h), &reply))
			var doc messagingv1.MetricsState
			if reply == nil || proto.Unmarshal(reply.Data, &doc) != nil || doc.GetHostId() != h || reply.Header.Get("Nats-Subject") != stateKey(h) {
				t.Errorf("backend read of %s's state: %v; want %s's document (T5's)", h, reply, h)
			}
		}
		backend.allow(t, "OBS_METRICS stream info", func(ctx context.Context) error { // L2-M2-B05 E6: the Metrics status card's fill
			_, err := backend.js.Stream(ctx, "OBS_METRICS")
			return err
		})
		backend.deny(t, "a metrics state write", stateKey(hosts[0]), backend.publish(stateKey(hosts[0]), document(hosts[0])))
		backend.deny(t, "a metrics publish", stats(hosts[0]), backend.publish(stats(hosts[0]), batch(hosts[0])))
		backend.deny(t, "the metrics-writer consumer", writerCreate,
			consumer(backend, "OBS_METRICS", jetstream.ConsumerConfig{Durable: "metrics-writer"}))
		keyInSubject := stateGetAll + "." + stateKey(hosts[0])
		backend.deny(t, "the key-in-subject direct get", keyInSubject, backend.request(keyInSubject, nil, &reply))
	})
}
