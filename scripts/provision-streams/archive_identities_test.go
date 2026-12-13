package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// identity is one operator-mode user on its own TLS connection. Its error handler cancels the
// call in flight on a Permissions Violation, so a denial costs no timeout (spec L1-M8-I11 G3).
type identity struct {
	name string
	nc   *nats.Conn
	js   jetstream.JetStream

	mu     sync.Mutex
	cancel context.CancelCauseFunc
}

func dialIdentity(t *testing.T, s *server.Server, op *natstest.Operator, pki natstest.PKI, name, inbox string, g *natsgrants.Grants) *identity {
	t.Helper()
	id := &identity{name: name}
	opts := []nats.Option{nats.RootCAs(pki.CAFile), nats.UserCredentials(op.Creds(t, name, g)),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				id.mu.Lock()
				if id.cancel != nil {
					id.cancel(err)
				}
				id.mu.Unlock()
			}
		})}
	if inbox != "" {
		opts = append(opts, nats.CustomInboxPrefix(inbox))
	}
	nc, err := nats.Connect(natstest.URL(s, "tls"), opts...)
	if err != nil {
		t.Fatalf("connecting as %s: %v", name, err)
	}
	t.Cleanup(nc.Close)
	if id.js, err = jetstream.New(nc); err != nil {
		t.Fatal(err)
	}
	id.nc = nc
	return id
}

// try runs one call; violation is the server's refusal that cancelled it, if any.
func (id *identity) try(t *testing.T, f func(ctx context.Context) error) (err, violation error) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	callCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	id.mu.Lock()
	id.cancel = cancel
	id.mu.Unlock()
	err = f(callCtx)
	id.mu.Lock()
	id.cancel = nil
	id.mu.Unlock()
	if cause := context.Cause(ctx); errors.Is(cause, nats.ErrPermissionViolation) {
		violation = cause
	}
	return err, violation
}

func (id *identity) allow(t *testing.T, what string, f func(ctx context.Context) error) {
	t.Helper()
	if err, v := id.try(t, f); err != nil || v != nil {
		t.Errorf("%s %s: %v (violation %v); want it allowed", id.name, what, err, v)
	}
}

func (id *identity) deny(t *testing.T, what, subject string, f func(ctx context.Context) error) {
	t.Helper()
	if _, v := id.try(t, f); v == nil || !strings.Contains(v.Error(), `"`+subject+`"`) {
		t.Errorf("%s %s: violation %v; want the server's Permissions Violation for %q", id.name, what, v, subject)
	}
}

func (id *identity) request(subject string, body []byte, reply **nats.Msg) func(ctx context.Context) error {
	return func(ctx context.Context) (err error) {
		*reply, err = id.nc.RequestWithContext(ctx, subject, body)
		return err
	}
}

func (id *identity) publish(subject string, payload proto.Message, opts ...jetstream.PublishOpt) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		data, err := proto.Marshal(payload)
		if err != nil {
			return err
		}
		_, err = id.js.Publish(ctx, subject, data, opts...)
		return err
	}
}

// TestArchiveIdentitiesOnCommittedStreams (L1-M8-I11 T7-T9; AC1, AC5; invariant 7 amended): the
// committed permissions.json grants, minted as operator-mode users on a TLS server holding the
// committed streams, let each identity do exactly its archive role, and the server refuses the rest.
// The subtests run in order: T8 reads T7's batches, T9 reads T8's documents.
func TestArchiveIdentitiesOnCommittedStreams(t *testing.T) {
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
	archiverGrants, backendGrants := file.Users["archiver"], file.Users["backend"]
	archiver := dialIdentity(t, s, op, pki, "archiver", "_INBOX_archiver", &archiverGrants)
	backend := dialIdentity(t, s, op, pki, "backend", "_INBOX_backend", &backendGrants)

	must := func(s string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	const cid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const stateGetAll, stateInfo = subjects.ArchiveStateDirectGetAll, "$JS.API.STREAM.INFO.KV_OBS_ARCHIVE_STATE"
	lastBySubj := func(h string) []byte {
		return []byte(`{"last_by_subj":"` + must(subjects.ArchiveStateSubject(h)) + `"}`)
	}
	logs := func(h string) string { return must(subjects.ArchiveLogs(h, cid)) }
	stateKey := func(h string) string { return must(subjects.ArchiveStateSubject(h)) }
	stateGet := func(h string) string { return must(subjects.ArchiveStateDirectGet(h)) }
	batch := func(h string) proto.Message {
		return &messagingv1.ArchiveLogBatch{SchemaVersion: 1, HostId: h, ContainerId: cid,
			Entries: []*messagingv1.ArchiveLogEntry{{TimestampUnixNano: 1, Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte("x")}}}
	}
	document := func(h string) proto.Message {
		return &messagingv1.ArchiveState{SchemaVersion: 1, HostId: h, UpdatedUnixNano: time.Now().UnixNano()}
	}
	var reply *nats.Msg

	t.Run("agents_publish_and_read_only_their_own_host", func(t *testing.T) {
		for _, h := range hosts {
			a := agents[h]
			a.allow(t, "archive publish", func(ctx context.Context) error {
				data, err := proto.Marshal(batch(h))
				if err != nil {
					return err
				}
				ack, err := a.js.Publish(ctx, logs(h), data, jetstream.WithMsgID("archive-"+h))
				if err == nil && ack.Stream != "OBS_ARCHIVE" {
					err = errors.New("acked by " + ack.Stream)
				}
				return err
			})
			a.allow(t, "own state direct get", a.request(stateGet(h), nil, &reply))
			if reply == nil || reply.Header.Get("Status") != "404" {
				t.Errorf("agent-%s's direct get before any document: %v; want a Status 404 reply", h, reply)
			}
			a.deny(t, "the other host's archive publish", logs(other[h]), a.publish(logs(other[h]), batch(h)))
			a.deny(t, "the other host's state direct get", stateGet(other[h]), a.request(stateGet(other[h]), nil, &reply))
			a.deny(t, "the bucket-wide direct get", stateGetAll, a.request(stateGetAll, lastBySubj(other[h]), &reply))
			a.deny(t, "js.KeyValue", stateInfo, func(ctx context.Context) error {
				_, err := a.js.KeyValue(ctx, "OBS_ARCHIVE_STATE")
				return err
			})
			a.deny(t, "a write to its own state key", stateKey(h), a.publish(stateKey(h), document(h)))
		}
	})

	t.Run("archiver_binds_log_archiver_and_writes_state", func(t *testing.T) {
		var cons jetstream.Consumer
		archiver.allow(t, "create log-archiver", func(ctx context.Context) (err error) {
			cons, err = archiver.js.CreateOrUpdateConsumer(ctx, "OBS_ARCHIVE", jetstream.ConsumerConfig{Durable: "log-archiver",
				AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy, MaxAckPending: 16})
			return err
		})
		if cons == nil {
			t.Fatal("no log-archiver consumer")
		}
		var got []string
		archiver.allow(t, "fetch and ack", func(ctx context.Context) error {
			msgs, err := cons.Fetch(2, jetstream.FetchMaxWait(2*time.Second))
			if err != nil {
				return err
			}
			for msg := range msgs.Messages() {
				parsed, err := subjects.ParseArchive(msg.Subject())
				if err != nil {
					return err
				}
				got = append(got, parsed.HostID)
				if err := msg.DoubleAck(ctx); err != nil {
					return err
				}
			}
			return msgs.Error()
		})
		if len(got) != 2 || got[0] == got[1] {
			t.Errorf("log-archiver fetched batches from %q; want one from each host (T7's)", got)
		}
		archiver.allow(t, "OBS_ARCHIVE stream info", func(ctx context.Context) error {
			_, err := archiver.js.Stream(ctx, "OBS_ARCHIVE")
			return err
		})
		archiver.allow(t, "account info", func(ctx context.Context) error {
			_, err := archiver.js.AccountInfo(ctx)
			return err
		})
		for _, h := range hosts {
			archiver.allow(t, "state write for "+h, func(ctx context.Context) error {
				data, err := proto.Marshal(document(h))
				if err != nil {
					return err
				}
				ack, err := archiver.js.Publish(ctx, stateKey(h), data)
				if err == nil && ack.Stream != "KV_OBS_ARCHIVE_STATE" {
					err = errors.New("acked by " + ack.Stream)
				}
				return err
			})
		}
		consumer := func(stream, durable string) func(ctx context.Context) error {
			return func(ctx context.Context) error {
				_, err := archiver.js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{Durable: durable, AckPolicy: jetstream.AckExplicitPolicy})
				return err
			}
		}
		archiver.deny(t, "another durable", "$JS.API.CONSUMER.CREATE.OBS_ARCHIVE.other", consumer("OBS_ARCHIVE", "other"))
		archiver.deny(t, "an OBS_LOGS consumer", "$JS.API.CONSUMER.CREATE.OBS_LOGS.log-archiver", consumer("OBS_LOGS", "log-archiver"))
		archiver.deny(t, "an archive publish", logs(hosts[0]), archiver.publish(logs(hosts[0]), batch(hosts[0])))
		archiver.deny(t, "stream admin", "$JS.API.STREAM.CREATE.ARCHIVER_TEST", func(ctx context.Context) error {
			_, err := archiver.js.CreateStream(ctx, jetstream.StreamConfig{Name: "ARCHIVER_TEST", Subjects: []string{"archiver-test.>"}})
			return err
		})
		archiver.deny(t, "a state direct get", stateGet(hosts[0]), archiver.request(stateGet(hosts[0]), nil, &reply))
		for _, h := range hosts { // L1-M8-B25 D4: the archiver reads each host's document before it replaces it
			archiver.allow(t, "bucket-wide direct get of "+h, archiver.request(stateGetAll, lastBySubj(h), &reply))
			var doc messagingv1.ArchiveState
			if reply == nil || proto.Unmarshal(reply.Data, &doc) != nil || doc.GetHostId() != h || reply.Header.Get("Nats-Subject") != stateKey(h) {
				t.Errorf("archiver read of %s's state: %v; want %s's document", h, reply, h)
			}
		}
	})

	t.Run("agents_and_backend_read_state", func(t *testing.T) {
		read := func(t *testing.T, who string, msg *nats.Msg, h string) {
			t.Helper()
			var doc messagingv1.ArchiveState
			if msg == nil || proto.Unmarshal(msg.Data, &doc) != nil || doc.GetHostId() != h || msg.Header.Get("Nats-Subject") != stateKey(h) {
				t.Errorf("%s read of %s's state: %v; want %s's document from %s", who, h, msg, h, stateKey(h))
			}
		}
		for _, h := range hosts {
			agents[h].allow(t, "own state direct get", agents[h].request(stateGet(h), nil, &reply))
			read(t, "agent-"+h, reply, h)
			backend.allow(t, "bucket-wide direct get", backend.request(stateGetAll, lastBySubj(h), &reply))
			read(t, "backend", reply, h)
		}
		backend.deny(t, "the key-in-subject direct get", stateGet(hosts[0]), backend.request(stateGet(hosts[0]), nil, &reply))
		backend.deny(t, "a state write", stateKey(hosts[0]), backend.publish(stateKey(hosts[0]), document(hosts[0])))
	})
}
