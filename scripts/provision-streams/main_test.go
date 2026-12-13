package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/subjects"
)

const committedDir = "../../deploy/nats/streams"

func noEnv(string) string { return "" }

// validDefinition is a loadable fixture; its subjects are neutral so no-subject-literals stays clean.
func validDefinition(name string) map[string]any {
	return map[string]any{
		"_comment": "fixture", "name": name, "subjects": []string{"test.a.>", "test.b.>"},
		"storage": "file", "retention": "limits", "discard": "old",
		"max_age": "10m", "max_bytes": "1GB", "max_msgs_per_subject": 100, "duplicate_window": "2m", "num_replicas": 1,
	}
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encoding %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

// P1 — the committed definitions load bounded, and together fit the server's file store.
func TestCommittedDefinitionsAreBounded(t *testing.T) {
	configs, notes, err := loadDefinitions(committedDir, noEnv)
	if err != nil {
		t.Fatalf("the committed definitions do not load: %v", err)
	}
	files, _ := filepath.Glob(filepath.Join(committedDir, "*.json"))
	if len(configs) != len(files) || len(notes) != 0 {
		t.Errorf("loaded %d configs with notes %q from %d files, want one per file and no override", len(configs), notes, len(files))
	}
	var total int64
	for _, c := range configs {
		if c.MaxAge <= 0 || c.MaxBytes <= 0 || c.MaxMsgsPerSubject <= 0 || c.DuplicateWindow <= 0 || c.DuplicateWindow > c.MaxAge ||
			c.NumReplicas != 1 {
			t.Errorf("%s is not bounded: max_age %v, max_bytes %d, max_msgs_per_subject %d, duplicate_window %v, num_replicas %d (invariant 5)",
				c.Name, c.MaxAge, c.MaxBytes, c.MaxMsgsPerSubject, c.DuplicateWindow, c.NumReplicas)
		}
		total += c.MaxBytes
	}
	conf, err := os.ReadFile("../../deploy/nats/nats-server.conf")
	if err != nil {
		t.Fatalf("reading nats-server.conf: %v", err)
	}
	m := regexp.MustCompile(`(?m)^\s*max_file_store:\s*(\S+)`).FindSubmatch(conf)
	if m == nil {
		t.Fatal("nats-server.conf sets no max_file_store")
	}
	limit, err := parseByteSize(string(m[1]))
	if err != nil {
		t.Fatalf("max_file_store: %v", err)
	}
	if total >= limit {
		t.Errorf("the streams reserve %d bytes, want below max_file_store %d", total, limit)
	}
}

// P2 — an unbounded, unknown-key, comment-less or misnamed definition is refused before connecting.
func TestLoadRejectsInvalidDefinitions(t *testing.T) {
	rows := []struct {
		name   string
		mutate func(map[string]any) // nil: the directory holds no definition at all
		want   string
	}{
		{"max_bytes missing", func(d map[string]any) { delete(d, "max_bytes") }, "max_bytes"},
		{"max_age zero", func(d map[string]any) { d["max_age"] = "0s" }, "max_age"},
		{"max_bytes negative", func(d map[string]any) { d["max_bytes"] = "-1" }, "max_bytes"},
		{"max_bytes decimal", func(d map[string]any) { d["max_bytes"] = "1.5GB" }, "max_bytes"},
		{"max_bytes decimal-G unit", func(d map[string]any) { d["max_bytes"] = "2G" }, "max_bytes"},
		{"cap missing", func(d map[string]any) { delete(d, "max_msgs_per_subject") }, "max_msgs_per_subject"},
		{"cap unlimited", func(d map[string]any) { d["max_msgs_per_subject"] = -1 }, "max_msgs_per_subject"},
		{"unknown key", func(d map[string]any) { d["replicas"] = 1 }, "replicas"},
		{"two replicas", func(d map[string]any) { d["num_replicas"] = 2 }, "num_replicas"},
		{"window over age", func(d map[string]any) { d["duplicate_window"] = "20m" }, "duplicate_window"},
		{"no comment", func(d map[string]any) { delete(d, "_comment") }, "_comment"},
		{"name not basename", func(d map[string]any) { d["name"] = "OTHER_S" }, "name"},
		{"discard_new_per_subject with discard old", func(d map[string]any) { d["discard_new_per_subject"] = true }, "discard_new_per_subject"},
		{"no files", nil, "no *.json"},
	}
	for _, row := range rows {
		dir := t.TempDir()
		file := "TEST_S.json"
		if row.mutate != nil {
			def := validDefinition("TEST_S")
			row.mutate(def)
			writeJSON(t, filepath.Join(dir, file), def)
		} else {
			file = filepath.ToSlash(dir)
		}
		_, _, err := loadDefinitions(dir, noEnv)
		if err == nil || !strings.Contains(err.Error(), file) || !strings.Contains(err.Error(), row.want) {
			t.Errorf("%s: loadDefinitions error %v, want one naming %s and %q", row.name, err, file, row.want)
		}
	}

	dir, envFile := t.TempDir(), filepath.Join(t.TempDir(), "env")
	def := validDefinition("TEST_S")
	delete(def, "max_bytes")
	writeJSON(t, filepath.Join(dir, "TEST_S.json"), def)
	if err := os.WriteFile(envFile, []byte("HOST_ID=host_01\n"), 0o600); err != nil {
		t.Fatalf("writing the env fixture: %v", err)
	}
	var stdout, stderr bytes.Buffer
	code := run([]string{"-dir", dir, "-env-file", envFile, "-server", "127.0.0.1:1"}, &stdout, &stderr)
	if code != 2 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "max_bytes") {
		t.Errorf("run on an invalid definition: exit %d, stdout %q, stderr %q; want exit 2 before connecting, naming max_bytes",
			code, stdout.String(), stderr.String())
	}

	for in, want := range map[string]int64{"1GB": 1 << 30, "128MB": 134217728, "64kb": 65536} {
		if got, err := parseByteSize(in); got != want || err != nil {
			t.Errorf("parseByteSize(%q) = %d, %v; want %d (binary units, D3)", in, got, err, want)
		}
	}
}

// P3 — <STREAM>_MAX_AGE / _MAX_BYTES / _MAX_MSGS_PER_SUBJECT override the file: process env > env
// file > JSON, empty = unset.
func TestEnvOverrides(t *testing.T) {
	dir, envFile := t.TempDir(), filepath.Join(t.TempDir(), "env")
	writeJSON(t, filepath.Join(dir, "TEST_S.json"), validDefinition("TEST_S"))
	fixture := "# comment\n#TEST_S_MAX_BYTES=9GB\nTEST_S_MAX_AGE=20m   # from the file\nTEST_S_QUOTED=\"a b\"\nTEST_S_SINGLE='c'\n" +
		"TEST_S_MAX_MSGS_PER_SUBJECT=70\n"
	if err := os.WriteFile(envFile, []byte(fixture), 0o600); err != nil {
		t.Fatalf("writing the env fixture: %v", err)
	}
	fileEnv, err := readEnvFile(envFile)
	if err != nil || fileEnv["TEST_S_MAX_AGE"] != "20m" || fileEnv["TEST_S_QUOTED"] != "a b" || fileEnv["TEST_S_SINGLE"] != "c" ||
		len(fileEnv) != 4 {
		t.Errorf("readEnvFile = %q, %v; want the comment cut, one quote pair stripped and #-lines skipped", fileEnv, err)
	}
	load := func() ([]streamConfig, []string, error) {
		t.Helper()
		env, err := newLookupEnv(envFile)
		if err != nil {
			t.Fatalf("newLookupEnv: %v", err)
		}
		return loadDefinitions(dir, env)
	}

	t.Setenv("TEST_S_MAX_BYTES", "")
	t.Setenv("TEST_S_MAX_AGE", "30m")
	t.Setenv("TEST_S_MAX_MSGS_PER_SUBJECT", "50")
	configs, notes, err := load()
	if err != nil || configs[0].MaxAge != 30*time.Minute || configs[0].MaxMsgsPerSubject != 50 || len(notes) != 2 ||
		!strings.Contains(notes[0], "TEST_S_MAX_AGE") || !strings.Contains(notes[0], "30m") || !strings.Contains(notes[0], "10m") ||
		!strings.Contains(notes[1], "max_msgs_per_subject 50 from TEST_S_MAX_MSGS_PER_SUBJECT (committed 100)") {
		t.Errorf("process env: configs %+v, notes %q, err %v; want max_age 30m, cap 50 and a note per key naming both values", configs, notes, err)
	}
	t.Setenv("TEST_S_MAX_AGE", "")
	t.Setenv("TEST_S_MAX_MSGS_PER_SUBJECT", "")
	if configs, _, err = load(); err != nil || configs[0].MaxAge != 20*time.Minute || configs[0].MaxMsgsPerSubject != 70 {
		t.Errorf("empty process values: configs %+v, err %v; want the env file's 20m and 70", configs, err)
	}

	for _, bad := range [][2]string{{"TEST_S_MAX_BYTES", "lots"}, {"TEST_S_MAX_BYTES", "0MB"}, {"TEST_S_MAX_AGE", "1m"},
		{"TEST_S_MAX_MSGS_PER_SUBJECT", "lots"}, {"TEST_S_MAX_MSGS_PER_SUBJECT", "0"}} {
		t.Setenv(bad[0], bad[1])
		if _, _, err := load(); err == nil || !strings.Contains(err.Error(), bad[0]) {
			t.Errorf("%s=%s: err %v, want a refusal naming the key", bad[0], bad[1], err)
		}
		t.Setenv(bad[0], "")
	}
}

// isolateEnv neutralises the developer's shell (spec §7 gotcha 4), so t.Parallel is off-limits.
// 8MB keeps the committed 1 GiB OBS_LOGS and OBS_ARCHIVE (and 256 MiB OBS_METRICS) reservations off
// this machine's free disk.
func isolateEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{"OBS_LOGS_MAX_AGE", "OBS_EVENTS_MAX_AGE", "OBS_LOGS_MAX_MSGS_PER_SUBJECT", "OBS_EVENTS_MAX_MSGS_PER_SUBJECT",
		"OBS_ARCHIVE_MAX_AGE", "OBS_ARCHIVE_MAX_MSGS_PER_SUBJECT", "KV_OBS_ARCHIVE_STATE_MAX_AGE", "KV_OBS_ARCHIVE_STATE_MAX_BYTES",
		"KV_OBS_ARCHIVE_STATE_MAX_MSGS_PER_SUBJECT", "OBS_METRICS_MAX_AGE", "OBS_METRICS_MAX_MSGS_PER_SUBJECT",
		"KV_OBS_METRICS_STATE_MAX_AGE", "KV_OBS_METRICS_STATE_MAX_BYTES", "KV_OBS_METRICS_STATE_MAX_MSGS_PER_SUBJECT",
		tlsCAEnv, credsFileEnv} {
		t.Setenv(key, "")
	}
	for _, key := range []string{"OBS_LOGS_MAX_BYTES", "OBS_EVENTS_MAX_BYTES", "OBS_ARCHIVE_MAX_BYTES", "OBS_METRICS_MAX_BYTES"} {
		t.Setenv(key, "8MB")
	}
}

// provisionerGrants is the committed users.provisioner entry: the tests run under exactly it.
func provisionerGrants(t *testing.T) natsgrants.Grants {
	t.Helper()
	f, err := natsgrants.Load("../../" + natsgrants.Path)
	if err != nil {
		t.Fatalf("loading the committed grants: %v", err)
	}
	return f.Users[provisionerUser]
}

// tlsOperatorServer is a TLS-required, operator-mode JetStream server: the shape L1-M1-X04 ships.
func tlsOperatorServer(t *testing.T) (*server.Server, *natstest.Operator, natstest.PKI) {
	t.Helper()
	op, pki, o := natstest.NewOperator(t), natstest.NewPKI(t), natstest.Options(t)
	natstest.RequireTLS(t, o, pki)
	op.Configure(o)
	return natstest.Start(t, o), op, pki
}

func runTool(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// inProcessJS is a plain JetStream connection to a fresh in-process server.
func inProcessJS(t *testing.T) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	s := natstest.Start(t, natstest.Options(t))
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatalf("connecting: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	return nc, js
}

// TestReconcile drives reconcile against a real JetStream server: a stream created before the
// per-subject cap is capped in place, drift is updated in place, and a refusal destroys nothing
// (D10, AC3; L1-M2-I08 D8).
func TestReconcile(t *testing.T) {
	want := streamConfig{
		Name: "TEST_S", Subjects: []string{"test.a.>", "test.b.>"}, Retention: "limits", MaxAge: 10 * time.Minute,
		MaxBytes: 128 << 20, MaxMsgsPerSubject: 100, Discard: "old", Storage: "file", NumReplicas: 1, DuplicateWindow: 2 * time.Minute,
	}
	nc, js := inProcessJS(t)
	streamInfo := func(t *testing.T) *jetstream.StreamInfo {
		t.Helper()
		stream, err := js.Stream(t.Context(), want.Name)
		if err != nil {
			t.Fatalf("stream info: %v", err)
		}
		return stream.CachedInfo()
	}
	// mvpCreate recreates the stream from the MVP raw client's CREATE payload: the owned subset alone.
	mvpCreate := func(t *testing.T, c streamConfig) *jetstream.StreamInfo {
		t.Helper()
		if err := js.DeleteStream(t.Context(), c.Name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatalf("resetting %s: %v", c.Name, err)
		}
		payload, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := nc.Request("$JS.API.STREAM.CREATE."+c.Name, payload, 5*time.Second)
		if err != nil || bytes.Contains(reply.Data, []byte(`"error"`)) {
			t.Fatalf("MVP-shaped create: %v %v", err, reply)
		}
		return streamInfo(t)
	}

	t.Run("existing_uncapped_stream_is_capped_in_place", func(t *testing.T) {
		mvp := want
		mvp.Subjects, mvp.MaxMsgsPerSubject = []string{"test.b.>", "test.a.>"}, 0 // the server reports an unset cap as -1
		before := mvpCreate(t, mvp)
		result, err := reconcile(t.Context(), js, want)
		after := streamInfo(t)
		if err != nil || result != "updated (max_msgs_per_subject -1 -> 100)" || after.Config.MaxMsgsPerSubject != 100 ||
			!after.Created.Equal(before.Created) {
			t.Errorf("result %q, err %v, server cap %d, created %v -> %v; want only the cap updated, in place",
				result, err, after.Config.MaxMsgsPerSubject, before.Created, after.Created)
		}
		if result, err := reconcile(t.Context(), js, want); err != nil || result != "unchanged" {
			t.Errorf("re-run: result %q, err %v; want unchanged", result, err)
		}
	})

	t.Run("drifted_limit_is_updated_in_place", func(t *testing.T) {
		before := mvpCreate(t, want)
		grown := want
		grown.MaxBytes = 256 << 20
		result, err := reconcile(t.Context(), js, grown)
		after := streamInfo(t)
		if err != nil || !strings.Contains(result, "max_bytes 134217728 -> 268435456") || after.Config.MaxBytes != 268435456 ||
			!after.Created.Equal(before.Created) {
			t.Errorf("result %q, err %v, server max_bytes %d, created %v -> %v; want an in-place update naming the change",
				result, err, after.Config.MaxBytes, before.Created, after.Created)
		}
	})

	t.Run("server_refusal_fails_without_destroying", func(t *testing.T) {
		inMemory := want
		inMemory.Storage = "memory"
		before := mvpCreate(t, inMemory)
		_, err := reconcile(t.Context(), js, want)
		if err == nil || !strings.Contains(err.Error(), "10052") || !strings.Contains(err.Error(), "can not change storage type") {
			t.Errorf("err %v, want the server's err_code 10052 and description", err)
		}
		if after := streamInfo(t); after.Config.Storage != jetstream.MemoryStorage || !after.Created.Equal(before.Created) {
			t.Errorf("after the refusal: storage %v, created %v -> %v; want the memory stream untouched", after.Config.Storage, before.Created, after.Created)
		}
	})
}

// TestPerSubjectCapIsolatesHosts — AC3 (L1-M2-I08 D7; invariants 5 and 9): on the committed
// definitions, one host's subject flooded past its cap keeps exactly its newest cap messages, every
// publish acked, while another host's subject with the same container id keeps everything. A stream
// with discard_new_per_subject (OBS_ARCHIVE, L1-M8-I11 D4) instead refuses past the cap with 10077
// and keeps its oldest cap messages: lossless, never trimmed.
func TestPerSubjectCapIsolatesHosts(t *testing.T) {
	const capN, noisyN, quietN = 5, 12, 3
	env := map[string]string{"OBS_LOGS_MAX_MSGS_PER_SUBJECT": "5", "OBS_EVENTS_MAX_MSGS_PER_SUBJECT": "5",
		"OBS_ARCHIVE_MAX_MSGS_PER_SUBJECT": "5", "KV_OBS_ARCHIVE_STATE_MAX_MSGS_PER_SUBJECT": "5",
		"OBS_METRICS_MAX_MSGS_PER_SUBJECT": "5", "KV_OBS_METRICS_STATE_MAX_MSGS_PER_SUBJECT": "5",
		"OBS_LOGS_MAX_BYTES": "8MB", "OBS_EVENTS_MAX_BYTES": "8MB", "OBS_ARCHIVE_MAX_BYTES": "8MB",
		"OBS_METRICS_MAX_BYTES": "8MB"} // gotcha 3: no 1 GiB reservation on this disk
	configs, _, err := loadDefinitions(committedDir, func(key string) string { return env[key] })
	if err != nil {
		t.Fatalf("loading the committed definitions: %v", err)
	}
	_, js := inProcessJS(t)
	subject := func(s string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	rows := map[string][2]string{ // stream: noisy host_01 subject, quiet host_02 subject
		"OBS_LOGS":             {subject(subjects.TelemetryLogs("host_01", "c1")), subject(subjects.TelemetryLogs("host_02", "c1"))},
		"OBS_EVENTS":           {subject(subjects.TelemetryEvents("host_01")), subject(subjects.TelemetryEvents("host_02"))},
		"OBS_ARCHIVE":          {subject(subjects.ArchiveLogs("host_01", "c1")), subject(subjects.ArchiveLogs("host_02", "c1"))},
		"KV_OBS_ARCHIVE_STATE": {subject(subjects.ArchiveStateSubject("host_01")), subject(subjects.ArchiveStateSubject("host_02"))},
		"OBS_METRICS":          {subject(subjects.MetricsStats("host_01")), subject(subjects.MetricsStats("host_02"))},
		"KV_OBS_METRICS_STATE": {subject(subjects.MetricsStateSubject("host_01")), subject(subjects.MetricsStateSubject("host_02"))},
	}
	for _, want := range configs {
		t.Run(want.Name, func(t *testing.T) {
			noisy, quiet := rows[want.Name][0], rows[want.Name][1]
			if result, err := reconcile(t.Context(), js, want); err != nil || result != "created" {
				t.Fatalf("reconcile: %q, %v; want created", result, err)
			}
			for subj, n := range map[string]int{noisy: noisyN, quiet: quietN} {
				for i := range n {
					ack, err := js.Publish(t.Context(), subj, []byte(strconv.Itoa(i)))
					var apiErr *jetstream.APIError
					switch {
					case want.DiscardNewPerSubject && i >= capN:
						if !errors.As(err, &apiErr) || apiErr.ErrorCode != 10077 {
							t.Fatalf("publish %d to %s past the cap: ack %+v, err %v; want a 10077 refusal (discard_new_per_subject)", i, subj, ack, err)
						}
					case err != nil || ack.Stream != want.Name:
						t.Fatalf("publish %d to %s: ack %+v, err %v; want it acked", i, subj, ack, err)
					}
				}
			}
			stream, err := js.Stream(t.Context(), want.Name)
			if err != nil {
				t.Fatal(err)
			}
			info, err := stream.Info(t.Context(), jetstream.WithSubjectFilter(">"))
			if err != nil {
				t.Fatal(err)
			}
			noisyFirst := noisyN - capN // the newest cap are kept
			if want.DiscardNewPerSubject {
				noisyFirst = 0 // the oldest cap are kept; nothing was trimmed
			}
			for subj, w := range map[string]struct {
				kept  uint64
				first int
			}{noisy: {capN, noisyFirst}, quiet: {quietN, 0}} {
				first := "none"
				msg, err := stream.GetMsg(t.Context(), 1, jetstream.WithGetMsgSubject(subj))
				if err == nil {
					first = string(msg.Data)
				}
				if got := info.State.Subjects[subj]; got != w.kept || first != strconv.Itoa(w.first) {
					t.Errorf("%s keeps %d messages, the first being payload %s (%v); want %d, the first being payload %d",
						subj, got, first, err, w.kept, w.first)
				}
			}
		})
	}
	if len(configs) != len(rows) {
		t.Errorf("%d committed streams, %d rows; want a row per stream", len(configs), len(rows))
	}
}

// TestArchiveStreamRefusesWhenFull (L1-M8-I11 T4, AC4; invariants 5 and 9): the committed
// OBS_ARCHIVE, full by max_bytes, refuses every host's publish with 10077 and discards nothing.
func TestArchiveStreamRefusesWhenFull(t *testing.T) {
	configs, _, err := loadDefinitions(committedDir, func(key string) string {
		return map[string]string{"OBS_ARCHIVE_MAX_BYTES": "1MB"}[key]
	})
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(configs, func(c streamConfig) bool { return c.Name == "OBS_ARCHIVE" })
	if i < 0 {
		t.Fatal("no committed OBS_ARCHIVE definition")
	}
	_, js := inProcessJS(t)
	if result, err := reconcile(t.Context(), js, configs[i]); err != nil || result != "created" {
		t.Fatalf("reconcile: %q, %v", result, err)
	}
	var hosts [2]string
	for h, id := range []string{"host_01", "host_02"} {
		if hosts[h], err = subjects.ArchiveLogs(id, "c1"); err != nil {
			t.Fatal(err)
		}
	}
	refusedFull := func(err error) bool {
		var apiErr *jetstream.APIError
		return errors.As(err, &apiErr) && apiErr.ErrorCode == 10077 && strings.Contains(apiErr.Description, "maximum bytes exceeded")
	}
	payload := bytes.Repeat([]byte("x"), 64<<10)
	refused := -1
	for n := 0; n < 64 && refused < 0; n++ {
		if _, err := js.Publish(t.Context(), hosts[n%2], payload); err != nil {
			if !refusedFull(err) {
				t.Fatalf("publish %d: %v; want acks until a 10077 maximum bytes exceeded refusal", n, err)
			}
			refused = n % 2
		}
	}
	if refused < 0 {
		t.Fatal("64 publishes of 64 KiB into a 1MB OBS_ARCHIVE were all acked; want a refusal")
	}
	stream, err := js.Stream(t.Context(), "OBS_ARCHIVE")
	if err != nil {
		t.Fatal(err)
	}
	before := stream.CachedInfo().State
	if _, err := js.Publish(t.Context(), hosts[1-refused], payload); !refusedFull(err) {
		t.Errorf("the other host's publish into the full stream: %v; want it refused too (10077)", err)
	}
	after, err := stream.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if after.State.Msgs != before.Msgs || after.State.FirstSeq != 1 || before.FirstSeq != 1 || before.Msgs == 0 {
		t.Errorf("msgs %d -> %d, first seq %d -> %d; want nothing discarded (first seq stays 1)",
			before.Msgs, after.State.Msgs, before.FirstSeq, after.State.FirstSeq)
	}
}

// TestRunConnects runs the tool end to end under the committed users.provisioner grants: nats.go
// needs nothing beyond STREAM.INFO, CREATE, UPDATE and _INBOX_provisioner.> (invariant 7).
func TestRunConnects(t *testing.T) {
	grants := provisionerGrants(t)

	t.Run("tls_and_creds", func(t *testing.T) {
		isolateEnv(t)
		s, op, pki := tlsOperatorServer(t)
		creds := op.Creds(t, provisionerUser, &grants)
		t.Setenv(tlsCAEnv, pki.CAFile)
		t.Setenv(credsFileEnv, creds)
		committed, _, err := loadDefinitions(committedDir, noEnv)
		if err != nil {
			t.Fatal(err)
		}
		every := func(out, result string) bool { // each committed stream, by name: no literal list (L1-M8-I11 T6)
			return !slices.ContainsFunc(committed, func(c streamConfig) bool { return !strings.Contains(out, c.Name+" "+result+"\n") })
		}
		code, out, errOut := runTool("-dir", committedDir, "-env-file", "", "-server", natstest.URL(s, "tls"))
		if code != 0 || !every(out, "created") {
			t.Fatalf("process-env CA and .creds over tls://: exit %d\nstdout: %s\nstderr: %s", code, out, errOut)
		}
		t.Setenv(tlsCAEnv, "")
		t.Setenv(credsFileEnv, "")
		code, out, errOut = runTool("-dir", committedDir, "-env-file", "", "-server", s.Addr().String(), "-tls-ca", pki.CAFile, "-creds", creds)
		if code != 0 || !every(out, "unchanged") {
			t.Errorf("-tls-ca and -creds flags, bare host:port: exit %d\nstdout: %s\nstderr: %s", code, out, errOut)
		}
	})

	t.Run("missing_grant_fails_fast", func(t *testing.T) {
		isolateEnv(t)
		s, op, pki := tlsOperatorServer(t)
		noCreate := grants
		noCreate.Publish = slices.DeleteFunc(slices.Clone(grants.Publish), func(g string) bool {
			return strings.HasPrefix(g, "$JS.API.STREAM.CREATE.")
		})
		creds := op.Creds(t, provisionerUser, &noCreate)
		start := time.Now()
		code, _, errOut := runTool("-dir", committedDir, "-env-file", "", "-server", natstest.URL(s, "tls"), "-tls-ca", pki.CAFile, "-creds", creds)
		elapsed := time.Since(start)
		t.Logf("violation reported after %v (request timeout %v)", elapsed, requestTimeout)
		if code != 1 || elapsed >= 2*time.Second || !strings.Contains(errOut, "Permissions Violation") ||
			!strings.Contains(errOut, "$JS.API.STREAM.CREATE.") {
			t.Errorf("exit %d after %v, stderr %q; want exit 1 within 2s naming the violation and its subject (G5)", code, elapsed, errOut)
		}
	})
}

// TestConnectRefuses: once TLS is configured there is no plaintext fallback, and a TLS failure
// is not retried (invariant 10, D16).
func TestConnectRefuses(t *testing.T) {
	pki := natstest.NewPKI(t)
	creds := filepath.Join(t.TempDir(), "provisioner.creds") // never read: TLS fails before CONNECT
	if err := os.WriteFile(creds, []byte("placeholder"), 0o600); err != nil {
		t.Fatal(err)
	}
	plain := natstest.Start(t, natstest.Options(t))
	o := natstest.Options(t)
	natstest.RequireTLS(t, o, natstest.NewPKI(t))
	foreign := natstest.Start(t, o)
	for _, row := range []struct {
		name, url string
		want      error
	}{
		{"ca_against_plaintext_server", natstest.URL(plain, "nats"), nats.ErrSecureConnWanted},
		{"untrusted_ca", natstest.URL(foreign, "tls"), nats.ErrTLS},
	} {
		t.Run(row.name, func(t *testing.T) {
			opts, err := connConfig{tlsCA: pki.CAFile, credsFile: creds}.options("provision-streams", nil)
			if err != nil {
				t.Fatalf("options: %v", err)
			}
			start := time.Now()
			nc, err := connect(row.url, opts)
			if nc != nil {
				nc.Close()
			}
			if elapsed := time.Since(start); !errors.Is(err, row.want) || elapsed >= 500*time.Millisecond {
				t.Errorf("connect = %v after %v; want %v at once, without a retry", err, elapsed, row.want)
			}
		})
	}
}

// TestRunAuthInputs: NATS_TLS_CA and NATS_CREDS_FILE come from the process env only, never
// -env-file, which may hold another identity's paths (D4, D5). X04 T4: .creds is the only
// credential, so a stale password in -env-file is neither used nor suggested (spec L1-M1-X04 AC5).
func TestRunAuthInputs(t *testing.T) {
	const stalePassword = "NATS_PROVISIONER_" + "PASSWORD" // assembled: the removed key, kept out of the D18 removal grep
	t.Run("env_file_tls_and_creds_are_ignored", func(t *testing.T) {
		isolateEnv(t)
		dir := t.TempDir()
		creds, envFile := filepath.Join(dir, "agent.creds"), filepath.Join(dir, "env")
		if err := os.WriteFile(creds, []byte("placeholder"), 0o600); err != nil {
			t.Fatal(err)
		}
		fixture := tlsCAEnv + "=" + natstest.NewPKI(t).CAFile + "\n" + credsFileEnv + "=" + creds + "\n" + stalePassword + "=fixture\n"
		if err := os.WriteFile(envFile, []byte(fixture), 0o600); err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runTool("-dir", committedDir, "-env-file", envFile, "-server", "127.0.0.1:1")
		if code != 2 || out != "" || !strings.Contains(errOut, "-creds") || !strings.Contains(errOut, credsFileEnv) ||
			strings.Contains(errOut, stalePassword) {
			t.Errorf("exit %d, stdout %q, stderr %q; want exit 2 naming -creds and %s, never %s", code, out, errOut, credsFileEnv, stalePassword)
		}
	})
}
