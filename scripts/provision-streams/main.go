// Command provision-streams applies the committed JetStream stream definitions
// (deploy/nats/streams/*.json) to NATS (MVP-M1-I03, L1-M1-I03; L1_DESIGN.md §2 invariant 5).
// Each stream is created when absent, left untouched when its owned fields already match, and
// updated in place when they drift. It never deletes, purges or recreates a stream: a change the
// server refuses fails with the server's own text.
//
// Usage:
//
//	go run ./scripts/provision-streams [-dir deploy/nats/streams] [-env-file .env]
//		[-server tls://127.0.0.1:4222] [-tls-ca $NATS_TLS_CA] [-creds $NATS_CREDS_FILE]
//
// (run by `make up` once the stack is healthy)
//
// Overrides: a definition named NAME takes max_age from NAME_MAX_AGE, max_bytes from
// NAME_MAX_BYTES and max_msgs_per_subject from NAME_MAX_MSGS_PER_SUBJECT (a positive whole
// number), looked up in the process env, then -env-file, then the file itself; an empty value is
// unset. Byte sizes are binary (1GB = 1024^3 bytes). The per-subject cap is required and ≥ 1: the
// server reads 0 and -1 as unlimited (L1-M2-I08 D6).
//
// Optional owned booleans, false when absent (L1-M8-I11 §6.3): allow_direct, allow_rollup_hdrs and
// deny_delete (the KV bucket layout, KV_OBS_ARCHIVE_STATE.json) and discard_new_per_subject, which
// requires discard "new": a stream at its per-subject cap then refuses the publish rather than
// trimming the subject's oldest message (OBS_ARCHIVE.json; spec D4).
//
// Connection: the nats.go jetstream management API, as the provisioner identity, sending only
// STREAM.INFO, CREATE and UPDATE. -server is a NATS URL (nats://, tls://) or host:port. TLS is
// on when -tls-ca is set or the URL is tls://, and never falls back to plaintext (invariant 10).
// -creds authenticates by .creds, the only credential (L1-M1-X04; `make up` passes
// <HOSTCTL_STATE_DIR>/creds/provisioner.creds). -tls-ca and -creds default to NATS_TLS_CA and
// NATS_CREDS_FILE from the process env only, never -env-file, which may hold another identity's
// paths (spec L1-M1-I03 D4). A permissions violation fails the run at once instead of waiting out the
// request timeout (G5).
//
// Exit 0 = every stream created, unchanged or updated; 1 = the server refused, was
// unreachable, failed TLS or reported a permissions violation; 2 = invalid local input (flags,
// files, definitions, overrides, credentials, CA). All local input is validated before
// connecting.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	provisionerUser = "provisioner"
	inboxPrefix     = "_INBOX_provisioner"
	tlsCAEnv        = "NATS_TLS_CA"
	credsFileEnv    = "NATS_CREDS_FILE" //nolint:gosec // G101: the env key's name, not a credential

	dialAttempts   = 10
	dialInterval   = 500 * time.Millisecond
	dialTimeout    = 2 * time.Second
	requestTimeout = 5 * time.Second
)

var (
	streamName = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	byteSize   = regexp.MustCompile(`^([0-9]+)(B|KB|MB|GB)$`)
	byteUnits  = map[string]int64{"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}
)

// definition is one deploy/nats/streams/*.json, decoded with DisallowUnknownFields.
type definition struct {
	Comment           string   `json:"_comment"`
	Name              string   `json:"name"`
	Subjects          []string `json:"subjects"`
	Storage           string   `json:"storage"`
	Retention         string   `json:"retention"`
	Discard           string   `json:"discard"`
	MaxAge            string   `json:"max_age"`
	MaxBytes          string   `json:"max_bytes"`
	MaxMsgsPerSubject int64    `json:"max_msgs_per_subject"`
	DuplicateWindow   string   `json:"duplicate_window"`
	NumReplicas       int      `json:"num_replicas"`

	AllowDirect          bool `json:"allow_direct"`
	AllowRollup          bool `json:"allow_rollup_hdrs"`
	DenyDelete           bool `json:"deny_delete"`
	DiscardNewPerSubject bool `json:"discard_new_per_subject"`
}

// streamConfig is the owned subset of the server's StreamConfig: what reconcile compares and,
// through toJS, what is sent on CREATE/UPDATE (spec L1-M1-I03 D10). time.Duration encodes as
// integer ns.
type streamConfig struct {
	Name              string        `json:"name"`
	Subjects          []string      `json:"subjects"`
	Retention         string        `json:"retention"`
	MaxAge            time.Duration `json:"max_age"`
	MaxBytes          int64         `json:"max_bytes"`
	MaxMsgsPerSubject int64         `json:"max_msgs_per_subject"`
	Discard           string        `json:"discard"`
	Storage           string        `json:"storage"`
	NumReplicas       int           `json:"num_replicas"`
	DuplicateWindow   time.Duration `json:"duplicate_window"`

	// The JSON names equal nats.go's StreamConfig tags, so toJS and fromJS round-trip them.
	AllowDirect          bool `json:"allow_direct"`
	AllowRollup          bool `json:"allow_rollup_hdrs"`
	DenyDelete           bool `json:"deny_delete"`
	DiscardNewPerSubject bool `json:"discard_new_per_subject"`
}

// lookupEnv returns the first non-empty of the process env, then the env file.
type lookupEnv func(key string) string

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("provision-streams", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dir := flags.String("dir", "deploy/nats/streams", "directory of stream definitions (*.json)")
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	server := flags.String("server", "tls://127.0.0.1:4222", "NATS URL (nats://, tls://) or host:port")
	tlsCA := flags.String("tls-ca", os.Getenv(tlsCAEnv),
		"CA file that verifies the server; engages TLS (default $NATS_TLS_CA, process env only)")
	credsFile := flags.String("creds", os.Getenv(credsFileEnv),
		"NATS .creds file, required (default $NATS_CREDS_FILE, process env only)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "provision-streams: %v\n", err)
		return code
	}
	if flags.NArg() > 0 {
		return fail(2, fmt.Errorf("unexpected arguments %q", flags.Args()))
	}

	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	wants, notes, err := loadDefinitions(*dir, env)
	if err != nil {
		return fail(2, err)
	}

	// A permissions violation reaches nats.go asynchronously and would leave the request
	// waiting for its timeout; cancelling the run's context fails it at once (D9, G5).
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	onAsync := func(_ *nats.Conn, _ *nats.Subscription, err error) {
		if errors.Is(err, nats.ErrPermissionViolation) {
			cancel(err)
		}
	}
	cfg := connConfig{server: *server, tlsCA: *tlsCA, credsFile: *credsFile}
	opts, err := cfg.options("provision-streams", onAsync)
	if err != nil {
		return fail(2, err)
	}
	for _, note := range notes {
		_, _ = fmt.Fprintf(stdout, "provision-streams: %s\n", note)
	}

	nc, err := connect(cfg.server, opts)
	if err != nil {
		if errors.Is(err, nats.ErrAuthorization) {
			err = fmt.Errorf("server refused CONNECT as %s (does -creds hold this stack's creds/provisioner.creds? run make up): %w",
				provisionerUser, err)
		}
		return fail(1, err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fail(1, fmt.Errorf("jetstream: %w", err))
	}
	for _, want := range wants {
		result, err := reconcile(ctx, js, want)
		if err != nil {
			if cause := context.Cause(ctx); cause != nil && !errors.Is(err, cause) {
				err = fmt.Errorf("%w: %w", err, cause)
			}
			return fail(1, err)
		}
		_, _ = fmt.Fprintf(stdout, "provision-streams: %s %s\n", want.Name, result)
	}
	return 0
}

// newLookupEnv reads path (unless empty) and returns the process-env-first lookup (D4).
func newLookupEnv(path string) (lookupEnv, error) {
	fileEnv := map[string]string{}
	if path != "" {
		var err error
		if fileEnv, err = readEnvFile(path); err != nil {
			return nil, err
		}
	}
	return func(key string) string {
		if value := os.Getenv(key); value != "" {
			return value
		}
		return fileEnv[key]
	}, nil
}

// readEnvFile parses KEY=value lines: blank and #-lines are skipped, a trailing ` #`
// comment is cut, and one matching pair of quotes is stripped.
func readEnvFile(path string) (map[string]string, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the operator's own env file (-env-file), read-only
	if err != nil {
		return nil, fmt.Errorf("reading env file: %w", err)
	}
	env := map[string]string{}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		key, value, ok := strings.Cut(line, "=")
		if line == "" || strings.HasPrefix(line, "#") || !ok {
			continue
		}
		value, _, _ = strings.Cut(value, " #")
		value = strings.TrimSpace(value)
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		env[strings.TrimSpace(key)] = value
	}
	return env, nil
}

// parseByteSize reads a positive whole number with a binary unit: B, KB, MB or GB, any
// case (D3). Decimals, signs, spaces and single-letter units are refused.
func parseByteSize(s string) (int64, error) {
	m := byteSize.FindStringSubmatch(strings.ToUpper(s))
	if m == nil {
		return 0, fmt.Errorf("%q is not a byte size: want a whole number with B, KB, MB or GB (binary, 1GB = 1024^3 bytes)", s)
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	unit := byteUnits[m[2]]
	if err != nil || n > math.MaxInt64/unit {
		return 0, fmt.Errorf("%q is out of range", s)
	}
	if n == 0 {
		return 0, fmt.Errorf("%q must be positive", s)
	}
	return n * unit, nil
}

// positiveCount parses a base-10 whole number ≥ 1 (L1-M2-I08 D6): for max_msgs_per_subject the
// server reads 0 and -1 as unlimited, which invariant 5 forbids.
func positiveCount(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a whole number", s)
	}
	if n < 1 {
		return 0, fmt.Errorf("%q must be positive (0 and -1 mean unlimited to the server)", s)
	}
	return n, nil
}

func positiveDuration(s string) (time.Duration, error) {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("%q must be positive", s)
	}
	return d, nil
}

// loadDefinitions validates every *.json in dir, sorted by name, applying env overrides.
// The notes describe each override in effect.
func loadDefinitions(dir string, env lookupEnv) ([]streamConfig, []string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("reading stream definitions: %w", err)
	}
	var (
		configs []streamConfig
		notes   []string
	)
	for _, entry := range entries {
		if !entry.Type().IsRegular() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		cfg, cfgNotes, err := loadDefinition(path, env)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", filepath.ToSlash(path), err)
		}
		configs = append(configs, cfg)
		notes = append(notes, cfgNotes...)
	}
	if len(configs) == 0 {
		return nil, nil, fmt.Errorf("%s holds no *.json stream definition", filepath.ToSlash(dir))
	}
	return configs, notes, nil
}

func loadDefinition(path string, env lookupEnv) (streamConfig, []string, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: a definition file listed from -dir, read-only
	if err != nil {
		return streamConfig{}, nil, err
	}
	var def definition
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&def); err != nil {
		return streamConfig{}, nil, fmt.Errorf("decoding (keys are the server's StreamConfig names): %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return streamConfig{}, nil, errors.New("trailing data after the definition object")
	}

	base := strings.TrimSuffix(filepath.Base(path), ".json")
	switch {
	case strings.TrimSpace(def.Comment) == "":
		return streamConfig{}, nil, errors.New("_comment: missing or empty; every definition carries its header comment")
	case !streamName.MatchString(def.Name):
		return streamConfig{}, nil, fmt.Errorf("name: %q does not match %s", def.Name, streamName)
	case def.Name != base:
		return streamConfig{}, nil, fmt.Errorf("name: %q must equal the file basename %q", def.Name, base)
	case len(def.Subjects) == 0 || slices.Contains(def.Subjects, ""):
		return streamConfig{}, nil, errors.New("subjects: must list at least one non-empty subject")
	case !slices.Contains([]string{"file", "memory"}, def.Storage):
		return streamConfig{}, nil, fmt.Errorf("storage: %q, want file or memory", def.Storage)
	case !slices.Contains([]string{"limits", "interest", "workqueue"}, def.Retention):
		return streamConfig{}, nil, fmt.Errorf("retention: %q, want limits, interest or workqueue", def.Retention)
	case !slices.Contains([]string{"old", "new"}, def.Discard):
		return streamConfig{}, nil, fmt.Errorf("discard: %q, want old or new", def.Discard)
	case def.DiscardNewPerSubject && def.Discard != "new":
		return streamConfig{}, nil, fmt.Errorf("discard_new_per_subject: true requires discard \"new\", not %q (the server refuses it)", def.Discard)
	case def.NumReplicas != 1:
		return streamConfig{}, nil, fmt.Errorf("num_replicas: %d, want 1 (a single server, MVP_SCOPE.md §5 Q8)", def.NumReplicas)
	}

	var notes []string
	maxAge, note, err := overridable(env, def.Name, "max_age", def.MaxAge, positiveDuration)
	if err != nil {
		return streamConfig{}, nil, err
	}
	ageFrom := ""
	if note != "" {
		notes, ageFrom = append(notes, note), " (from "+def.Name+"_MAX_AGE)"
	}
	maxBytes, note, err := overridable(env, def.Name, "max_bytes", def.MaxBytes, parseByteSize)
	if err != nil {
		return streamConfig{}, nil, err
	}
	if note != "" {
		notes = append(notes, note)
	}
	perSubject, note, err := overridable(env, def.Name, "max_msgs_per_subject", strconv.FormatInt(def.MaxMsgsPerSubject, 10), positiveCount)
	if err != nil {
		return streamConfig{}, nil, err
	}
	if note != "" {
		notes = append(notes, note)
	}
	window, err := positiveDuration(def.DuplicateWindow)
	if err != nil {
		return streamConfig{}, nil, fmt.Errorf("duplicate_window: %w", err)
	}
	if window > maxAge {
		return streamConfig{}, nil, fmt.Errorf("duplicate_window: %s exceeds max_age %s%s; the server refuses a window longer than the age",
			window, maxAge, ageFrom)
	}

	return streamConfig{
		Name: def.Name, Subjects: def.Subjects, Retention: def.Retention, MaxAge: maxAge, MaxBytes: maxBytes,
		MaxMsgsPerSubject: perSubject, Discard: def.Discard, Storage: def.Storage, NumReplicas: def.NumReplicas,
		DuplicateWindow: window, AllowDirect: def.AllowDirect, AllowRollup: def.AllowRollup, DenyDelete: def.DenyDelete,
		DiscardNewPerSubject: def.DiscardNewPerSubject,
	}, notes, nil
}

// overridable resolves one limit from <NAME>_<FIELD> when that key is non-empty, else from
// the committed value (D4, D14). The note is empty when no override applies.
func overridable[T any](env lookupEnv, name, field, committed string, parse func(string) (T, error)) (T, string, error) {
	key := name + "_" + strings.ToUpper(field)
	if value := env(key); value != "" {
		v, err := parse(value)
		if err != nil {
			return v, "", fmt.Errorf("%s=%q (overriding %s): %w", key, value, field, err)
		}
		return v, fmt.Sprintf("%s %s %s from %s (committed %s)", name, field, value, key, committed), nil
	}
	v, err := parse(committed)
	if err != nil {
		return v, "", fmt.Errorf("%s: %w", field, err)
	}
	return v, "", nil
}

// connConfig is everything the tool needs to reach NATS (spec L1-M1-I03 D4–D8; .creds only
// since L1-M1-X04).
type connConfig struct {
	server    string // -server
	tlsCA     string // -tls-ca
	credsFile string // -creds
}

// options returns the nats.Options for c. It fails on local input only (exit 2, D18): no
// .creds, a creds path that is not a regular file (UserCredentials reads lazily), or a CA that
// is unreadable or unparseable, found by applying every option to a scratch Options, because
// RootCAs reads and parses at apply time. onAsync may be nil.
func (c connConfig) options(name string, onAsync nats.ErrHandler) ([]nats.Option, error) {
	opts := []nats.Option{
		nats.Name(name),
		nats.CustomInboxPrefix(inboxPrefix),
		nats.Timeout(dialTimeout),
		nats.MaxReconnects(0),
	}
	if onAsync != nil {
		opts = append(opts, nats.ErrorHandler(onAsync))
	}
	if c.credsFile == "" {
		return nil, fmt.Errorf("no NATS credentials: set -creds or %s (process env only)", credsFileEnv)
	}
	info, err := os.Stat(c.credsFile)
	if err != nil {
		return nil, fmt.Errorf("-creds: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("-creds %q is not a regular file", c.credsFile)
	}
	opts = append(opts, nats.UserCredentials(c.credsFile))
	if c.tlsCA != "" {
		opts = append(opts, nats.RootCAs(c.tlsCA))
	}
	scratch := nats.GetDefaultOptions()
	for _, opt := range opts {
		if err := opt(&scratch); err != nil {
			return nil, fmt.Errorf("-tls-ca %q: %w", c.tlsCA, err)
		}
	}
	return opts, nil
}

// connect dials with bounded retries while the port comes up (D16). Only a dial failure is
// retried: never TLS, a missing TLS listener or a refused identity.
func connect(server string, opts []nats.Option) (*nats.Conn, error) {
	var err error
	for attempt := 1; attempt <= dialAttempts; attempt++ {
		var nc *nats.Conn
		if nc, err = nats.Connect(server, opts...); err == nil {
			return nc, nil
		}
		if !dialFailure(err) {
			return nil, fmt.Errorf("connecting to %s: %w", server, err)
		}
		if attempt < dialAttempts {
			time.Sleep(dialInterval)
		}
	}
	return nil, fmt.Errorf("connecting to %s after %d attempts: %w", server, dialAttempts, err)
}

// dialFailure: on Windows a refused dial is a raw *net.OpError, not nats.ErrNoServers, and a
// TLS alert can also be an OpError, so ErrTLS is excluded first (spec §7 gotchas 1 and 2).
func dialFailure(err error) bool {
	if errors.Is(err, nats.ErrTLS) || errors.Is(err, nats.ErrSecureConnWanted) || errors.Is(err, nats.ErrAuthorization) {
		return false
	}
	var opErr *net.OpError
	return errors.Is(err, nats.ErrNoServers) || (errors.As(err, &opErr) && opErr.Op == "dial")
}

// reconcile brings one stream to want: Stream (STREAM.INFO) first; CreateStream on
// ErrStreamNotFound; nothing when the owned fields match; UpdateStream when they drift (D11).
// There is no delete or purge path.
func reconcile(ctx context.Context, js jetstream.StreamManager, want streamConfig) (string, error) {
	cfg, err := toJS(want)
	if err != nil {
		return "", fmt.Errorf("%s: encoding the stream config: %w", want.Name, err)
	}
	infoCtx, cancelInfo := context.WithTimeout(ctx, requestTimeout)
	stream, err := js.Stream(infoCtx, want.Name)
	cancelInfo()
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound):
		createCtx, cancelCreate := context.WithTimeout(ctx, requestTimeout)
		defer cancelCreate()
		if _, err := js.CreateStream(createCtx, cfg); err != nil {
			return "", streamError(want.Name, "create", err)
		}
		return "created", nil
	case err != nil:
		return "", streamError(want.Name, "info", err)
	}

	have, err := fromJS(stream.CachedInfo().Config)
	if err != nil {
		return "", fmt.Errorf("%s: decoding the server's stream config: %w", want.Name, err)
	}
	diffs := differences(have, want)
	if len(diffs) == 0 {
		return "unchanged", nil
	}
	updateCtx, cancelUpdate := context.WithTimeout(ctx, requestTimeout)
	defer cancelUpdate()
	if _, err := js.UpdateStream(updateCtx, cfg); err != nil {
		err = streamError(want.Name, "update", err)
		var apiErr *jetstream.APIError
		if errors.As(err, &apiErr) {
			err = fmt.Errorf("%w; the provisioner never deletes a stream, migrate it by hand", err)
		}
		return "", err
	}
	return "updated (" + strings.Join(diffs, ", ") + ")", nil
}

// streamError names the stream and the call; a server refusal carries its err_code and text.
func streamError(name, call string, err error) error {
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		return fmt.Errorf("%s: stream %s refused by server: %w", name, call, err)
	}
	return fmt.Errorf("%s: stream %s: %w", name, call, err)
}

// toJS is the wire payload: the owned subset re-decoded as the typed config, so the enums keep
// their JSON forms; the zero-valued extras are server defaults (D10).
func toJS(c streamConfig) (jetstream.StreamConfig, error) { return recode[jetstream.StreamConfig](c) }

// fromJS projects the server's config onto the owned subset.
func fromJS(c jetstream.StreamConfig) (streamConfig, error) { return recode[streamConfig](c) }

func recode[T any](v any) (T, error) {
	var out T
	data, err := json.Marshal(v)
	if err == nil {
		err = json.Unmarshal(data, &out)
	}
	return out, err
}

// differences lists each owned field that differs as "field old -> new"; subjects compare
// as sets because the server may reorder them.
func differences(have, want streamConfig) []string {
	var diffs []string
	haveSubjects, wantSubjects := slices.Clone(have.Subjects), slices.Clone(want.Subjects)
	slices.Sort(haveSubjects)
	slices.Sort(wantSubjects)
	if !slices.Equal(haveSubjects, wantSubjects) {
		diffs = append(diffs, fmt.Sprintf("subjects %q -> %q", have.Subjects, want.Subjects))
	}
	for _, f := range []struct {
		field      string
		have, want any
	}{
		{"name", have.Name, want.Name},
		{"storage", have.Storage, want.Storage},
		{"retention", have.Retention, want.Retention},
		{"discard", have.Discard, want.Discard},
		{"max_age", have.MaxAge, want.MaxAge},
		{"max_bytes", have.MaxBytes, want.MaxBytes},
		{"max_msgs_per_subject", have.MaxMsgsPerSubject, want.MaxMsgsPerSubject},
		{"duplicate_window", have.DuplicateWindow, want.DuplicateWindow},
		{"num_replicas", have.NumReplicas, want.NumReplicas},
		{"allow_direct", have.AllowDirect, want.AllowDirect},
		{"allow_rollup_hdrs", have.AllowRollup, want.AllowRollup},
		{"deny_delete", have.DenyDelete, want.DenyDelete},
		{"discard_new_per_subject", have.DiscardNewPerSubject, want.DiscardNewPerSubject},
	} {
		if f.have != f.want {
			diffs = append(diffs, fmt.Sprintf("%s %v -> %v", f.field, f.have, f.want))
		}
	}
	return diffs
}
