// Command read-agent-heartbeat prints the agent's AgentHeartbeat messages as they arrive on
// Core NATS, one JSON object per line (MVP-M2-X04 D3). It exists so active_log_streams
// (telemetry.proto:103, fed at apps/agent/internal/natsclient/heartbeat.go:92) can be read from
// outside the agent process without the agent opening an inbound listener: invariant 3 and the
// agent-no-listener standing gate both hold, and no apps/agent file is touched.
//
// Usage:
//
//	go run ./scripts/read-agent-heartbeat [-server tls://127.0.0.1:4222] [-env-file .env]
//		[-host-id ID] [-count N] [-timeout 25s] [-tls-ca $NATS_TLS_CA] [-creds $NATS_CREDS_FILE]
//
// It reads as the provisioner identity, through the read-only obs.agent.*.heartbeat subscribe
// grant in deploy/nats/permissions.json (users.provisioner): the measurement identity for this
// tool and the drills (tracker S6, settled by L1-M1-I03). -server is a NATS URL (nats://,
// tls://) or host:port. TLS is on when -tls-ca is set or the URL is tls://, and never falls
// back to plaintext (invariant 10). -creds authenticates by .creds, the only credential
// (L1-M1-X04; the drill rig passes <HOSTCTL_STATE_DIR>/creds/provisioner.creds). -tls-ca and
// -creds default to NATS_TLS_CA and NATS_CREDS_FILE from the process env only, never -env-file
// (spec L1-M1-I03 D4). The subject is built by packages/subjects, never written (invariant 4).
// Heartbeats are ephemeral Core NATS and are never persisted here (invariant 6).
//
// The whole decoded message is printed, not a selected field: the verbatim line is what
// docs/mvp/measurements.md §6 quotes, so a misread field is visible in the artifact.
//
// Exit 0 = -count heartbeats printed; 1 = NATS unreachable, refused, TLS failed or no heartbeat
// within -timeout; 2 = invalid local input (flags, env file, host id, credentials, CA).
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

const (
	// measurementUser is the identity whose .creds reads heartbeats: tracker S6, settled by
	// L1-M1-I03 (spec D1). No dedicated user exists.
	measurementUser = "provisioner"
	hostIDEnv       = "HOST_ID"
	tlsCAEnv        = "NATS_TLS_CA"
	credsFileEnv    = "NATS_CREDS_FILE" //nolint:gosec // G101: the env key's name, not a credential

	connectTimeout = 5 * time.Second
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("read-agent-heartbeat", flag.ContinueOnError)
	flags.SetOutput(stderr)
	server := flags.String("server", "tls://127.0.0.1:4222", "NATS URL (nats://, tls://) or host:port")
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	hostID := flags.String("host-id", "", "host id whose heartbeat to read (default: HOST_ID, then host_01)")
	count := flags.Int("count", 1, "heartbeats to print before exiting; 0 = until interrupted")
	timeout := flags.Duration("timeout", 25*time.Second, "how long to wait for the next heartbeat")
	tlsCA := flags.String("tls-ca", os.Getenv(tlsCAEnv),
		"CA file that verifies the server; engages TLS (default $NATS_TLS_CA, process env only)")
	credsFile := flags.String("creds", os.Getenv(credsFileEnv),
		"NATS .creds file, required (default $NATS_CREDS_FILE, process env only)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "read-agent-heartbeat: %v\n", err)
		return code
	}
	if flags.NArg() > 0 {
		return fail(2, fmt.Errorf("unexpected arguments %q", flags.Args()))
	}
	if *count < 0 {
		return fail(2, fmt.Errorf("-count %d must not be negative", *count))
	}

	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	cfg := connConfig{tlsCA: *tlsCA, credsFile: *credsFile}
	opts, err := cfg.options()
	if err != nil {
		return fail(2, err)
	}
	host := *hostID
	if host == "" {
		host = env(hostIDEnv)
	}
	if host == "" {
		host = "host_01"
	}
	subject, err := subjects.AgentHeartbeat(host)
	if err != nil {
		return fail(2, fmt.Errorf("heartbeat subject: %w", err))
	}

	conn, err := nats.Connect(*server, opts...)
	if err != nil {
		return fail(1, fmt.Errorf("connecting to %s: %w", *server, err))
	}
	defer conn.Close()

	sub, err := conn.SubscribeSync(subject)
	if err != nil {
		return fail(1, fmt.Errorf("subscribing to %s: %w", subject, err))
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := conn.Flush(); err != nil { // surfaces a permissions violation before the first wait
		return fail(1, fmt.Errorf("flushing the subscribe on %s: %w", subject, err))
	}
	if err := conn.LastError(); err != nil {
		return fail(1, fmt.Errorf("subscribe refused on %s: %w", subject, err))
	}

	marshal := protojson.MarshalOptions{EmitUnpopulated: true}
	for printed := 0; *count == 0 || printed < *count; printed++ {
		msg, err := sub.NextMsg(*timeout)
		if errors.Is(err, nats.ErrTimeout) {
			return fail(1, fmt.Errorf("no heartbeat on %s within %s", subject, *timeout))
		}
		if err != nil {
			return fail(1, fmt.Errorf("receiving on %s: %w", subject, err))
		}
		var hb messagingv1.AgentHeartbeat
		if err := proto.Unmarshal(msg.Data, &hb); err != nil {
			return fail(1, fmt.Errorf("decoding AgentHeartbeat: %w", err))
		}
		line, err := marshal.Marshal(&hb)
		if err != nil {
			return fail(1, fmt.Errorf("encoding AgentHeartbeat as JSON: %w", err))
		}
		// protojson deliberately varies its whitespace; compact it so the line pasted into
		// docs/mvp/measurements.md §6 is stable across runs.
		var compact bytes.Buffer
		if err := json.Compact(&compact, line); err != nil {
			return fail(1, fmt.Errorf("compacting AgentHeartbeat JSON: %w", err))
		}
		if _, err := fmt.Fprintf(stdout, "%s\n", compact.Bytes()); err != nil {
			return fail(1, fmt.Errorf("writing to stdout: %w", err))
		}
	}
	return 0
}

// connConfig is how the reader reaches NATS (spec L1-M1-I03 D4–D8; each tool keeps its own
// copy, D17; .creds only since L1-M1-X04).
type connConfig struct {
	tlsCA     string // -tls-ca
	credsFile string // -creds
}

// options returns the nats.Options for c, failing on local input only (exit 2, D18): no
// .creds, a creds path that is not a regular file, or a CA that is unreadable or unparseable
// (applied to a scratch Options, because RootCAs reads and parses at apply time). One attempt,
// no reconnect (D16).
func (c connConfig) options() ([]nats.Option, error) {
	opts := []nats.Option{nats.Name("read-agent-heartbeat"), nats.Timeout(connectTimeout), nats.MaxReconnects(0)}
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

// lookupEnv resolves one key: the process env first, then the -env-file.
type lookupEnv func(key string) string

// newLookupEnv reads path (unless empty) and returns the process-env-first lookup, matching
// scripts/provision-streams.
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

// readEnvFile parses KEY=value lines: blank and #-lines are skipped, a trailing ` #` comment is
// cut, and one matching pair of quotes is stripped.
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
