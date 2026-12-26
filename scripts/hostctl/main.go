// Command hostctl manages this dev host's NATS identity state: everything it writes is kept in
// HOSTCTL_STATE_DIR, a git-ignored directory (L1_SCOPE.md §3.1.5, §5.1; L1_DESIGN.md §6.5,
// §6.7). The identity state's own code, its lock included, is internal/identitystate, which the issuer
// service can use too (spec L2-M5-I07). hostctl never imports os/exec: it shells out to nothing, and it
// connects only for remove (when it has an identity to revoke) and rotate -finish, which
// push APP to the server as an in-memory SYS user over tls:// (spec L1-M1-I04 D14; spec L1-M1-I05
// D6, D12; spec L1-M3-I09 D9, D11). init, add, pki, check, bundle, pack, publish, rollback and plain rotate
// connect to nothing.
//
// Usage:
//
//	go run ./scripts/hostctl <subcommand> [flags]
//	go run ./scripts/hostctl help | -h | --help
//
// Subcommands (the dispatch table below; `hostctl help` lists them):
//
//	init   create the operator, accounts, agent signing key and service users once; converge them; make
//	       the issuer service's signing key, system user and shared secret once (spec L2-M5-I08)
//	add    mint agent-<host_id> and register the host (-exist-ok for idempotent bootstraps)
//	remove revoke agent-<host_id>, push APP, delete its .creds and registry entry (never the last host)
//	rotate mint a new agent-<host_id> beside the old one; -finish revokes the old one and pushes APP
//	check  verify every registered host has exactly one live identity and every identity a host
//	bundle write <state>/bundles/<host_id>/ for a remote host: the agent unit, agent.env, .creds, CA
//	       and README (`make agent-bundle` adds the image; spec L1-M3-I10)
//	pack   write <state>/upgrade/<version>/ for every host: the agent unit and README-upgrade.md
//	       (`make agent-upgrade-pack` adds the image; spec L2-M4-I06)
//	publish
//	       write <state>/install/: the agent image, the agent unit and their checksums, which new hosts download
//	       from central (`make install-files` saves the image; spec L2-M5-I09)
//	pki    create the dev CA once and (re)issue the NATS server certificate and the enrollment
//	       listener's, whose key a reissue keeps (`make pki`)
//	rollback
//	       prepare the identity state for an earlier release: re-sign APP with operator.nk and move
//	       app.jwt and the rotation records back to operator/ (spec L2-M5-I08 §6.6)
//
// State directory layout (spec L1-M1-I04 §6.3, spec L1-M1-I05 §6.2; modes are enforced where the
// OS has them):
//
//	<state>/                          0700  root
//	<state>/pki/                      0700  owned by `hostctl pki`
//	<state>/pki/ca.crt                0644  the dev CA certificate: every NATS client's NATS_TLS_CA
//	<state>/pki/ca.key                0600  the CA private key: hostctl only, never mounted
//	<state>/pki/server.crt            0644  the NATS server certificate (leaf only)
//	<state>/pki/server.key            0600  the NATS server private key: the nats service only
//	<state>/pki/enroll.crt            0644  the enrollment listener's certificate (leaf only): one name, and
//	                                        none under which NATS is reached (spec L2-M5-I08 D9)
//	<state>/pki/enroll.key            0644  its private key, never replaced: install commands pin it; for the
//	                                        nonroot backend (D-90), the 0700 directory guards it
//	<state>/operator/                 0700  hostctl only, never mounted as a directory; agent-signer.nk alone
//	                                        reaches the issuer, as one read-only file (spec L2-M5-B11 D8)
//	<state>/operator/{operator,sys,app,agent-signer}.nk, {operator,sys}.jwt
//	                                  0600  the operator, account and agent signing seeds, and the
//	                                        operator and SYS JWTs
//	<state>/issuer/                   0700  never operator.nk: the issuer mounts it read-only (spec L2-M5-I08 §6.1)
//	<state>/issuer/operator-signing.nk
//	                                  0600  the operator signing key's seed, which operator.jwt lists: it can
//	                                        sign account JWTs; deleted, init makes a new one and the old key
//	                                        loses trust
//	<state>/issuer/system.creds       0600  the issuer's system-account user: push an account JWT, read APP's
//	                                        claims, nothing else
//	<state>/shared/                   0700  no seed, ever: the issuer mounts it writable (spec L2-M5-I07 §6.1)
//	<state>/shared/app.jwt            0600  the stored APP JWT, which holds the revocations
//	<state>/shared/rotating/agent-<id>.jwt
//	                                  0600  one per pending rotation: the previous identity's user JWT,
//	                                        never its seed (spec L1-M3-I09 D2); the directory is 0700
//	<state>/shared/enrolled/agent-<id>.jwt
//	                                  0600  the public record of a host that holds its own key: its user
//	                                        JWT; such a host has no .creds here, once the next changing hostctl
//	                                        command has deleted a retired one; the directory is 0700
//	<state>/shared/bundled/agent-<id>.jwt, .next
//	                                  0600  the public copy of each creds/agent-<id>.creds: its user JWT,
//	                                        never its seed; .next is the copy of a .creds about to be written;
//	                                        the directory is 0700 (spec L2-M5-B11 D1)
//	<state>/shared/enrollment.json    0600  pending hosts and token hashes, the issuer's alone (spec L2-M5-B11 §6.3)
//	<state>/shared/.lock, .lock.owner 0600  the lock; .lock.owner exists only while it is held, or after a crash
//	<state>/creds/                    0700
//	<state>/creds/<user>.creds        0644  backend, provisioner (permissions.json users)
//	<state>/creds/agent-<id>.creds    0644  one per host whose key hostctl minted
//	<state>/nats/                     0700
//	<state>/nats/operator.conf        0644  the server include: operator, resolver, preload (JWTs only)
//	<state>/secrets/                  0700
//	<state>/secrets/logstore_password 0644  the log store's Basic Auth password, minted once by init:
//	                                        bound into logstore, archiver and backend only (spec L1-M8-I12 D4)
//	<state>/secrets/logstore_delete_key
//	                                  0644  the store's -deleteAuthKey, minted once by init: bound into
//	                                        logstore and backend only, never archiver (spec L1-M9-B28 D4)
//	<state>/secrets/metricstore_password, metricstore_delete_key
//	                                  0644  the metric stores' Basic Auth password and delete/force-merge
//	                                        key, minted once by init: bound into metricstore,
//	                                        metricstore_rollup, metrics-writer and backend only (spec L2-M1-I01 D9)
//	<state>/secrets/sre_agent_shared_secret
//	                                  0644  the web <-> sre-agent gRPC shared secret, minted once by init:
//	                                        bound into sre-agent and web only (spec L2-M3-S08 D3)
//	<state>/secrets/issuer_shared_secret
//	                                  0644  the backend <-> issuer shared secret, minted once by init: bound
//	                                        into backend and issuer only (spec L2-M5-I08 §6.1)
//	<state>/registry/                0755  no secret, ever (tracker S7)
//	<state>/registry/persistence.json 0644  the host registry the backend reads
//	<state>/bundles/                  0700  one directory per bundled host (tracker S4; spec L1-M3-I10)
//	<state>/bundles/<id>/             0700  docker-compose.yml, agent.env, agent-<id>.creds, ca.crt,
//	                                        README.md (0644 each); agent-image.tar from make agent-bundle
//	<state>/upgrade/                  0700  one directory per pack version (spec L2-M4-I06 D5)
//	<state>/upgrade/<version>/        0700  docker-compose.yml, README-upgrade.md (0644 each); agent-image.tar
//	                                        from make agent-upgrade-pack; no secret
//	<state>/install/                  0755  one set of install files, no secret: the backend mounts it read-only and
//	                                        serves it to any host (spec L2-M5-I09 §6.3)
//	<state>/install/install.json      0644  the set's manifest: image ID, version, checksums, sizes; its rename
//	                                        replaces the set
//	<state>/install/agent-image-<sha256>.tar, docker-compose-<sha256>.yml
//	                                  0644  the saved agent image and the agent unit
//	<state>/install/agent-image.incoming.tar
//	                                  0600  what docker save wrote, until publish -saved has copied it
//
// On Linux run as root, init and add give shared/, issuer/, nats/, registry/ and operator/agent-signer.nk to the user
// the issuer runs as, which init prints (spec L2-M5-B11 D15).
//
// init, add, remove, rotate and rollback change the identity state under one lock, which the issuer service takes
// too, so they wait for each other, for at most 30 s; make issuer-unlock clears what a stopped issuer left of it. The first init, add, remove or rotate on a state that an earlier release wrote, or
// that rollback prepared, moves app.jwt and the rotation records from operator/ to shared/, unchanged.
// check and bundle take no lock, read either layout and never write the identity state; pki, pack, publish and
// bundle write only outside it.
//
// Inputs: HOSTCTL_STATE_DIR (default .hostctl), NATS_TLS_SERVER_NAMES and, for pki, bundle and the
// default -server of remove and rotate -finish (tls://<NATS_PUBLISH_ADDR>:4222, CA <state>/pki/ca.crt),
// NATS_PUBLISH_ADDR (default 127.0.0.1; one IPv4, never 0.0.0.0 or IPv6; spec L1-M1-I06 D1) are
// read from the process env, then -env-file (default .env); an empty value is unset (D2). A
// relative state directory resolves against the working directory, which is the repository root
// under make (D3). init reads -permissions, -streams and -server-conf, add reads -registry-seed,
// bundle reads -unit and -env-example, pack and publish read -unit (all repository files, never written); bundle also copies
// AGENT_HEARTBEAT_INTERVAL and LOG_LEVEL into agent.env. init sizes APP's JetStream disk from the streams'
// max_bytes total, each overridable by <NAME>_MAX_BYTES as provision-streams reads it, plus 64 MiB,
// and refuses a total above the server conf's max_file_store (spec L1-M2-I08 §6.3, D3, D4). init also
// validates LOGSTORE_MAX_DISK, LOGSTORE_RETENTION, LOGSTORE_MEMORY_PERCENT and LOGSTORE_MEMORY_LIMIT,
// prints the store's one disk flag for make up, and warns when a shortened retention needs
// LOG_ARCHIVE_BACKFILL_MAX_AGE (spec L1-M8-I12 §6.3, D2, D3, D18). init also reads PUBLISH_ADDR and
// SESSION_SIGNING_KEY, CENTRIFUGO_API_KEY, CENTRIFUGO_TOKEN_SECRET and CENTRIFUGO_PROXY_SECRET (process
// env, then -env-file) and refuses a dev-only- value in any of the four while PUBLISH_ADDR is not
// loopback, naming the keys, never a value (spec L2-M4-I04 D1-D4).
//
// Exit 0 = done (created, kept, updated, added, removed, rotated, reissued, bundled, rolled back or consistent);
// 1 = runtime failure or refusal (I/O, the state stayed locked, an unusable CA,
// enrollment or signing key, an inconsistent operator state, a duplicate,
// unknown, unregistered or last host, a missing registry, identity or PKI file, an unverifiable or
// revoked identity or rotation record, a rotation pending or absent, a publish address not on the
// server certificate, a dial, TLS or auth failure, no responder, a reply other than code 200, a
// non-regular file in the state directory, an invalid secrets/logstore_password, a foreign entry in a
// pack directory, or check finding an inconsistency); 2 = invalid local input (subcommand, flags, env file, names, publish address, host
// id, -server other than tls://host:port, -docker-gid, -unit, -env-example, -version, -image-id, -platform, stream definitions,
// server conf, an APP disk above max_file_store, a log store setting, a placeholder secret with
// PUBLISH_ADDR off loopback). Help exits
// 0. No seed, private key, JWT, PEM or password is ever written to stdout or stderr; public nkeys are printed
// as identifiers, one line per change as it lands (spec L1-M3-I09 D17).
package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	stateDirEnv     = "HOSTCTL_STATE_DIR"
	serverNamesEnv  = "NATS_TLS_SERVER_NAMES"
	defaultStateDir = ".hostctl"
	pkiDirName      = "pki"

	registrySeedPath = "deploy/backend/persistence.json"
	streamsPath      = "deploy/nats/streams"
	serverConfPath   = "deploy/nats/nats-server.conf"

	// jsHeadroom is APP's JetStream disk above the streams' max_bytes total (spec L1-M2-I08 D3): the
	// server refuses a publish (err 10002) when the account's bytes plus the message exceed the limit,
	// before discard-old frees space, so a full stream only keeps rolling with room for one message.
	// 64 MiB ≥ any max_payload the conf allows (≤ max_pending, default 64 MiB).
	jsHeadroom int64 = 64 << 20

	caValidity     = 3650 * 24 * time.Hour
	serverValidity = 365 * 24 * time.Hour
	renewBefore    = 30 * 24 * time.Hour
	backdate       = time.Hour
)

// now is the clock; tests overwrite it (D16).
var now = time.Now

// subcommand is one row of the dispatch table.
type subcommand struct {
	name, summary string
	run           func(args []string, stdout, stderr io.Writer) int
}

// subcommands is ordered as help prints it. help stays outside the table (gotcha G1: a help row
// whose run ranges over the table is an initialization cycle).
var subcommands = []subcommand{
	{name: "init", summary: initSummary, run: runInit},
	{name: "add", summary: addSummary, run: runAdd},
	{name: "remove", summary: removeSummary, run: runRemove},
	{name: "rotate", summary: rotateSummary, run: runRotate},
	{name: "check", summary: checkSummary, run: runCheck},
	{name: "bundle", summary: bundleSummary, run: runBundle},
	{name: "pack", summary: packSummary, run: runPack},
	{name: "publish", summary: publishSummary, run: runPublish},
	{name: "pki", summary: pkiSummary, run: runPKI},
	{name: "rollback", summary: rollbackSummary, run: runRollback},
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	}
	for _, sc := range subcommands {
		if sc.name == args[0] {
			return sc.run(args[1:], stdout, stderr)
		}
	}
	_, _ = fmt.Fprintf(stderr, "hostctl: unknown subcommand %q\n\n", args[0])
	usage(stderr)
	return 2
}

func usage(w io.Writer) {
	var b strings.Builder
	b.WriteString("Usage:\n  hostctl <subcommand> [flags]\n  hostctl help | -h | --help\n\nSubcommands:\n")
	for _, sc := range subcommands {
		fmt.Fprintf(&b, "  %-8s %s\n", sc.name, sc.summary)
	}
	b.WriteString("\nRun 'hostctl <subcommand> -h' for its flags.\n")
	_, _ = io.WriteString(w, b.String())
}

// resolveStateDir returns the absolute state directory: HOSTCTL_STATE_DIR (process env, then
// -env-file) or .hostctl, relative paths resolved against the working directory (D3).
func resolveStateDir(env lookupEnv) (string, error) {
	dir := env(stateDirEnv)
	if dir == "" {
		dir = defaultStateDir
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("resolving %s %q: %w", stateDirEnv, dir, err)
	}
	return abs, nil
}

// lookupEnv resolves one key: the process env first, then the -env-file.
type lookupEnv func(key string) string

// newLookupEnv reads path (unless empty) and returns the process-env-first lookup, copied from
// scripts/read-agent-heartbeat (D17).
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

// readEnvFile parses KEY=value lines as compose's dotenv does on the points that can hide a value
// (spec L2-M4-I04 D6): blank and #-lines are skipped; a leading `export` and whitespace before the key
// is stripped; a value opening with ' or " that has a matching closing quote is the text between the
// quotes, verbatim, and anything after the closing quote is ignored; otherwise a trailing ` #`
// comment is cut, the value trimmed and one matching pair of quotes stripped.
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
		key = strings.TrimSpace(key)
		if rest, found := strings.CutPrefix(key, "export"); found && strings.TrimLeft(rest, " \t") != rest {
			key = strings.TrimLeft(rest, " \t")
		}
		env[key] = envFileValue(value)
	}
	return env, nil
}

// envFileValue is one env-file value after the `=` (D6): quoted to its closing quote, else the old rule.
func envFileValue(value string) string {
	value = strings.TrimLeft(value, " \t")
	if len(value) > 0 && (value[0] == '"' || value[0] == '\'') {
		if end := strings.IndexByte(value[1:], value[0]); end >= 0 {
			return value[1 : 1+end]
		}
	}
	value, _, _ = strings.Cut(value, " #")
	value = strings.TrimSpace(value)
	if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
		value = value[1 : len(value)-1]
	}
	return value
}
