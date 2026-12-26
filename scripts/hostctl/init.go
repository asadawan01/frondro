package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/nats-io/jwt/v2"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/natsgrants"
)

const initSummary = "create the operator, accounts, agent signing key and service users once; converge them on permissions.json"

// The web <-> sre-agent gRPC shared secret (spec L2-M3-S08 D3): minted once, never replaced, read by sre-agent and
// web through read-only single-file binds.
const (
	sreAgentSharedSecretName = "sre_agent_shared_secret" //nolint:gosec // G101: a file name, not a credential
	sreAgentSharedSecretRel  = secretsDirName + "/" + sreAgentSharedSecretName
)

// The backend <-> issuer shared secret (spec L2-M5-I08 §6.1): minted once, never replaced.
const (
	issuerSharedSecretName = "issuer_shared_secret" //nolint:gosec // G101: a file name, not a credential
	issuerSharedSecretRel  = secretsDirName + "/" + issuerSharedSecretName
)

// runInit is `hostctl init` (spec §6.6): validate every input, verify or create the operator
// state in memory, plan the convergence, then write only what changed, all
// under the state's lock. A key is never replaced.
func runInit(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl init", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	permsPath := flags.String("permissions", natsgrants.Path, "the grant source, relative to the working directory (never written)")
	streamsDir := flags.String("streams", streamsPath,
		"the stream definitions (*.json) whose max_bytes total sizes APP's JetStream disk, relative to the working directory (never written)")
	confPath := flags.String("server-conf", serverConfPath,
		"the NATS server config whose max_file_store bounds APP's JetStream disk, relative to the working directory (never written)")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl init [-env-file .env] [-permissions %s] [-streams %s] [-server-conf %s]\n\n%s, in %s.\n"+
			"It also validates the log store settings %s, %s, %s and %s (process env, then -env-file), prints the\n"+
			"store's one disk flag, and mints the store's Basic Auth password %s and delete key %s once (never printed).\n"+
			"It also validates the metric stores' and the metrics writer's METRICSTORE_* and METRICS_* settings, prints the\n"+
			"stores' free-disk floor in bytes, and mints the stores' password %s and delete key %s once (never printed).\n"+
			"It also mints the web <-> sre-agent gRPC shared secret %s once (never printed).\n"+
			"It also makes the issuer service's files once (never printed): the operator signing key %s, which can sign\n"+
			"account JWTs and which the operator JWT then lists, the system-account user %s and the backend <-> issuer\n"+
			"shared secret %s.\n"+
			"It also refuses the %s placeholders of %s, %s, %s and %s while %s is not loopback.\n\n",
			natsgrants.Path, streamsPath, serverConfPath, initSummary, stateDirEnv,
			logstoreMaxDiskEnv, logstoreRetentionEnv, logstoreMemoryPercentEnv, logstoreMemoryLimitEnv, "<state>/"+logstorePasswordRel,
			"<state>/"+logstoreDeleteKeyRel, "<state>/"+metricstorePasswordRel, "<state>/"+metricstoreDeleteKeyRel,
			"<state>/"+sreAgentSharedSecretRel, "<state>/"+identitystate.SigningKeyRel, "<state>/"+identitystate.SystemCredsRel,
			"<state>/"+issuerSharedSecretRel, placeholderPrefix, sessionSigningKeyEnv, centrifugoAPIKeyEnv,
			centrifugoTokenSecretEnv, centrifugoProxySecretEnv, publishAddrEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl init: %v\n", err)
		return code
	}
	if flags.NArg() > 0 {
		return fail(2, fmt.Errorf("unexpected arguments %q", flags.Args()))
	}
	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	state, err := resolveStateDir(env)
	if err != nil {
		return fail(2, err)
	}
	grants, err := natsgrants.Load(*permsPath)
	if err != nil {
		return fail(2, err)
	}
	total, err := streamTotal(*streamsDir, env)
	if err != nil {
		return fail(2, err)
	}
	limits := appLimits(total)
	fileStore, err := fileStoreLimit(*confPath)
	if err != nil {
		return fail(2, err)
	}
	if limits.DiskStorage > fileStore { // spec L1-M2-I08 D4: refused before any state is read or written
		return fail(2, fmt.Errorf("APP JetStream disk %d MiB (stream total %d MiB + %d MiB headroom) exceeds max_file_store %d MiB in %s: "+
			"set max_file_store: %dGB, or lower the *_MAX_BYTES overrides",
			ceilDiv(limits.DiskStorage, 1<<20), ceilDiv(total, 1<<20), jsHeadroom>>20, fileStore>>20, *confPath,
			ceilDiv(limits.DiskStorage, 1<<30)))
	}
	store, storeErr := logstoreFromEnv(env)              // spec L1-M8-I12 D2, D3: refused with the other inputs, before any write
	metrics, metricsErr := metricstoreFromEnv(env)       // spec L2-M1-I01 D5: joined, so one run names every bad key
	placeholderErr := placeholderSecretsOffLoopback(env) // spec L2-M4-I04 D1: refused before make up's first compose call
	if err := errors.Join(storeErr, metricsErr, placeholderErr); err != nil {
		return fail(2, err)
	}

	// Every input is valid; nothing was created before this point.
	return withSession("init", state, stderr, func(s *identitystate.Session) int {
		if err := convergeState(s, state, grants, limits, store, metrics, stdout); err != nil {
			return fail(1, err)
		}
		return 0
	})
}

// convergeState is init under the lock: it verifies or creates the operator in memory, finishes an older
// release's move, plans everything, and only then writes what changed (§6.6 steps 2-5). A stop between any
// two writes leaves a state that loads and that the next init completes (spec L2-M5-I08 D19).
func convergeState(s *identitystate.Session, state string, grants natsgrants.File, limits jwt.JetStreamLimits,
	store logstoreSettings, metrics metricstoreSettings, stdout io.Writer) error {
	out := &audit{w: stdout, sub: "init"}
	op, _, present, err := openOperator(s, state, out)
	if err != nil {
		return err
	}
	if !present {
		if op, err = identitystate.NewOperator(grants, limits); err != nil {
			return err
		}
	}
	secretsDir := filepath.Join(state, secretsDirName)
	users, err := op.PlanUsers(state, grants)
	if err != nil {
		return err
	}
	issuer, err := op.PlanIssuer(state, !present) // spec L2-M5-I08 §6.2
	if err != nil {
		return err
	}
	opVerb, appVerb := "created", "created"
	opChanged, appChanged := false, false
	if present {
		opVerb, appVerb = "kept", "kept"
		if len(issuer.OperatorReasons) > 0 {
			opChanged, opVerb = true, "updated ("+strings.Join(issuer.OperatorReasons, ", ")+")"
		}
		reasons, err := op.ConvergeApp(grants, limits)
		if err != nil {
			return err
		}
		if reasons = append(issuer.AppReasons, reasons...); len(reasons) > 0 {
			appChanged, appVerb = true, "updated ("+strings.Join(reasons, ", ")+")"
		}
	}
	includeChanged, err := op.IncludeChanged(state)
	if err != nil {
		return err
	}
	passwordVerb, password, err := planSecret(secretsDir, logstorePasswordName, logstorePasswordRel)
	if err != nil {
		return err
	}
	deleteKeyVerb, deleteKey, err := planSecret(secretsDir, logstoreDeleteKeyName, logstoreDeleteKeyRel) // spec L1-M9-B28 D4
	if err != nil {
		return err
	}
	msPasswordVerb, msPassword, err := planSecret(secretsDir, metricstorePasswordName, metricstorePasswordRel) // spec L2-M1-I01 D9
	if err != nil {
		return err
	}
	msDeleteKeyVerb, msDeleteKey, err := planSecret(secretsDir, metricstoreDeleteKeyName, metricstoreDeleteKeyRel)
	if err != nil {
		return err
	}
	sharedVerb, shared, err := planSecret(secretsDir, sreAgentSharedSecretName, sreAgentSharedSecretRel) // L2-M3-S08 D3
	if err != nil {
		return err
	}
	issuerSecretVerb, issuerSecret, err := planSecret(secretsDir, issuerSharedSecretName, issuerSharedSecretRel)
	if err != nil {
		return err
	}

	for _, rel := range []string{"", identitystate.OperatorDir, identitystate.SharedDir, identitystate.CredsDir, identitystate.IssuerDir,
		identitystate.NATSDir, secretsDirName} {
		if err := s.EnsureDir(rel, identitystate.DirMode); err != nil {
			return err
		}
	}
	// make up starts the backend, which binds this directory, before make install-files fills it (spec L2-M5-I09 D8).
	if err := s.EnsureDir(installDirName, identitystate.OpenDirMode); err != nil {
		return err
	}
	if err := s.WriteSigningKey(issuer); err != nil { // before anything that names it
		return err
	}
	if !present {
		if err := s.WriteOperator(op); err != nil {
			return err
		}
	}
	if appChanged { // before operator.jwt, which may stop listing the key that signed the old APP
		if err := s.WriteApp(op); err != nil {
			return err
		}
	}
	if opChanged {
		if err := s.WriteOperatorJWT(op); err != nil {
			return err
		}
	}
	for _, u := range users {
		if u.Creds != nil {
			if err := s.Write(userCredsRel(u.Name), u.Creds, identitystate.PublicMode); err != nil {
				return err
			}
		}
	}
	if err := s.WriteSystemUser(issuer); err != nil {
		return err
	}
	// 0644: nonroot (65532) containers read each through a single-file bind (D-90); the 0700 directory guards them.
	for _, sec := range []struct {
		rel  string
		mint []byte // nil: kept
	}{{logstorePasswordRel, password}, {logstoreDeleteKeyRel, deleteKey}, {metricstorePasswordRel, msPassword},
		{metricstoreDeleteKeyRel, msDeleteKey}, {sreAgentSharedSecretRel, shared}, {issuerSharedSecretRel, issuerSecret}} {
		if sec.mint != nil {
			if err := s.Write(sec.rel, sec.mint, identitystate.PublicMode); err != nil {
				return err
			}
		}
	}
	if includeChanged { // last: after a stop, the next run still prints "written", so make up still recreates (D19)
		if err := s.WriteInclude(op); err != nil {
			return err
		}
	}
	if err := s.ReassertModes(); err != nil { // modes are re-asserted even on a no-op run (D-88)
		return err
	}
	public := []string{identitystate.IncludeRel, logstorePasswordRel, logstoreDeleteKeyRel, metricstorePasswordRel,
		metricstoreDeleteKeyRel, sreAgentSharedSecretRel, issuerSharedSecretRel}
	for _, u := range users {
		public = append(public, userCredsRel(u.Name))
	}
	for _, rel := range public {
		if err := s.Chmod(rel, identitystate.PublicMode); err != nil {
			return err
		}
	}

	uid, gid := identitystate.IssuerUser(state)
	if err := s.HandToIssuer(uid, gid); err != nil { // after the last write: spec L2-M5-B11 D15
		return err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "hostctl init: state directory %s\n", state)
	fmt.Fprintf(&b, "hostctl init: operator %s (%s/)\n", opVerb, identitystate.OperatorDir)
	fmt.Fprintf(&b, "hostctl init: operator signing key %s (%s)\n", issuer.KeyVerb, identitystate.SigningKeyRel)
	fmt.Fprintf(&b, "hostctl init: account APP %s (JetStream disk %d MiB)\n", appVerb, ceilDiv(limits.DiskStorage, 1<<20))
	for _, u := range users {
		fmt.Fprintf(&b, "hostctl init: user %s %s (%s)\n", u.Name, u.Verb, userCredsRel(u.Name))
	}
	fmt.Fprintf(&b, "hostctl init: issuer system user %s (%s)\n", issuer.User.Verb, identitystate.SystemCredsRel)
	includeVerb := "kept"
	if includeChanged {
		includeVerb = "written"
	}
	fmt.Fprintf(&b, "hostctl init: server include %s (%s)\n", includeVerb, identitystate.IncludeRel)
	b.WriteString(logstoreLines(store, passwordVerb, deleteKeyVerb))
	b.WriteString(metricstoreLines(metrics, msPasswordVerb, msDeleteKeyVerb))
	fmt.Fprintf(&b, "hostctl init: sre-agent shared secret %s (%s)\n", sharedVerb, sreAgentSharedSecretRel)
	fmt.Fprintf(&b, "hostctl init: issuer shared secret %s (%s)\n", issuerSecretVerb, issuerSharedSecretRel)
	fmt.Fprintf(&b, "hostctl init: issuer user %d:%d\n", uid, gid) // make up passes it on as ISSUER_USER
	if _, err := io.WriteString(stdout, b.String()); err != nil {
		return fmt.Errorf("writing to stdout: %w", err)
	}
	return out.failed()
}

func userCredsRel(user string) string { return identitystate.CredsDir + "/" + user + ".creds" }

var (
	byteSize      = regexp.MustCompile(`^([0-9]+)(B|KB|MB|GB)$`)
	byteUnits     = map[string]int64{"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}
	fileStoreLine = regexp.MustCompile(`(?m)^\s*max_file_store:\s*(\S+)`)
)

// parseByteSize is a copy of scripts/provision-streams' parseByteSize (spec L1-M2-I08 D5; change both
// together): a positive whole number with a binary unit B, KB, MB or GB, any case. The decimal
// single-letter units (G, M) are refused rather than guessed.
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

// streamTotal is the formula's S (spec L1-M2-I08 §6.3): max_bytes summed over dir/*.json, each
// overridden by <basename>_MAX_BYTES with provision-streams' precedence (process env, then
// -env-file, then the file; D4). It decodes max_bytes alone, leniently: provision-streams is the
// strict validator (D5).
func streamTotal(dir string, env lookupEnv) (int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("reading the stream definitions: %w", err)
	}
	var total int64
	found := false
	for _, e := range entries {
		if !e.Type().IsRegular() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		path, key := filepath.ToSlash(filepath.Join(dir, e.Name())), strings.TrimSuffix(e.Name(), ".json")+"_MAX_BYTES"
		size, from := env(key), key
		if size == "" {
			data, err := os.ReadFile(path) //nolint:gosec // G304: a definition listed from -streams, read-only
			if err != nil {
				return 0, fmt.Errorf("reading %s: %w", path, err)
			}
			var def struct {
				MaxBytes string `json:"max_bytes"`
			}
			if err := json.Unmarshal(data, &def); err != nil {
				return 0, fmt.Errorf("%s: %w", path, err)
			}
			if def.MaxBytes == "" {
				return 0, fmt.Errorf("%s: no max_bytes and no %s", path, key)
			}
			size, from = def.MaxBytes, path+" max_bytes"
		}
		n, err := parseByteSize(size)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", from, err)
		}
		if n > math.MaxInt64-jsHeadroom-total {
			return 0, fmt.Errorf("%s: the stream max_bytes total is out of range", from)
		}
		total, found = total+n, true
	}
	if !found {
		return 0, fmt.Errorf("%s holds no *.json stream definition", filepath.ToSlash(dir))
	}
	return total, nil
}

// fileStoreLimit is the server conf's `max_file_store: <size>` in bytes; a comment never matches.
func fileStoreLimit(path string) (int64, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the committed server conf (-server-conf), read-only
	if err != nil {
		return 0, fmt.Errorf("reading the server conf: %w", err)
	}
	m := fileStoreLine.FindSubmatch(data)
	if m == nil {
		return 0, fmt.Errorf("%s sets no max_file_store", path)
	}
	n, err := parseByteSize(string(m[1]))
	if err != nil {
		return 0, fmt.Errorf("%s max_file_store: %w", path, err)
	}
	return n, nil
}

// appLimits is APP's JetStream budget (spec L1-M2-I08 §6.3, D3): disk = the streams' max_bytes
// total + jsHeadroom; memory, streams and consumers unlimited.
func appLimits(total int64) jwt.JetStreamLimits {
	return jwt.JetStreamLimits{DiskStorage: total + jsHeadroom, MemoryStorage: -1, Streams: -1, Consumer: -1}
}

// ceilDiv is n / unit rounded up, for n ≥ 0, without overflow.
func ceilDiv(n, unit int64) int64 {
	q := n / unit
	if n%unit != 0 {
		q++
	}
	return q
}
