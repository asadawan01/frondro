package main

import (
	"bytes"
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

	"github.com/asadawan01/frondro/internal/natsgrants"
)

const initSummary = "create the operator, accounts, agent signing key and service users once; converge them on permissions.json"

// The web <-> sre-agent gRPC shared secret (spec L2-M3-S08 D3): minted once, never replaced, read by sre-agent and
// web through read-only single-file binds.
const (
	sreAgentSharedSecretName = "sre_agent_shared_secret" //nolint:gosec // G101: a file name, not a credential
	sreAgentSharedSecretRel  = secretsDirName + "/" + sreAgentSharedSecretName
)

// userPlan is one permissions.json user's outcome: created, kept or updated; creds is nil when kept.
type userPlan struct {
	name, verb string
	creds      []byte
}

// runInit is `hostctl init` (spec §6.6): validate every input, verify or create the operator
// state in memory, plan the convergence, then write only what changed. A key is never replaced.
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
			"It also refuses the %s placeholders of %s, %s, %s and %s while %s is not loopback.\n\n",
			natsgrants.Path, streamsPath, serverConfPath, initSummary, stateDirEnv,
			logstoreMaxDiskEnv, logstoreRetentionEnv, logstoreMemoryPercentEnv, logstoreMemoryLimitEnv, "<state>/"+logstorePasswordRel,
			"<state>/"+logstoreDeleteKeyRel, "<state>/"+metricstorePasswordRel, "<state>/"+metricstoreDeleteKeyRel,
			"<state>/"+sreAgentSharedSecretRel, placeholderPrefix, sessionSigningKeyEnv, centrifugoAPIKeyEnv,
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

	// Every input is valid; nothing was created before this point, and nothing is until the plan
	// is complete (§6.6 steps 2-5).
	opDir := filepath.Join(state, operatorDirName)
	credsDir := filepath.Join(state, credsDirName)
	natsDir := filepath.Join(state, natsDirName)
	secretsDir := filepath.Join(state, secretsDirName)
	st, present, err := loadOperatorState(opDir)
	if err != nil {
		return fail(1, err)
	}
	if !present {
		if st, err = newOperatorState(grants, limits); err != nil {
			return fail(1, err)
		}
	}
	users, err := planUsers(credsDir, st, grants)
	if err != nil {
		return fail(1, err)
	}
	opVerb, appVerb := "created", "created"
	var appReasons []string
	if present {
		opVerb, appVerb = "kept", "kept"
		scope := agentScope(grants, st.signerPub)
		if appReasons = appDrift(st.app, scope, limits); len(appReasons) > 0 {
			if _, err := reencodeAPP(st, func(c *jwt.AccountClaims) { applyDesiredApp(c, scope, limits) }); err != nil {
				return fail(1, err)
			}
			appVerb = "updated (" + strings.Join(appReasons, ", ") + ")"
		}
	}
	include := renderInclude(st)
	oldInclude, _, err := readStateFile(filepath.Join(natsDir, includeName), natsDirName+"/"+includeName)
	if err != nil {
		return fail(1, err)
	}
	includeChanged := !bytes.Equal(oldInclude, include)
	passwordVerb, password, err := planSecret(secretsDir, logstorePasswordName, logstorePasswordRel)
	if err != nil {
		return fail(1, err)
	}
	deleteKeyVerb, deleteKey, err := planSecret(secretsDir, logstoreDeleteKeyName, logstoreDeleteKeyRel) // spec L1-M9-B28 D4
	if err != nil {
		return fail(1, err)
	}
	msPasswordVerb, msPassword, err := planSecret(secretsDir, metricstorePasswordName, metricstorePasswordRel) // spec L2-M1-I01 D9
	if err != nil {
		return fail(1, err)
	}
	msDeleteKeyVerb, msDeleteKey, err := planSecret(secretsDir, metricstoreDeleteKeyName, metricstoreDeleteKeyRel)
	if err != nil {
		return fail(1, err)
	}
	sharedVerb, shared, err := planSecret(secretsDir, sreAgentSharedSecretName, sreAgentSharedSecretRel) // L2-M3-S08 D3
	if err != nil {
		return fail(1, err)
	}

	for _, dir := range []string{state, opDir, credsDir, natsDir, secretsDir} {
		if err := ensureDir(dir); err != nil {
			return fail(1, err)
		}
	}
	switch {
	case !present:
		err = writeOperatorState(opDir, st)
	case len(appReasons) > 0:
		err = writeAtomic(opDir, appJWTFile, []byte(st.appJWT+"\n"), secretMode)
	}
	if err != nil {
		return fail(1, err)
	}
	for _, u := range users {
		if u.creds != nil {
			if err := writeAtomic(credsDir, u.name+".creds", u.creds, publicMode); err != nil {
				return fail(1, err)
			}
		}
	}
	if includeChanged {
		if err := writeAtomic(natsDir, includeName, include, publicMode); err != nil {
			return fail(1, err)
		}
	}
	if password != nil { // 0644: the nonroot (65532) archiver reads it through a single-file bind (D-90)
		if err := writeAtomic(secretsDir, logstorePasswordName, password, publicMode); err != nil {
			return fail(1, err)
		}
	}
	if deleteKey != nil { // 0644 on the password's rule: the nonroot backend reads it through a single-file bind
		if err := writeAtomic(secretsDir, logstoreDeleteKeyName, deleteKey, publicMode); err != nil {
			return fail(1, err)
		}
	}
	for _, sec := range []struct {
		name string
		data []byte
	}{{metricstorePasswordName, msPassword}, {metricstoreDeleteKeyName, msDeleteKey}} { // 0644: the nonroot writer reads them (D-90)
		if sec.data != nil {
			if err := writeAtomic(secretsDir, sec.name, sec.data, publicMode); err != nil {
				return fail(1, err)
			}
		}
	}
	if shared != nil { // 0644: the nonroot (65532) sre-agent and web read it through single-file binds (D-90)
		if err := writeAtomic(secretsDir, sreAgentSharedSecretName, shared, publicMode); err != nil {
			return fail(1, err)
		}
	}
	for _, name := range operatorFiles { // modes are re-asserted even on a no-op run (D-88)
		if err := chmodIfExists(filepath.Join(opDir, name), secretMode); err != nil {
			return fail(1, err)
		}
	}
	for _, u := range users {
		if err := chmodIfExists(filepath.Join(credsDir, u.name+".creds"), publicMode); err != nil {
			return fail(1, err)
		}
	}
	for _, p := range []string{filepath.Join(natsDir, includeName), filepath.Join(secretsDir, logstorePasswordName),
		filepath.Join(secretsDir, logstoreDeleteKeyName), filepath.Join(secretsDir, metricstorePasswordName),
		filepath.Join(secretsDir, metricstoreDeleteKeyName), filepath.Join(secretsDir, sreAgentSharedSecretName)} {
		if err := chmodIfExists(p, publicMode); err != nil {
			return fail(1, err)
		}
	}

	var b strings.Builder
	fmt.Fprintf(&b, "hostctl init: state directory %s\n", state)
	fmt.Fprintf(&b, "hostctl init: operator %s (%s/)\n", opVerb, operatorDirName)
	fmt.Fprintf(&b, "hostctl init: account APP %s (JetStream disk %d MiB)\n", appVerb, ceilDiv(limits.DiskStorage, 1<<20))
	for _, u := range users {
		fmt.Fprintf(&b, "hostctl init: user %s %s (%s/%s.creds)\n", u.name, u.verb, credsDirName, u.name)
	}
	includeVerb := "kept"
	if includeChanged {
		includeVerb = "written"
	}
	fmt.Fprintf(&b, "hostctl init: server include %s (%s/%s)\n", includeVerb, natsDirName, includeName)
	b.WriteString(logstoreLines(store, passwordVerb, deleteKeyVerb))
	b.WriteString(metricstoreLines(metrics, msPasswordVerb, msDeleteKeyVerb))
	fmt.Fprintf(&b, "hostctl init: sre-agent shared secret %s (%s)\n", sharedVerb, sreAgentSharedSecretRel)
	if _, err := io.WriteString(stdout, b.String()); err != nil {
		return fail(1, fmt.Errorf("writing to stdout: %w", err))
	}
	return 0
}

// planUsers verifies every existing plain-user .creds against APP and plans each user: created
// when absent, updated (same key) when its grants drifted from the file, otherwise kept (D7).
func planUsers(credsDir string, st *operatorState, f natsgrants.File) ([]userPlan, error) {
	var plans []userPlan
	for _, name := range f.UserNames() {
		path := filepath.Join(credsDir, name+".creds")
		rel := credsDirName + "/" + name + ".creds"
		data, exists, err := readStateFile(path, rel)
		if err != nil {
			return nil, err
		}
		p := userPlan{name: name, verb: "kept"}
		if !exists {
			p.verb = "created"
			p.creds, err = mintUser(st.appKP, name, f.Users[name])
		} else {
			uc, kp, verr := verifyUserCreds(data, st.appPub)
			if verr != nil {
				return nil, refuseCreds(path, rel, verr)
			}
			if userDrift(uc, f.Users[name]) {
				p.verb = "updated"
				p.creds, err = encodeUser(st.appKP, kp, name, f.Users[name])
			}
		}
		if err != nil {
			return nil, err
		}
		plans = append(plans, p)
	}
	return plans, nil
}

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

// ceilDiv is n / unit rounded up, for n ≥ 0, without overflow.
func ceilDiv(n, unit int64) int64 {
	q := n / unit
	if n%unit != 0 {
		q++
	}
	return q
}
