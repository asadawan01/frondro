package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/natsgrants"
)

const bundleSummary = "write <state>/bundles/<host_id>/: the agent unit, its env file, .creds, CA and README for a remote host"

// The bundle (spec L1-M3-I10 §6.1; tracker S4): one flat directory per host under the state
// directory, never an archive and never anywhere else (D1, D2). `make agent-bundle` adds
// agent-image.tar beside the five files written here.
const (
	bundlesDirName   = "bundles"
	agentUnitPath    = "deploy/agent/docker-compose.yml"
	agentEnvTemplate = "deploy/agent/agent.env.example"
	bundleUnitName   = "docker-compose.yml"
	bundleEnvName    = "agent.env"
	bundleReadmeName = "README.md"

	heartbeatIntervalEnv = "AGENT_HEARTBEAT_INTERVAL"
	logLevelEnv          = "LOG_LEVEL"
)

var (
	// ownedKeys are the agent.env lines bundle fills (D9); the last two are copied from the
	// operator's env, so a remote agent heartbeats on the central interval (D-98).
	ownedKeys  = []string{"HOST_ID", "NATS_URL", "NATS_TLS_SERVER_NAME", "DOCKER_SOCKET_GID", heartbeatIntervalEnv, logLevelEnv}
	copiedKeys = []string{heartbeatIntervalEnv, logLevelEnv}

	dockerGIDPattern = regexp.MustCompile(`^[0-9]{1,10}$`)
	assignmentLine   = regexp.MustCompile(`^([A-Z][A-Z0-9_]*)=`)
)

// runBundle is `hostctl bundle <host_id>` (spec §6.2): every input is checked (exit 2), then the
// state (exit 1), before the bundle directory is created. It reads the host's current .creds,
// not the rotation record, so mid-rotation it packs the new identity (D10; spec L1-M3-I09 H3). A host that
// holds its own key has no .creds to pack and is refused (spec L2-M5-I07 §6.6).
func runBundle(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl bundle", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	server := flags.String("server", "", "the NATS_URL the agent dials, tls://host:port only (default tls://<"+natsPublishAddrEnv+" or 127.0.0.1>:"+natsClientPort+")")
	gid := flags.String("docker-gid", "", "the remote host's docker group id (stat -c %g /var/run/docker.sock); empty writes DOCKER_SOCKET_GID= for the operator to set")
	unitPath := flags.String("unit", agentUnitPath, "the remote agent unit, copied byte for byte (never written)")
	templatePath := flags.String("env-example", agentEnvTemplate, "the template agent.env is filled from (never written)")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl bundle [-env-file F] [-server URL] [-docker-gid GID] [-unit FILE] [-env-example FILE] <host_id>\n\n"+
			"%s, in %s. Flags precede the host id.\n\n", bundleSummary, stateDirEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl bundle: %v\n", err)
		return code
	}
	if flags.NArg() != 1 {
		return fail(2, fmt.Errorf("want exactly one host id after the flags, got %q (L1_SCOPE.md §5 N3: ^[a-z0-9_-]{1,64}$)", flags.Args()))
	}
	hostID := flags.Arg(0)
	if err := natsgrants.ValidateHost(hostID); err != nil {
		return fail(2, err)
	}
	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	state, err := resolveStateDir(env)
	if err != nil {
		return fail(2, err)
	}
	addr, err := parseNATSPublishAddr(env(natsPublishAddrEnv))
	if err != nil {
		return fail(2, err)
	}
	target, err := resolvePushTarget(env, state, *server, "") // its URL rule only (D6); the CA is the bundle's ca.crt
	if err != nil {
		return fail(2, err)
	}
	if *gid != "" && !dockerGIDPattern.MatchString(*gid) {
		return fail(2, fmt.Errorf("-docker-gid %q: want the remote host's docker group id, 1-10 digits (stat -c %%g /var/run/docker.sock)", *gid))
	}
	unit, err := os.ReadFile(*unitPath)
	if err == nil && len(bytes.TrimSpace(unit)) == 0 {
		err = fmt.Errorf("%s is empty", *unitPath)
	}
	if err != nil {
		return fail(2, fmt.Errorf("-unit: %w", err))
	}
	template, err := os.ReadFile(*templatePath)
	if err != nil {
		return fail(2, fmt.Errorf("-env-example: %w", err))
	}
	agentEnv, err := fillAgentEnv(template, map[string]string{
		"HOST_ID": hostID, "NATS_URL": target.URL(), "NATS_TLS_SERVER_NAME": addr.String(), "DOCKER_SOCKET_GID": *gid,
		heartbeatIntervalEnv: env(heartbeatIntervalEnv), logLevelEnv: env(logLevelEnv),
	})
	if err != nil {
		return fail(2, fmt.Errorf("-env-example %s: %w", *templatePath, err))
	}

	// Every input is valid; nothing was created before this point.
	files, ident, err := loadBundleState(state, hostID, addr)
	if err != nil {
		return fail(1, err)
	}
	dir := filepath.Join(state, bundlesDirName, hostID)
	out := &audit{w: stdout, sub: "bundle"}
	out.line("state directory %s", state)
	out.line("bundle directory %s", dir)
	out.line("host %s identity %s (%s)", hostID, ident.Pub, ident.Rel)
	out.line("NATS_URL %s, server name %s", target.URL(), addr)
	for _, d := range []string{filepath.Dir(dir), dir} {
		if err := identitystate.EnsureDir(d); err != nil {
			return fail(1, err)
		}
	}
	for _, f := range []struct {
		name string
		data []byte
	}{
		{bundleUnitName, unit}, {bundleEnvName, agentEnv}, {filepath.Base(ident.Rel), files.creds},
		{caCertFile, files.ca}, {bundleReadmeName, bundleReadme(hostID, target.URL())},
	} {
		if err := identitystate.WriteAtomic(dir, f.name, f.data, identitystate.PublicMode); err != nil { // 0644 for uid 65532; the 0700 directory guards the seed (D15)
			return fail(1, err)
		}
		out.line("%s written", f.name)
	}
	if isLoopbackURL(target.URL()) {
		out.line("notice: NATS_URL is loopback: only this machine reaches it; set %s (and %s) or pass -server", natsPublishAddrEnv, serverNamesEnv)
	}
	if *gid == "" {
		out.line("notice: DOCKER_SOCKET_GID is empty in %s: set it to the host's docker group (stat -c %%g /var/run/docker.sock)", bundleEnvName)
	}
	out.line("host %s bundle written", hostID)
	if err := out.failed(); err != nil {
		return fail(1, err)
	}
	return 0
}

// bundleFiles are the state files a bundle copies byte for byte.
type bundleFiles struct{ creds, ca []byte }

// loadBundleState is §6.2.1's exit-1 checks, in order: an operator, a registry that lists the
// host, a current identity that verifies and is not revoked, the dev PKI, and addr on the server
// certificate, so a bundle never fails first on the remote host (D11).
func loadBundleState(state, hostID string, addr netip.Addr) (bundleFiles, *identitystate.HostIdentity, error) {
	op, err := loadOperator(state)
	if err != nil {
		return bundleFiles{}, nil, err
	}
	doc, err := identitystate.ReadRegistry(state)
	if err != nil {
		return bundleFiles{}, nil, err
	}
	if !doc.HasHost(hostID) {
		return bundleFiles{}, nil, fmt.Errorf("host %s is not registered: run hostctl add %s first", hostID, hostID)
	}
	ids, err := identitystate.LoadCurrent(state, op, hostID)
	if err != nil {
		return bundleFiles{}, nil, err
	}
	ident := ids.Current
	switch {
	case ids.Conflict != nil:
		return bundleFiles{}, nil, ids.Conflict
	case ident == nil:
		return bundleFiles{}, nil, fmt.Errorf("host %s has no identity (%s): run hostctl check", hostID, identitystate.CredsRel(hostID))
	case ident == ids.Enrolled:
		return bundleFiles{}, nil, fmt.Errorf("host %s holds its own key (%s): central has no private key to put in a bundle. "+
			"To make it a bundle host, run hostctl rotate %s first", hostID, ident.Rel, hostID)
	case op.Revoked(ident):
		return bundleFiles{}, nil, fmt.Errorf("host %s identity %s is revoked in %s: run hostctl check", hostID, ident.Pub, op.AppFile())
	}
	read := func(rel, hint string) ([]byte, error) {
		data, ok, err := identitystate.ReadFile(identitystate.Path(state, rel), rel)
		if err == nil && !ok {
			err = fmt.Errorf("no %s: %s", rel, hint)
		}
		return data, err
	}
	var files bundleFiles
	if files.creds, err = read(ident.Rel, "run hostctl check"); err != nil {
		return bundleFiles{}, nil, err
	}
	if files.ca, err = read(pkiDirName+"/"+caCertFile, "run hostctl pki (make pki)"); err != nil {
		return bundleFiles{}, nil, err
	}
	serverPEM, err := read(pkiDirName+"/"+serverCertFile, "run hostctl pki (make pki)")
	if err != nil {
		return bundleFiles{}, nil, err
	}
	leafCert, err := parseCert(serverPEM, serverCertFile)
	if err != nil {
		return bundleFiles{}, nil, fmt.Errorf("%w: run hostctl pki (make pki)", err)
	}
	if err := leafCert.VerifyHostname(addr.String()); err != nil {
		return bundleFiles{}, nil, fmt.Errorf("%s %s is not on %s/%s, so the remote agent could not verify the server: list it in %s and run make pki",
			natsPublishAddrEnv, addr, pkiDirName, serverCertFile, serverNamesEnv)
	}
	return files, ident, nil
}

// fillAgentEnv is §6.2.3: the template must hold exactly one uncommented KEY= line per owned key;
// each is replaced whole by a bare KEY=value, never with an inline comment (KEY=  # note reads as
// "# note", gotcha G1), except that a copied key with no value keeps its template line. Every
// other line is copied unchanged, its line ending included.
func fillAgentEnv(template []byte, values map[string]string) ([]byte, error) {
	lines := strings.SplitAfter(string(template), "\n")
	seen := map[string]int{}
	for i, line := range lines {
		m := assignmentLine.FindStringSubmatch(line)
		if m == nil || !slices.Contains(ownedKeys, m[1]) {
			continue
		}
		key, value := m[1], values[m[1]]
		seen[key]++
		if value == "" && slices.Contains(copiedKeys, key) {
			continue
		}
		body := strings.TrimRight(line, "\r\n")
		lines[i] = key + "=" + value + line[len(body):]
	}
	var wrong []string
	for _, key := range ownedKeys {
		if seen[key] != 1 {
			wrong = append(wrong, fmt.Sprintf("%s=%d", key, seen[key]))
		}
	}
	if len(wrong) > 0 {
		return nil, fmt.Errorf("want exactly one uncommented KEY= line for each of %s; found %s", strings.Join(ownedKeys, ", "), strings.Join(wrong, ", "))
	}
	return []byte(strings.Join(lines, "")), nil
}

// isLoopbackURL reports whether natsURL's host is a loopback address or localhost.
func isLoopbackURL(natsURL string) bool {
	u, err := url.Parse(natsURL)
	if err != nil {
		return false
	}
	if a, err := netip.ParseAddr(u.Hostname()); err == nil {
		return a.IsLoopback()
	}
	return strings.EqualFold(u.Hostname(), "localhost")
}

// bundleReadme is §6.2.4: the files, the egress rule with the literal host:port (ARCHITECTURE.md
// §17 #3, §36), install, rotate, remove and the heartbeat rule. It names no subject and no
// plaintext URL.
func bundleReadme(hostID, natsURL string) []byte {
	u, _ := url.Parse(natsURL) // validated by resolvePushTarget
	dns := ""
	if _, err := netip.ParseAddr(u.Hostname()); err != nil {
		dns = fmt.Sprintf(", plus DNS to resolve `%s`", u.Hostname())
	}
	creds := identitystate.AgentPrefix + hostID + ".creds"
	lines := []string{
		fmt.Sprintf("# Agent bundle for host `%s`", hostID),
		"",
		fmt.Sprintf("This directory runs one Docker observability agent as host `%s` on a remote Docker host. `hostctl bundle` wrote it", hostID),
		"(L1-M3-I10); `make agent-bundle` added the image.",
		"",
		"| File | What it is |",
		"|---|---|",
		"| `docker-compose.yml` | the agent unit: one `agent` service in project `obs-agent`, with no published port |",
		"| `agent.env` | this host's settings, which `--env-file agent.env` and the unit both read |",
		fmt.Sprintf("| `%s` | **this host's NATS credential, a secret**: it holds the identity's private seed. Never commit, mail or share it |", creds),
		"| `ca.crt` | the CA that verifies the NATS server certificate (public) |",
		"| `agent-image.tar` | the agent image (`docker save`), added by `make agent-bundle` |",
		"| `README.md` | this file |",
		"",
		"## Network: the egress rule",
		"",
		fmt.Sprintf("The agent opens no inbound port. It needs outbound TCP to `%s` (`NATS_URL`) only%s. Allow that and nothing else", u.Host, dns),
		"(ARCHITECTURE.md §17 #3, §36).",
		"",
		"## Install",
		"",
		"1. Copy this directory to the host with `scp -rp`, and keep it `0700` there: it holds a secret.",
		"2. In that directory, load the image: `docker load -i agent-image.tar`. It runs only on the platform that",
		"   `make agent-bundle` printed; multi-architecture images are L3.",
		"3. Set `DOCKER_SOCKET_GID` in `agent.env` to the host's docker group: `stat -c %g /var/run/docker.sock`",
		"   (0 on Docker Desktop).",
		"4. Start it: `docker compose --env-file agent.env up -d`. Always pass `--env-file agent.env`: the unit reads",
		"   `HOST_ID` and `DOCKER_SOCKET_GID` from it.",
		"5. Check it: `docker compose --env-file agent.env logs agent` shows `nats connected`, and the host appears",
		"   online without a restart.",
		"",
		fmt.Sprintf("## After `hostctl rotate %s`", hostID),
		"",
		fmt.Sprintf("1. Replace `%s` here with the new one (`make agent-bundle HOST=%s` writes it).", creds, hostID),
		"2. Run `docker compose --env-file agent.env up -d --force-recreate`: a single-file bind keeps the old file",
		"   until the container is recreated.",
		fmt.Sprintf("3. Then the operator runs `hostctl rotate -finish %s`, which revokes the old identity.", hostID),
		"",
		fmt.Sprintf("## After `hostctl remove %s`", hostID),
		"",
		"Run `docker compose --env-file agent.env down` here, then delete this directory. Otherwise the revoked agent",
		"restarts and retries about once a minute (`restart: unless-stopped`).",
		"",
		"## Heartbeat",
		"",
		"`AGENT_HEARTBEAT_INTERVAL` in `agent.env` must equal the central stack's value, because the backend's stale",
		"and offline thresholds are set against it. If the central value changes, re-bundle.",
		"",
		"## Log archive",
		"",
		"The agent copies every container's log on this host into the central archive, on by default (L1-M8-I12).",
		"`LOG_ARCHIVE_MAX_CONTAINERS=0` in `agent.env` switches it off, leaving the agent as before; the other",
		"`LOG_ARCHIVE_*` lines in `agent.env` tune it. Upgrade the central stack first: an agent with the archive on",
		"exits 1 against a central host without it. The central operator runbook, section 9, has the upgrade.",
		"",
		"## Metrics history",
		"",
		"The agent publishes this host's container CPU, memory and network samples to the central metrics history, on",
		"by default (L2-M1-A01). `METRICS_RESOLUTION=0` in `agent.env` switches it off, leaving the agent as before;",
		"the other `METRICS_*` lines in `agent.env` tune it. Upgrade the central stack first (the central operator",
		"runbook, section 10): until then this host's batches wait in its buffer and the oldest are dropped, counted",
		"on the heartbeat.",
		"",
	}
	return []byte(strings.Join(lines, "\n"))
}
