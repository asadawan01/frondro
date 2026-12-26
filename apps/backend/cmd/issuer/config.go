package main

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/config"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer/server"
	"github.com/asadawan01/frondro/internal/identitystate"
)

// The issuer's keys (L2_SCOPE.md §5.1; spec L2-M5-B11 §6.8). NATS_URL, NATS_TLS_CA and
// ISSUER_SHARED_SECRET_FILE are the backend's.
const (
	EnvHTTPAddr           = "ISSUER_HTTP_ADDR"
	EnvStateDir           = "ISSUER_STATE_DIR"
	EnvOperatorSigningKey = "ISSUER_OPERATOR_SIGNING_KEY_FILE"
	EnvSystemCreds        = "ISSUER_SYSTEM_CREDS_FILE" //nolint:gosec // G101: an env key name, not a credential
	EnvAgentSigningKey    = "ISSUER_AGENT_SIGNING_KEY_FILE"
	EnvTokenTTL           = "ENROLLMENT_TOKEN_TTL" //nolint:gosec // G101: an env key name, not a credential
	EnvComposeProfiles    = "COMPOSE_PROFILES"
)

const (
	defaultHTTPAddr = ":8083"
	defaultTokenTTL = time.Hour
	minTokenTTL     = 5 * time.Minute
	maxTokenTTL     = 7 * 24 * time.Hour
)

var listenPort = regexp.MustCompile(`^[0-9]{1,5}$`)

// ErrInvalidConfig wraps every refusal. Each names its key and the rule, and never echoes a value.
var ErrInvalidConfig = errors.New("issuer: invalid configuration")

func refuse(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, args...)...)
}

// settings is the process's configuration. The state's files are only named here: each operation reads what it
// needs, so a missing one never stops the start (D29).
type settings struct {
	httpAddr string
	server   server.Config // without its Log
}

// settingsFromEnv reads and checks every key, and joins every refusal. The shared secret is the one file it
// reads.
func settingsFromEnv(getenv func(string) string) (settings, error) {
	get := func(key string) string { return strings.TrimSpace(getenv(key)) }
	var errs []error
	keep := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	var s settings
	var err error
	s.httpAddr, err = httpAddr(getenv)
	keep(err)
	s.server.StateDir, err = stateDir(getenv)
	keep(err)
	path := func(key string) string {
		p := get(key)
		if !filepath.IsAbs(p) {
			keep(refuse("%s must be an absolute path", key))
		}
		return p
	}
	s.server.OperatorSigningKeyFile, s.server.SystemCredsFile = path(EnvOperatorSigningKey), path(EnvSystemCreds)
	s.server.AgentSigningKeyFile = path(EnvAgentSigningKey)
	ca := path(config.EnvNATSTLSCA)
	if s.server.Target, err = identitystate.NewPushTarget(get(config.EnvNATSURL), ca); err != nil {
		keep(refuse("%s must be exactly one tls://host:port with no userinfo or path", config.EnvNATSURL))
	}
	if s.server.Secret, err = issuer.ReadSecret(get(config.EnvIssuerSecretFile)); err != nil {
		keep(refuse("%s: %v", config.EnvIssuerSecretFile, err))
	}
	s.server.TokenTTL = defaultTokenTTL
	if raw := get(EnvTokenTTL); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minTokenTTL || d > maxTokenTTL || d%time.Second != 0 {
			keep(refuse("%s must be a Go duration in whole seconds from 5m to 168h", EnvTokenTTL))
		}
		s.server.TokenTTL = d
	}
	s.server.Multihost = multihost(get(EnvComposeProfiles))
	return s, errors.Join(errs...)
}

// multihost says whether compose's own profile list runs the agent of host_02 (D3).
func multihost(profiles string) bool {
	return slices.ContainsFunc(strings.Split(profiles, ","), func(p string) bool {
		p = strings.TrimSpace(p)
		return p == "multihost" || p == "*"
	})
}

func httpAddr(getenv func(string) string) (string, error) {
	addr := strings.TrimSpace(getenv(EnvHTTPAddr))
	if addr == "" {
		return defaultHTTPAddr, nil
	}
	_, port, err := net.SplitHostPort(addr)
	n, perr := strconv.Atoi(port)
	if err != nil || !listenPort.MatchString(port) || perr != nil || n < 1 || n > 65535 {
		return "", refuse("%s must be [host]:port with a whole port from 1 to 65535", EnvHTTPAddr)
	}
	return addr, nil
}

func stateDir(getenv func(string) string) (string, error) {
	dir := strings.TrimSpace(getenv(EnvStateDir))
	if !filepath.IsAbs(dir) {
		return "", refuse("%s must be an absolute path", EnvStateDir)
	}
	return dir, nil
}
