package main

import (
	"fmt"
	"net/netip"
	"strings"
)

// spec L2-M4-I04 D3, D4: the four shared placeholders are refused while PUBLISH_ADDR is off loopback.
const (
	publishAddrEnv           = "PUBLISH_ADDR"
	sessionSigningKeyEnv     = "SESSION_SIGNING_KEY"
	centrifugoAPIKeyEnv      = "CENTRIFUGO_API_KEY"      //nolint:gosec // G101: an env key name, not a credential
	centrifugoTokenSecretEnv = "CENTRIFUGO_TOKEN_SECRET" //nolint:gosec // G101: an env key name, not a credential
	centrifugoProxySecretEnv = "CENTRIFUGO_PROXY_SECRET" //nolint:gosec // G101: an env key name, not a credential
	placeholderPrefix        = "dev-only-"
)

// placeholderSecretKeys is the refusal's fixed naming order (D7).
var placeholderSecretKeys = []string{sessionSigningKeyEnv, centrifugoAPIKeyEnv, centrifugoTokenSecretEnv, centrifugoProxySecretEnv}

// publishAddrIsLoopback reports whether v (as resolved; empty = the 127.0.0.1 default) is loopback (D3):
// 127.0.0.0/8, ::1 (bracketed or not, or IPv4-mapped) and localhost in any case. 0.0.0.0, ::, any other
// hostname and unparseable text are off loopback.
func publishAddrIsLoopback(v string) bool {
	v = strings.TrimSpace(v)
	if v == "" || strings.EqualFold(v, "localhost") {
		return true
	}
	if len(v) >= 2 && v[0] == '[' && v[len(v)-1] == ']' {
		v = v[1 : len(v)-1]
	}
	addr, err := netip.ParseAddr(v)
	return err == nil && addr.Unmap().IsLoopback()
}

// placeholderSecretsOffLoopback returns nil on loopback or when no key holds a dev-only- value;
// otherwise one error naming every such key, never a value (D7).
func placeholderSecretsOffLoopback(env lookupEnv) error {
	addr := env(publishAddrEnv)
	if publishAddrIsLoopback(addr) {
		return nil
	}
	var bad []string
	for _, key := range placeholderSecretKeys {
		if strings.HasPrefix(env(key), placeholderPrefix) {
			bad = append(bad, key)
		}
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("%s %q is off loopback and these keys still hold their published %s placeholder: %s; "+
		"replace each with a random value of at least 32 bytes (for example openssl rand -hex 32), "+
		"or keep %s on loopback (127.0.0.0/8, ::1 or localhost)",
		publishAddrEnv, addr, placeholderPrefix, strings.Join(bad, ", "), publishAddrEnv)
}
