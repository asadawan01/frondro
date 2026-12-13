package config

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/logging"
)

// tlsURL is the base env's NATS_URL: NATS_URL has no default since L1-M1-B01 (D2), and only
// tls:// is accepted since L1-M1-X04 (D3).
const (
	tlsURL       = "tls://nats:4222"
	mcpTokenFile = "/var/lib/t/mcp-tokens.json" //nolint:gosec // G101: a path every success-path env carries (spec L1-M7-B21 D3)
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

// T1 — Load applies the non-secret defaults, trims every value, and reports every invalid or
// missing key in one error with a distinguishable sentinel (spec MVP-M1-B01 AC3, D5–D7).
// L1-M1-B01 adds the agent's transport contract (spec L1-M1-B01 AC1, AC2, D1-D3).
func TestLoad(t *testing.T) {
	signingKey := strings.Repeat("k", MinSigningKeyBytes)
	tokenSecret := strings.Repeat("s", MinSigningKeyBytes)
	proxySecret := strings.Repeat("p", MinCentrifugoProxySecretLen)
	// The NATS half of every base env: tls://, a PEM CA and a readable .creds (spec L1-M1-X04 D3, D7).
	ca, creds := natstest.NewPKI(t).CAFile, filepath.Join(t.TempDir(), "backend.creds")
	if err := os.WriteFile(creds, []byte("config never reads this\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// L1-M1-B01 T1 — the minimal TLS + .creds env loads trimmed with the defaults; the full TLS
	// shape (a tls:// list, a PEM CA, a server name and an existing .creds file) loads too.
	t.Run("valid_env", func(t *testing.T) {
		c, err := Load(env(map[string]string{
			EnvNATSURL: " " + tlsURL + " ", EnvNATSTLSCA: ca, EnvNATSCredsFile: " " + creds + " ", EnvCentrifugoAPIKey: " api-key ",
			EnvSessionSigningKey: " " + signingKey + " ", EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret,
			EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile,
		}))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if c.HTTPAddr != DefaultHTTPAddr || !slices.Equal(c.NATSURLs, []string{tlsURL}) || !c.TLSRequired || c.TLSServerName != "" ||
			c.CentrifugoAPIURL != DefaultCentrifugoAPIURL || c.CredsFile != creds ||
			c.CentrifugoAPIKey != "api-key" || c.SessionSigningKey != signingKey {
			t.Errorf("got %+v, want the two defaults, trimmed values and TLS required", c)
		}

		c, err = Load(env(map[string]string{ //nolint:gosec // G101: fixture values, not credentials
			EnvNATSURL: "tls://a:4222, tls://b:4222", EnvNATSTLSCA: ca, EnvNATSTLSServerName: "nats.example",
			EnvNATSCredsFile: creds, EnvCentrifugoAPIURL: "https://centrifugo:8000/api/",
			EnvCentrifugoAPIKey: "api-key", EnvSessionSigningKey: signingKey, EnvHTTPAddr: ":8080",
			EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile,
		}))
		if err != nil {
			t.Fatalf("Load (TLS, creds file only): %v", err)
		}
		if !slices.Equal(c.NATSURLs, []string{"tls://a:4222", "tls://b:4222"}) || !c.TLSRequired ||
			c.TLSServerName != "nats.example" || c.TLSCA != ca || c.CredsFile != creds ||
			c.CentrifugoAPIURL != "https://centrifugo:8000/api" || c.HTTPAddr != ":8080" {
			t.Errorf("got %+v, want TLS required with the server name, the creds file, the trailing / trimmed and :8080", c)
		}
	})

	t.Run("invalid_env_reports_every_problem", func(t *testing.T) {
		_, err := Load(env(map[string]string{
			EnvHTTPAddr: "nohost", EnvCentrifugoAPIURL: "ftp://centrifugo/api", EnvCentrifugoAPIKey: "",
			EnvSessionSigningKey: strings.Repeat("k", MinSigningKeyBytes-1), EnvNATSTLSCert: "/c.pem",
			EnvNATSTLSCA: filepath.Join(t.TempDir(), "missing-ca.pem"),
		}))
		for _, want := range []error{ErrInvalidHTTPAddr, ErrInvalidCentrifugoURL, ErrMissingCentrifugoAPIKey,
			ErrInvalidSigningKey, ErrIncompleteTLS, ErrMissingCredentials, ErrMissingNATSURL, ErrUnreadableTLSCA} {
			if !errors.Is(err, want) {
				t.Errorf("error %v does not match %v", err, want)
			}
		}

		_, err = Load(env(map[string]string{ //nolint:gosec // G101: fixture values, not credentials
			EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: "/a.creds",
			EnvCentrifugoAPIKey: "api-key", EnvSessionSigningKey: signingKey, EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret,
		}))
		if !errors.Is(err, ErrUnreadableCredsFile) {
			t.Errorf("missing creds file: error %v, want %v", err, ErrUnreadableCredsFile)
		}
	})

	// L1-M1-B01 T2-T5, L1-M1-X04 T2 — any nats:// entry is refused and named in redacted form,
	// a tls:// URL needs a CA, NATS_CREDS_FILE is the only credential, and URL userinfo is
	// refused without echoing either half, not even through an unwrapped url.Parse error
	// (spec L1-M1-B01 AC1, AC2, D1, D3; G1; spec L1-M1-X04 AC4, D3, D7).
	t.Run("nats_transport", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			name     string
			env      map[string]string
			want     error
			mentions []string // each must appear in the error text
			absent   []string // none may appear in the error text
		}{
			{"nats_url_plain", map[string]string{EnvNATSURL: "nats://nats:4222", EnvNATSTLSCA: ""}, ErrPlaintextURL,
				[]string{"nats://nats:4222"}, nil},
			{"nats_url_with_ca", map[string]string{EnvNATSURL: "nats://127.0.0.1:4222"}, ErrPlaintextURL, nil, nil},
			// nats.go ignores a server name without Secure: silent plaintext otherwise (A01 D4).
			{"nats_url_with_server_name", map[string]string{EnvNATSURL: "nats://nats:4222", EnvNATSTLSServerName: "nats"},
				ErrPlaintextURL, nil, nil},
			{"mixed_schemes", map[string]string{EnvNATSURL: "tls://a:4222,nats://b:4222"}, ErrPlaintextURL,
				[]string{"entry 2 (nats://b:4222)"}, nil},
			{"tls_without_ca", map[string]string{EnvNATSTLSCA: ""}, ErrMissingTLSCA, nil, nil},
			{"no_credentials", map[string]string{EnvNATSCredsFile: ""}, ErrMissingCredentials,
				[]string{EnvNATSCredsFile}, []string{"_USER", "PASSWORD"}},
			// url.Redacted keeps the username; the second entry fails url.Parse on its bad escape.
			{"url_userinfo", map[string]string{EnvNATSURL: "tls://u5er0:s3cret0@a:4222,tls://u6er1:p%zz@b:4222"}, //nolint:gosec // G101: fake userinfo the row proves is never echoed
				ErrNATSURLUserinfo, nil, []string{"u5er0", "s3cret0", "u6er1", "p%zz"}},
		} {
			e := maps.Clone(base)
			maps.Copy(e, row.env)
			_, err := Load(env(e))
			if !errors.Is(err, row.want) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
				continue
			}
			for _, s := range row.mentions {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("%s: error %q does not name %q", row.name, err, s)
				}
			}
			for _, s := range row.absent {
				if strings.Contains(err.Error(), s) {
					t.Errorf("%s: error %q contains %q", row.name, err, s)
				}
			}
		}
	})

	// T5 — BACKEND_NATS_REQUEST_TIMEOUT: default 5s, a unit-bearing 4s–20s, else its sentinel
	// alongside every other fault (spec MVP-M1-B02 AC4, D2).
	t.Run("nats_request_timeout", func(t *testing.T) {
		base := func(timeout string) map[string]string {
			return map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
				EnvSessionSigningKey: signingKey, EnvNATSRequestTimeout: timeout, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile,
				EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret}
		}
		for raw, want := range map[string]time.Duration{"": DefaultNATSRequestTimeout, " 8s ": 8 * time.Second,
			"4s": MinNATSRequestTimeout, "20s": MaxNATSRequestTimeout} {
			c, err := Load(env(base(raw)))
			if err != nil || c.NATSRequestTimeout != want {
				t.Errorf("%q: timeout %v, error %v; want %v", raw, c.NATSRequestTimeout, err, want)
			}
		}
		for _, raw := range []string{"3s", "21s", "5", "abc", "-1s"} {
			e := base(raw)
			e[EnvCentrifugoAPIKey] = ""
			if _, err := Load(env(e)); !errors.Is(err, ErrInvalidNATSRequestTimeout) || !errors.Is(err, ErrMissingCentrifugoAPIKey) {
				t.Errorf("%q: error %v, want %v joined with %v", raw, err, ErrInvalidNATSRequestTimeout, ErrMissingCentrifugoAPIKey)
			}
		}
		c, _ := Load(env(base("8s")))
		var logged string
		for _, a := range c.LogValue().Group() {
			if a.Key == "nats_request_timeout" {
				logged = a.Value.String()
			}
		}
		if logged != "8s" {
			t.Errorf("LogValue nats_request_timeout = %q, want \"8s\"", logged)
		}
	})

	// T14/T15 — the two JetStream bounds: each is range-validated against its own sentinel and
	// the client buffer may never exceed the server bound (spec MVP-M2-B05 AC3, D1, D2). The
	// defaults are the free negative control: every other case here runs with both keys unset.
	t.Run("jetstream_bounds", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			name, maxAckPending, pullMaxMessages string
			want                                 error
		}{
			{"max_ack_pending_below_range", "0", "", ErrInvalidJetStreamMaxAckPending},
			{"pull_buffer_above_the_server_bound", "8", "9", ErrInvalidJetStreamPullMaxMessages},
		} {
			e := maps.Clone(base)
			e[EnvJetStreamMaxAckPending], e[EnvJetStreamPullMaxMessages] = row.maxAckPending, row.pullMaxMessages
			if _, err := Load(env(e)); !errors.Is(err, row.want) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
			}
		}
		c, err := Load(env(base))
		if err != nil || c.JetStreamMaxAckPending != DefaultJetStreamMaxAckPending ||
			c.JetStreamPullMaxMessages != DefaultJetStreamPullMaxMessages {
			t.Errorf("unset: %d/%d, error %v; want %d/%d", c.JetStreamMaxAckPending, c.JetStreamPullMaxMessages,
				err, DefaultJetStreamMaxAckPending, DefaultJetStreamPullMaxMessages)
		}
	})

	// T13 — the two duplicate-guard bounds: each defaults when unset, parses in range, and
	// reports its own sentinel when set out of range or unparseable, naming the key and not the
	// value's source (spec MVP-M2-B06 AC4, D13).
	t.Run("dedupe_bounds", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			name, maxEntries, window string
			want                     error
		}{
			{"max_entries_below_range", "0", "", ErrInvalidDedupeMaxEntries},
			{"max_entries_above_range", "1000001", "", ErrInvalidDedupeMaxEntries},
			{"max_entries_unparseable", "many", "", ErrInvalidDedupeMaxEntries},
			{"window_below_range", "", "29s", ErrInvalidDedupeWindow},
			{"window_above_range", "", "61m", ErrInvalidDedupeWindow},
			{"window_without_units", "", "300", ErrInvalidDedupeWindow},
		} {
			e := maps.Clone(base)
			e[EnvDedupeMaxEntries], e[EnvDedupeWindow] = row.maxEntries, row.window
			if _, err := Load(env(e)); !errors.Is(err, row.want) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
			}
		}
		e := maps.Clone(base)
		e[EnvDedupeMaxEntries], e[EnvDedupeWindow] = " 250 ", " 45s "
		c, err := Load(env(e))
		if err != nil || c.DedupeMaxEntries != 250 || c.DedupeWindow != 45*time.Second {
			t.Errorf("in range: %d/%v, error %v; want 250/45s", c.DedupeMaxEntries, c.DedupeWindow, err)
		}
		c, err = Load(env(base))
		if err != nil || c.DedupeMaxEntries != DefaultDedupeMaxEntries || c.DedupeWindow != DefaultDedupeWindow {
			t.Errorf("unset: %d/%v, error %v; want %d/%v", c.DedupeMaxEntries, c.DedupeWindow, err,
				DefaultDedupeMaxEntries, DefaultDedupeWindow)
		}
	})

	// T11 — BACKEND_PERSISTENCE_FILE is required (unset or blank is its sentinel, joined with
	// every other fault), trimmed, and logged unmasked (spec MVP-M1-B03 AC5, D4, D9).
	t.Run("persistence_file_key", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvSessionSigningKey: signingKey,
			EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret, EnvMCPTokenFile: mcpTokenFile}
		for _, raw := range []string{"", "  "} {
			e := maps.Clone(base)
			e[EnvPersistenceFile] = raw
			if _, err := Load(env(e)); !errors.Is(err, ErrMissingPersistenceFile) || !errors.Is(err, ErrMissingCentrifugoAPIKey) {
				t.Errorf("%q: error %v, want %v joined with %v", raw, err, ErrMissingPersistenceFile, ErrMissingCentrifugoAPIKey)
			}
		}
		e := maps.Clone(base)
		e[EnvCentrifugoAPIKey], e[EnvPersistenceFile] = "api-key", " /etc/p.json "
		c, err := Load(env(e))
		var logged string
		for _, a := range c.LogValue().Group() {
			if a.Key == "persistence_file" {
				logged = a.Value.String()
			}
		}
		if err != nil || c.PersistenceFile != "/etc/p.json" || logged != "/etc/p.json" {
			t.Errorf("PersistenceFile %q, logged %q, error %v; want /etc/p.json trimmed", c.PersistenceFile, logged, err)
		}
	})

	// T4 — CENTRIFUGO_TOKEN_SECRET is required and must be able to carry HS256: unset or blank is
	// its own sentinel, a 31-byte value the weak one, and a valid value is trimmed, populated and
	// masked in LogValue, so the browser-facing signing key never reaches a log (spec MVP-M2-B08
	// AC3, D6; invariant 2).
	t.Run("centrifugo_token_secret", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			name, secret string
			want         error
		}{
			{"unset", "", ErrMissingCentrifugoTokenSecret},
			{"blank", "   ", ErrMissingCentrifugoTokenSecret},
			{"one_byte_short", strings.Repeat("s", MinSigningKeyBytes-1), ErrWeakCentrifugoTokenSecret},
		} {
			e := maps.Clone(base)
			e[EnvCentrifugoTokenSecret] = row.secret
			if _, err := Load(env(e)); !errors.Is(err, row.want) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
			}
		}
		e := maps.Clone(base)
		e[EnvCentrifugoTokenSecret] = " " + tokenSecret + " "
		c, err := Load(env(e))
		var logged string
		for _, a := range c.LogValue().Group() {
			if a.Key == "centrifugo_token_secret" {
				logged = a.Value.String()
			}
		}
		if err != nil || c.CentrifugoTokenSecret != tokenSecret || logged != logging.Redacted {
			t.Errorf("CentrifugoTokenSecret %q, logged %q, error %v; want the trimmed value logged as %q",
				c.CentrifugoTokenSecret, logged, err, logging.Redacted)
		}
	})

	// T20 — CENTRIFUGO_PROXY_SECRET is required and must be long enough to be worth comparing:
	// unset or blank is its own sentinel, a 31-byte value the short one, and a valid value is
	// trimmed, populated and masked in LogValue. No error message carries the value, because the
	// secret is the only thing authenticating the subscribe proxy's caller (spec MVP-M3-B10 AC7, D7).
	t.Run("centrifugo_proxy_secret", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret}
		for _, row := range []struct {
			name, secret string
			want         error
		}{
			{"unset", "", ErrMissingCentrifugoProxySecret},
			{"blank", "   ", ErrMissingCentrifugoProxySecret},
			{"one_byte_short", strings.Repeat("p", MinCentrifugoProxySecretLen-1), ErrShortCentrifugoProxySecret},
		} {
			e := maps.Clone(base)
			e[EnvCentrifugoProxySecret] = row.secret
			_, err := Load(env(e))
			if !errors.Is(err, row.want) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
			}
			if trimmed := strings.TrimSpace(row.secret); trimmed != "" && strings.Contains(err.Error(), trimmed) {
				t.Errorf("%s: error %v carries the value", row.name, err)
			}
		}
		e := maps.Clone(base)
		e[EnvCentrifugoProxySecret] = " " + proxySecret + " "
		c, err := Load(env(e))
		var logged string
		for _, a := range c.LogValue().Group() {
			if a.Key == "centrifugo_proxy_secret" {
				logged = a.Value.String()
			}
		}
		if err != nil || c.CentrifugoProxySecret != proxySecret || logged != logging.Redacted {
			t.Errorf("CentrifugoProxySecret %q, logged %q, error %v; want the trimmed value logged as %q",
				c.CentrifugoProxySecret, logged, err, logging.Redacted)
		}
	})

	// T18 — the demand manager's three lease keys: each defaults when unset, parses in range,
	// and reports its own sentinel out of range; the lease window is the agent's own, so the
	// agent's silent clamp is unreachable; and two renewals must fit inside one lease. All three
	// reach LogValue unmasked (spec MVP-M3-B09 AC8, D4, D5).
	t.Run("stream_demand_bounds", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			name, renew, lease, ttl string
			want                    error
		}{
			{"renew_below_range", "4s", "", "", ErrInvalidStreamRenewInterval},
			{"renew_above_range", "26s", "", "", ErrInvalidStreamRenewInterval},
			{"renew_without_units", "20", "", "", ErrInvalidStreamRenewInterval},
			{"lease_below_the_agent_window", "", "29s", "", ErrInvalidStreamLeaseDefault},
			{"lease_above_the_agent_window", "", "61s", "", ErrInvalidStreamLeaseDefault},
			{"ttl_below_range", "", "", "119s", ErrInvalidDemandEntryTTL},
			{"ttl_above_range", "", "", "601s", ErrInvalidDemandEntryTTL},
			{"ttl_unparseable", "", "", "forever", ErrInvalidDemandEntryTTL},
			{"two_renewals_exceed_the_lease", "25s", "45s", "", ErrInvalidStreamRenewInterval},
		} {
			e := maps.Clone(base)
			e[EnvStreamRenewInterval], e[EnvStreamLeaseDefault], e[EnvDemandEntryTTL] = row.renew, row.lease, row.ttl
			if _, err := Load(env(e)); !errors.Is(err, row.want) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
			}
		}
		e := maps.Clone(base)
		e[EnvStreamRenewInterval], e[EnvStreamLeaseDefault], e[EnvDemandEntryTTL] = " 25s ", " 60s ", " 600s "
		c, err := Load(env(e))
		if err != nil || c.StreamRenewInterval != 25*time.Second || c.StreamLeaseDefault != time.Minute ||
			c.DemandEntryTTL != 10*time.Minute {
			t.Errorf("in range: %v/%v/%v, error %v; want 25s/1m0s/10m0s", c.StreamRenewInterval,
				c.StreamLeaseDefault, c.DemandEntryTTL, err)
		}
		c, err = Load(env(base))
		if err != nil || c.StreamRenewInterval != DefaultStreamRenewInterval ||
			c.StreamLeaseDefault != DefaultStreamLeaseDefault || c.DemandEntryTTL != DefaultDemandEntryTTL {
			t.Fatalf("unset: %v/%v/%v, error %v; want %v/%v/%v", c.StreamRenewInterval, c.StreamLeaseDefault,
				c.DemandEntryTTL, err, DefaultStreamRenewInterval, DefaultStreamLeaseDefault, DefaultDemandEntryTTL)
		}
		logged := map[string]string{}
		for _, a := range c.LogValue().Group() {
			logged[a.Key] = a.Value.String()
		}
		for key, want := range map[string]string{"stream_renew_interval": "20s", "stream_lease_default": "45s",
			"demand_entry_ttl": "2m30s"} {
			if logged[key] != want {
				t.Errorf("LogValue %s = %q, want %q", key, logged[key], want)
			}
		}
	})

	// L1-M2-B11 T12 — the two demand caps: defaults 1024/256, each range, and the per-host cap
	// checked against the global one after defaults apply, so an unset per-host key under a global
	// below 256 is rejected too (spec L1-M2-B11 AC5, D12).
	t.Run("demand_caps", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret, EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			name, global, perHost string
			want                  error
		}{
			{"global_below_range", "15", "", ErrInvalidDemandMaxEntries},
			{"global_above_range", "65537", "", ErrInvalidDemandMaxEntries},
			{"global_unparseable", "x", "", ErrInvalidDemandMaxEntries},
			{"per_host_zero", "", "0", ErrInvalidDemandMaxEntriesPerHost},
			{"per_host_unparseable", "", "x", ErrInvalidDemandMaxEntriesPerHost},
			{"per_host_above_global", "100", "101", ErrInvalidDemandMaxEntriesPerHost},
			{"per_host_default_above_global", "100", "", ErrInvalidDemandMaxEntriesPerHost},
		} {
			e := maps.Clone(base)
			e[EnvDemandMaxEntries], e[EnvDemandMaxEntriesPerHost] = row.global, row.perHost
			_, err := Load(env(e))
			if !errors.Is(err, row.want) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
			}
			if row.name == "per_host_above_global" && (err == nil || !strings.Contains(err.Error(), "101 exceeds "+EnvDemandMaxEntries+" 100")) {
				t.Errorf("%s: error %v does not name both keys and values", row.name, err)
			}
		}
		for _, row := range []struct{ global, perHost string }{{" 16 ", " 16 "}, {"65536", "1"}} {
			e := maps.Clone(base)
			e[EnvDemandMaxEntries], e[EnvDemandMaxEntriesPerHost] = row.global, row.perHost
			c, err := Load(env(e))
			if err != nil || strconv.Itoa(c.DemandMaxEntries) != strings.TrimSpace(row.global) ||
				strconv.Itoa(c.DemandMaxEntriesPerHost) != strings.TrimSpace(row.perHost) {
				t.Errorf("in range %q/%q: %d/%d, error %v", row.global, row.perHost, c.DemandMaxEntries, c.DemandMaxEntriesPerHost, err)
			}
		}
		c, err := Load(env(base))
		logged := map[string]string{}
		for _, a := range c.LogValue().Group() {
			logged[a.Key] = a.Value.String()
		}
		if err != nil || c.DemandMaxEntries != 1024 || c.DemandMaxEntriesPerHost != 256 ||
			logged["demand_max_entries"] != "1024" || logged["demand_max_entries_per_host"] != "256" {
			t.Errorf("unset: %d/%d, logged %q/%q, error %v; want 1024/256", c.DemandMaxEntries, c.DemandMaxEntriesPerHost,
				logged["demand_max_entries"], logged["demand_max_entries_per_host"], err)
		}
	})

	// C15 — the one key MVP-M3-B13 adds: unset takes the default, an in-range value parses and is
	// trimmed, and below Min, above Max or unparseable is its own sentinel. The bounds are the
	// reconciler's own (natsclient.Min/MaxReconcileInterval), so a value Load accepts is a value
	// NewReconciler accepts (spec MVP-M3-B13 AC5, D12).
	t.Run("events_reconcile_interval", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret,
			EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			name, raw string
			want      time.Duration
			wantErr   error
		}{
			{"unset_takes_the_default", "", DefaultEventsReconcileInterval, nil},
			{"in_range_parses_and_is_trimmed", " 10m ", 10 * time.Minute, nil},
			{"at_the_floor", "1m", MinEventsReconcileInterval, nil},
			{"at_the_ceiling", "60m", MaxEventsReconcileInterval, nil},
			{"below_the_floor", "59s", 0, ErrInvalidEventsReconcileInterval},
			{"above_the_ceiling", "61m", 0, ErrInvalidEventsReconcileInterval},
			{"unparseable", "sometimes", 0, ErrInvalidEventsReconcileInterval},
			{"without_units", "5", 0, ErrInvalidEventsReconcileInterval},
		} {
			e := maps.Clone(base)
			e[EnvEventsReconcileInterval] = row.raw
			c, err := Load(env(e))
			if !errors.Is(err, row.wantErr) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.wantErr)
				continue
			}
			if row.wantErr == nil && c.EventsReconcileInterval != row.want {
				t.Errorf("%s: EventsReconcileInterval %v, want %v", row.name, c.EventsReconcileInterval, row.want)
			}
		}
		c, err := Load(env(base))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		logged := map[string]string{}
		for _, a := range c.LogValue().Group() {
			logged[a.Key] = a.Value.String()
		}
		if logged["events_reconcile_interval"] != "5m0s" {
			t.Errorf("LogValue events_reconcile_interval = %q, want %q", logged["events_reconcile_interval"], "5m0s")
		}
	})

	// L1-M3-B14 T2 — the registry reload interval: unset is 5s and logged, 60s is accepted, and
	// 999ms is refused with its own sentinel quoting the value (spec L1-M3-B14 AC7, D15).
	t.Run("registry_reload_interval", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret,
			EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			raw     string
			want    time.Duration
			wantErr error
		}{
			{"", DefaultRegistryReloadInterval, nil},
			{"60s", MaxRegistryReloadInterval, nil},
			{"999ms", 0, ErrInvalidRegistryReloadInterval},
		} {
			e := maps.Clone(base)
			e[EnvRegistryReloadInterval] = row.raw
			c, err := Load(env(e))
			if !errors.Is(err, row.wantErr) || (row.wantErr == nil && c.RegistryReloadInterval != row.want) ||
				(row.wantErr != nil && !strings.Contains(err.Error(), `got "`+row.raw+`"`)) {
				t.Errorf("%q: RegistryReloadInterval %v, error %v; want %v, %v", row.raw, c.RegistryReloadInterval, err, row.want, row.wantErr)
			}
			if row.raw == "" {
				logged := map[string]string{}
				for _, a := range c.LogValue().Group() {
					logged[a.Key] = a.Value.String()
				}
				if logged["registry_reload_interval"] != "5s" {
					t.Errorf("LogValue registry_reload_interval = %q, want 5s", logged["registry_reload_interval"])
				}
			}
		}
	})

	// L1-M2-B08 K1 — the fan-out bound: unset is 8 and logged, 1 and 64 are accepted, and anything
	// else is its own sentinel (spec L1-M2-B08 AC7, §6.4).
	t.Run("fanout_concurrency", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret,
			EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			raw     string
			want    int
			wantErr error
		}{
			{"", DefaultFanoutConcurrency, nil}, {"1", 1, nil}, {"64", 64, nil},
			{"0", 0, ErrInvalidFanoutConcurrency}, {"65", 0, ErrInvalidFanoutConcurrency},
			{"eight", 0, ErrInvalidFanoutConcurrency}, {"8.5", 0, ErrInvalidFanoutConcurrency},
		} {
			e := maps.Clone(base)
			e[EnvFanoutConcurrency] = row.raw
			c, err := Load(env(e))
			if !errors.Is(err, row.wantErr) || (row.wantErr == nil && c.FanoutConcurrency != row.want) {
				t.Errorf("%q: FanoutConcurrency %d, error %v; want %d, %v", row.raw, c.FanoutConcurrency, err, row.want, row.wantErr)
			}
		}
		c, err := Load(env(base))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		for _, a := range c.LogValue().Group() {
			if a.Key == "fanout_concurrency" && a.Value.Int64() == 8 {
				return
			}
		}
		t.Errorf("LogValue carries no fanout_concurrency=8: %v", c.LogValue())
	})

	// L1-M2-B09 K1 — the three host-lane and poison keys, one row each: unset is scope's default
	// and is logged, both range ends are accepted, and below, above and unparseable values are the
	// key's own sentinel (spec L1-M2-B09 AC8, §6.6).
	t.Run("host_lanes_and_poison_bounds", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret,
			EnvCentrifugoProxySecret: proxySecret}
		for _, row := range []struct {
			key, logKey, logged string
			value               func(Config) string // the loaded value, rendered by its String
			accepted            map[string]string   // raw → loaded value
			rejected            []string
			sentinel            error
		}{
			{EnvHostLanes, "host_lanes", "8", func(c Config) string { return strconv.Itoa(c.HostLanes) },
				map[string]string{"1": "1", "64": "64"}, []string{"0", "65", "x"}, ErrInvalidHostLanes},
			{EnvJetStreamMaxDeliver, "jetstream_max_deliver", "20", func(c Config) string { return strconv.Itoa(c.JetStreamMaxDeliver) },
				map[string]string{"2": "2", "1000": "1000"}, []string{"1", "1001", "x"}, ErrInvalidJetStreamMaxDeliver},
			{EnvJetStreamNakDelay, "jetstream_nak_delay", "2s", func(c Config) string { return c.JetStreamNakDelay.String() },
				map[string]string{"100ms": "100ms", "60s": "1m0s"}, []string{"99ms", "61s", "2"}, ErrInvalidJetStreamNakDelay},
		} {
			t.Run(row.key, func(t *testing.T) {
				c, err := Load(env(base))
				if err != nil || row.value(c) != row.logged {
					t.Fatalf("unset: %s, error %v; want the default %s", row.value(c), err, row.logged)
				}
				logged := ""
				for _, a := range c.LogValue().Group() {
					if a.Key == row.logKey {
						logged = a.Value.String()
					}
				}
				if logged != row.logged {
					t.Errorf("LogValue %s = %q, want %q", row.logKey, logged, row.logged)
				}
				for raw, want := range row.accepted {
					e := maps.Clone(base)
					e[row.key] = raw
					if c, err := Load(env(e)); err != nil || row.value(c) != want {
						t.Errorf("%s=%s: loaded %s, error %v; want %s accepted", row.key, raw, row.value(c), err, want)
					}
				}
				for _, raw := range row.rejected {
					e := maps.Clone(base)
					e[row.key] = raw
					if _, err := Load(env(e)); !errors.Is(err, row.sentinel) {
						t.Errorf("%s=%s: error %v, want %v", row.key, raw, err, row.sentinel)
					}
				}
			})
		}
	})

	// L1-M2-B05 T9 — the host status keys: scope's defaults, interval < stale < offline checked on
	// the resulting values (so a raised interval alone is refused, D1), skew 500ms–60s inclusive,
	// and every problem joined (spec L1-M2-B05 AC1, AC5; §6.4).
	t.Run("host liveness keys", func(t *testing.T) {
		base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
			EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret,
			EnvCentrifugoProxySecret: proxySecret}
		c, err := Load(env(base))
		if err != nil || c.AgentHeartbeatInterval != 10*time.Second || c.HostStaleAfter != 25*time.Second ||
			c.HostOfflineAfter != 35*time.Second || c.ClockSkewWarn != 2*time.Second {
			t.Fatalf("unset: %v/%v/%v/%v, error %v; want 10s/25s/35s/2s", c.AgentHeartbeatInterval, c.HostStaleAfter,
				c.HostOfflineAfter, c.ClockSkewWarn, err)
		}
		for _, row := range []struct {
			name string
			set  map[string]string
			want []error // nil = accepted
		}{
			{"stale_equal_to_interval", map[string]string{EnvHostStaleAfter: "10s"}, []error{ErrInvalidHostStaleAfter}},
			{"stale_below_interval", map[string]string{EnvHostStaleAfter: "9s"}, []error{ErrInvalidHostStaleAfter}},
			{"interval_raised_alone", map[string]string{EnvAgentHeartbeatInterval: "25s"}, []error{ErrInvalidHostStaleAfter}},
			{"offline_equal_to_stale", map[string]string{EnvHostOfflineAfter: "25s"}, []error{ErrInvalidHostOfflineAfter}},
			{"stale_raised_alone", map[string]string{EnvHostStaleAfter: "40s"}, []error{ErrInvalidHostOfflineAfter}},
			{"skew_below_range", map[string]string{EnvClockSkewWarn: "499ms"}, []error{ErrInvalidClockSkewWarn}},
			{"skew_above_range", map[string]string{EnvClockSkewWarn: "61s"}, []error{ErrInvalidClockSkewWarn}},
			{"skew_without_units", map[string]string{EnvClockSkewWarn: "2"}, []error{ErrInvalidClockSkewWarn}},
			{"skew_at_the_floor", map[string]string{EnvClockSkewWarn: "500ms"}, nil},
			{"skew_at_the_ceiling", map[string]string{EnvClockSkewWarn: " 60s "}, nil},
			{"interval_zero", map[string]string{EnvAgentHeartbeatInterval: "0s"}, []error{ErrInvalidAgentHeartbeatInterval}},
			{"interval_negative", map[string]string{EnvAgentHeartbeatInterval: "-1s"}, []error{ErrInvalidAgentHeartbeatInterval}},
			{"interval_without_units", map[string]string{EnvAgentHeartbeatInterval: "10"}, []error{ErrInvalidAgentHeartbeatInterval}},
			{"two_bad_keys_both_reported", map[string]string{EnvClockSkewWarn: "1m1s", EnvHostOfflineAfter: "20s"},
				[]error{ErrInvalidClockSkewWarn, ErrInvalidHostOfflineAfter}},
		} {
			e := maps.Clone(base)
			maps.Copy(e, row.set)
			_, err := Load(env(e))
			if (err == nil) != (row.want == nil) {
				t.Errorf("%s: error %v, want %v", row.name, err, row.want)
			}
			for _, w := range row.want {
				if !errors.Is(err, w) {
					t.Errorf("%s: error %v does not match %v", row.name, err, w)
				}
			}
		}
		logged := map[string]string{}
		for _, a := range c.LogValue().Group() {
			logged[a.Key] = a.Value.String()
		}
		if logged["host_stale_after"] != "25s" || logged["host_offline_after"] != "35s" || logged["clock_skew_warn"] != "2s" ||
			logged["agent_heartbeat_interval"] != "10s" {
			t.Errorf("LogValue host keys %v, want 10s/25s/35s/2s", logged)
		}
	})

	mcpBase := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: ca, EnvNATSCredsFile: creds, EnvCentrifugoAPIKey: "api-key",
		EnvSessionSigningKey: signingKey, EnvPersistenceFile: "/etc/p.json", EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: tokenSecret,
		EnvCentrifugoProxySecret: proxySecret}

	// L1-M6-B16 T12, reworked by L1-M7-B21 — MCP_ENABLED is exactly true or false, unset = false;
	// a stale MCP_TOKEN_SIGNING_KEY or MCP_TOKEN_TTL from before 🔶21 is never read, so it loads
	// (spec L1-M6-B16 AC4, D11; spec L1-M7-B21 AC6, D24).
	t.Run("mcp_enabled_values", func(t *testing.T) {
		for _, row := range []struct {
			name    string
			set     map[string]string
			enabled bool
			want    error // nil = loads
		}{
			{"unset", nil, false, nil},
			{"false", map[string]string{EnvMCPEnabled: "false"}, false, nil},
			{"true", map[string]string{EnvMCPEnabled: " true "}, true, nil},
			{"yes", map[string]string{EnvMCPEnabled: "yes"}, false, ErrInvalidMCPEnabled},
			{"TRUE", map[string]string{EnvMCPEnabled: "TRUE"}, false, ErrInvalidMCPEnabled},
			{"stale_signing_key_and_ttl", map[string]string{EnvMCPEnabled: "true", "MCP_TOKEN_SIGNING_KEY": "short", "MCP_TOKEN_TTL": "59m"}, true, nil},
		} {
			e := maps.Clone(mcpBase)
			maps.Copy(e, row.set)
			c, err := Load(env(e))
			if !errors.Is(err, row.want) || (row.want == nil && c.MCPEnabled != row.enabled) {
				t.Errorf("%s: MCPEnabled %v, error %v; want %v, %v", row.name, c.MCPEnabled, err, row.enabled, row.want)
			}
		}
	})

	// T12 (L1-M7-B21) — BACKEND_MCP_TOKEN_FILE is required whether or not MCP is enabled (unset or
	// blank is its sentinel, joined with every other fault), trimmed, and logged unmasked as a path;
	// neither removed key is logged (spec L1-M7-B21 AC6, D3, D24).
	t.Run("mcp_token_file_key", func(t *testing.T) {
		for _, raw := range []string{"", "  "} {
			e := maps.Clone(mcpBase)
			e[EnvMCPTokenFile] = raw
			delete(e, EnvCentrifugoAPIKey)
			if _, err := Load(env(e)); !errors.Is(err, ErrMissingMCPTokenFile) || !errors.Is(err, ErrMissingCentrifugoAPIKey) {
				t.Errorf("%q: error %v, want %v joined with %v", raw, err, ErrMissingMCPTokenFile, ErrMissingCentrifugoAPIKey)
			}
		}
		e := maps.Clone(mcpBase)
		e[EnvMCPTokenFile] = " /var/lib/x.json "
		c, err := Load(env(e))
		logged := map[string]string{}
		for _, a := range c.LogValue().Group() {
			logged[a.Key] = a.Value.String()
		}
		_, signingKey := logged["mcp_token_signing_key"]
		_, ttl := logged["mcp_token_ttl"]
		if err != nil || c.MCPTokenFile != "/var/lib/x.json" || logged["mcp_token_file"] != "/var/lib/x.json" || signingKey || ttl {
			t.Errorf("MCPTokenFile %q, logged %v, error %v; want /var/lib/x.json trimmed and logged, no removed key", c.MCPTokenFile, logged, err)
		}
	})
}
