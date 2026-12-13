package config

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/subjects"
)

// tlsURL is the base env's NATS_URL: NATS_URL has no default since L1-M1-A01 (D10), and only
// tls:// is accepted since L1-M1-X04 (D3).
const tlsURL = "tls://nats:4222"

// validEnv is an env Load accepts: tls://, a readable PEM CA and a readable regular .creds file
// (spec L1-M1-X04 D3, D7). Config never reads the .creds content, so a placeholder serves.
func validEnv(t *testing.T) map[string]string {
	t.Helper()
	creds := filepath.Join(t.TempDir(), "agent.creds")
	if err := os.WriteFile(creds, []byte("placeholder\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return map[string]string{
		EnvHostID: "host_01", EnvNATSURL: tlsURL, EnvNATSTLSCA: natstest.NewPKI(t).CAFile, EnvNATSCredsFile: creds,
	}
}

// T1 — Load fails fast with a distinguishable sentinel for each bad combination, and an
// invalid HOST_ID is refused before anything dials (spec MVP-M1-A01 AC2, D9, D10). L1-M1-A01
// adds the transport contract: a tls:// URL needs a readable CA, and no error echoes URL
// userinfo (spec L1-M1-A01 AC1-AC3). L1-M1-X04 refuses every nats:// entry and requires
// NATS_CREDS_FILE: there is no user/password path (spec L1-M1-X04 AC4, D3, D7).
func TestLoad(t *testing.T) {
	base := validEnv(t)
	dir := t.TempDir()
	validCA, creds := base[EnvNATSTLSCA], base[EnvNATSCredsFile]
	badCA := filepath.Join(dir, "bad-ca.pem")
	if err := os.WriteFile(badCA, []byte("not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	with := func(overrides map[string]string) func(string) string {
		env := maps.Clone(base)
		maps.Copy(env, overrides)
		return func(k string) string { return env[k] }
	}

	t.Run("tls_creds_defaults", func(t *testing.T) {
		c, err := Load(with(nil))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if !slices.Equal(c.NATSURLs, []string{tlsURL}) || !c.TLSRequired || c.TLSServerName != "" ||
			c.HeartbeatInterval != 10*time.Second || c.AgentID != "host_01" || c.CredsFile != creds {
			t.Errorf("got %+v, want the tls:// URL, TLS required, 10s, the .creds path and AgentID=HostID", c)
		}
	})

	t.Run("creds_tls_url_list_server_name", func(t *testing.T) {
		c, err := Load(with(map[string]string{ //nolint:gosec // G101: fixture paths, not credentials
			EnvNATSTLSCert: "/c.pem", EnvNATSTLSKey: "/k.pem",
			EnvNATSURL: "tls://a:4222, tls://b:4222", EnvNATSTLSServerName: "nats.example", EnvHeartbeatInterval: " 250ms ",
		}))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if !slices.Equal(c.NATSURLs, []string{"tls://a:4222", "tls://b:4222"}) || !c.TLSRequired ||
			c.TLSServerName != "nats.example" || c.HeartbeatInterval != 250*time.Millisecond || c.CredsFile != creds ||
			c.TLSCert != "/c.pem" || c.TLSKey != "/k.pem" || c.TLSCA != validCA {
			t.Errorf("got %+v, want TLS required with the configured server name", c)
		}
	})

	failures := []struct {
		name     string
		env      map[string]string
		want     []error
		mentions []string // each must appear in the error text
		absent   []string // none may appear in the error text (AC3; X04 AC4)
	}{
		{"host_id_empty", map[string]string{EnvHostID: ""}, []error{subjects.ErrInvalidHostID}, nil, nil},
		{"host_id_fqdn", map[string]string{EnvHostID: "host.example.com"}, []error{subjects.ErrInvalidHostID}, nil, nil},
		{"host_id_65_bytes", map[string]string{EnvHostID: strings.Repeat("a", 65)}, []error{subjects.ErrInvalidHostID}, nil, nil},
		// X04 T1: .creds is the only credential, and the message names nothing removed.
		{"no_credentials", map[string]string{EnvNATSCredsFile: ""}, []error{ErrMissingCredentials},
			[]string{EnvNATSCredsFile}, []string{"_USER", "PASSWORD"}},
		{"cert_without_key", map[string]string{EnvNATSTLSCert: "/c.pem"}, []error{ErrIncompleteTLS}, nil, nil},
		{"url_http", map[string]string{EnvNATSURL: "http://x"}, []error{ErrInvalidNATSURL}, nil, nil},
		{"url_no_host", map[string]string{EnvNATSURL: "nats://"}, []error{ErrInvalidNATSURL}, nil, nil},
		{"interval_bare_number", map[string]string{EnvHeartbeatInterval: "10"}, []error{ErrInvalidInterval}, nil, nil},
		{"interval_zero", map[string]string{EnvHeartbeatInterval: "0s"}, []error{ErrInvalidInterval}, nil, nil},
		{"interval_negative", map[string]string{EnvHeartbeatInterval: "-1s"}, []error{ErrInvalidInterval}, nil, nil},
		{"two_problems", map[string]string{EnvHostID: "bad.host", EnvHeartbeatInterval: "10"},
			[]error{subjects.ErrInvalidHostID, ErrInvalidInterval}, nil, nil},
		// L1-M1-A01 T3-T11; X04 T1: any nats:// entry is refused, named in redacted form.
		{"url_missing", map[string]string{EnvNATSURL: ""}, []error{ErrMissingNATSURL}, nil, nil},
		{"nats_url_plain", map[string]string{EnvNATSURL: "nats://nats:4222", EnvNATSTLSCA: ""}, []error{ErrPlaintextURL},
			[]string{"nats://nats:4222"}, nil},
		{"nats_url_with_ca", map[string]string{EnvNATSURL: "nats://127.0.0.1:4222"}, []error{ErrPlaintextURL}, nil, nil},
		// nats.go ignores a server name without Secure: genuinely silent plaintext (D1, D4).
		{"nats_url_with_server_name", map[string]string{EnvNATSURL: "nats://nats:4222", EnvNATSTLSServerName: "nats"},
			[]error{ErrPlaintextURL}, nil, nil},
		{"mixed_schemes", map[string]string{EnvNATSURL: "tls://a:4222,nats://b:4222"}, []error{ErrPlaintextURL},
			[]string{"entry 2 (nats://b:4222)"}, nil},
		{"tls_without_ca", map[string]string{EnvNATSTLSCA: ""}, []error{ErrMissingTLSCA}, nil, nil},
		// The file exists, so a stat-only check would wrongly pass.
		{"ca_not_a_certificate", map[string]string{EnvNATSTLSCA: badCA}, []error{ErrUnreadableTLSCA}, nil, nil},
		{"creds_unreadable", map[string]string{EnvNATSCredsFile: filepath.Join(dir, "missing.creds")},
			[]error{ErrUnreadableCredsFile}, nil, nil},
		// Neither half of the userinfo is echoed: url.Redacted would keep the username.
		{"url_userinfo", map[string]string{EnvNATSURL: "tls://u5er0:s3cret0@nats:4222"}, //nolint:gosec // G101: fake userinfo the row proves is never echoed
			[]error{ErrNATSURLUserinfo}, nil, []string{"u5er0", "s3cret0"}},
		// url.Parse's error embeds its raw input, so it must never be wrapped (G1); a scheme-less
		// entry parses cleanly with the username as scheme and the password in Opaque.
		{"url_unparseable_userinfo", map[string]string{EnvNATSURL: "tls://u5er0:p%zz@nats:4222,u5er1:s3cret1@nats:4222"}, //nolint:gosec // G101: fake userinfo the row proves is never echoed
			[]error{ErrInvalidNATSURL}, nil, []string{"u5er0", "p%zz", "u5er1", "s3cret1"}},
	}
	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(with(tc.env))
			if err == nil {
				t.Fatal("Load returned nil error")
			}
			for _, want := range tc.want {
				if !errors.Is(err, want) {
					t.Errorf("error %q does not match %v", err, want)
				}
			}
			if errors.Is(err, subjects.ErrInvalidHostID) && !strings.Contains(err.Error(), EnvHostID) {
				t.Errorf("error %q does not name %s", err, EnvHostID)
			}
			for _, s := range tc.mentions {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("error %q does not name %q", err, s)
				}
			}
			for _, s := range tc.absent {
				if strings.Contains(err.Error(), s) {
					t.Errorf("error %q contains %q", err, s)
				}
			}
		})
	}
}

// T7 — DEFAULT_TAIL_LINES is a scope §5.1 product value parsed here, not a Docker transport
// key: unset or blank takes the 500 default, the interval ends are accepted, and 0 is an error
// rather than a second spelling of "default" — Docker's tail=0 returns no history at all
// (spec MVP-M2-A05 AC2, D10).
func TestDefaultTailLines(t *testing.T) {
	rows := []struct {
		name  string
		value string
		set   bool
		want  int
		fails bool
	}{
		{"unset", "", false, DefaultTailLines, false},
		{"blank", "   ", true, DefaultTailLines, false},
		{"lower_bound", "1", true, 1, false},
		{"upper_bound", "5000", true, 5000, false},
		{"zero", "0", true, 0, true},
		{"not_an_integer", "abc", true, 0, true},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			if r.set {
				env[EnvDefaultTailLines] = r.value
			}
			c, err := Load(func(k string) string { return env[k] })
			if r.fails {
				if !errors.Is(err, ErrInvalidTailLines) {
					t.Fatalf("Load(%s=%q) error = %v, want ErrInvalidTailLines", EnvDefaultTailLines, r.value, err)
				}
				return
			}
			if err != nil || c.DefaultTailLines != r.want {
				t.Errorf("Load(%s=%q) = %d, %v; want %d", EnvDefaultTailLines, r.value, c.DefaultTailLines, err, r.want)
			}
		})
	}
}

// MVP-M3-A09 T15 — the two lease keys are configuration, not constants (MVP_SCOPE.md §5.1
// :439): unset takes .env.example:8 and :10's documented values, the architecture's suggested
// ranges (§6.3 :788-794) are the operator bounds, and each failure carries its own sentinel
// through errors.Join rather than falling back silently. STREAM_RENEW_INTERVAL is deliberately
// not read here — it is how often the *backend* renews, and MVP-M3-B09 owns it (spec D2, D3).
func TestLoadStreamLeaseKeys(t *testing.T) {
	rows := []struct {
		name         string
		lease, grace string
		wantLease    time.Duration
		wantGrace    time.Duration
		wantErrs     []error
	}{
		{name: "unset_takes_env_example_defaults", wantLease: 45 * time.Second, wantGrace: 30 * time.Second},
		{name: "both_set_within_bounds", lease: "60s", grace: "15s",
			wantLease: 60 * time.Second, wantGrace: 15 * time.Second},
		{name: "lease_below_bound", lease: "29s", wantErrs: []error{ErrInvalidStreamLease}},
		{name: "lease_above_bound", lease: "61s", wantErrs: []error{ErrInvalidStreamLease}},
		{name: "every_problem_is_joined", lease: "nope", grace: "14s",
			wantErrs: []error{ErrInvalidStreamLease, ErrInvalidStreamIdleGrace}},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			env[EnvStreamLeaseDefault], env[EnvStreamIdleGracePeriod] = r.lease, r.grace
			c, err := Load(func(k string) string { return env[k] })
			if len(r.wantErrs) > 0 {
				for _, want := range r.wantErrs {
					if !errors.Is(err, want) {
						t.Errorf("error %v does not match %v", err, want)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if c.StreamLeaseDefault != r.wantLease || c.StreamIdleGrace != r.wantGrace {
				t.Errorf("got %v/%v, want %v/%v", c.StreamLeaseDefault, c.StreamIdleGrace,
					r.wantLease, r.wantGrace)
			}
			// Durations are rendered with their units (MVP_DESIGN.md §6.4).
			rendered := c.LogValue().String()
			for _, want := range []string{
				"stream_lease_default=" + r.wantLease.String(),
				"stream_idle_grace_period=" + r.wantGrace.String(),
			} {
				if !strings.Contains(rendered, want) {
					t.Errorf("LogValue %q omits %s", rendered, want)
				}
			}
		})
	}
}

// T15 — the three flush limits are configuration, not constants (MVP_SCOPE.md §5.1 :439):
// unset takes .env.example's documented values, LOG_BATCH_MAX_BYTES is a *binary* size that
// must carry a unit, and a bad value is an error carrying its own sentinel rather than a
// silent fall back to the default (spec MVP-M2-A06 AC2, D2).
func TestLoadLogBatch(t *testing.T) {
	rows := []struct {
		name                       string
		delay, entries, byteSize   string
		wantDelay                  time.Duration
		wantEntries, wantByteCount int
		wantErrs                   []error
	}{
		{name: "unset_takes_env_example_defaults",
			wantDelay: 50 * time.Millisecond, wantEntries: 100, wantByteCount: 65536},
		{name: "blank_takes_defaults", delay: "  ", entries: " ", byteSize: "   ",
			wantDelay: 50 * time.Millisecond, wantEntries: 100, wantByteCount: 65536},
		{name: "set", delay: "100ms", entries: "250", byteSize: "128KB",
			wantDelay: 100 * time.Millisecond, wantEntries: 250, wantByteCount: 131072},
		{name: "byte_size_is_case_insensitive_and_binary", delay: "1ms", entries: "1", byteSize: "64kb",
			wantDelay: time.Millisecond, wantEntries: 1, wantByteCount: 65536},
		{name: "single_letter_unit_rejected", byteSize: "64K", wantErrs: []error{ErrInvalidLogBatchMaxBytes}},
		{name: "zero_bytes_rejected", byteSize: "0KB", wantErrs: []error{ErrInvalidLogBatchMaxBytes}},
		{name: "bare_number_rejected", byteSize: "65536", wantErrs: []error{ErrInvalidLogBatchMaxBytes}},
		{name: "bytes_below_floor_rejected", byteSize: "512B", wantErrs: []error{ErrInvalidLogBatchMaxBytes}},
		{name: "bytes_above_ceiling_rejected", byteSize: "2MB", wantErrs: []error{ErrInvalidLogBatchMaxBytes}},
		{name: "negative_delay_rejected", delay: "-1ms", wantErrs: []error{ErrInvalidLogBatchMaxDelay}},
		{name: "bare_number_delay_rejected", delay: "50", wantErrs: []error{ErrInvalidLogBatchMaxDelay}},
		{name: "zero_entries_rejected", entries: "0", wantErrs: []error{ErrInvalidLogBatchMaxEntries}},
		{name: "too_many_entries_rejected", entries: "20000", wantErrs: []error{ErrInvalidLogBatchMaxEntries}},
		{name: "every_problem_is_joined", delay: "nope", entries: "0", byteSize: "64K",
			wantErrs: []error{ErrInvalidLogBatchMaxDelay, ErrInvalidLogBatchMaxEntries, ErrInvalidLogBatchMaxBytes}},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			env[EnvLogBatchMaxDelay], env[EnvLogBatchMaxEntries], env[EnvLogBatchMaxBytes] = r.delay, r.entries, r.byteSize
			c, err := Load(func(k string) string { return env[k] })
			if len(r.wantErrs) > 0 {
				for _, want := range r.wantErrs {
					if !errors.Is(err, want) {
						t.Errorf("error %v does not match %v", err, want)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if c.LogBatchMaxDelay != r.wantDelay || c.LogBatchMaxEntries != r.wantEntries ||
				c.LogBatchMaxBytes != r.wantByteCount {
				t.Errorf("got %v/%d/%d, want %v/%d/%d", c.LogBatchMaxDelay, c.LogBatchMaxEntries,
					c.LogBatchMaxBytes, r.wantDelay, r.wantEntries, r.wantByteCount)
			}
			rendered := c.LogValue().String()
			for _, key := range []string{"log_batch_max_delay", "log_batch_max_entries", "log_batch_max_bytes"} {
				if !strings.Contains(rendered, key) {
					t.Errorf("LogValue %q omits %s", rendered, key)
				}
			}
		})
	}
}

// MVP-M3-A10 T15 — STREAM_MAX_ACTIVE is the per-agent concurrent-stream cap as configuration,
// not a constant: unset takes .env.example's documented 32, both interval ends are accepted,
// and anything outside them is an error carrying its own sentinel rather than a silent fall
// back to the default (spec MVP-M3-A10 AC5, D5).
func TestLoadStreamMaxActive(t *testing.T) {
	rows := []struct {
		name, raw string
		want      int
		wantErr   bool
	}{
		{name: "unset_takes_the_documented_default", want: DefaultStreamMaxActive},
		{name: "blank_takes_the_default", raw: "  ", want: DefaultStreamMaxActive},
		{name: "floor", raw: "1", want: 1},
		{name: "ceiling", raw: "512", want: 512},
		{name: "zero_rejected", raw: "0", wantErr: true},
		{name: "above_the_ceiling_rejected", raw: "513", wantErr: true},
		{name: "not_a_number_rejected", raw: "abc", wantErr: true},
		{name: "negative_rejected", raw: "-1", wantErr: true},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			env[EnvStreamMaxActive] = r.raw
			c, err := Load(func(k string) string { return env[k] })
			if r.wantErr {
				if !errors.Is(err, ErrInvalidStreamMaxActive) {
					t.Fatalf("error %v does not match ErrInvalidStreamMaxActive", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if c.StreamMaxActive != r.want {
				t.Errorf("StreamMaxActive = %d, want %d", c.StreamMaxActive, r.want)
			}
			if rendered := c.LogValue().String(); !strings.Contains(rendered, "stream_max_active=") {
				t.Errorf("LogValue %q omits stream_max_active", rendered)
			}
		})
	}
}

// MVP-M3-A11 T10 — the publish queue's byte bound is configuration, not a constant
// (MVP_SCOPE.md §5 Q16, §5.1): unset takes .env.example's documented 4MB, the size carries an
// explicit binary unit, both interval ends are accepted, and anything outside them is an
// error with its own sentinel rather than a silent fall back to the default. The floor is one
// maximal log batch, so the queue can never be configured too small to hold one (AC4, D6).
func TestLoadPublishQueueMaxBytes(t *testing.T) {
	rows := []struct {
		name, raw string
		want      int
		wantErr   bool
	}{
		{name: "unset_takes_env_example_default", want: 4 << 20},
		{name: "blank_takes_default", raw: "   ", want: 4 << 20},
		{name: "floor_is_one_maximal_batch", raw: "1MB", want: 1 << 20},
		{name: "ceiling", raw: "256MB", want: 256 << 20},
		{name: "case_insensitive_and_binary", raw: "8mb", want: 8 << 20},
		{name: "kilobyte_unit_accepted_in_range", raw: "4096KB", want: 4 << 20},
		{name: "below_floor_rejected", raw: "512KB", wantErr: true},
		{name: "above_ceiling_rejected", raw: "512MB", wantErr: true},
		{name: "bare_number_rejected", raw: "4194304", wantErr: true},
		{name: "decimal_rejected", raw: "4.5MB", wantErr: true},
		{name: "single_letter_unit_rejected", raw: "4M", wantErr: true},
		{name: "negative_rejected", raw: "-4MB", wantErr: true},
		{name: "junk_rejected", raw: "plenty", wantErr: true},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			env[EnvPublishQueueMaxBytes] = r.raw
			c, err := Load(func(k string) string { return env[k] })
			if r.wantErr {
				if !errors.Is(err, ErrInvalidPublishQueueMaxBytes) {
					t.Fatalf("Load(%q) error = %v, want ErrInvalidPublishQueueMaxBytes", r.raw, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load(%q): %v", r.raw, err)
			}
			if c.PublishQueueMaxBytes != r.want {
				t.Errorf("PublishQueueMaxBytes = %d, want %d", c.PublishQueueMaxBytes, r.want)
			}
			if !strings.Contains(c.LogValue().String(), "agent_publish_queue_max_bytes") {
				t.Errorf("LogValue %q omits agent_publish_queue_max_bytes", c.LogValue().String())
			}
		})
	}
}

// L1-M3-A02 T1 — the three WAN connection settings are configuration: unset or blank takes
// scope §5.1's default (literal here, so a drifted constant fails), both range ends are accepted,
// and an out-of-range or unitless value is refused with the key's own sentinel (AC1).
func TestLoadWANSettings(t *testing.T) {
	const connect, ping, pings = EnvNATSConnectTimeout, EnvNATSPingInterval, EnvNATSMaxPingsOut
	keys := map[string]struct {
		sentinel error
		logKey   string
		field    func(Config) any
	}{
		connect: {ErrInvalidNATSConnectTimeout, "nats_connect_timeout", func(c Config) any { return c.NATSConnectTimeout }},
		ping:    {ErrInvalidNATSPingInterval, "nats_ping_interval", func(c Config) any { return c.NATSPingInterval }},
		pings:   {ErrInvalidNATSMaxPingsOut, "nats_max_pings_out", func(c Config) any { return c.NATSMaxPingsOut }},
	}
	rows := []struct {
		key, raw string
		want     any // nil = rejected
	}{
		{connect, "", 10 * time.Second}, {connect, "  ", 10 * time.Second}, {connect, "2s", 2 * time.Second},
		{connect, "60s", 60 * time.Second}, {connect, "1m", 60 * time.Second},
		{ping, "", 20 * time.Second}, {ping, "5s", 5 * time.Second}, {ping, "120s", 120 * time.Second},
		{pings, "", 3}, {pings, "2", 2}, {pings, "10", 10},
		{connect, "1999ms", nil}, {connect, "61s", nil}, {connect, "10", nil}, {connect, "abc", nil}, {connect, "-5s", nil},
		{ping, "4s", nil}, {ping, "121s", nil}, {ping, "20", nil}, {ping, "0s", nil},
		{pings, "1", nil}, {pings, "11", nil}, {pings, "0", nil}, {pings, "3s", nil}, {pings, "2.5", nil},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.key+"="+r.raw, func(t *testing.T) {
			env := maps.Clone(base)
			env[r.key] = r.raw
			k := keys[r.key]
			c, err := Load(func(key string) string { return env[key] })
			if r.want == nil {
				if !errors.Is(err, k.sentinel) {
					t.Fatalf("Load(%s=%q) error = %v, want %v", r.key, r.raw, err, k.sentinel)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load(%s=%q): %v", r.key, r.raw, err)
			}
			if got := k.field(c); got != r.want {
				t.Errorf("%s=%q loaded as %v, want %v", r.key, r.raw, got, r.want)
			}
			if want := fmt.Sprintf("%s=%v", k.logKey, r.want); !strings.Contains(c.LogValue().String(), want) {
				t.Errorf("LogValue %q lacks %s", c.LogValue().String(), want)
			}
		})
	}
	t.Run("all_three_invalid_reports_each", func(t *testing.T) {
		env := maps.Clone(base)
		env[connect], env[ping], env[pings] = "1s", "121s", "11"
		_, err := Load(func(key string) string { return env[key] })
		for key, k := range keys {
			if !errors.Is(err, k.sentinel) {
				t.Errorf("error %v lacks %s's sentinel", err, key)
			}
		}
	})
}

// T14 (MVP-M3-A12) — STATS_SAMPLE_INTERVAL is read, defaults to the .env.example value, and
// is refused outside ARCHITECTURE.md §5.3's documented 500 ms-2 s operator range. The seam
// internal/docker validates is deliberately wider, so a test can pace a stream in
// milliseconds without loosening this bound (AC8, D13).
func TestLoadStatsSampleInterval(t *testing.T) {
	rows := []struct {
		name, raw string
		want      time.Duration
		wantErr   bool
	}{
		{name: "unset_takes_env_example_default", want: time.Second},
		{name: "outside_the_operator_range_rejected", raw: "10s", wantErr: true},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			env[EnvStatsSampleInterval] = r.raw
			c, err := Load(func(k string) string { return env[k] })
			if r.wantErr {
				if !errors.Is(err, ErrInvalidStatsSampleInterval) {
					t.Fatalf("Load(%q) error = %v, want ErrInvalidStatsSampleInterval", r.raw, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load(%q): %v", r.raw, err)
			}
			if c.StatsSampleInterval != r.want {
				t.Errorf("StatsSampleInterval = %v, want %v", c.StatsSampleInterval, r.want)
			}
			if !strings.Contains(c.LogValue().String(), "stats_sample_interval") {
				t.Errorf("LogValue %q omits stats_sample_interval", c.LogValue().String())
			}
		})
	}
}

// T20-T23 (L1-M5-A04) — STATS_WINDOW_MAX_CONTAINERS: unset is the scope default, 0 (the off
// switch) and 512 are the inclusive bounds, one past the ceiling is refused (AC7, spec §6.6).
func TestLoadStatsWindowMaxContainers(t *testing.T) {
	rows := []struct {
		name, raw string
		want      int
		wantErr   bool
	}{
		{name: "unset_takes_env_example_default", want: 32},
		{name: "zero_turns_the_sampler_off", raw: "0", want: 0},
		{name: "ceiling_accepted", raw: "512", want: 512},
		{name: "past_the_ceiling_rejected", raw: "513", wantErr: true},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			env[EnvStatsWindowMaxContainers] = r.raw
			c, err := Load(func(k string) string { return env[k] })
			if r.wantErr {
				if !errors.Is(err, ErrInvalidStatsWindowMaxContainers) {
					t.Fatalf("Load(%q) error = %v, want ErrInvalidStatsWindowMaxContainers", r.raw, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load(%q): %v", r.raw, err)
			}
			if c.StatsWindowMaxContainers != r.want {
				t.Errorf("StatsWindowMaxContainers = %d, want %d", c.StatsWindowMaxContainers, r.want)
			}
			if want := fmt.Sprintf("stats_window_max_containers=%d", r.want); !strings.Contains(c.LogValue().String(), want) {
				t.Errorf("LogValue %q lacks %s", c.LogValue().String(), want)
			}
		})
	}
}

// L1-M8-A07 T19 — the archive collector's four keys: unset takes §6.1's defaults (literal here, so
// a drifted constant fails), the range ends load, and every refusal carries the key's sentinel.
// 4MiB/s is the scope's spelling and is refused: the rate is a binary byte size per second (AC7;
// spec D5, D6).
func TestLoadLogArchiveKeys(t *testing.T) {
	const maxC, conc, rate, age = EnvLogArchiveMaxContainers, EnvLogArchiveBackfillConcurrency,
		EnvLogArchiveBackfillRate, EnvLogArchiveBackfillMaxAge
	keys := map[string]struct {
		sentinel error
		logKey   string
		field    func(Config) any
	}{
		maxC: {ErrInvalidLogArchiveMaxContainers, "log_archive_max_containers", func(c Config) any { return c.LogArchiveMaxContainers }},
		conc: {ErrInvalidLogArchiveBackfillConcurrency, "log_archive_backfill_concurrency", func(c Config) any { return c.LogArchiveBackfillConcurrency }},
		rate: {ErrInvalidLogArchiveBackfillRate, "log_archive_backfill_rate", func(c Config) any { return c.LogArchiveBackfillRate }},
		age:  {ErrInvalidLogArchiveBackfillMaxAge, "log_archive_backfill_max_age", func(c Config) any { return c.LogArchiveBackfillMaxAge }},
	}
	rows := []struct {
		key, raw string
		want     any // nil = rejected
	}{
		{maxC, "", 64}, {conc, "", 2}, {rate, "", 4 << 20}, {age, "", time.Duration(0)},
		{maxC, "0", 0}, {maxC, "512", 512}, {conc, "1", 1}, {conc, "16", 16},
		{rate, "256KB", 256 << 10}, {rate, "64MB", 64 << 20},
		{age, "0", time.Duration(0)}, {age, "1h", time.Hour}, {age, "876000h", 876000 * time.Hour},
		{maxC, "513", nil}, {maxC, "-1", nil}, {maxC, "x", nil}, {conc, "0", nil}, {conc, "17", nil},
		{rate, "255KB", nil}, {rate, "65MB", nil}, {rate, "4MiB/s", nil}, {rate, "4MB/s", nil},
		{age, "59m", nil}, {age, "876001h", nil}, {age, "100y", nil},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.key+"="+r.raw, func(t *testing.T) {
			env := maps.Clone(base)
			env[r.key] = r.raw
			k := keys[r.key]
			c, err := Load(func(key string) string { return env[key] })
			if r.want == nil {
				if !errors.Is(err, k.sentinel) {
					t.Fatalf("Load(%s=%q) error = %v, want %v", r.key, r.raw, err, k.sentinel)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load(%s=%q): %v", r.key, r.raw, err)
			}
			if got := k.field(c); got != r.want {
				t.Errorf("%s=%q loaded as %v, want %v", r.key, r.raw, got, r.want)
			}
			if want := fmt.Sprintf("%s=%v", k.logKey, r.want); !strings.Contains(c.LogValue().String(), want) {
				t.Errorf("LogValue %q lacks %s", c.LogValue().String(), want)
			}
		})
	}
}

// L2-M1-A01 T5 — the metrics publisher's three keys (spec §6.5; D5, D6, D9): unset takes the
// literal scope defaults; every bad value is refused with its key's sentinel, never clamped — the
// default resolution included, against a sampling interval it does not divide — and every key is
// validated even when the publisher is off (AC7).
func TestLoadMetricsKeys(t *testing.T) {
	const res, flush, buf, si = EnvMetricsResolution, EnvMetricsFlushInterval, EnvMetricsBufferBytes, EnvStatsSampleInterval
	type want struct {
		r, f time.Duration
		b    int
	}
	def := &want{time.Second, 10 * time.Second, 4 << 20}
	rows := []struct {
		name string
		env  map[string]string
		ok   *want // nil = rejected with err
		err  error
		msg  string // a rejection's text contains it
	}{
		{name: "defaults", ok: def},
		{name: "res_0_off", env: map[string]string{res: "0"}, ok: &want{0, 10 * time.Second, 4 << 20}},
		{name: "res_0s_off", env: map[string]string{res: "0s"}, ok: &want{0, 10 * time.Second, 4 << 20}},
		{name: "res_2s_at_1s", env: map[string]string{res: "2s"}, ok: &want{2 * time.Second, 10 * time.Second, 4 << 20}},
		{name: "res_1s_at_500ms", env: map[string]string{res: "1s", si: "500ms"}, ok: def},
		{name: "res_3s_at_1500ms", env: map[string]string{res: "3s", si: "1500ms"}, ok: &want{3 * time.Second, 10 * time.Second, 4 << 20}},
		{name: "flush_1s", env: map[string]string{flush: "1s"}, ok: &want{time.Second, time.Second, 4 << 20}},
		{name: "flush_60s", env: map[string]string{flush: "60s"}, ok: &want{time.Second, time.Minute, 4 << 20}},
		{name: "flush_equals_res", env: map[string]string{res: "10s", flush: "10s"}, ok: &want{10 * time.Second, 10 * time.Second, 4 << 20}},
		{name: "buffer_1MB", env: map[string]string{buf: "1MB"}, ok: &want{time.Second, 10 * time.Second, 1 << 20}},
		{name: "buffer_256MB", env: map[string]string{buf: "256MB"}, ok: &want{time.Second, 10 * time.Second, 256 << 20}},

		{name: "res_500ms_under_the_wire_floor", env: map[string]string{res: "500ms", si: "500ms"}, err: ErrInvalidMetricsResolution},
		{name: "res_1500ms_not_a_multiple", env: map[string]string{res: "1500ms"}, err: ErrInvalidMetricsResolution},
		{name: "res_61s", env: map[string]string{res: "61s"}, err: ErrInvalidMetricsResolution},
		{name: "res_negative", env: map[string]string{res: "-1s"}, err: ErrInvalidMetricsResolution},
		{name: "res_no_unit", env: map[string]string{res: "1"}, err: ErrInvalidMetricsResolution},
		{name: "res_sub_millisecond", env: map[string]string{res: "1.0005s"}, err: ErrInvalidMetricsResolution},
		{name: "res_default_at_2s_sampling", env: map[string]string{si: "2s"}, err: ErrInvalidMetricsResolution, msg: `"1s (the default)"`},
		{name: "flush_500ms", env: map[string]string{flush: "500ms"}, err: ErrInvalidMetricsFlushInterval},
		{name: "flush_61s", env: map[string]string{flush: "61s"}, err: ErrInvalidMetricsFlushInterval},
		{name: "flush_under_res", env: map[string]string{res: "10s", flush: "5s"}, err: ErrInvalidMetricsFlushInterval},
		{name: "buffer_512KB", env: map[string]string{buf: "512KB"}, err: ErrInvalidMetricsBufferBytes},
		{name: "buffer_300MB", env: map[string]string{buf: "300MB"}, err: ErrInvalidMetricsBufferBytes},
		{name: "buffer_MiB_spelling", env: map[string]string{buf: "4MiB"}, err: ErrInvalidMetricsBufferBytes},
		{name: "off_still_validates_flush", env: map[string]string{res: "0", flush: "61s"}, err: ErrInvalidMetricsFlushInterval},
		{name: "off_still_validates_buffer", env: map[string]string{res: "0", buf: "4MiB"}, err: ErrInvalidMetricsBufferBytes},
	}
	base := validEnv(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := maps.Clone(base)
			maps.Copy(env, r.env)
			c, err := Load(func(k string) string { return env[k] })
			if r.ok == nil {
				if !errors.Is(err, r.err) || !strings.Contains(fmt.Sprint(err), r.msg) {
					t.Fatalf("Load(%v) error = %v, want %v containing %s", r.env, err, r.err, r.msg)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load(%v): %v", r.env, err)
			}
			if got := (want{c.MetricsResolution, c.MetricsFlushInterval, c.MetricsBufferBytes}); got != *r.ok {
				t.Errorf("loaded %+v, want %+v", got, *r.ok)
			}
			if w := "metrics_resolution=" + r.ok.r.String(); !strings.Contains(c.LogValue().String(), w) {
				t.Errorf("LogValue %q lacks %s", c.LogValue().String(), w)
			}
		})
	}

	// An invalid STATS_SAMPLE_INTERVAL is reported once, by its own key: the multiple check on an
	// unset resolution is skipped (spec §6.5).
	env := maps.Clone(base)
	env[si] = "3s"
	if _, err := Load(func(k string) string { return env[k] }); !errors.Is(err, ErrInvalidStatsSampleInterval) ||
		errors.Is(err, ErrInvalidMetricsResolution) {
		t.Errorf("Load(%s=3s) error = %v, want only ErrInvalidStatsSampleInterval", si, err)
	}
}
