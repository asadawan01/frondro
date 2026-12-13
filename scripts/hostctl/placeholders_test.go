package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The four placeholder keys in the refusal's order (spec L2-M4-I04 D7), spelled out, not taken from the consts.
var placeholderKeys = []string{"SESSION_SIGNING_KEY", "CENTRIFUGO_API_KEY", "CENTRIFUGO_TOKEN_SECRET", "CENTRIFUGO_PROXY_SECRET"}

var replacedSecret = strings.Repeat("x", 32)

// initOnEnv runs init in a fresh setup on an env file holding text, after setenv is applied to the process env.
// refused: exit 2, empty stdout, one `hostctl init: ` error with the replacement advice, no fixture value and no
// state directory, naming each of named exactly once and none of the other keys. Otherwise: init ran to the end.
func initOnEnv(t *testing.T, text string, setenv map[string]string, refused bool, named ...string) string {
	t.Helper()
	root := setup(t)
	for k, v := range setenv {
		t.Setenv(k, v)
	}
	envFile := filepath.Join(root, "stack.env")
	if err := os.WriteFile(envFile, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errOut := runTool(t, append(initArgs(permsFile()), "-env-file="+envFile)...)
	if !refused {
		if code != 0 || !strings.Contains(out, "hostctl init: logstore disk limit ") {
			t.Fatalf("env %q: exit %d, stdout %q, stderr %q; want init accepted", text, code, out, errOut)
		}
		for _, key := range placeholderKeys {
			if strings.Contains(errOut, key) {
				t.Errorf("env %q: accepted init named %s on stderr %q", text, key, errOut)
			}
		}
		return errOut
	}
	if code != 2 || out != "" || !strings.HasPrefix(errOut, "hostctl init: ") || strings.Count(errOut, "hostctl init: ") != 1 {
		t.Fatalf("env %q: exit %d, stdout %q, stderr %q; want exit 2, empty stdout, one hostctl init: error", text, code, out, errOut)
	}
	for _, want := range []string{"at least 32 bytes", "openssl rand -hex 32"} {
		if !strings.Contains(errOut, want) {
			t.Errorf("refusal %q lacks %q", errOut, want)
		}
	}
	if strings.Contains(errOut, "fixture") {
		t.Errorf("refusal %q printed a secret value", errOut)
	}
	for _, key := range placeholderKeys {
		want := 0
		for _, n := range named {
			if n == key {
				want = 1
			}
		}
		if got := strings.Count(errOut, key); got != want {
			t.Errorf("refusal %q names %s %d times; want %d", errOut, key, got, want)
		}
	}
	if _, err := os.Stat(filepath.Join(root, ".hostctl")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a refused init created the state directory (err %v)", err)
	}
	return errOut
}

// secretsEnv is an env file: PUBLISH_ADDR (omitted when addr is "-"), then key=value for the four keys.
func secretsEnv(addr string, values ...string) string {
	var b strings.Builder
	if addr != "-" {
		b.WriteString("PUBLISH_ADDR=" + addr + "\n")
	}
	for i, key := range placeholderKeys {
		b.WriteString(key + "=" + values[i] + "\n")
	}
	return b.String()
}

var allPlaceholders = []string{"dev-only-fixture-1", "dev-only-fixture-2", "dev-only-fixture-3", "dev-only-fixture-4"}

// T1-T6 (spec L2-M4-I04 AC1-AC3): init refuses a dev-only- value in any of the four keys while PUBLISH_ADDR is
// off loopback, before anything is written, and resolves the values as compose does.
func TestInitPlaceholderSecretsOffLoopback(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T)
	}{
		{"T1_one_placeholder_per_key_refused", func(t *testing.T) {
			for i, addr := range []string{"192.0.2.10", "0.0.0.0", "::", "dashboard.example"} {
				values := []string{replacedSecret, replacedSecret, replacedSecret, replacedSecret}
				values[i] = allPlaceholders[i]
				initOnEnv(t, secretsEnv(addr, values...), nil, true, placeholderKeys[i])
			}
		}},
		{"T2_every_key_named_with_store_errors", func(t *testing.T) {
			errOut := initOnEnv(t, secretsEnv("192.0.2.10", allPlaceholders...)+"LOGSTORE_MAX_DISK=5GiB\n", nil, true, placeholderKeys...)
			for i := 1; i < len(placeholderKeys); i++ {
				if strings.Index(errOut, placeholderKeys[i-1]) > strings.Index(errOut, placeholderKeys[i]) {
					t.Errorf("refusal %q names %s after %s; want the fixed order", errOut, placeholderKeys[i-1], placeholderKeys[i])
				}
			}
			if !strings.Contains(errOut, `LOGSTORE_MAX_DISK "5GiB"`) {
				t.Errorf("refusal %q dropped the log store error; one run names every bad key", errOut)
			}
		}},
		{"T3_loopback_accepts_placeholders", func(t *testing.T) {
			for _, addr := range []string{"-", "", "127.0.0.1", "127.8.9.10", "::1", "[::1]", "LOCALHOST"} {
				initOnEnv(t, secretsEnv(addr, allPlaceholders...), nil, false)
			}
		}},
		{"T4_off_loopback_all_replaced_accepted", func(t *testing.T) {
			initOnEnv(t, secretsEnv("192.0.2.10", replacedSecret, replacedSecret, replacedSecret, replacedSecret), nil, false)
		}},
		{"T5_process_env_over_file", func(t *testing.T) {
			replacedAll := map[string]string{}
			for _, key := range placeholderKeys {
				replacedAll[key] = replacedSecret
			}
			initOnEnv(t, secretsEnv("192.0.2.10", allPlaceholders...), replacedAll, false)
			initOnEnv(t, secretsEnv("127.0.0.1", replacedSecret, replacedSecret, replacedSecret, replacedSecret),
				map[string]string{"PUBLISH_ADDR": "192.0.2.10", placeholderKeys[3]: "dev-only-fixture-p"}, true, "CENTRIFUGO_PROXY_SECRET")
		}},
		{"T6_env_file_read_like_compose", func(t *testing.T) {
			text := "PUBLISH_ADDR=192.0.2.10\n" +
				"export SESSION_SIGNING_KEY=dev-only-fixture-a\n" +
				"CENTRIFUGO_API_KEY='dev-only-fixture #b'\n" +
				`CENTRIFUGO_TOKEN_SECRET="` + replacedSecret + `" # replaced` + "\n" +
				"CENTRIFUGO_PROXY_SECRET=" + replacedSecret + "\n"
			initOnEnv(t, text, nil, true, "SESSION_SIGNING_KEY", "CENTRIFUGO_API_KEY")
		}},
	} {
		t.Run(tc.name, tc.run)
	}
}
