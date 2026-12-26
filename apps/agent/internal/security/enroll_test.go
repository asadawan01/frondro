package security

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// secretText finds a token, a seed or a JWT in what the command prints. No test prints what it found.
var secretText = regexp.MustCompile(`obs_enroll_[A-Za-z0-9_-]|SU[A-Z2-7]{40}|eyJ`)

func newToken() string {
	raw := make([]byte, tokenBytes)
	_, _ = rand.Read(raw)
	return tokenPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

// stub plays central's enrollment listener, written from spec L2-M5-B12 §6.3. It counts the TLS
// handshakes that begin and the requests that arrive.
type stub struct {
	*httptest.Server
	t       *testing.T
	token   string
	account nkeys.KeyPair

	mu         sync.Mutex
	handshakes int
	keys       []string // the public key of each request
}

// newStub answers request n (from 1) with answer.
func newStub(t *testing.T, answer func(s *stub, n int, publicKey string, w http.ResponseWriter)) *stub {
	t.Helper()
	account, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	s := &stub{t: t, token: newToken(), account: account}
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 2 || body["token"] != s.token ||
			!nkeys.IsValidPublicUserKey(body["publicKey"]) {
			t.Error("the request is not exactly the token and a user's public key")
		}
		if r.Method != http.MethodPost || r.URL.String() != "/api/v1/agents/enroll" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("the request is %s %s as %s", r.Method, r.URL, r.Header.Get("Content-Type"))
		}
		s.mu.Lock()
		s.keys = append(s.keys, body["publicKey"])
		n := len(s.keys)
		s.mu.Unlock()
		answer(s, n, body["publicKey"], w)
	}))
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS12, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.handshakes++
		return nil, nil
	}}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s
}

func (s *stub) seen() (handshakes int, keys []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handshakes, slices.Clone(s.keys)
}

func (s *stub) goodPin() string {
	sum := sha256.Sum256(s.Certificate().RawSubjectPublicKeyInfo)
	return pinPrefix + base64.StdEncoding.EncodeToString(sum[:])
}

// ca is a certificate that the agent's own check accepts.
func (s *stub) ca() string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}))
}

// identity writes a 200 for hostID, signed for publicKey.
func (s *stub) identity(w http.ResponseWriter, hostID, kind, publicKey, natsURL string) {
	claims := jwt.NewUserClaims(publicKey)
	claims.Name = "agent-" + hostID
	userJWT, err := claims.Encode(s.account)
	if err != nil {
		s.t.Errorf("signing the identity: %v", err)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"version": 1, "hostId": hostID, "kind": kind, "jwt": userJWT, "caCrt": s.ca(),
		"settings": map[string]string{"natsUrl": natsURL, "natsTlsServerName": "192.0.2.10", "agentHeartbeatInterval": "10s", "logLevel": "info"}})
}

func refuse(w http.ResponseWriter, status int, code string, tokenUnused bool, retryAfter string) {
	if retryAfter != "" {
		w.Header().Set("Retry-After", retryAfter)
	}
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"version":1,"error":%q,"tokenUnused":%t}`, code, tokenUnused)
}

const (
	oldNATSURL = "tls://192.0.2.10:4222"
	oldEnv     = "# written by hand\r\nHOST_ID=host_03\r\nexport NATS_URL=\"" + oldNATSURL + "\" # the old address\r\nDOCKER_SOCKET_GID=999\r\nSTATS_WINDOW_MAX_CONTAINERS=8\r\n"
)

// hostDirectory is the directory of an existing host, host_03.
func hostDirectory(t *testing.T, env string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range map[string]string{"agent.env": env, "ca.crt": "the old CA\n", "agent-host_03.creds": "the old identity\n", "docker-compose.yml": "name: obs-agent\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// snapshot is every name in dir, dot files included, with its content and, where the system keeps one, its mode.
func snapshot(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // G304: made by this test
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = string(data)
		if runtime.GOOS != "windows" {
			out[e.Name()] += info.Mode().String()
		}
	}
	return out
}

// attempt runs the command in dir. It returns the exit code, the output and the waits that were asked for.
func attempt(t *testing.T, args []string, stdin string, rename func(from, to string) error) (code int, out string, waits []time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	code = enroll(ctx, args, strings.NewReader(stdin), &stderr, steps{rename: rename, wait: func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}})
	out = stderr.String()
	if secretText.MatchString(out) {
		t.Fatal("the output holds a token, a seed or a JWT") // never printed
	}
	for line := range strings.Lines(out) {
		if !strings.HasPrefix(line, "agent enroll: ") {
			t.Errorf("the line %q does not begin with the command's name", line)
		}
	}
	return code, out, waits
}

// TestFailedRunChangesNothing (T3): whatever fails, an existing host's directory stays as it was, and the
// command says correctly what became of the token (AC1, AC2, AC3).
func TestFailedRunChangesNothing(t *testing.T) {
	never := func(*stub, int, string, http.ResponseWriter) {}
	otherKey := sha256.Sum256([]byte("another key"))
	for _, r := range []struct {
		name       string
		env        string
		pin        string
		answer     func(s *stub, n int, publicKey string, w http.ResponseWriter)
		renameFail bool
		handshakes bool
		requests   int
		token      string // the sentence about the token; empty: none
		says       []string
	}{
		{name: "wrong_pin", pin: pinPrefix + base64.StdEncoding.EncodeToString(otherKey[:]), answer: never, handshakes: true, token: tokenKept,
			says: []string{"does not match -pin", "Nothing was sent"}},
		{name: "token_refused", handshakes: true, requests: 1, token: tokenUsed, says: []string{"Central refused the token"},
			answer: func(_ *stub, _ int, _ string, w http.ResponseWriter) { refuse(w, 403, "token_refused", false, "") }},
		{name: "connection_cut", handshakes: true, requests: 1, token: tokenUsed, says: []string{"the connection broke"},
			answer: func(*stub, int, string, http.ResponseWriter) { panic(http.ErrAbortHandler) }},
		{name: "hostile_setting", handshakes: true, requests: 1, token: tokenUsed, says: []string{"cannot be used", "NATS_URL"},
			answer: func(s *stub, _ int, key string, w http.ResponseWriter) {
				s.identity(w, "host_03", "rotate", key, oldNATSURL+"\nX=1")
			}},
		{name: "another_host", handshakes: true, requests: 1, token: tokenUsed, says: []string{"host_03", "host_08"},
			answer: func(s *stub, _ int, key string, w http.ResponseWriter) {
				s.identity(w, "host_08", "enroll", key, oldNATSURL)
			}},
		{name: "busy_every_time", handshakes: true, requests: 5, token: tokenKept, says: []string{"Central is still busy"},
			answer: func(_ *stub, _ int, _ string, w http.ResponseWriter) { refuse(w, 503, "busy", true, "5") }},
		{name: "rename_fails", renameFail: true, handshakes: true, requests: 1, token: tokenUsed, says: []string{"Could not write the files", "planned"},
			answer: func(s *stub, _ int, key string, w http.ResponseWriter) {
				s.identity(w, "host_03", "rotate", key, oldNATSURL)
			}},
		{name: "agent_env_without_host_id", env: strings.Replace(oldEnv, "HOST_ID", "#HOST_ID", 1), answer: never, says: []string{"agent.env has no usable HOST_ID"}},
	} {
		t.Run(r.name, func(t *testing.T) {
			s := newStub(t, r.answer)
			if r.env == "" {
				r.env = oldEnv
			}
			if r.pin == "" {
				r.pin = s.goodPin()
			}
			dir := hostDirectory(t, r.env)
			before := snapshot(t, dir)
			caWasReplaced := false
			rename := func(from, to string) error {
				if r.renameFail && filepath.Base(to) == "agent-host_03.creds" {
					ca, _ := os.ReadFile(filepath.Join(dir, "ca.crt")) //nolint:gosec // G304: made by this test
					caWasReplaced = string(ca) == s.ca()
					return errors.New("planned")
				}
				return os.Rename(from, to)
			}
			code, out, waits := attempt(t, []string{"-url", s.URL, "-pin", r.pin, "-dir", dir}, s.token, rename)

			if code != exitFailed {
				t.Errorf("exit %d; want %d", code, exitFailed)
			}
			if !maps.Equal(before, snapshot(t, dir)) {
				t.Errorf("the directory changed; it now holds %v", slices.Sorted(maps.Keys(snapshot(t, dir))))
			}
			for _, sentence := range []string{tokenKept, tokenUsed} {
				if strings.Contains(out, sentence) != (sentence == r.token) {
					t.Errorf("about the token, want %q", r.token)
				}
			}
			for _, text := range append(r.says, unchanged) {
				if !strings.Contains(out, text) {
					t.Errorf("the output does not say %q", text)
				}
			}
			handshakes, keys := s.seen()
			slices.Sort(keys)
			if (handshakes > 0) != r.handshakes || len(keys) != r.requests || len(slices.Compact(keys)) != r.requests {
				t.Errorf("%d handshakes and %d requests; want %d requests, each with a key of its own", handshakes, len(keys), r.requests)
			}
			if want := slices.Repeat([]time.Duration{5 * time.Second}, max(r.requests-1, 0)); !slices.Equal(waits, want) {
				t.Errorf("waited %v; want %v", waits, want)
			}
			if caWasReplaced != r.renameFail {
				t.Error("the rename did not fail behind a replaced ca.crt, so nothing was undone")
			}
			if t.Failed() {
				t.Logf("the output:\n%s", out)
			}
		})
	}
}

// TestRotationKeepsAgentEnv (T4): in an existing host's directory, after one busy answer, the identity and an
// old ca.crt are replaced and agent.env stays byte for byte (AC2, AC3).
func TestRotationKeepsAgentEnv(t *testing.T) {
	s := newStub(t, func(s *stub, n int, key string, w http.ResponseWriter) {
		if n == 1 {
			refuse(w, 503, "busy", true, "5")
			return
		}
		s.identity(w, "host_03", "rotate", key, "tls://198.51.100.7:4222")
	})
	dir := hostDirectory(t, oldEnv)
	before := snapshot(t, dir)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(s.token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, waits := attempt(t, []string{"-url", s.URL, "-pin", s.goodPin(), "-dir", dir, "-token-file", tokenFile}, "", os.Rename)
	if code != exitDone {
		t.Fatalf("exit %d; want 0\n%s", code, out)
	}
	_, keys := s.seen()
	if len(keys) != 2 || keys[0] == keys[1] || !slices.Equal(waits, []time.Duration{5 * time.Second}) {
		t.Fatalf("%d requests after the waits %v; want two, each with its own key, 5 s apart", len(keys), waits)
	}

	after := snapshot(t, dir)
	if !slices.Equal(slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before))) {
		t.Errorf("the directory holds %v; want the same names as before", slices.Sorted(maps.Keys(after)))
	}
	if after["agent.env"] != before["agent.env"] || !strings.HasPrefix(after["ca.crt"], s.ca()) {
		t.Error("agent.env changed, or ca.crt is not central's")
	}
	creds := []byte(after["agent-host_03.creds"])
	kp, err := jwt.ParseDecoratedUserNKey(creds)
	if err != nil {
		t.Fatal("the new .creds holds no seed")
	}
	userJWT, err := jwt.ParseDecoratedJWT(creds)
	if err != nil {
		t.Fatal("the new .creds holds no JWT")
	}
	claims, err := jwt.DecodeUserClaims(userJWT)
	if public, _ := kp.PublicKey(); err != nil || public != keys[1] || claims.Subject != keys[1] {
		t.Error("the new .creds is not the identity of the second key")
	}
	for _, text := range []string{"host host_03 has a new identity", "Finish", "agent.env was kept", "NATS_URL=tls://198.51.100.7:4222"} {
		if !strings.Contains(out, text) {
			t.Errorf("the output does not say %q\n%s", text, out)
		}
	}
	if strings.Contains(out, oldNATSURL) || strings.Contains(out, "NATS_TLS_SERVER_NAME") {
		t.Errorf("the output repeats the file's own address, or names a key that the file does not have\n%s", out)
	}
}

// TestInputsAreCheckedFirst (T5): a token on the command line is refused and not repeated, and an empty standard
// input explains itself; neither opens a connection (AC4).
func TestInputsAreCheckedFirst(t *testing.T) {
	s := newStub(t, func(*stub, int, string, http.ResponseWriter) {})
	for _, r := range []struct {
		name, argument, stdin, says string
	}{
		{"token_as_argument", s.token, s.token, "ask for a new one"},
		{"empty_standard_input", "", "", "docker run needs -i"},
	} {
		t.Run(r.name, func(t *testing.T) {
			dir := hostDirectory(t, oldEnv)
			before := snapshot(t, dir)
			args := []string{"-url", s.URL, "-pin", s.goodPin(), "-dir", dir}
			if r.argument != "" {
				args = append(args, r.argument)
			}
			code, out, _ := attempt(t, args, r.stdin, os.Rename)
			if handshakes, _ := s.seen(); code != exitUsage || handshakes != 0 || !maps.Equal(before, snapshot(t, dir)) || !strings.Contains(out, r.says) {
				t.Errorf("exit %d after %d connections; want 2, none, an unchanged directory and %q\n%s", code, handshakes, r.says, out)
			}
		})
	}
}
