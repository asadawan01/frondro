//go:build integration

// Package metricstoretest pins the metric stores' image for tests (spec L2-M1-I01 D2; D-176): the
// open-source single-node VictoriaMetrics that compose's metricstore and metricstore_rollup run.
// Move the digest here and in deploy/docker-compose/docker-compose.yml together, and re-run
// scripts/spikes/victoriametrics-fit. The compose contract test reads the const Image line as text,
// so it stays on one line. L2-M1-B01 extends the package with its pinned-image runner.
//
// Start runs both tiers with compose's flags (spec L2-M1-B01 D20): --pull never, each port on
// loopback only, one password and one delete/merge key made at run time, no volume and no socket.
// A missing Docker or image is reported as "blocked", which a test skips on and never counts as a
// pass. It imports nothing from metricstore, and it does not run the Docker CLI itself: each caller
// passes a Docker runner from its own _test.go file, the only place docker-sdk-only (Rule C) lets
// the CLI be driven.
package metricstoretest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// Image is the store the tests run, the one I01's compose services pin.
const Image = "victoriametrics/victoria-metrics:v1.156.0@sha256:da8a90ac0912f16589be2b96a6441a2fca4bca415c83783d972d92e3b5b66970"

// User is both stores' Basic Auth user.
const User = "metricstore"

// Docker runs one CLI command with its arguments and returns its stdout; an error means it could
// not run or exited non-zero.
type Docker func(timeout time.Duration, args ...string) (string, error)

// Tiers is the raw and the rollup store, sharing one password and one delete/merge key, as
// production does (docker-compose.yml).
type Tiers struct {
	Raw, Rollup                  *Store
	Pass, PassFile, Key, KeyFile string
	dir                          string
	docker                       Docker
}

// Store is one running VictoriaMetrics container on a loopback port.
type Store struct {
	Name, URL string
	pass      string
	docker    Docker
}

// Start runs both tiers. blocked is non-empty when Docker or the image is missing; err is a real
// failure, after which nothing is left running. The caller removes the tiers with Remove.
func Start(docker Docker, label string) (t *Tiers, blocked string, err error) {
	if _, err := docker(30*time.Second, "version", "--format", "{{.Server.Version}}"); err != nil {
		return nil, "no Docker CLI or daemon", nil
	}
	if _, err := docker(30*time.Second, "image", "inspect", Image); err != nil {
		return nil, "the pinned image is not local: " + Image, nil
	}
	dir, err := os.MkdirTemp("", label+"-")
	if err != nil {
		return nil, "", err
	}
	t = &Tiers{Pass: RandomHex(16), Key: RandomHex(16), dir: dir, docker: docker}
	t.PassFile, t.KeyFile = filepath.Join(dir, "password"), filepath.Join(dir, "delete_key")
	for path, secret := range map[string]string{t.PassFile: t.Pass, t.KeyFile: t.Key} {
		if err := os.WriteFile(path, []byte(secret+"\n"), 0o600); err != nil {
			t.Remove()
			return nil, "", err
		}
	}
	if t.Raw, err = t.run(label, "raw", "-retentionPeriod=30d", "-dedup.minScrapeInterval=500ms"); err == nil {
		t.Rollup, err = t.run(label, "rollup", "-retentionPeriod=100y", "-dedup.minScrapeInterval=1m")
	}
	if err != nil {
		t.Remove()
		return nil, "", err
	}
	return t, "", nil
}

// run starts one tier with compose's base flags plus extra and waits for its /health.
func (t *Tiers) run(label, tier string, extra ...string) (*Store, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	s := &Store{Name: label + "-" + tier + "-" + RandomHex(2), URL: "http://127.0.0.1:" + strconv.Itoa(port), pass: t.Pass, docker: t.docker}
	args := append([]string{"run", "-d", "--pull", "never", "--label", label + "=1", "--name", s.Name,
		"-p", "127.0.0.1:" + strconv.Itoa(port) + ":8428", Image,
		"-storageDataPath=/vmdata", "-httpListenAddr=:8428", "-httpAuth.username=" + User, "-httpAuth.password=" + t.Pass,
		"-deleteAuthKey=" + t.Key, "-forceMergeAuthKey=" + t.Key, "-search.maxQueryDuration=10s",
		"-search.maxConcurrentRequests=16", "-inmemoryDataFlushInterval=5s"}, extra...)
	if _, err := t.docker(2*time.Minute, args...); err != nil {
		_, _ = t.docker(time.Minute, "rm", "-f", s.Name)
		return nil, err
	}
	if err := s.waitHealthy(); err != nil {
		_, _ = t.docker(time.Minute, "rm", "-f", s.Name)
		return nil, err
	}
	return s, nil
}

// Env is a lookup for metricstore.FromEnv with both URLs, the user and the given password file
// ("" = the right one).
func (t *Tiers) Env(passFile string) func(string) (string, bool) {
	if passFile == "" {
		passFile = t.PassFile
	}
	m := map[string]string{"METRICSTORE_RAW_URL": t.Raw.URL, "METRICSTORE_ROLLUP_URL": t.Rollup.URL,
		"METRICSTORE_USERNAME": User, "METRICSTORE_PASSWORD_FILE": passFile}
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

// Remove deletes both containers and the secrets' directory.
func (t *Tiers) Remove() {
	for _, s := range []*Store{t.Raw, t.Rollup} {
		if s != nil {
			_, _ = t.docker(time.Minute, "rm", "-f", s.Name)
		}
	}
	_ = os.RemoveAll(t.dir)
}

// ForceFlush makes buffered rows searchable: visibility only, never durability.
func (s *Store) ForceFlush(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+"/internal/force_flush", nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(User, s.pass)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s force_flush: status %d", s.Name, resp.StatusCode)
	}
	return nil
}

// Stop is `docker stop`: a clean shutdown that flushes, keeping the data in the container layer
// (spec L2-M1-B02 D28). The published loopback port survives a Start.
func (s *Store) Stop(ctx context.Context) error { return s.lifecycle(ctx, "stop", "-t", "10") }

// Kill is `docker kill`: the unflushed in-memory part is lost (R1's subject, spec L2-M1-B02 D28).
func (s *Store) Kill(ctx context.Context) error { return s.lifecycle(ctx, "kill") }

// Start is `docker start` after Stop or Kill, then the same /health wait as the first run.
func (s *Store) Start(ctx context.Context) error {
	if err := s.lifecycle(ctx, "start"); err != nil {
		return err
	}
	return s.waitHealthy()
}

func (s *Store) lifecycle(ctx context.Context, verb string, args ...string) error {
	timeout := time.Minute
	if d, ok := ctx.Deadline(); ok {
		timeout = time.Until(d)
	}
	if _, err := s.docker(timeout, append(append([]string{verb}, args...), s.Name)...); err != nil {
		return fmt.Errorf("%s %s: %w", verb, s.Name, err)
	}
	return nil
}

func (s *Store) waitHealthy() error {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if resp, err := http.Get(s.URL + "/health"); err == nil { //nolint:gosec // G107: a loopback test URL
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
	}
	return fmt.Errorf("%s not healthy within 30s", s.Name)
}

// RandomHex is n random bytes as lower hex: container ids and secrets made at run time.
func RandomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port, nil
}
