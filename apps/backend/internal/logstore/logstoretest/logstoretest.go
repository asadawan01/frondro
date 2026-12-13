//go:build integration

// Package logstoretest runs the pinned VictoriaLogs for integration tests (spec L1-M8-B25 D15,
// moved from L1-M8-B24's store_integration_test.go so one copy pins the digest): --pull never,
// its port on loopback only, credentials made at run time, no volume and no socket. A missing
// Docker or image is reported as "blocked", which a test skips on and never counts as a pass.
//
// It imports nothing from logstore, so logstore's own in-package tests can use it: a caller
// builds its Config with logstore.FromEnv(s.Env("")). It does not run the Docker CLI itself:
// each caller passes a Docker runner from its own _test.go file, the only place docker-sdk-only
// (Rule C) lets the CLI be driven.
package logstoretest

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

// Docker runs one CLI command with its arguments and returns its stdout; an error means it
// could not run or exited non-zero.
type Docker func(timeout time.Duration, args ...string) (string, error)

// Image is the store the tests run, the one I12's compose service pins.
const Image = "victoriametrics/victoria-logs:v1.54.0@sha256:ee4e820cac3721f5f5d91641b950c22439593adc4224f9655e5333d5a84c1dfe"

// User is the store's Basic Auth user.
const User = "logstore"

// Store is one running VictoriaLogs container on a fixed loopback port, so Restart keeps its URL.
type Store struct {
	Name, URL, Pass, PassFile string
	dir                       string
	docker                    Docker
}

// Start runs a store with the base flags plus extra. blocked is non-empty when Docker or the
// image is missing; err is a real failure. The caller removes the store with Remove.
func Start(docker Docker, label string, extra ...string) (s *Store, blocked string, err error) {
	if _, err := docker(30*time.Second, "version", "--format", "{{.Server.Version}}"); err != nil {
		return nil, "no Docker CLI or daemon", nil
	}
	if _, err := docker(30*time.Second, "image", "inspect", Image); err != nil {
		return nil, "the pinned image is not local: " + Image, nil
	}
	port, err := freePort()
	if err != nil {
		return nil, "", err
	}
	dir, err := os.MkdirTemp("", label+"-")
	if err != nil {
		return nil, "", err
	}
	s = &Store{Name: label + "-" + RandomHex(4), Pass: RandomHex(16), dir: dir, URL: "http://127.0.0.1:" + strconv.Itoa(port), docker: docker}
	s.PassFile = filepath.Join(dir, "password")
	if err := os.WriteFile(s.PassFile, []byte(s.Pass+"\n"), 0o600); err != nil {
		return nil, "", err
	}
	args := append([]string{"run", "-d", "--pull", "never", "--label", label + "=1", "--name", s.Name,
		"-p", "127.0.0.1:" + strconv.Itoa(port) + ":9428", Image, "-storageDataPath=/vlogs", "-retentionPeriod=100y",
		"-httpAuth.username=" + User, "-httpAuth.password=" + s.Pass, "-search.maxQueryDuration=60s",
		"-search.maxQueryLen=" + strconv.Itoa(MaxQueryLen)}, extra...)
	if _, err := docker(2*time.Minute, args...); err != nil {
		s.Remove()
		return nil, "", err
	}
	if err := s.waitHealthy(); err != nil {
		s.Remove()
		return nil, "", err
	}
	return s, "", nil
}

// Env is a lookup for logstore.FromEnv with this store's URL, user and the given password file
// ("" = the right one).
func (s *Store) Env(passFile string) func(string) (string, bool) {
	if passFile == "" {
		passFile = s.PassFile
	}
	m := map[string]string{"LOGSTORE_URL": s.URL, "LOGSTORE_USERNAME": User, "LOGSTORE_PASSWORD_FILE": passFile}
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

// Kill is SIGKILL: rows the store held only in memory are lost.
func (s *Store) Kill() error {
	_, err := s.docker(time.Minute, "kill", s.Name)
	return err
}

// Restart starts the killed container again on the same port and waits until it is healthy.
func (s *Store) Restart() error {
	if _, err := s.docker(time.Minute, "start", s.Name); err != nil {
		return err
	}
	return s.waitHealthy()
}

// ForceFlush makes buffered rows searchable (visibility only, never durability: gotcha 6).
func (s *Store) ForceFlush(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+"/internal/force_flush", nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(User, s.Pass)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// Remove deletes the container and its password file.
func (s *Store) Remove() {
	_, _ = s.docker(time.Minute, "rm", "-f", s.Name)
	_ = os.RemoveAll(s.dir)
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

// RandomHex is n random bytes as lower hex: container ids and passwords made at run time.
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
