package api

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/internal/identitystate/statetest"
	"github.com/asadawan01/frondro/internal/natstest"
)

// centralState is a state directory that the real hostctl makes, and what `make up` does to it: init, add
// -exist-ok host_01, pki. Recreating the NATS server is the caller's (spec L2-M5-X15 D1).
type centralState struct {
	t                         *testing.T
	bin                       string
	work                      string // the test's own directory: hostctl runs in it, and dir is below it
	dir                       string // the state directory
	streams, serverConf, seed string // the committed inputs
	permissions, otherGrants  string // the committed grants, and a copy whose agents have 3 minutes to answer
	publishAddr               string // empty: loopback
	out                       io.Writer
}

// hostctlKeys start the names of every setting that hostctl reads: a developer's shell must not change the test.
var hostctlKeys = []string{"HOSTCTL_", "NATS_", "OBS_", "LOGSTORE_", "LOG_", "METRICSTORE_", "METRICS_", "PUBLISH_ADDR", "SESSION_", "CENTRIFUGO_", "AGENT_"}

func (s *centralState) hostctl(args ...string) string {
	s.t.Helper()
	if rel, err := filepath.Rel(s.work, s.dir); err != nil || rel == "." || !filepath.IsLocal(rel) {
		s.t.Fatalf("the state directory %s is not below the test's own %s", s.dir, s.work)
	}
	cmd := exec.Command(s.bin, args...) //nolint:gosec // G204: the binary this test built, on the test's own state
	cmd.Dir = s.work
	cmd.Env = append(slices.DeleteFunc(os.Environ(), func(kv string) bool {
		return slices.ContainsFunc(hostctlKeys, func(key string) bool { return strings.HasPrefix(strings.ToUpper(kv), key) })
	}), "HOSTCTL_STATE_DIR="+s.dir, "NATS_PUBLISH_ADDR="+s.publishAddr, "NATS_TLS_SERVER_NAMES="+s.publishAddr)
	out, err := cmd.CombinedOutput()
	_, _ = s.out.Write(out)
	if err != nil {
		s.t.Fatalf("hostctl %s: %v\n%s", args[0], err, out)
	}
	return string(out)
}

func (s *centralState) add(more ...string) {
	s.t.Helper()
	s.hostctl(append([]string{"add", "-env-file=", "-registry-seed=" + s.seed}, more...)...)
}

// makeUp says whether init signed the account again.
func (s *centralState) makeUp(permissions string) (accountUpdated bool) {
	s.t.Helper()
	out := s.hostctl("init", "-env-file=", "-permissions="+permissions, "-streams="+s.streams, "-server-conf="+s.serverConf)
	s.add("-exist-ok", "host_01")
	s.hostctl("pki", "-env-file=")
	return strings.Contains(out, "hostctl init: account APP updated (")
}

func (s *centralState) pki() natstest.PKI {
	at := func(name string) string { return filepath.Join(s.dir, "pki", name) }
	return natstest.PKI{CAFile: at("ca.crt"), CertFile: at("server.crt"), KeyFile: at("server.key")}
}

func (s *centralState) read(rel string) []byte {
	s.t.Helper()
	data, err := os.ReadFile(filepath.Join(s.dir, filepath.FromSlash(rel)))
	if err != nil {
		s.t.Fatal(err)
	}
	return data
}

// account is the account JWT that nc has stored: its issue time, and how long an agent has to answer a request.
func (s *centralState) account(nc *statetest.Server) (issuedAt int64, answerWithin time.Duration) {
	s.t.Helper()
	own, err := jwt.DecodeAccountClaims(strings.TrimSpace(string(s.read("shared/app.jwt"))))
	if err != nil {
		s.t.Fatal(err)
	}
	held, err := jwt.DecodeAccountClaims(nc.StoredJWT(s.t, own.Subject))
	if err != nil {
		s.t.Fatal(err)
	}
	for _, scope := range held.SigningKeys {
		if u, ok := scope.(*jwt.UserScope); ok && u.Template.Resp != nil {
			return held.IssuedAt, u.Template.Resp.Expires
		}
	}
	s.t.Fatal("the account that NATS holds has no scope for agents")
	return 0, 0
}

// writeOtherGrants writes a copy of the committed grants with one changed value. The committed file stays as it is.
func writeOtherGrants(t *testing.T, committed, to string) {
	t.Helper()
	data, err := os.ReadFile(committed) //nolint:gosec // G304: the repository's own file
	if err != nil {
		t.Fatal(err)
	}
	was, now := []byte(`"ttl": "2m"`), []byte(`"ttl": "3m"`)
	if n := bytes.Count(data, was); n != 1 {
		t.Fatalf("%s holds %s %d times; want once", committed, was, n)
	}
	if err := os.WriteFile(to, bytes.Replace(data, was, now, 1), 0o644); err != nil { //nolint:gosec // G306: public, and read by the central container
		t.Fatal(err)
	}
}

// copyTree copies a state directory. Unlike os.CopyFS it keeps the modes.
func copyTree(t *testing.T, from, to string) {
	t.Helper()
	if err := filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, p)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), info.Mode().Perm())
		}
		data, err := os.ReadFile(p) //nolint:gosec // G304: made by the test
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), data, info.Mode().Perm()) //nolint:gosec // G703: below the test's own directory
	}); err != nil {
		t.Fatal(err)
	}
}

// TestRemovalSurvivesMakeUp (spec L2-M5-X15, T1, T11 to T13): a host removed through the page's route stays
// refused when the server is recreated from an old include, from an account that `make up` signed again with other
// grants, and when NATS never took the removal. The control is the defect that this guards against: an issuer that
// works on a copy of the state, whose removal the next `make up` undoes (AC3 there; invariant 7).
func TestRemovalSurvivesMakeUp(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	inputs := t.TempDir()
	bin := filepath.Join(inputs, "hostctl")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.Command("go", "build", "-o", bin, "./scripts/hostctl") //nolint:gosec // G204: a fixed command, writing under t.TempDir()
	build.Dir, build.Env = root, append(os.Environ(), "GOPROXY=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building hostctl: %v\n%s", err, out)
	}
	committed := filepath.Join(root, "deploy", "nats", "permissions.json")
	otherGrants := filepath.Join(inputs, "permissions-changed.json")
	writeOtherGrants(t, committed, otherGrants)

	const id = "host_07"
	for _, r := range []struct {
		name                       string
		neverPushed, onCopy, signs bool // signs: make up runs in between, with other grants
		comesBack                  bool
	}{
		{name: "control: a copy of the state", onCopy: true, signs: true, comesBack: true},
		{name: "an old include"},
		{name: "other grants", signs: true},
		{name: "never pushed", neverPushed: true, signs: true},
	} {
		if !t.Run(r.name, func(t *testing.T) {
			work := t.TempDir()
			s := &centralState{t: t, bin: bin, work: work, dir: filepath.Join(work, "state"), streams: filepath.Join(root, "deploy", "nats", "streams"),
				serverConf: filepath.Join(root, "deploy", "nats", "nats-server.conf"), seed: filepath.Join(root, "deploy", "backend", "persistence.json"),
				permissions: committed, otherGrants: otherGrants, out: io.Discard}
			s.makeUp(s.permissions)
			s.add(id)
			nc := statetest.Serve(t, s.dir, statetest.Options{PKI: s.pki(), WithoutSigningKey: r.neverPushed})
			creds := map[string][]byte{} // read now: make up deletes the .creds of a removed host
			for _, name := range []string{"backend", "agent-host_01", "agent-" + id} {
				creds[name] = s.read("creds/" + name + ".creds")
			}
			connects := func(name string) bool {
				t.Helper()
				conn, err := nats.Connect(nc.URL, nats.UserCredentialBytes(creds[name]), nats.RootCAs(s.pki().CAFile), nats.NoReconnect())
				if err == nil {
					t.Cleanup(conn.Close)
				} else if !errors.Is(err, nats.ErrAuthorization) {
					t.Fatalf("%s: %v; want it accepted or an authorization violation", name, err)
				}
				return err == nil
			}
			if !connects("backend") || !connects("agent-"+id) { // the backend's connection also loads the account
				t.Fatal("before the removal NATS refuses the backend or the host")
			}

			include := s.read("nats/operator.conf")
			issuerState := s.dir
			if r.onCopy {
				issuerState = filepath.Join(work, "copy")
				copyTree(t, s.dir, issuerState)
			}
			k := newHostKit(t, realIssuer(t, issuerState, nc.URL, s.pki().CAFile, false, io.Discard))
			if r.neverPushed {
				if got := k.mustAdmin(http.MethodDelete, hostsPath+"/"+id, "", http.StatusServiceUnavailable); got["error"] != "not_applied" || got["changed"] != true {
					t.Fatalf("the removal answered %v; want not_applied, changed", got)
				}
			} else {
				k.mustAdmin(http.MethodDelete, hostsPath+"/"+id, "", http.StatusOK)
			}
			if connects("agent-"+id) != r.neverPushed {
				t.Fatalf("directly after the removal NATS accepts the host: %v; want %v", !r.neverPushed, r.neverPushed)
			}

			if r.signs {
				removed, _ := s.account(nc)
				for time.Now().Unix() <= removed { // the resolver never replaces an account with one that is not newer
					time.Sleep(50 * time.Millisecond)
				}
				if !s.makeUp(s.otherGrants) {
					t.Fatal("make up did not sign the account again")
				}
			} else if err := os.WriteFile(filepath.Join(s.dir, "nats", "operator.conf"), include, 0o600); err != nil {
				t.Fatal(err)
			}
			nc = nc.Recreate(t, s.dir, statetest.Options{PKI: s.pki()})

			if got := connects("agent-" + id); got != r.comesBack {
				t.Errorf("after make up NATS accepts the removed host: %v; want %v", got, r.comesBack)
			}
			if !connects("agent-host_01") {
				t.Error("after make up NATS refuses host_01")
			}
			want := 2 * time.Minute
			if r.signs {
				want = 3 * time.Minute
			}
			if _, within := s.account(nc); within != want {
				t.Errorf("NATS holds an account whose agents have %s to answer; want %s", within, want)
			}
		}) && r.comesBack {
			t.Fatal("the control failed, so the other rows would prove nothing")
		}
	}
}
