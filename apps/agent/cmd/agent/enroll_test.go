package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/apps/agent/internal/config"
	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// TestEnrolledDirectoryStartsTheUnit (T1): `agent enroll` fills an empty directory; the agent, started with
// exactly those files, connects over TLS and sends its heartbeat; and the unmodified unit renders there with
// every bind in place (AC1, AC4).
func TestEnrolledDirectoryStartsTheUnit(t *testing.T) {
	const hostID, unitDir = "host_07", "../../../../deploy/agent/"
	subject, err := subjects.AgentHeartbeat(hostID)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := natsgrants.Load("../../../../" + natsgrants.Path)
	if err != nil {
		t.Fatal(err)
	}
	grants, err := committed.RenderAgent(hostID)
	if err != nil {
		t.Fatal(err)
	}
	pki, op, o := natstest.NewPKI(t), natstest.NewOperator(t), natstest.Options(t)
	op.Configure(o)
	natstest.RequireTLS(t, o, pki)
	n := &testNATS{Server: natstest.Start(t, o), pki: pki, observerCreds: op.Creds(t, "observer", nil)}
	ca, err := os.ReadFile(pki.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	raw := make([]byte, 32)
	_, _ = rand.Read(raw)
	token := "obs_enroll_" + base64.RawURLEncoding.EncodeToString(raw)
	central := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Token, PublicKey string }
		if json.NewDecoder(r.Body).Decode(&body) != nil || body.Token != token {
			t.Error("the request does not hold the token as it was made")
		}
		userJWT := op.UserJWT(t, "agent-"+hostID, body.PublicKey, &grants)
		_ = json.NewEncoder(w).Encode(map[string]any{"version": 1, "hostId": hostID, "kind": "enroll", "jwt": userJWT, "caCrt": string(ca),
			"settings": map[string]string{"natsUrl": natstest.URL(n.Server, "tls"), "natsTlsServerName": "127.0.0.1", "agentHeartbeatInterval": "100ms", "logLevel": "info"}})
	}))
	defer central.Close()
	sum := sha256.Sum256(central.Certificate().RawSubjectPublicKeyInfo)

	dir, out := t.TempDir(), &syncBuffer{}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	noDocker := fakeOpener(nil, errors.New("enroll must not open Docker"))
	args := []string{"enroll", "-url", central.URL, "-pin", "sha256//" + base64.StdEncoding.EncodeToString(sum[:]), "-dir", dir, "-docker-gid", "998"}
	if code := command(ctx, args, strings.NewReader(token+"\r\n"), getenv(nil), out, noDocker); code != 0 {
		t.Fatalf("enroll exited %d\n%s", code, out)
	}
	files := map[string]string{} // name -> content
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // G304: written by the command under t.TempDir()
		if err != nil {
			t.Fatal(err)
		}
		files[e.Name()] = string(data)
		if info, err := e.Info(); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o644 {
			t.Errorf("%s has mode %v (%v); want 0644, for the container's own user", e.Name(), info.Mode(), err)
		}
	}
	credsFile := "agent-" + hostID + ".creds"
	if len(files) != 3 || files["ca.crt"] != string(ca) || files[credsFile] == "" || files["agent.env"] == "" {
		t.Fatalf("the directory holds %d files; want ca.crt, %s and agent.env", len(files), credsFile)
	}
	if info, err := os.Stat(dir); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o700 {
		t.Errorf("the directory has mode %v (%v); want 0700", info.Mode(), err)
	}
	for _, secret := range append(credsSecrets(t, filepath.Join(dir, credsFile)), token) {
		if strings.Contains(out.String(), secret) {
			t.Error("the output holds a secret")
		}
	}

	example, err := os.ReadFile(unitDir + "agent.env.example")
	if err != nil {
		t.Fatal(err)
	}
	assignment := regexp.MustCompile(`(?m)^([A-Z_]+)=(.*)$`)
	keys := func(text string) (out []string) {
		for _, m := range assignment.FindAllStringSubmatch(text, -1) {
			out = append(out, m[1])
		}
		return out
	}
	if got, want := keys(files["agent.env"]), keys(strings.ReplaceAll(string(example), "\r\n", "\n")); !slices.Equal(got, want) || !strings.HasSuffix(files["agent.env"], "\n") {
		t.Errorf("agent.env sets %v; want %v, the keys that the example sets, and a line break at its end", got, want)
	}

	env := map[string]string{config.EnvNATSTLSCA: filepath.Join(dir, "ca.crt"), config.EnvNATSCredsFile: filepath.Join(dir, credsFile), // as the unit binds them
		config.EnvStatsWindowMaxContainers: "0", config.EnvLogArchiveMaxContainers: "0", config.EnvMetricsResolution: "0"}
	for _, m := range assignment.FindAllStringSubmatch(files["agent.env"], -1) {
		env[m[1]] = m[2]
	}
	obs, err := n.observer()
	if err != nil {
		t.Fatal(err)
	}
	defer obs.Close()
	beats := make(chan *nats.Msg, 64)
	if _, err := obs.ChanSubscribe(subject, beats); err != nil {
		t.Fatal(err)
	}
	if err := obs.FlushTimeout(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	logs, codes := &syncBuffer{}, make(chan int, 1)
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	eng := &docker.Fake{Info: &messagingv1.HostInfo{DockerVersion: "test"}}
	go func() { codes <- command(runCtx, nil, nil, getenv(env), logs, fakeOpener(eng, nil)) }()
	select {
	case <-beats:
	case code := <-codes:
		t.Fatalf("the agent exited %d before its first heartbeat\n%s", code, logs)
	case <-time.After(20 * time.Second):
		t.Fatalf("no heartbeat of %s\n%s", hostID, logs)
	}
	stop()
	if code := <-codes; code != 0 {
		t.Errorf("the agent exited %d; want 0\n%s", code, logs)
	}

	unit, err := os.ReadFile(unitDir + "docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "docker-compose.yml"), unit, 0o600); err != nil { //nolint:gosec // G703: under t.TempDir()
		t.Fatal(err)
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("everything but the last step passed: without docker the unit cannot be rendered")
	}
	cmd := exec.Command("docker", "compose", "-f", "docker-compose.yml", "--env-file", "agent.env", "config", "--format", "json")
	cmd.Dir = dir
	drop := regexp.MustCompile(`(?m)^#?([A-Z][A-Z0-9_]*)=`).FindAllStringSubmatch(string(example), -1)
	for _, kv := range os.Environ() { // the process environment beats --env-file
		key, _, _ := strings.Cut(strings.ToUpper(kv), "=")
		if !strings.HasPrefix(key, "COMPOSE_") && !slices.ContainsFunc(drop, func(m []string) bool { return m[1] == key }) {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	rendered, err := cmd.Output()
	if err != nil {
		t.Fatalf("docker compose config: %v\n%s", err, stderr.String())
	}
	var model struct {
		Services map[string]struct {
			GroupAdd []string `json:"group_add"`
			Volumes  []struct{ Source, Target string }
		}
	}
	if err := json.Unmarshal(rendered, &model); err != nil {
		t.Fatal(err)
	}
	agent := model.Services["agent"]
	if !slices.Equal(agent.GroupAdd, []string{"998"}) || len(agent.Volumes) != 3 {
		t.Errorf("group_add %v and %d binds; want [998] and three", agent.GroupAdd, len(agent.Volumes))
	}
	for _, v := range agent.Volumes {
		if v.Target == "/var/run/docker.sock" {
			continue
		}
		if info, err := os.Lstat(v.Source); err != nil || !info.Mode().IsRegular() || !strings.EqualFold(filepath.Dir(v.Source), dir) {
			t.Errorf("the unit binds %s, which is not a file that the command wrote (%v)", v.Source, err)
		}
	}
}

// unread fails the test when it is read.
type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) {
	u.t.Error("standard input was read")
	return 0, io.EOF
}

// TestCommandArguments (T2): no argument is the agent as before, which never reads standard input, and an
// unknown one is refused without being repeated (AC4).
func TestCommandArguments(t *testing.T) {
	t.Run("no_arguments", func(t *testing.T) {
		out := &syncBuffer{}
		code := command(context.Background(), nil, unread{t}, getenv(map[string]string{config.EnvHostID: "host.example.com"}), out, fakeOpener(&docker.Fake{}, nil))
		var line struct{ Level, Msg, Error string }
		if err := json.Unmarshal([]byte(out.String()), &line); err != nil || code != 2 || line.Level != "ERROR" || line.Msg != "invalid configuration" || !strings.Contains(line.Error, config.EnvHostID) {
			t.Errorf("exit %d (%v); want 2 and the agent's own JSON line for a bad %s\n%s", code, err, config.EnvHostID, out)
		}
	})
	t.Run("unknown_argument", func(t *testing.T) {
		out := &syncBuffer{}
		opened := func(context.Context, func(string) string) (docker.Engine, error) {
			t.Error("Docker was opened")
			return nil, errors.New("not here")
		}
		code := command(context.Background(), []string{"enrol", "-dir", "x"}, unread{t}, getenv(nil), out, opened)
		if text := out.String(); code != 2 || strings.Count(text, "\n") != 1 || !strings.Contains(text, "Usage: ") || regexp.MustCompile(`enrol\b`).MatchString(text) {
			t.Errorf("exit %d; want 2 and one usage line that does not repeat the word\n%s", code, text)
		}
	})
}
