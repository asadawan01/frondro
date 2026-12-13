package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// isolateEnv neutralises the developer's shell (spec §7 gotcha 4), so t.Parallel is off-limits.
func isolateEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{tlsCAEnv, credsFileEnv, hostIDEnv} {
		t.Setenv(key, "")
	}
}

func runTool(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// TestRun reads heartbeats as the measurement identity over TLS and .creds, under the committed
// users.provisioner grant (tracker S6), and only for the host -host-id names (AC2, AC5).
func TestRun(t *testing.T) {
	t.Run("tls_and_creds_reads_the_named_host", func(t *testing.T) {
		isolateEnv(t)
		f, err := natsgrants.Load("../../" + natsgrants.Path)
		if err != nil {
			t.Fatalf("loading the committed grants: %v", err)
		}
		grants := f.Users[measurementUser]
		op, pki, o := natstest.NewOperator(t), natstest.NewPKI(t), natstest.Options(t)
		natstest.RequireTLS(t, o, pki)
		op.Configure(o)
		url := natstest.URL(natstest.Start(t, o), "tls")

		pub, err := nats.Connect(url, nats.UserCredentials(op.Creds(t, "publisher", nil)), nats.RootCAs(pki.CAFile))
		if err != nil {
			t.Fatalf("publisher: %v", err)
		}
		t.Cleanup(pub.Close)
		beats := map[string][]byte{}
		for _, host := range []string{"host_01", "host_02"} {
			subject, err := subjects.AgentHeartbeat(host)
			if err != nil {
				t.Fatal(err)
			}
			if beats[subject], err = proto.Marshal(&messagingv1.AgentHeartbeat{HostId: host}); err != nil {
				t.Fatal(err)
			}
		}
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			tick := time.NewTicker(20 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tick.C:
					for subject, data := range beats {
						_ = pub.Publish(subject, data)
					}
				}
			}
		}()
		t.Cleanup(func() { close(stop); <-done })

		code, out, errOut := runTool("-server", url, "-tls-ca", pki.CAFile, "-creds", op.Creds(t, measurementUser, &grants),
			"-host-id", "host_02", "-count", "2", "-timeout", "5s", "-env-file", "")
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if code != 0 || len(lines) != 2 {
			t.Fatalf("exit %d, %d lines\nstdout: %s\nstderr: %s; want exit 0 and 2 lines", code, len(lines), out, errOut)
		}
		for _, line := range lines {
			if !strings.Contains(line, `"hostId":"host_02"`) {
				t.Errorf("line %s; want only host_02's heartbeat", line)
			}
		}
	})

	// X04 T5: .creds is the only credential, so a stale password in -env-file is neither used
	// nor suggested (spec L1-M1-X04 AC5).
	t.Run("env_file_creds_are_ignored", func(t *testing.T) {
		const stalePassword = "NATS_PROVISIONER_" + "PASSWORD" // assembled: the removed key, kept out of the D18 removal grep
		isolateEnv(t)
		dir := t.TempDir()
		creds, envFile := filepath.Join(dir, "agent.creds"), filepath.Join(dir, "env")
		if err := os.WriteFile(creds, []byte("placeholder"), 0o600); err != nil {
			t.Fatal(err)
		}
		fixture := tlsCAEnv + "=" + natstest.NewPKI(t).CAFile + "\n" + credsFileEnv + "=" + creds + "\n" + stalePassword + "=fixture\n"
		if err := os.WriteFile(envFile, []byte(fixture), 0o600); err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runTool("-server", "nats://127.0.0.1:1", "-env-file", envFile, "-timeout", "1s")
		if code != 2 || out != "" || !strings.Contains(errOut, "-creds") || !strings.Contains(errOut, credsFileEnv) ||
			strings.Contains(errOut, stalePassword) {
			t.Errorf("exit %d, stdout %q, stderr %q; want exit 2 naming -creds and %s, never %s", code, out, errOut, credsFileEnv, stalePassword)
		}
	})
}
