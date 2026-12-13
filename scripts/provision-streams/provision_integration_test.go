//go:build integration

package main

import (
	"errors"
	"net"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/internal/natstest"
)

// liveServer is the local stack, dialled over TLS with the dev CA (L1-M1-X03).
const liveServer = natstest.LiveURL

// TestProvisionAgainstLiveStack is AC1's evidence. It is `auto` against the local compose
// stack (L1_DESIGN.md §8): it needs `make up`, never starts the stack itself, and a skip is
// `blocked`, not a pass. It connects over TLS with the dev CA (L1-M1-X03) and authenticates with
// the provisioner .creds make up minted (L1-M1-X04; spec L1-M1-I03 D12, D13).
func TestProvisionAgainstLiveStack(t *testing.T) {
	probe, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second)
	if err != nil {
		t.Skipf("blocked: stack not running — make up first (%v)", err)
	}
	_ = probe.Close()
	ca, creds := natstest.LiveCA(t), natstest.LiveCreds(t, "provisioner")
	t.Setenv(tlsCAEnv, ca) // run reads the -tls-ca and -creds defaults from the process env (D-86)
	t.Setenv(credsFileEnv, creds)
	envFile := "../../.env"
	if _, err := os.Stat(envFile); err != nil {
		envFile = ""
	}
	env, err := newLookupEnv(envFile)
	if err != nil {
		t.Fatalf("reading the repo-root .env: %v", err)
	}
	committed, _, err := loadDefinitions(committedDir, noEnv)
	if err != nil {
		t.Fatalf("loading the committed definitions: %v", err)
	}
	for _, c := range committed {
		for _, key := range []string{c.Name + "_MAX_AGE", c.Name + "_MAX_BYTES", c.Name + "_MAX_MSGS_PER_SUBJECT"} {
			if env(key) != "" {
				t.Skipf("blocked: %s is set, but these cases verify the committed limits — unset it", key)
			}
		}
	}

	provision := func(t *testing.T) string {
		t.Helper()
		code, out, errOut := runTool("-dir", committedDir, "-env-file", envFile, "-server", liveServer)
		if code != 0 {
			t.Fatalf("run exited %d\nstdout: %s\nstderr: %s", code, out, errOut)
		}
		return out
	}
	connect := func(t *testing.T, onAsync nats.ErrHandler) (*nats.Conn, jetstream.JetStream) {
		t.Helper()
		opts := []nats.Option{nats.UserCredentials(creds), nats.CustomInboxPrefix(inboxPrefix), nats.MaxReconnects(0), nats.RootCAs(ca)}
		if onAsync != nil {
			opts = append(opts, nats.ErrorHandler(onAsync))
		}
		nc, err := nats.Connect(liveServer, opts...)
		if err != nil {
			t.Fatalf("connecting as %s: %v", provisionerUser, err)
		}
		t.Cleanup(nc.Close)
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatalf("jetstream: %v", err)
		}
		return nc, js
	}
	streamInfo := func(t *testing.T, js jetstream.JetStream, name string) *jetstream.StreamInfo {
		t.Helper()
		stream, err := js.Stream(t.Context(), name)
		if err != nil {
			t.Fatalf("stream info %s: %v", name, err)
		}
		return stream.CachedInfo()
	}

	first := map[string]*jetstream.StreamInfo{}
	t.Run("provisions_exact_committed_limits", func(t *testing.T) {
		provision(t)
		_, js := connect(t, nil)
		for _, want := range committed {
			info := streamInfo(t, js, want.Name)
			have, err := fromJS(info.Config)
			wantSorted := want
			have.Subjects, wantSorted.Subjects = slices.Sorted(slices.Values(have.Subjects)), slices.Sorted(slices.Values(want.Subjects))
			if err != nil || !reflect.DeepEqual(have, wantSorted) || have.MaxAge <= 0 || have.MaxBytes <= 0 {
				t.Errorf("%s on the server = %+v (%v), want the committed %+v", want.Name, have, err, want)
			}
			first[want.Name] = info
		}
	})

	t.Run("rerun_is_a_noop", func(t *testing.T) {
		if len(first) != len(committed) {
			t.Skip("provisions_exact_committed_limits recorded no streams")
		}
		out := provision(t)
		_, js := connect(t, nil)
		for _, want := range committed {
			if !strings.Contains(out, want.Name+" unchanged") {
				t.Errorf("re-run output lacks %q\n%s", want.Name+" unchanged", out)
			}
			info := streamInfo(t, js, want.Name)
			if !info.Created.Equal(first[want.Name].Created) || !reflect.DeepEqual(info.Config, first[want.Name].Config) {
				t.Errorf("%s changed on re-run: %+v, was %+v", want.Name, info.Config, first[want.Name].Config)
			}
		}
	})

	t.Run("provisioner_cannot_delete_or_purge", func(t *testing.T) {
		violations := make(chan error, 8)
		nc, js := connect(t, func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				select {
				case violations <- err:
				default:
				}
			}
		})
		for _, want := range committed {
			for _, op := range []string{"DELETE", "PURGE"} {
				subject := "$JS.API.STREAM." + op + "." + want.Name
				if _, err := nc.Request(subject, nil, 2*time.Second); err == nil {
					t.Errorf("%s as provisioner was answered; want it denied", subject)
				}
				select {
				case v := <-violations:
					if !strings.Contains(v.Error(), subject) {
						t.Errorf("%s: violation %v names another subject", subject, v)
					}
				case <-time.After(2 * time.Second):
					t.Errorf("%s as provisioner: no permissions violation reported", subject)
				}
			}
			streamInfo(t, js, want.Name)
		}
	})
}
