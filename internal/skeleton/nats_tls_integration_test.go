//go:build integration

package skeleton

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/subjects"
)

// T1 (L1-M1-X03 AC1, AC2; invariant 10), X04 T8 — the live listener refuses a plaintext client
// because it is plaintext: INFO advertises tls_required, a raw CONNECT+PING gets no PONG/+OK and
// the server closes the connection, and the same CONNECT shape after a TLS upgrade with the dev CA
// gets PONG. Under operator mode each CONNECT is signed for its own connection's nonce, so the
// bytes cannot be identical (spec L1-M1-X04 D10). nats.go would upgrade on its own, so only a raw
// client sends true plaintext (spec D2).
func TestNATSListenerRequiresTLSLive(t *testing.T) {
	creds := natstest.LiveCreds(t, "agent-host_01")
	conn, r, info := natsDial(t)
	var srv struct {
		TLSRequired bool `json:"tls_required"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(strings.TrimSpace(info), "INFO ")), &srv); err != nil || !srv.TLSRequired {
		t.Fatalf("server INFO %q (%v): want tls_required true", strings.TrimSpace(info), err)
	}

	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("setting deadline: %v", err)
	}
	start := time.Now()
	_, werr := conn.Write([]byte(signedConnect(t, info, creds)))
	got, err := io.ReadAll(r)
	// A Windows client may see a reset rather than EOF (spec §7 G1): any end but the deadline is a close.
	if errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("the server kept a plaintext connection open for 10s (%d bytes read); want it closed", len(got))
	}
	if bytes.Contains(got, []byte("PONG")) || bytes.Contains(got, []byte("+OK")) {
		t.Errorf("plaintext CONNECT+PING was answered: %q", got)
	}
	t.Logf("plaintext CONNECT+PING: %d reply bytes, closed after %v (write %v, read %v)", len(got), time.Since(start).Round(time.Millisecond), werr, err)

	natsConnect(t, creds) // the control: a CONNECT+PING signed for its own nonce, over TLS, gets PONG and no -ERR
}

// T2 (L1-M1-X05 AC3; invariant 10) — the live certificate is checked by name. Through the
// tls.Config.ServerName override that NATS_TLS_SERVER_NAME uses, its SAN nats connects and
// wrong.invalid is refused with nats.ErrTLS wrapping an x509 hostname error (spec D13; X03 H5).
func TestNATSWrongServerNameRefusedLive(t *testing.T) {
	if c, err := net.DialTimeout("tcp", "127.0.0.1:4222", 2*time.Second); err != nil {
		t.Skipf("blocked: stack not running — make up first (%v)", err)
	} else {
		_ = c.Close()
	}
	ca, creds := natstest.LiveCA(t), natstest.LiveCreds(t, "provisioner")
	for _, tc := range []struct {
		name, serverName string
		refused          bool
	}{
		{"server_name_nats_accepted", "nats", false},
		{"wrong_server_name_refused", "wrong.invalid", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nc, err := nats.Connect(natstest.LiveURL,
				nats.Secure(&tls.Config{ServerName: tc.serverName, MinVersion: tls.VersionTLS12}),
				nats.RootCAs(ca), nats.UserCredentials(creds), nats.Timeout(5*time.Second))
			if nc != nil {
				t.Cleanup(nc.Close)
			}
			if !tc.refused {
				if err != nil {
					t.Fatalf("connecting with server name %q: %v; want connected", tc.serverName, err)
				}
				if err := nc.Flush(); err != nil {
					t.Fatalf("flush with server name %q: %v", tc.serverName, err)
				}
				return
			}
			var verr *tls.CertificateVerificationError
			var herr x509.HostnameError
			if err == nil || !errors.Is(err, nats.ErrTLS) || !errors.As(err, &verr) || !errors.As(err, &herr) {
				t.Fatalf("connecting with server name %q: %v; want nats.ErrTLS wrapping *tls.CertificateVerificationError and x509.HostnameError", tc.serverName, err)
			}
			t.Logf("refused: %v", herr)
		})
	}
}

// T4 (L1-M1-X05 AC5; invariants 7, 10) — a client outside the compose network, this native
// process, reaches NATS only through the port published on NATS_PUBLISH_ADDR. With
// agent-host_02's .creds and the dev CA and no server-name override, the chain verifies against
// the dialled address, and connz lists the connection by name as that user in APP, tagged
// host:host_02, over TLS (spec D10, D11). Only derived names are printed, never a connz body (G3).
func TestOffNetworkClientConnectsLive(t *testing.T) {
	u := natstest.LivePublishURL(t)
	pu, err := url.Parse(u)
	if err != nil {
		t.Fatalf("parsing the publish URL: %v", err)
	}
	if c, err := net.DialTimeout("tcp", pu.Host, 2*time.Second); err != nil {
		t.Skipf("blocked: nothing accepts on NATS_PUBLISH_ADDR %s — make up first (%v)", pu.Host, err)
	} else {
		_ = c.Close()
	}
	creds := natstest.LiveCreds(t, "agent-host_02")
	id := credsIdentity(t, creds)
	natsID := requireRunningService(t, "nats")
	inbox, err := subjects.InboxPrefix("host_02")
	if err != nil {
		t.Fatalf("building host_02's inbox prefix: %v", err)
	}
	name := "x05-offnet-" + randomHex(t, 4)
	nc, err := nats.Connect(u, nats.Name(name), nats.UserCredentials(creds), nats.RootCAs(natstest.LiveCA(t)),
		nats.CustomInboxPrefix(inbox), nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatalf("connecting to %s with agent-host_02.creds and the dev CA: %v (a non-loopback NATS_PUBLISH_ADDR must be in NATS_TLS_SERVER_NAMES, D-92)", pu.Host, err)
	}
	t.Cleanup(nc.Close)
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush through %s: %v", pu.Host, err)
	}
	st, err := nc.TLSConnectionState()
	if err != nil || !st.HandshakeComplete || len(st.VerifiedChains) == 0 {
		t.Fatalf("TLS state through %s: handshake %v, %d verified chains (%v); want a verified chain", pu.Host, st.HandshakeComplete, len(st.VerifiedChains), err)
	}
	type conn struct {
		Name           string   `json:"name"`
		AuthorizedUser string   `json:"authorized_user"`
		Account        string   `json:"account"`
		Tags           []string `json:"tags"`
		TLSVersion     string   `json:"tls_version"`
	}
	var mine *conn
	for deadline := time.Now().Add(10 * time.Second); mine == nil && time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		body, code := runCmd(t, repoRoot(t), nil, "docker", "exec", natsID, "wget", "-q", "-O", "-", "http://127.0.0.1:8222/connz?auth=true&limit=1024")
		var connz struct {
			Connections []conn `json:"connections"`
		}
		start := strings.Index(body, "{")
		if code != 0 || start < 0 || json.Unmarshal([]byte(body[start:]), &connz) != nil {
			t.Fatalf("reading connz in the nats container failed (exit %d); its body is never printed", code)
		}
		for i := range connz.Connections {
			if connz.Connections[i].Name == name {
				mine = &connz.Connections[i]
			}
		}
	}
	if mine == nil {
		t.Fatalf("connz never listed the connection named %s", name)
	}
	if mine.AuthorizedUser != id.user || mine.Account != id.account || !slices.Contains(mine.Tags, "host:host_02") || mine.TLSVersion == "" {
		t.Fatalf("connz entry %s: own user key %v, APP %v, tag host:host_02 %v, TLS version %q; want all four",
			name, mine.AuthorizedUser == id.user, mine.Account == id.account, slices.Contains(mine.Tags, "host:host_02"), mine.TLSVersion)
	}
	t.Logf("off-network client on %s: TLS %s, agent-host_02's user key in APP, tag host:host_02", pu.Host, mine.TLSVersion)
}
