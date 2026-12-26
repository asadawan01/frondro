package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/packages/logging"
)

// certFiles writes a self-signed certificate for addresses and its key, both made now.
type certFiles struct {
	cert, key       string
	certPEM, keyPEM string
	pin             string
}

func newCertFiles(t *testing.T, addresses ...string) certFiles {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"nats"}}
	for _, a := range addresses {
		template.IPAddresses = append(template.IPAddresses, net.ParseIP(a))
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	spki, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(spki)
	dir := t.TempDir()
	f := certFiles{cert: filepath.Join(dir, "a.crt"), key: filepath.Join(dir, "a.key"), pin: "sha256//" + base64.StdEncoding.EncodeToString(sum[:]),
		certPEM: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		keyPEM:  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))}
	for path, text := range map[string]string{f.cert: f.certPEM, f.key: f.keyPEM} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// TestEnrollmentConfig (spec L2-M5-B12 T9): the backend knows from its own settings where a new host reaches it
// and whether it can, by the very check the agent makes. A wrong setting stops the start, naming the key and
// never what a file holds; without ISSUER_URL nothing is read (AC3, AC4; D9, D11, D31).
func TestEnrollmentConfig(t *testing.T) {
	listener, nats, other := newCertFiles(t), newCertFiles(t, "192.0.2.10"), newCertFiles(t)
	dir := t.TempDir()
	write := func(name, text string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: write("ca.crt", other.keyPEM+other.certPEM), EnvNATSCredsFile: write("backend.creds", "never read here\n"),
		EnvCentrifugoAPIKey: "api-key", EnvSessionSigningKey: strings.Repeat("k", MinSigningKeyBytes), EnvPersistenceFile: "/etc/p.json",
		EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: strings.Repeat("s", MinSigningKeyBytes),
		EnvCentrifugoProxySecret: strings.Repeat("p", MinCentrifugoProxySecretLen), EnvAgentHeartbeatInterval: "15000ms", logging.LevelEnv: "WARN",
		EnvIssuerURL: "http://issuer:8083", EnvIssuerSecretFile: write("secret", strings.Repeat("0a", 32)),
		enrollment.EnvTLSCertFile: listener.cert, enrollment.EnvTLSKeyFile: listener.key, enrollment.EnvNATSCertFile: nats.cert}
	load := func(changes map[string]string) (Config, error) {
		merged := map[string]string{}
		for _, m := range []map[string]string{base, changes} {
			for k, v := range m {
				merged[k] = v
			}
		}
		return Load(env(merged))
	}

	for _, r := range []struct {
		addr, port, url string
		problem         enrollment.Problem
	}{
		{"", "", "https://127.0.0.1:8443", enrollment.Loopback},
		{"192.0.2.11", "9443", "https://192.0.2.11:9443", enrollment.NotOnCertificate},
		{"192.0.2.10", "8443", "https://192.0.2.10:8443", ""},
	} {
		c, err := load(map[string]string{enrollment.EnvPublishAddr: r.addr, enrollment.EnvPublishPort: r.port})
		if err != nil {
			t.Fatalf("%q: %v", r.addr, err)
		}
		host := strings.TrimSuffix(strings.TrimPrefix(r.url, "https://"), r.url[strings.LastIndex(r.url, ":"):])
		if want := (enrollment.Settings{NATSURL: "tls://" + host + ":4222", NATSTLSServerName: host, AgentHeartbeatInterval: "15s", LogLevel: "warn"}); c.Enrollment.URL != r.url ||
			c.Enrollment.Problem != r.problem || c.Enrollment.Pin != listener.pin || c.EnrollmentAddr != ":8443" || c.Enrollment.Settings != want {
			t.Errorf("%q: %v at %s with %+v; want %s, the problem %q, the key's pin and %+v", r.addr, c.Enrollment.LogValue(), c.EnrollmentAddr, c.Enrollment.Settings, r.url, r.problem, want)
		}
		if c.Enrollment.CACert != other.certPEM {
			t.Errorf("%q: ca.crt is not exactly the certificate of the CA file", r.addr)
		}
		var logged strings.Builder
		logging.New(&logged, slog.LevelDebug).Info("start", slog.Any("config", c), slog.Any("enrollment", c.Enrollment))
		if text := logged.String(); !strings.Contains(text, listener.pin) || strings.Contains(text, "PrivateKey") || strings.Contains(text, "Certificate") {
			t.Errorf("%q: the logged configuration is %s; want the pin and no key", r.addr, text)
		}
	}

	if c, err := load(map[string]string{EnvIssuerURL: "", enrollment.EnvTLSCertFile: filepath.Join(dir, "missing"), EnvEnrollmentAddr: "x"}); err != nil || c.Enrollment != nil {
		t.Errorf("without ISSUER_URL: %v, %v; want the start allowed and nothing read", c.Enrollment, err)
	}
	for _, r := range []struct{ key, value string }{
		{enrollment.EnvTLSCertFile, filepath.Join(dir, "missing")}, {enrollment.EnvTLSCertFile, ""}, {enrollment.EnvTLSKeyFile, other.key},
		{enrollment.EnvTLSKeyFile, listener.cert}, {enrollment.EnvNATSCertFile, nats.key},
		{enrollment.EnvPublishAddr, "0.0.0.0"}, {enrollment.EnvPublishAddr, "2001:db8::1"}, {enrollment.EnvPublishPort, "70000"}, {EnvEnrollmentAddr, "8443"},
	} {
		_, err := load(map[string]string{r.key: r.value})
		if !errors.Is(err, ErrInvalidEnrollment) || !strings.Contains(err.Error(), r.key) || strings.Contains(err.Error(), "BEGIN") ||
			strings.Contains(err.Error(), strings.Split(other.keyPEM, "\n")[1]) {
			t.Errorf("%s=%q: %v; want it refused, naming the key and not the content", r.key, r.value, err)
		}
	}
}
