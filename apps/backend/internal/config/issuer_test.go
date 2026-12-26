package config

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/natstest"
)

// TestIssuerIsOptional (spec L2-M5-B11 T11): without ISSUER_URL the backend starts with host management off;
// with it, the backend starts whether or not the issuer answers, and only a call to it fails; a shared secret
// file that is missing or malformed stops the start, naming the key and never the content (AC8; D14).
func TestIssuerIsOptional(t *testing.T) {
	dir := t.TempDir()
	file := func(name, content string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	base := map[string]string{EnvNATSURL: tlsURL, EnvNATSTLSCA: natstest.NewPKI(t).CAFile, EnvNATSCredsFile: file("backend.creds", "never read here\n"),
		EnvCentrifugoAPIKey: "api-key", EnvSessionSigningKey: strings.Repeat("k", MinSigningKeyBytes), EnvPersistenceFile: "/etc/p.json",
		EnvMCPTokenFile: mcpTokenFile, EnvCentrifugoTokenSecret: strings.Repeat("s", MinSigningKeyBytes),
		EnvCentrifugoProxySecret: strings.Repeat("p", MinCentrifugoProxySecretLen)}
	listener := newCertFiles(t) // with ISSUER_URL set the listener's three files are required too (spec L2-M5-B12 D11)
	base[enrollment.EnvTLSCertFile], base[enrollment.EnvTLSKeyFile], base[enrollment.EnvNATSCertFile] = listener.cert, listener.key, listener.cert
	load := func(url, secretFile string) (Config, error) {
		base[EnvIssuerURL], base[EnvIssuerSecretFile] = url, secretFile
		return Load(env(base))
	}

	if c, err := load("", filepath.Join(dir, "missing")); err != nil || c.IssuerURL != "" {
		t.Errorf("unset: URL %q, %v; want the start allowed and host management off", c.IssuerURL, err)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	nobody := "http://" + l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	secret := strings.Repeat("0a", issuer.SecretBytes)
	c, err := load(nobody, file("good", secret+"\n"))
	if err != nil {
		t.Fatalf("set, with nothing listening: %v; want the start allowed", err)
	}
	client, err := issuer.New(c.IssuerURL, c.IssuerSecret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.List(context.Background()); !errors.Is(err, issuer.ErrUnavailable) || strings.Contains(err.Error(), secret) {
		t.Errorf("a call: %v; want ErrUnavailable without the secret", err)
	}
	if text := c.LogValue().String(); strings.Contains(text, secret) || !strings.Contains(text, nobody) {
		t.Errorf("the logged configuration is %s; want the address and not the secret", text)
	}

	short, notHex := strings.Repeat("0a", 31), strings.Repeat("0z", 32)
	for name, path := range map[string]string{"missing": filepath.Join(dir, "missing"), "short": file("short", short), "not_hex": file("not_hex", notHex), "a directory": dir} {
		_, err := load(nobody, path)
		if !errors.Is(err, ErrInvalidIssuerSecretFile) || !strings.Contains(err.Error(), EnvIssuerSecretFile) ||
			strings.Contains(err.Error(), short) || strings.Contains(err.Error(), notHex) {
			t.Errorf("%s: %v; want it refused, naming the key and not the content", name, err)
		}
	}
	if _, err := load("http://user:pw@issuer:8083", file("good2", secret)); !errors.Is(err, ErrInvalidIssuerURL) || strings.Contains(err.Error(), "pw") {
		t.Errorf("an address with userinfo: %v; want it refused and not quoted", err)
	}
}
