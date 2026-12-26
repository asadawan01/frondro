// Package enrollment is what a new host needs to know about this central server, and the TLS identity of the
// listener that tells it (spec L2-M5-B12 §6.5).
package enrollment

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

// The settings Load reads through Options; its errors name them. ENROLLMENT_PUBLISH_PORT and NATS_PUBLISH_ADDR
// are what compose publishes, not what the backend listens on.
const (
	EnvPublishPort  = "ENROLLMENT_PUBLISH_PORT"
	EnvPublishAddr  = "NATS_PUBLISH_ADDR"
	EnvTLSCertFile  = "ENROLLMENT_TLS_CERT_FILE"
	EnvTLSKeyFile   = "ENROLLMENT_TLS_KEY_FILE"
	EnvNATSCertFile = "ENROLLMENT_NATS_CERT_FILE"
	EnvCAFile       = "NATS_TLS_CA"
)

// The defaults of the two published values, as in compose.
const (
	DefaultPublishAddr = "127.0.0.1"
	DefaultPublishPort = "8443"
)

// natsPort is the one port the NATS server publishes.
const natsPort = "4222"

// Problem is why a remote host could not connect to this central server; "" means that it could (D9).
type Problem string

// The two problems.
const (
	Loopback         Problem = "loopback"           // NATS_PUBLISH_ADDR is this machine only
	NotOnCertificate Problem = "not_on_certificate" // the agent would refuse the NATS server's certificate
)

// Settings are the four values that a host's agent.env takes from this server.
type Settings struct{ NATSURL, NATSTLSServerName, AgentHeartbeatInterval, LogLevel string }

// Central is the loaded and checked answer to "how does a host reach this server".
type Central struct {
	Certificate tls.Certificate // with its private key: LogValue leaves it out
	NotAfter    time.Time
	URL, Pin    string
	Problem     Problem
	CACert      string // CERTIFICATE blocks only (D31)
	Settings    Settings
}

// LogValue shows what the page shows, and when the certificate ends.
func (c Central) LogValue() slog.Value {
	return slog.GroupValue(slog.String("url", c.URL), slog.String("pin", c.Pin), slog.String("problem", string(c.Problem)),
		slog.Time("not_after", c.NotAfter))
}

// Options are the settings Load reads.
type Options struct {
	PublishAddr, PublishPort        string // "" = 127.0.0.1 and 8443
	CertFile, KeyFile, NATSCertFile string
	CAFile                          string
	Heartbeat                       time.Duration
	LogLevel                        slog.Level
}

// Load reads and checks everything once. It reports every fault, and each one names its setting and never
// what a file holds.
func Load(o Options) (*Central, error) {
	addr, addrErr := publishAddr(o.PublishAddr)
	port, portErr := publishPort(o.PublishPort)
	pair, pairErr := keyPair(o.CertFile, o.KeyFile)
	natsCerts, natsErr := certificates(EnvNATSCertFile, o.NATSCertFile)
	ca, caErr := certificates(EnvCAFile, o.CAFile)
	if err := errors.Join(addrErr, portErr, pairErr, natsErr, caErr); err != nil {
		return nil, err
	}

	c := &Central{
		Certificate: pair, NotAfter: pair.Leaf.NotAfter, Pin: pinOf(pair.Leaf),
		URL: "https://" + net.JoinHostPort(addr.String(), port),
		Settings: Settings{NATSURL: "tls://" + net.JoinHostPort(addr.String(), natsPort), NATSTLSServerName: addr.String(),
			AgentHeartbeatInterval: o.Heartbeat.String(), LogLevel: strings.ToLower(o.LogLevel.String())},
	}
	switch {
	case addr.IsLoopback():
		c.Problem = Loopback
	case natsCerts[0].VerifyHostname(addr.String()) != nil: // the very check the agent will make
		c.Problem = NotOnCertificate
	}
	var text strings.Builder
	for _, cert := range ca {
		_ = pem.Encode(&text, &pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}) // a Builder never fails
	}
	c.CACert = text.String()
	return c, nil
}

// publishAddr is hostctl's rule for NATS_PUBLISH_ADDR: one IPv4 address, loopback or unicast.
func publishAddr(value string) (netip.Addr, error) {
	if value == "" {
		value = DefaultPublishAddr
	}
	addr, err := netip.ParseAddr(value)
	if err != nil || !addr.Is4() || !addr.IsLoopback() && !addr.IsGlobalUnicast() {
		return netip.Addr{}, fmt.Errorf("%s %q: want one IPv4 address of this host, never 0.0.0.0 or IPv6", EnvPublishAddr, value)
	}
	return addr, nil
}

func publishPort(value string) (string, error) {
	if value == "" {
		value = DefaultPublishPort
	}
	n, err := strconv.ParseUint(value, 10, 16)
	if err != nil || n == 0 {
		return "", fmt.Errorf("%s %q: want a port from 1 to 65535", EnvPublishPort, value)
	}
	return strconv.FormatUint(n, 10), nil
}

// keyPair loads the listener's certificate and key. The errors of crypto/tls are replaced: ours name the setting.
func keyPair(certFile, keyFile string) (tls.Certificate, error) {
	certPEM, certErr := readFile(EnvTLSCertFile, certFile)
	keyPEM, keyErr := readFile(EnvTLSKeyFile, keyFile)
	if err := errors.Join(certErr, keyErr); err != nil {
		return tls.Certificate{}, err
	}
	if _, err := parseCertificates(EnvTLSCertFile, certPEM); err != nil {
		return tls.Certificate{}, err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("%s: not the private key of the certificate in %s", EnvTLSKeyFile, EnvTLSCertFile)
	}
	return pair, nil
}

// certificates reads the certificates of a PEM file, at least one. Other blocks, a private key included, are left out.
func certificates(key, path string) ([]*x509.Certificate, error) {
	data, err := readFile(key, path)
	if err != nil {
		return nil, err
	}
	return parseCertificates(key, data)
}

func parseCertificates(key string, data []byte) ([]*x509.Certificate, error) {
	var out []*x509.Certificate
	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%s: a certificate in the file cannot be parsed", key)
		}
		out = append(out, cert)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: the file holds no PEM certificate", key)
	}
	return out, nil
}

func readFile(key, path string) ([]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("%s is required", key)
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: the operator names the file
	if err != nil {
		return nil, fmt.Errorf("%s: the file is missing or cannot be read", key)
	}
	return data, nil
}

// pinOf is the fingerprint by which a host knows the listener's key, in the form of curl's --pinnedpubkey.
func pinOf(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return "sha256//" + base64.StdEncoding.EncodeToString(sum[:])
}
