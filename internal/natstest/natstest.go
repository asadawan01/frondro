// Package natstest runs in-process NATS servers for tests: plaintext or TLS-required,
// unauthenticated or in operator mode, with every key, certificate and .creds file minted at run
// time under t.TempDir() (D-78). Static users are gone with L1-M1-X04 (D8). Import it only from *_test.go files (spec L1-M1-I03 D11); A01, B01, X03
// and X04 reuse it. It carries no tests of its own: the tests that import it exercise it.
package natstest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

// Options returns a loopback JetStream server on a random port. Its store directory is made
// here, before Start registers the shutdown, so cleanup stops the server before the directory
// is removed (G3).
func Options(t testing.TB) *server.Options {
	t.Helper()
	return &server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir()}
}

// Start runs a server on o and waits until it accepts connections; cleanup shuts it down.
func Start(t testing.TB, o *server.Options) *server.Server {
	t.Helper()
	s, err := server.NewServer(o)
	if err != nil {
		t.Fatalf("natstest: server options: %v", err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("natstest: server did not start within 10s")
	}
	return s
}

// URL is the server's client address under scheme ("nats" or "tls").
func URL(s *server.Server, scheme string) string {
	return scheme + "://" + s.Addr().String()
}

// PKI is a throwaway CA and a server certificate for nats, localhost, 127.0.0.1 and what NewPKI adds. The CA key
// never leaves memory.
type PKI struct{ CAFile, CertFile, KeyFile string }

// NewPKI writes ECDSA P-256 PEM files under t.TempDir(). ips are more addresses of the server certificate.
func NewPKI(t testing.TB, ips ...net.IP) PKI {
	t.Helper()
	fatal := func(what string, err error) {
		if err != nil {
			t.Fatalf("natstest: %s: %v", what, err)
		}
	}
	serial := func() *big.Int {
		n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
		fatal("serial", err)
		return n
	}
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	fatal("CA key", err)
	caTmpl := &x509.Certificate{
		SerialNumber: serial(), Subject: pkix.Name{CommonName: "natstest CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	fatal("CA certificate", err)
	caCert, err := x509.ParseCertificate(caDER)
	fatal("parse CA", err)
	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	fatal("server key", err)
	srvTmpl := &x509.Certificate{
		SerialNumber: serial(), Subject: pkix.Name{CommonName: "nats"},
		DNSNames: []string{"nats", "localhost"}, IPAddresses: append([]net.IP{net.IPv4(127, 0, 0, 1)}, ips...),
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	fatal("server certificate", err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(srvKey)
	fatal("marshal server key", err)

	dir := t.TempDir()
	p := PKI{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, "server-cert.pem"), KeyFile: filepath.Join(dir, "server-key.pem")}
	for path, block := range map[string]*pem.Block{
		p.CAFile:   {Type: "CERTIFICATE", Bytes: caDER},
		p.CertFile: {Type: "CERTIFICATE", Bytes: srvDER},
		p.KeyFile:  {Type: "PRIVATE KEY", Bytes: keyDER},
	} {
		fatal("write "+filepath.Base(path), os.WriteFile(path, pem.EncodeToMemory(block), 0o600))
	}
	return p
}

// RequireTLS makes o a TLS-required server presenting p's certificate.
func RequireTLS(t testing.TB, o *server.Options, p PKI) {
	t.Helper()
	tc, err := server.GenTLSConfig(&server.TLSConfigOpts{CertFile: p.CertFile, KeyFile: p.KeyFile, Timeout: 5})
	if err != nil {
		t.Fatalf("natstest: TLS config: %v", err)
	}
	o.TLS, o.TLSConfig, o.TLSTimeout = true, tc, 5
}

// Operator is an operator with a SYS and an APP account, held in memory; users are minted into
// APP. Operator mode excludes static Users on the same server.
type Operator struct {
	claims         *jwt.OperatorClaims
	appKP          nkeys.KeyPair
	sysPub, sysJWT string
	appPub, appJWT string
	dir            string
}

// NewOperator mints the operator, SYS and APP (JetStream limits unlimited).
func NewOperator(t testing.TB) *Operator {
	t.Helper()
	fatal := func(what string, err error) {
		if err != nil {
			t.Fatalf("natstest: %s: %v", what, err)
		}
	}
	opKP, err := nkeys.CreateOperator()
	fatal("operator key", err)
	sysKP, err := nkeys.CreateAccount()
	fatal("SYS key", err)
	appKP, err := nkeys.CreateAccount()
	fatal("APP key", err)
	opPub, err := opKP.PublicKey()
	fatal("operator public key", err)
	op := &Operator{appKP: appKP, dir: t.TempDir()}
	op.sysPub, err = sysKP.PublicKey()
	fatal("SYS public key", err)
	op.appPub, err = appKP.PublicKey()
	fatal("APP public key", err)

	op.claims = jwt.NewOperatorClaims(opPub)
	op.claims.Name = "natstest"
	op.claims.SystemAccount = op.sysPub
	_, err = op.claims.Encode(opKP)
	fatal("encode operator", err)
	sys := jwt.NewAccountClaims(op.sysPub)
	sys.Name = "SYS"
	op.sysJWT, err = sys.Encode(opKP)
	fatal("encode SYS", err)
	app := jwt.NewAccountClaims(op.appPub)
	app.Name = "APP"
	app.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
	op.appJWT, err = app.Encode(opKP)
	fatal("encode APP", err)
	return op
}

// Configure puts o in operator mode with SYS and APP in a memory resolver.
func (op *Operator) Configure(o *server.Options) {
	r := &server.MemAccResolver{}
	_ = r.Store(op.sysPub, op.sysJWT) // MemAccResolver.Store cannot fail
	_ = r.Store(op.appPub, op.appJWT)
	o.TrustedOperators = []*jwt.OperatorClaims{op.claims}
	o.SystemAccount = op.sysPub
	o.AccountResolver = r
}

// Creds mints a user of APP holding g (nil = allow all) and writes <dir>/<name>.creds, 0600.
func (op *Operator) Creds(t testing.TB, name string, g *natsgrants.Grants) string {
	t.Helper()
	fatal := func(what string, err error) {
		if err != nil {
			t.Fatalf("natstest: %s %s: %v", what, name, err)
		}
	}
	kp, err := nkeys.CreateUser()
	fatal("user key", err)
	pub, err := kp.PublicKey()
	fatal("user public key", err)
	seed, err := kp.Seed()
	fatal("user seed", err)
	data, err := jwt.FormatUserConfig(op.UserJWT(t, name, pub, g), seed)
	fatal("format", err)
	path := filepath.Join(op.dir, name+".creds")
	fatal("write", os.WriteFile(path, data, 0o600))
	return path
}

// UserJWT mints a user of APP holding g (nil = allow all) for a public key whose seed is held elsewhere.
func (op *Operator) UserJWT(t testing.TB, name, publicKey string, g *natsgrants.Grants) string {
	t.Helper()
	uc := jwt.NewUserClaims(publicKey)
	uc.Name = name
	if g != nil {
		uc.Pub.Allow.Add(g.Publish...)
		uc.Sub.Allow.Add(g.Subscribe...)
		if g.Responses != nil {
			uc.Resp = &jwt.ResponsePermission{MaxMsgs: g.Responses.Max, Expires: g.Responses.TTL}
		}
	}
	userJWT, err := uc.Encode(op.appKP)
	if err != nil {
		t.Fatalf("natstest: encode user %s: %v", name, err)
	}
	return userJWT
}
