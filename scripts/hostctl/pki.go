package main

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/asadawan01/frondro/internal/identitystate"
)

const (
	caCertFile     = "ca.crt"
	caKeyFile      = "ca.key"
	serverCertFile = "server.crt"
	serverKeyFile  = "server.key"
	enrollCertFile = "enroll.crt"
	enrollKeyFile  = "enroll.key"

	// enrollName is the enrollment certificate's one name. Whoever connects to the listener knows it by its key
	// alone (D-386), so nobody checks this name, and it is none under which NATS is reached: agents trust this
	// CA for the NATS address, so any other name would let the listener's key pass for the NATS server (spec
	// L2-M5-I08 D9).
	enrollName = "enrollment.docker-observability.internal"

	pemCertificate = "CERTIFICATE"
	pemPrivateKey  = "PRIVATE KEY"

	// natsPublishAddrEnv is the host address compose publishes nats' 4222 on; pki refuses an
	// unsafe value before any write, so `make up` stops before compose (spec L1-M1-I06 D1).
	natsPublishAddrEnv = "NATS_PUBLISH_ADDR"

	pkiSummary = "create the dev CA once and (re)issue the NATS server and enrollment certificates in " + stateDirEnv
)

var (
	// defaultDNSNames and defaultIPs are always on the server certificate: compose clients dial
	// nats, host tools 127.0.0.1 (spec §6.2).
	defaultDNSNames = []string{"nats", "localhost"}
	defaultIPs      = []net.IP{net.IPv4(127, 0, 0, 1).To4()}

	dnsLabel = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)

	// pkiFiles are the only files pki owns, in write order (§6.3, D8).
	pkiFiles = []struct {
		name string
		mode fs.FileMode
	}{{caKeyFile, identitystate.SecretMode}, {caCertFile, identitystate.PublicMode}, {serverKeyFile, identitystate.SecretMode}, {serverCertFile, identitystate.PublicMode},
		{enrollKeyFile, identitystate.PublicMode}, {enrollCertFile, identitystate.PublicMode}} // the key: D-90, the backend runs as 65532
)

// authority is the loaded or freshly created dev CA.
type authority struct {
	cert *x509.Certificate
	key  crypto.Signer
}

// runPKI is `hostctl pki` (spec §6.4): validate every input, then create the CA once and keep,
// or reissue, the server pair and the enrollment certificate. A reissue replaces the server's key and never
// the enrollment listener's, whose fingerprint is in install commands already shown (spec L2-M5-I08 D7).
func runPKI(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl pki", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env (empty: none)")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl pki [-env-file .env]\n\n%s, from %s and %s.\n"+
			"A reissued enrollment certificate keeps its key %s; its line ends with the key's fingerprint.\n"+
			"It also validates %s (default 127.0.0.1; never 0.0.0.0 or IPv6) and prints it for `make up`.\n\n",
			pkiSummary, stateDirEnv, serverNamesEnv, "<state>/"+pkiDirName+"/"+enrollKeyFile, natsPublishAddrEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl pki: %v\n", err)
		return code
	}
	if flags.NArg() > 0 {
		return fail(2, fmt.Errorf("unexpected arguments %q", flags.Args()))
	}
	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	state, err := resolveStateDir(env)
	if err != nil {
		return fail(2, err)
	}
	extraDNS, extraIPs, err := parseServerNames(env(serverNamesEnv))
	if err != nil {
		return fail(2, err)
	}
	natsAddr, err := parseNATSPublishAddr(env(natsPublishAddrEnv))
	if err != nil {
		return fail(2, err)
	}

	// Every input is valid; nothing was created before this point (D8).
	dir := filepath.Join(state, pkiDirName)
	if err := identitystate.EnsureDir(state); err != nil {
		return fail(1, err)
	}
	if err := identitystate.EnsureDir(dir); err != nil {
		return fail(1, err)
	}
	present, err := lstatFiles(dir)
	if err != nil {
		return fail(1, err)
	}
	enrollKey, err := readEnrollKey(dir, present) // before the CA, so a refused run writes nothing
	if err != nil {
		return fail(1, err)
	}
	t := now()
	ca, caCreated, err := loadOrCreateCA(dir, present, t)
	if err != nil {
		return fail(1, err)
	}
	wantDNS := append(slices.Clone(defaultDNSNames), extraDNS...)
	wantIPs := append(slices.Clone(defaultIPs), extraIPs...)
	leaf, reason, err := checkServer(dir, present, ca, wantDNS, wantIPs, t)
	if err != nil {
		return fail(1, err)
	}
	if reason != "" {
		if leaf, err = issueServer(dir, ca, wantDNS, wantIPs, t); err != nil {
			return fail(1, err)
		}
	}
	enroll, enrollReason, err := convergeEnroll(dir, present, ca, enrollKey, t)
	if err != nil {
		return fail(1, err)
	}
	for _, f := range pkiFiles { // re-asserted even on a no-op run (D5)
		if err := os.Chmod(filepath.Join(dir, f.name), f.mode); err != nil {
			return fail(1, fmt.Errorf("setting the mode of %s/%s: %w", pkiDirName, f.name, err))
		}
	}

	caVerb, serverVerb, enrollVerb := "kept", "kept", "kept"
	if caCreated {
		caVerb = "created"
	}
	if reason != "" {
		serverVerb = "issued (" + reason + ")"
	}
	if enrollReason != "" {
		enrollVerb = "issued (" + enrollReason + ")"
	}
	names := append(slices.Clone(defaultDNSNames), defaultIPs[0].String())
	names = append(names, extraDNS...)
	for _, ip := range extraIPs {
		names = append(names, ip.String())
	}
	summary := fmt.Sprintf("hostctl pki: state directory %s\n"+
		"hostctl pki: CA %s (%s/%s, expires %s)\n"+
		"hostctl pki: server certificate %s (%s/%s, expires %s): %s\n"+
		"hostctl pki: enrollment certificate %s (%s/%s, expires %s): %s\n"+
		"hostctl pki: nats publish address %s\n", // `make up` provisions through it (L1-M1-I06 D3)
		state, caVerb, pkiDirName, caCertFile, ca.cert.NotAfter.UTC().Format(time.DateOnly),
		serverVerb, pkiDirName, serverCertFile, leaf.NotAfter.UTC().Format(time.DateOnly), strings.Join(names, ", "),
		enrollVerb, pkiDirName, enrollCertFile, enroll.NotAfter.UTC().Format(time.DateOnly), pinOf(enroll),
		natsAddr)
	if _, err := io.WriteString(stdout, summary); err != nil {
		return fail(1, fmt.Errorf("writing to stdout: %w", err))
	}
	return 0
}

// parseServerNames parses NATS_TLS_SERVER_NAMES (D1) into the extra SANs: canonical, deduplicated
// against each other and the defaults, sorted. An IP is validated by net.ParseIP; anything else
// must be an ASCII DNS name, validated before it is lowered (gotcha G2).
func parseServerNames(list string) (dns []string, ips []net.IP, err error) {
	seen := map[string]bool{}
	for _, name := range defaultDNSNames {
		seen[name] = true
	}
	for _, ip := range defaultIPs {
		seen[ip.String()] = true
	}
	for _, entry := range strings.Split(list, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if ip := net.ParseIP(entry); ip != nil {
			if v4 := ip.To4(); v4 != nil {
				ip = v4
			}
			if !seen[ip.String()] {
				seen[ip.String()] = true
				ips = append(ips, ip)
			}
			continue
		}
		if !validDNSName(entry) {
			return nil, nil, fmt.Errorf("%s entry %q is neither an IP address nor a DNS name (no scheme, port, wildcard or trailing dot)",
				serverNamesEnv, entry)
		}
		if name := strings.ToLower(entry); !seen[name] {
			seen[name] = true
			dns = append(dns, name)
		}
	}
	slices.Sort(dns)
	slices.SortFunc(ips, func(a, b net.IP) int { return strings.Compare(a.String(), b.String()) })
	return dns, ips, nil
}

// parseNATSPublishAddr validates NATS_PUBLISH_ADDR (spec L1-M1-I06 D1, D8): empty is 127.0.0.1;
// otherwise one IPv4 address, loopback or unicast. 0.0.0.0, broadcast, multicast, link-local and
// every IPv6 form are refused, the IPv4-mapped one included (netip says it is not Is4, G2). Whether
// the host owns the address is Docker's bind to check; that it is on the certificate is documented
// only (D10).
func parseNATSPublishAddr(value string) (netip.Addr, error) {
	if value == "" {
		return netip.AddrFrom4([4]byte{127, 0, 0, 1}), nil
	}
	addr, err := netip.ParseAddr(value)
	if ok := err == nil && addr.Is4() && (addr.IsLoopback() || addr.IsGlobalUnicast()); !ok {
		return netip.Addr{}, fmt.Errorf("%s %q is not one IPv4 address of this host: use 127.0.0.1 or a unicast "+
			"address such as the tailnet IPv4, never 0.0.0.0 or IPv6", natsPublishAddrEnv, value)
	}
	return addr, nil
}

// validDNSName: 1–253 ASCII chars of dot-separated LDH labels, the last not all digits (D1).
func validDNSName(name string) bool {
	if len(name) > 253 {
		return false
	}
	labels := strings.Split(name, ".")
	for _, label := range labels {
		if !dnsLabel.MatchString(label) {
			return false
		}
	}
	return strings.Trim(labels[len(labels)-1], "0123456789") != ""
}

// lstatFiles reports which pki files exist; a non-regular entry is never followed (D8).
func lstatFiles(dir string) (map[string]bool, error) {
	present := map[string]bool{}
	for _, f := range pkiFiles {
		info, err := os.Lstat(filepath.Join(dir, f.name))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case err != nil:
			return nil, fmt.Errorf("inspecting %s/%s: %w", pkiDirName, f.name, err)
		case !info.Mode().IsRegular():
			return nil, fmt.Errorf("%s/%s in %s is not a regular file; hostctl neither follows nor replaces it", pkiDirName, f.name, dir)
		}
		present[f.name] = true
	}
	return present, nil
}

// loadOrCreateCA creates the CA when both files are absent and otherwise loads it, refusing
// (writing nothing) when it is half-present, unusable or due for renewal: the CA is never
// reissued automatically (D7).
func loadOrCreateCA(dir string, present map[string]bool, t time.Time) (authority, bool, error) {
	refuse := func(reason string) error {
		return fmt.Errorf("%s; the CA is never reissued automatically: remove %s to create a new CA, then every client needs the new %s",
			reason, dir, caCertFile)
	}
	switch {
	case !present[caCertFile] && !present[caKeyFile]:
		ca, err := createCA(dir, t)
		return ca, true, err
	case !present[caKeyFile]:
		return authority{}, false, refuse(fmt.Sprintf("%s/%s is missing but %s/%s exists", pkiDirName, caKeyFile, pkiDirName, caCertFile))
	case !present[caCertFile]:
		return authority{}, false, refuse(fmt.Sprintf("%s/%s is missing but %s/%s exists", pkiDirName, caCertFile, pkiDirName, caKeyFile))
	}
	certPEM, err := readState(dir, caCertFile)
	if err != nil {
		return authority{}, false, err
	}
	keyPEM, err := readState(dir, caKeyFile)
	if err != nil {
		return authority{}, false, err
	}
	cert, err := parseCert(certPEM, caCertFile)
	if err != nil {
		return authority{}, false, refuse(err.Error())
	}
	key, err := parseKey(keyPEM, caKeyFile)
	if err != nil {
		return authority{}, false, refuse(err.Error())
	}
	switch {
	case !cert.IsCA || !cert.BasicConstraintsValid:
		return authority{}, false, refuse(fmt.Sprintf("%s/%s is not a CA certificate", pkiDirName, caCertFile))
	case !keyMatches(key, cert):
		return authority{}, false, refuse(fmt.Sprintf("%s/%s does not match %s/%s", pkiDirName, caKeyFile, pkiDirName, caCertFile))
	case cert.NotAfter.Before(t.Add(renewBefore)):
		return authority{}, false, refuse(fmt.Sprintf("%s/%s expires %s, within %s", pkiDirName, caCertFile,
			cert.NotAfter.UTC().Format(time.DateOnly), renewBefore))
	}
	return authority{cert: cert, key: key}, false, nil
}

// createCA writes a new ECDSA P-256 CA, path length 0 (D6), key first (D8).
func createCA(dir string, t time.Time) (authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return authority{}, fmt.Errorf("generating the CA key: %w", err)
	}
	tmpl := &x509.Certificate{ // a nil SerialNumber makes Go generate an RFC 5280 serial (§7 F1)
		Subject:   pkix.Name{CommonName: "docker-observability dev CA"},
		NotBefore: t.Add(-backdate), NotAfter: t.Add(caValidity),
		IsCA: true, BasicConstraintsValid: true, MaxPathLen: 0, MaxPathLenZero: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return authority{}, fmt.Errorf("creating the CA certificate: %w", err)
	}
	cert, err := writePair(dir, caKeyFile, caCertFile, key, der)
	if err != nil {
		return authority{}, err
	}
	return authority{cert: cert, key: key}, nil
}

// checkServer returns the leaf to keep, or why the server pair must be reissued (missing,
// invalid, renewal due, names changed; D7). Only an I/O failure is an error.
func checkServer(dir string, present map[string]bool, ca authority, wantDNS []string, wantIPs []net.IP,
	t time.Time) (*x509.Certificate, string, error) {
	if !present[serverCertFile] || !present[serverKeyFile] {
		return nil, "missing", nil
	}
	certPEM, err := readState(dir, serverCertFile)
	if err != nil {
		return nil, "", err
	}
	keyPEM, err := readState(dir, serverKeyFile)
	if err != nil {
		return nil, "", err
	}
	cert, certErr := parseCert(certPEM, serverCertFile)
	key, keyErr := parseKey(keyPEM, serverKeyFile)
	if certErr != nil || keyErr != nil || !keyMatches(key, cert) {
		return nil, "invalid", nil
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	opts := x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, CurrentTime: t} // G4
	if _, err := cert.Verify(opts); err != nil {
		return nil, "invalid", nil
	}
	if cert.NotAfter.Before(t.Add(renewBefore)) {
		return nil, "renewal due", nil
	}
	if !maps.Equal(sanSet(cert.DNSNames, cert.IPAddresses), sanSet(wantDNS, wantIPs)) {
		return nil, "names changed", nil
	}
	return cert, "", nil
}

// issueServer writes a fresh server key and a ServerAuth-only leaf for the wanted SANs (D6).
func issueServer(dir string, ca authority, wantDNS []string, wantIPs []net.IP, t time.Time) (*x509.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generating the server key: %w", err)
	}
	tmpl := &x509.Certificate{
		Subject:  pkix.Name{CommonName: "nats"},
		DNSNames: wantDNS, IPAddresses: wantIPs,
		NotBefore: t.Add(-backdate), NotAfter: t.Add(serverValidity),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, fmt.Errorf("creating the server certificate: %w", err)
	}
	return writePair(dir, serverKeyFile, serverCertFile, key, der)
}

// readEnrollKey is the enrollment listener's stored key, nil when there is none. An unusable one is refused,
// never replaced: a new key breaks every install command already shown.
func readEnrollKey(dir string, present map[string]bool) (*ecdsa.PrivateKey, error) {
	if !present[enrollKeyFile] {
		return nil, nil
	}
	data, err := readState(dir, enrollKeyFile)
	if err != nil {
		return nil, err
	}
	if signer, err := parseKey(data, enrollKeyFile); err == nil {
		if key, ok := signer.(*ecdsa.PrivateKey); ok && key.Curve == elliptic.P256() {
			return key, nil
		}
	}
	return nil, fmt.Errorf("%s/%s: not one PKCS#8 ECDSA P-256 key in PEM; hostctl never replaces this key: delete the file to have a "+
		"new one made (install commands already shown then stop working)", pkiDirName, enrollKeyFile)
}

// convergeEnroll keeps the enrollment certificate, or issues it for key and returns why. It makes a key only
// when key is nil, and writes that key before the certificate (spec L2-M5-I08 §6.4).
func convergeEnroll(dir string, present map[string]bool, ca authority, key *ecdsa.PrivateKey, t time.Time) (*x509.Certificate, string, error) {
	reason := "new key"
	if key != nil {
		var cert *x509.Certificate
		var err error
		if cert, reason, err = checkEnroll(dir, present, ca, key, t); err != nil || reason == "" {
			return cert, "", err
		}
	} else {
		var err error
		if key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader); err != nil {
			return nil, "", fmt.Errorf("generating the enrollment key: %w", err)
		}
		if err := writeKey(dir, enrollKeyFile, key, identitystate.PublicMode); err != nil {
			return nil, "", err
		}
	}
	tmpl := &x509.Certificate{
		Subject:   pkix.Name{CommonName: "enrollment"},
		DNSNames:  []string{enrollName},
		NotBefore: t.Add(-backdate), NotAfter: t.Add(serverValidity),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, "", fmt.Errorf("creating the enrollment certificate: %w", err)
	}
	cert, err := writeCert(dir, enrollCertFile, der)
	return cert, reason, err
}

// checkEnroll returns the enrollment certificate to keep, or why it must be issued again for key.
func checkEnroll(dir string, present map[string]bool, ca authority, key *ecdsa.PrivateKey, t time.Time) (*x509.Certificate, string, error) {
	if !present[enrollCertFile] {
		return nil, "missing", nil
	}
	data, err := readState(dir, enrollCertFile)
	if err != nil {
		return nil, "", err
	}
	cert, err := parseCert(data, enrollCertFile)
	if err != nil || !keyMatches(key, cert) || !slices.Equal(cert.DNSNames, []string{enrollName}) ||
		len(cert.IPAddresses)+len(cert.EmailAddresses)+len(cert.URIs) > 0 {
		return nil, "invalid", nil
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	opts := x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, CurrentTime: t}
	if _, err := cert.Verify(opts); err != nil {
		return nil, "invalid", nil
	}
	if cert.NotAfter.Before(t.Add(renewBefore)) {
		return nil, "renewal due", nil
	}
	return cert, "", nil
}

// pinOf is the fingerprint by which a client knows cert's key, in curl's --pinnedpubkey form (D-386).
func pinOf(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return "sha256//" + base64.StdEncoding.EncodeToString(sum[:])
}

// writePair writes key (identitystate.SecretMode) and then certificate der.
func writePair(dir, keyName, certName string, key *ecdsa.PrivateKey, der []byte) (*x509.Certificate, error) {
	if err := writeKey(dir, keyName, key, identitystate.SecretMode); err != nil {
		return nil, err
	}
	return writeCert(dir, certName, der)
}

// writeKey writes key as PKCS#8 PEM.
func writeKey(dir, name string, key *ecdsa.PrivateKey, mode fs.FileMode) error {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return fmt.Errorf("encoding %s: %w", name, err)
	}
	return identitystate.WriteAtomic(dir, name, pem.EncodeToMemory(&pem.Block{Type: pemPrivateKey, Bytes: der}), mode)
}

// writeCert writes certificate der (identitystate.PublicMode) and returns it parsed.
func writeCert(dir, certName string, der []byte) (*x509.Certificate, error) {
	if err := identitystate.WriteAtomic(dir, certName, pem.EncodeToMemory(&pem.Block{Type: pemCertificate, Bytes: der}), identitystate.PublicMode); err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("parsing the new %s: %w", certName, err)
	}
	return cert, nil
}

// readState reads one pki file.
func readState(dir, name string) ([]byte, error) {
	data, err := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // G304: hostctl's own state file, Lstat-checked regular
	if err != nil {
		return nil, fmt.Errorf("reading %s/%s: %w", pkiDirName, name, err)
	}
	return data, nil
}

// decodeOne returns the DER of data's single PEM block of blockType.
func decodeOne(data []byte, name, blockType string) ([]byte, error) {
	block, rest := pem.Decode(data)
	if block == nil || block.Type != blockType || len(bytes.TrimSpace(rest)) > 0 {
		return nil, fmt.Errorf("%s/%s does not hold exactly one PEM %s block", pkiDirName, name, blockType)
	}
	return block.Bytes, nil
}

func parseCert(data []byte, name string) (*x509.Certificate, error) {
	der, err := decodeOne(data, name, pemCertificate)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("parsing %s/%s: %w", pkiDirName, name, err)
	}
	return cert, nil
}

// parseKey parses a PKCS#8 private key; the error never carries key bytes.
func parseKey(data []byte, name string) (crypto.Signer, error) {
	der, err := decodeOne(data, name, pemPrivateKey)
	if err != nil {
		return nil, err
	}
	parsed, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, fmt.Errorf("parsing %s/%s: %w", pkiDirName, name, err)
	}
	signer, ok := parsed.(crypto.Signer) // gotcha G5
	if !ok {
		return nil, fmt.Errorf("%s/%s is not a signing key", pkiDirName, name)
	}
	return signer, nil
}

func keyMatches(key crypto.Signer, cert *x509.Certificate) bool {
	pub, ok := key.Public().(interface{ Equal(crypto.PublicKey) bool })
	return ok && pub.Equal(cert.PublicKey)
}

// sanSet is the canonical SAN set compared by D7: DNS names lowered, IPs in net.IP form.
func sanSet(dns []string, ips []net.IP) map[string]bool {
	set := map[string]bool{}
	for _, name := range dns {
		set["DNS:"+strings.ToLower(name)] = true
	}
	for _, ip := range ips {
		set["IP:"+ip.String()] = true
	}
	return set
}
