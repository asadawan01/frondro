package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/internal/natstest"
)

const day = 24 * time.Hour

// TestPKIServerNames: the leaf's SANs are exactly the defaults plus the canonical
// NATS_TLS_SERVER_NAMES entries, IPs as IP SANs, each verifying against ca.crt and an unlisted
// name not; the profile is a ServerAuth-only P-256 leaf under a path-length-0 CA (AC2, AC5).
func TestPKIServerNames(t *testing.T) {
	for _, tc := range []struct {
		name, names      string
		wantDNS, wantIPs []string
	}{
		{"default", "", []string{"localhost", "nats"}, []string{"127.0.0.1"}},
		{"extras", " box.tailnet.ts.net, 100.64.0.7 ,,NATS, fd7a:115c::5,127.0.0.1 ",
			[]string{"box.tailnet.ts.net", "localhost", "nats"}, []string{"100.64.0.7", "127.0.0.1", "fd7a:115c::5"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			t.Setenv("NATS_TLS_SERVER_NAMES", tc.names)
			mustRun(t, "pki", "-env-file", "")
			state := filepath.Join(root, ".hostctl")

			l := leaf(t, state)
			gotDNS, gotIPs := slices.Sorted(slices.Values(l.DNSNames)), []string{}
			for _, ip := range l.IPAddresses {
				gotIPs = append(gotIPs, ip.String())
			}
			if slices.Sort(gotIPs); !slices.Equal(gotDNS, tc.wantDNS) || !slices.Equal(gotIPs, tc.wantIPs) {
				t.Errorf("SANs DNS %q IP %q; want DNS %q IP %q", gotDNS, gotIPs, tc.wantDNS, tc.wantIPs)
			}
			for _, name := range append(slices.Clone(tc.wantDNS), tc.wantIPs...) {
				if err := verifyName(t, state, name); err != nil {
					t.Errorf("%s does not verify against ca.crt: %v", name, err)
				}
			}
			if verifyName(t, state, "wrong.invalid") == nil {
				t.Error("wrong.invalid verifies; an unlisted name must not")
			}
			pub, isEC := l.PublicKey.(*ecdsa.PublicKey)
			if !slices.Equal(l.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}) || l.IsCA || !isEC || pub.Curve != elliptic.P256() {
				t.Errorf("leaf EKU %v, IsCA %v, P-256 %v; want ServerAuth only, not a CA, P-256", l.ExtKeyUsage, l.IsCA, isEC)
			}
			caPEM, err := os.ReadFile(filepath.Join(state, "pki", "ca.crt")) //nolint:gosec // G304: the test's own state directory
			if err != nil {
				t.Fatal(err)
			}
			if block, rest := pem.Decode(caPEM); block == nil || block.Type != "CERTIFICATE" || len(strings.TrimSpace(string(rest))) > 0 {
				t.Error("ca.crt must hold exactly one PEM CERTIFICATE block")
			}
			if ca := readCertFile(t, filepath.Join(state, "pki", "ca.crt")); !ca.IsCA || ca.MaxPathLen != 0 || !ca.MaxPathLenZero {
				t.Errorf("CA IsCA %v MaxPathLen %d MaxPathLenZero %v; want a CA with path length 0", ca.IsCA, ca.MaxPathLen, ca.MaxPathLenZero)
			}
		})
	}
}

// TestPKIRejectsInvalidNames: one row per validator branch (bad characters; an all-digit last
// label, i.e. a truncated IP). Exit 2 naming the entry, nothing created (AC2, D1, D8).
func TestPKIRejectsInvalidNames(t *testing.T) {
	for _, entry := range []string{"nats:4222", "100.64.0"} {
		t.Run(entry, func(t *testing.T) {
			root := setup(t)
			t.Setenv("NATS_TLS_SERVER_NAMES", "good.example,"+entry)
			before := snapshot(t, root)
			code, out, errOut := runTool(t, "pki", "-env-file", "")
			if code != 2 || out != "" || !strings.Contains(errOut, strconv.Quote(entry)) {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 2 naming %q", code, out, errOut, entry)
			}
			if !maps.Equal(before, snapshot(t, root)) {
				t.Error("an invalid entry still created files")
			}
		})
	}
}

// TestPKINATSPublishAddr (L1-M1-I06 AC2; D1, D8, D10): pki is where `make up` refuses an unsafe
// NATS_PUBLISH_ADDR, exit 2 before any write; a valid one is printed for `make up` to provision
// through, whether or not it is on the certificate.
func TestPKINATSPublishAddr(t *testing.T) {
	for _, tc := range []struct{ name, value, want string }{ // want "" = refused
		{"unset_is_loopback", "", "127.0.0.1"},
		{"tailnet_ipv4_accepted", "100.64.0.7", "100.64.0.7"},
		{"all_interfaces_refused", "0.0.0.0", ""},
		{"ipv6_any_refused", "::", ""},
		{"ipv4_mapped_refused", "::ffff:192.0.2.10", ""}, // net.IP.To4 would accept it (G2)
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			t.Setenv("NATS_PUBLISH_ADDR", tc.value)
			before := snapshot(t, root)
			code, out, errOut := runTool(t, "pki", "-env-file", "")
			if tc.want != "" {
				if line := "hostctl pki: nats publish address " + tc.want + "\n"; code != 0 || !strings.Contains(out, line) {
					t.Errorf("exit %d, stdout %q, stderr %q; want exit 0 and the line %q", code, out, errOut, line)
				}
				return
			}
			if code != 2 || out != "" || !strings.Contains(errOut, "NATS_PUBLISH_ADDR "+strconv.Quote(tc.value)) {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 2 naming NATS_PUBLISH_ADDR %q", code, out, errOut, tc.value)
			}
			if !maps.Equal(before, snapshot(t, root)) {
				t.Error("a refused NATS_PUBLISH_ADDR still created files")
			}
		})
	}
}

// TestPKIRerunKeepsCA: the same set in another order, case or with duplicates is a no-op; a
// changed set reissues only the server pair, under the unchanged CA (AC3, AC1).
func TestPKIRerunKeepsCA(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	t.Setenv("NATS_TLS_SERVER_NAMES", "b.example,10.0.0.9")
	if out := mustRun(t, "pki", "-env-file", ""); !strings.Contains(out, "CA created") || !strings.Contains(out, "issued (missing)") {
		t.Errorf("first run printed %q; want CA created and the server certificate issued (missing)", out)
	}
	first := snapshot(t, state)

	t.Setenv("NATS_TLS_SERVER_NAMES", " 10.0.0.9 ,B.EXAMPLE,nats,b.example")
	out := mustRun(t, "pki", "-env-file", "")
	if !maps.Equal(first, snapshot(t, state)) || strings.Count(out, " kept ") != 3 {
		t.Errorf("an equivalent name list changed the state directory or was not reported kept three times: %q", out)
	}

	t.Setenv("NATS_TLS_SERVER_NAMES", "b.example")
	if out := mustRun(t, "pki", "-env-file", ""); !strings.Contains(out, "issued (names changed)") {
		t.Errorf("changed names printed %q; want issued (names changed)", out)
	}
	third := snapshot(t, state)
	for file, wantSame := range map[string]bool{"pki/ca.crt": true, "pki/ca.key": true, "pki/server.crt": false, "pki/server.key": false,
		"pki/enroll.crt": true, "pki/enroll.key": true} {
		if (first[file] == third[file]) != wantSame {
			t.Errorf("%s unchanged = %v; want %v (only the server pair is reissued)", file, !wantSame, wantSame)
		}
	}
	l := leaf(t, state)
	if got := slices.Sorted(slices.Values(l.DNSNames)); !slices.Equal(got, []string{"b.example", "localhost", "nats"}) ||
		len(l.IPAddresses) != 1 || l.IPAddresses[0].String() != "127.0.0.1" {
		t.Errorf("reissued SANs DNS %q IP %v; want the defaults plus b.example only", got, l.IPAddresses)
	}
	if err := verifyName(t, state, "b.example"); err != nil {
		t.Errorf("the reissued leaf does not verify against the kept CA: %v", err)
	}
}

// TestPKIRepairsServer: a missing, unchained or renewal-due server pair is reissued with a fresh
// key that chains to the current CA; the CA is recreated only when both its files are absent (AC3).
func TestPKIRepairsServer(t *testing.T) {
	t0 := time.Now()
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, state string)
		newCA  bool
		report string
	}{
		{"server_key_deleted", func(t *testing.T, state string) {
			if err := os.Remove(filepath.Join(state, "pki", "server.key")); err != nil {
				t.Fatal(err)
			}
		}, false, "issued (missing)"},
		{"ca_deleted", func(t *testing.T, state string) {
			for _, f := range []string{"ca.crt", "ca.key"} {
				if err := os.Remove(filepath.Join(state, "pki", f)); err != nil {
					t.Fatal(err)
				}
			}
		}, true, "issued (invalid)"},
		{"renewal_due", func(t *testing.T, _ string) { setNow(t, t0.Add(serverValidity-20*day)) }, false, "issued (renewal due)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			state := filepath.Join(root, ".hostctl")
			setNow(t, t0)
			mustRun(t, "pki", "-env-file", "")
			before, oldLeaf := snapshot(t, state), leaf(t, state)

			tc.mutate(t, state)
			if out := mustRun(t, "pki", "-env-file", ""); !strings.Contains(out, tc.report) {
				t.Errorf("printed %q; want %q", out, tc.report)
			}
			after := snapshot(t, state)
			if after["pki/server.crt"] == before["pki/server.crt"] || after["pki/server.key"] == before["pki/server.key"] {
				t.Error("the server pair was not reissued with a fresh key")
			}
			if _, err := tls.X509KeyPair([]byte(after["pki/server.crt"]), []byte(after["pki/server.key"])); err != nil {
				t.Errorf("the reissued pair does not load: %v", err)
			}
			if err := verifyName(t, state, "nats"); err != nil {
				t.Errorf("the reissued leaf does not chain to the current ca.crt: %v", err)
			}
			if caKept := after["pki/ca.crt"] == before["pki/ca.crt"] && after["pki/ca.key"] == before["pki/ca.key"]; caKept == tc.newCA {
				t.Errorf("CA kept = %v; want %v", caKept, !tc.newCA)
			}
			if tc.newCA {
				roots := x509.NewCertPool()
				roots.AddCert(readCertFile(t, filepath.Join(state, "pki", "ca.crt")))
				if _, err := oldLeaf.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: now()}); err == nil {
					t.Error("the old leaf chains to the new CA; the test premise is broken")
				}
			}
			if tc.name == "renewal_due" && !leaf(t, state).NotAfter.After(oldLeaf.NotAfter) {
				t.Error("the renewed leaf does not outlive the old one")
			}
		})
	}
}

// TestPKIRefusesBrokenCA: a half-present or renewal-due CA exits 1, names pki/ and the remedy,
// and changes nothing, not even a changed name list (AC3, D7).
func TestPKIRefusesBrokenCA(t *testing.T) {
	t0 := time.Now()
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, state string)
	}{
		{"ca_key_deleted", func(t *testing.T, state string) {
			if err := os.Remove(filepath.Join(state, "pki", "ca.key")); err != nil {
				t.Fatal(err)
			}
			t.Setenv("NATS_TLS_SERVER_NAMES", "changed.example")
		}},
		{"ca_renewal_due", func(t *testing.T, _ string) { setNow(t, t0.Add(caValidity-20*day)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			state := filepath.Join(root, ".hostctl")
			setNow(t, t0)
			mustRun(t, "pki", "-env-file", "")
			tc.mutate(t, state)
			before := snapshot(t, root)
			code, out, errOut := runTool(t, "pki", "-env-file", "")
			if code != 1 || out != "" || !strings.Contains(errOut, "pki/ca.") ||
				!strings.Contains(errOut, "remove "+filepath.Join(state, "pki")) {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 1 naming pki/ca.* and the remedy", code, out, errOut)
			}
			if !maps.Equal(before, snapshot(t, root)) {
				t.Error("a refused CA still changed the state directory")
			}
			if _, err := os.Stat(filepath.Join(state, "pki", "ca.key")); tc.name == "ca_key_deleted" && !errors.Is(err, fs.ErrNotExist) {
				t.Error("ca.key was recreated")
			}
		})
	}
}

// TestPKIServesNATSOverTLS: the pinned nats-server serves the pair, and nats.go verifies it by IP
// and by every DNS name, and refuses an unlisted one (AC2; invariant 10).
func TestPKIServesNATSOverTLS(t *testing.T) {
	root := setup(t)
	t.Setenv("NATS_TLS_SERVER_NAMES", "box.example.test")
	mustRun(t, "pki", "-env-file", "")
	dir := filepath.Join(root, ".hostctl", "pki")
	o := natstest.Options(t)
	natstest.RequireTLS(t, o, natstest.PKI{CAFile: filepath.Join(dir, "ca.crt"),
		CertFile: filepath.Join(dir, "server.crt"), KeyFile: filepath.Join(dir, "server.key")})
	url := natstest.URL(natstest.Start(t, o), "tls")
	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.crt")) //nolint:gosec // G304: the test's own state directory
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(caPEM) {
		t.Fatalf("ca.crt: %v", err)
	}

	for _, name := range []string{"", "nats", "localhost", "box.example.test", "wrong.invalid"} {
		nc, err := nats.Connect(url, nats.Secure(&tls.Config{RootCAs: roots, ServerName: name, MinVersion: tls.VersionTLS12}),
			nats.Timeout(5*time.Second), nats.MaxReconnects(0))
		if nc != nil {
			nc.Close()
		}
		var verifyErr *tls.CertificateVerificationError
		switch {
		case name == "wrong.invalid" && !errors.As(err, &verifyErr):
			t.Errorf("ServerName %q: err %v; want a certificate verification failure", name, err)
		case name != "wrong.invalid" && err != nil:
			t.Errorf("ServerName %q (empty = the URL's IP): %v", name, err)
		}
	}
}

// TestPKIEnrollment (L2-M5-I08 T6): whatever makes pki issue the enrollment certificate again, its key and so
// its printed pin stay; an unusable key is refused; the certificate cannot pass for the NATS server (AC4).
func TestPKIEnrollment(t *testing.T) {
	t0 := time.Now()
	pinLine := regexp.MustCompile(`(?m)^hostctl pki: enrollment certificate (.+) \(pki/enroll\.crt, expires [0-9-]{10}\): (sha256//\S{44})$`)
	remove := func(files ...string) func(*testing.T, string) {
		return func(t *testing.T, state string) {
			for _, f := range files {
				if err := os.Remove(filepath.Join(state, "pki", f)); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for _, tc := range []struct {
		name    string
		mutate  func(t *testing.T, state string)
		outcome string // "" = refused
	}{
		{"renewal_due", func(t *testing.T, _ string) { setNow(t, t0.Add(serverValidity-20*day)) }, "issued (renewal due)"},
		{"ca_replaced", remove("ca.crt", "ca.key"), "issued (invalid)"},
		{"cut_off", remove("enroll.crt"), "issued (missing)"},
		{"key_invalid", func(t *testing.T, state string) {
			remove("ca.crt", "ca.key")(t, state)
			if err := os.WriteFile(filepath.Join(state, "pki", "enroll.key"), []byte("torn-content\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := setup(t)
			state := filepath.Join(root, ".hostctl")
			setNow(t, t0)
			t.Setenv("NATS_TLS_SERVER_NAMES", "100.64.0.7")
			first := pinLine.FindStringSubmatch(mustRun(t, "pki", "-env-file="))
			if first == nil || first[1] != "issued (new key)" {
				t.Fatalf("the first run's enrollment line: %q", first)
			}
			tc.mutate(t, state)
			before := snapshot(t, state)
			if tc.outcome == "" {
				code, out, errOut := runTool(t, "pki", "-env-file=")
				if code != 1 || out != "" || !strings.HasPrefix(errOut, "hostctl pki: pki/enroll.key: ") ||
					!strings.Contains(errOut, "never replaces this key: delete the file") || strings.Contains(errOut, "torn-content") {
					t.Errorf("exit %d, stdout %q, stderr %q; want exit 1 naming the file and the remedy, never its content", code, out, errOut)
				}
				if !maps.Equal(before, snapshot(t, state)) {
					t.Error("a refused key still changed the state directory")
				}
				return
			}

			out := mustRun(t, "pki", "-env-file=")
			again := pinLine.FindStringSubmatch(out)
			if again == nil || again[1] != tc.outcome {
				t.Fatalf("printed %q; want the enrollment certificate %s", out, tc.outcome)
			}
			after := snapshot(t, state)
			if after["pki/enroll.key"] != before["pki/enroll.key"] || after["pki/enroll.crt"] == before["pki/enroll.crt"] {
				t.Error("want a new certificate for the unchanged key")
			}
			cert := readCertFile(t, filepath.Join(state, "pki", "enroll.crt"))
			sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
			if pin := "sha256//" + base64.StdEncoding.EncodeToString(sum[:]); again[2] != pin || first[2] != pin {
				t.Errorf("printed pins %s, then %s; want the certificate's %s both times", first[2], again[2], pin)
			}
			roots := x509.NewCertPool()
			roots.AddCert(readCertFile(t, filepath.Join(state, "pki", "ca.crt")))
			verify := func(name string) error {
				_, err := cert.Verify(x509.VerifyOptions{DNSName: name, Roots: roots, CurrentTime: now()})
				return err
			}
			if err := verify("enrollment.docker-observability.internal"); err != nil {
				t.Errorf("the certificate does not chain to the current CA: %v", err)
			}
			if tc.name != "renewal_due" {
				return
			}
			if !slices.Equal(cert.DNSNames, []string{"enrollment.docker-observability.internal"}) || len(cert.IPAddresses) > 0 {
				t.Errorf("names %q %v; want the one fixed name", cert.DNSNames, cert.IPAddresses)
			}
			for _, name := range []string{"nats", "localhost", "127.0.0.1", "100.64.0.7"} {
				var wrongName x509.HostnameError
				if err := verify(name); !errors.As(err, &wrongName) || verifyName(t, state, name) != nil {
					t.Errorf("%s: %v; want it on the NATS server certificate only", name, err)
				}
			}
		})
	}
}
