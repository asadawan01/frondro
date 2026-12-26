package api

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/install"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/installfiles"
)

// publishFiles writes one set of install files into dir, the manifest last, as hostctl does.
func publishFiles(t *testing.T, dir, version string, image, unit []byte) installfiles.Set {
	t.Helper()
	sum := func(data []byte) installfiles.File {
		h := sha256.Sum256(data)
		return installfiles.File{SHA256: hex.EncodeToString(h[:]), Bytes: int64(len(data))}
	}
	set := installfiles.Set{Version: 1, AgentVersion: version, ImageID: "sha256:" + strings.Repeat("0", 64), Image: sum(image), Unit: sum(unit)}
	manifest, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []struct {
		name string
		data []byte
	}{{set.ImageName(), image}, {set.UnitName(), unit}, {"new", manifest}} {
		if err := os.WriteFile(filepath.Join(dir, f.name), f.data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Rename(filepath.Join(dir, "new"), filepath.Join(dir, installfiles.Manifest)); err != nil {
		t.Fatal(err)
	}
	return set
}

// fetch gets one path of the listener at addr, which must show pin, and reads the whole body.
func fetch(t *testing.T, pin, addr, path string) (*http.Response, []byte) {
	t.Helper()
	resp, err := pinnedClient(pin).Get("https://" + addr + path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	return resp, body
}

// TestInstallFiles (spec L2-M5-I09 T5): the listener gives out the script for exactly the files it then serves, a
// new set from the next request on, and says that there is nothing to install when the set is not usable.
func TestInstallFiles(t *testing.T) {
	k := newHostKit(t, noIssuer(t))
	k.installDir = t.TempDir()
	addr := k.listen()
	for i, version := range []string{"v0.2.0-3-gabc1234", "dev"} {
		image, unit := bytes.Repeat([]byte{byte(i), 1, 2, 3}, 40_000), []byte("services: {agent: {}} # "+version+"\n")
		set := publishFiles(t, k.installDir, version, image, unit)
		resp, script := fetch(t, k.central.Pin, addr, installPath)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/x-shellscript; charset=utf-8" ||
			resp.Header.Get("Cache-Control") != "no-store" || resp.Header.Get(HeaderRequestID) == "" {
			t.Errorf("%s: the script: %d %v", version, resp.StatusCode, resp.Header)
		}
		for _, want := range []string{k.central.URL, k.central.Pin, version, set.Image.SHA256, set.Unit.SHA256} {
			if !bytes.Contains(script, []byte("='"+want+"'\n")) {
				t.Errorf("%s: the script lacks %s", version, want)
			}
		}
		if bytes.Contains(script, []byte("='@")) {
			t.Errorf("%s: the script has a value that was not filled in", version)
		}
		for path, want := range map[string]struct {
			contentType string
			data        []byte
		}{installImagePath: {"application/x-tar", image}, installUnitPath: {"application/yaml", unit}} {
			resp, got := fetch(t, k.central.Pin, addr, path)
			if resp.StatusCode != http.StatusOK || resp.ContentLength != int64(len(want.data)) || resp.Header.Get("Content-Type") != want.contentType {
				t.Errorf("%s: %s: %d, %d bytes, %v", version, path, resp.StatusCode, resp.ContentLength, resp.Header)
			}
			if !bytes.Equal(got, want.data) {
				t.Errorf("%s: %s is another file", version, path)
			}
		}
	}

	short := t.TempDir()
	set := publishFiles(t, short, "v1", []byte("image"), []byte("unit"))
	for _, name := range []string{set.ImageName(), set.UnitName()} {
		if err := os.WriteFile(filepath.Join(short, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, dir := range map[string]string{"no setting": "", "no directory": filepath.Join(short, "missing"), "no manifest": t.TempDir(), "short files": short} {
		k.installDir = dir
		addr := k.listen()
		if resp, got := fetch(t, k.central.Pin, addr, installPath); resp.StatusCode != http.StatusOK || !bytes.Equal(got, install.NotReady()) {
			t.Errorf("%s: %d %s; want 200 and the script that says so", name, resp.StatusCode, got)
		}
		for _, path := range []string{installImagePath, installUnitPath} {
			if resp, got := fetch(t, k.central.Pin, addr, path); resp.StatusCode != http.StatusServiceUnavailable || !bytes.Contains(got, []byte(`"install_files_missing"`)) {
				t.Errorf("%s: %s: %d %s; want 503 install_files_missing", name, path, resp.StatusCode, got)
			}
		}
	}
}

// TestImageDownloadLimits (spec L2-M5-I09 T6): eight downloads at a time, each within its two time limits; neither
// readers that stop nor the server's ReadTimeout touch anyone else.
func TestImageDownloadLimits(t *testing.T) {
	k := newHostKit(t, clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"host_id":"host_07","kind":"enroll","jwt":"j"}`)
	})))
	k.installDir = t.TempDir()
	const size = 32 << 20 // far more than the sockets hold, so a reader that stops stops the server too
	publishFiles(t, k.installDir, "v1", make([]byte, size), []byte("unit"))

	// begin asks for the image and reads only the answer's header.
	begin := func(addr string) (*http.Response, net.Conn) {
		t.Helper()
		plain, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		// Small against the image. Not smaller than a loopback segment (64 KiB): Linux would then send a few KiB
		// for each probe of the closed window, and the full download would take minutes.
		_ = plain.(*net.TCPConn).SetReadBuffer(256 << 10)
		conn := tls.Client(plain, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // G402: only the limits matter here
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
		if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: central\r\n\r\n", installImagePath); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		return resp, conn
	}
	allFree := func(name string, e *enroller) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); len(e.files.places) != 0; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d places are still taken", name, len(e.files.places))
			}
		}
	}

	e := newEnroller(k.deps())
	addr := k.listenWith(e.listener(), 0)
	var held []net.Conn
	for i := range maxImageDownloads {
		resp, conn := begin(addr)
		if resp.StatusCode != http.StatusOK || resp.ContentLength != size {
			t.Fatalf("download %d: %d, %d bytes", i+1, resp.StatusCode, resp.ContentLength)
		}
		held = append(held, conn)
	}
	if resp, got := fetch(t, k.central.Pin, addr, installImagePath); resp.StatusCode != http.StatusServiceUnavailable ||
		resp.Header.Get("Retry-After") != "15" || !bytes.Contains(got, []byte(`"busy"`)) {
		t.Errorf("the ninth download: %d, Retry-After %q, %s; want 503 busy, 15", resp.StatusCode, resp.Header.Get("Retry-After"), got)
	}
	if resp, got := fetch(t, k.central.Pin, addr, installUnitPath); resp.StatusCode != http.StatusOK || string(got) != "unit" {
		t.Errorf("the unit meanwhile: %d %s", resp.StatusCode, got)
	}
	resp, err := pinnedClient(k.central.Pin).Post("https://"+addr+enrollPath, "application/json", strings.NewReader(enrollBody(issuer.NewToken().Reveal())))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("an enrollment meanwhile: %d; want 200", resp.StatusCode)
	}
	for _, conn := range held {
		_ = conn.Close()
	}
	allFree("after the readers left", e)

	for _, c := range []struct {
		name         string
		stall, total time.Duration
		read         func(body io.Reader) int64 // how much the client got before it was cut
	}{
		{"a reader that stops", 300 * time.Millisecond, time.Minute, func(io.Reader) int64 { return 0 }},
		{"a slow reader", 20 * time.Second, 700 * time.Millisecond, func(body io.Reader) int64 {
			got := int64(0)
			for {
				n, err := io.CopyN(io.Discard, body, 16<<10)
				if got += n; err != nil {
					return got
				}
				time.Sleep(10 * time.Millisecond)
			}
		}},
	} {
		e := newEnroller(k.deps())
		e.files.stall, e.files.total = c.stall, c.total
		began := time.Now()
		resp, _ := begin(k.listenWith(e.listener(), 0))
		got := make(chan int64, 1)
		go func() { got <- c.read(resp.Body) }()
		allFree(c.name, e)
		if took := time.Since(began); took < min(c.stall, c.total)/2 || took > 8*time.Second {
			t.Errorf("%s was cut after %s; the limits are %s and %s", c.name, took, c.stall, c.total)
		}
		if n := <-got; n >= size {
			t.Errorf("%s got the whole image", c.name)
		}
	}

	// The download lasts longer than the server's ReadTimeout.
	const readTimeout = 300 * time.Millisecond
	e = newEnroller(k.deps())
	slow, _ := begin(k.listenWith(e.listener(), readTimeout))
	first, err := io.CopyN(io.Discard, slow.Body, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * readTimeout)
	rest, err := io.Copy(io.Discard, slow.Body)
	if err != nil || first+rest != size {
		t.Errorf("a download longer than the ReadTimeout: %d of %d bytes, %v", first+rest, size, err)
	}
	allFree("after a slow download", e)
}
