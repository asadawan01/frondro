package api

import (
	"bufio"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
)

func pinOfCert(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return "sha256//" + base64.StdEncoding.EncodeToString(sum[:])
}

// enrollFrom sends one enrollment from address to h.
func enrollFrom(h http.Handler, address, contentType, body string) (status int, answer, retryAfter string) {
	req := httptest.NewRequest(http.MethodPost, enrollPath, strings.NewReader(body))
	req.RemoteAddr = net.JoinHostPort(address, "50000")
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Forwarded-For", "203.0.113.9") // never believed
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, strings.TrimSpace(rec.Body.String()), rec.Header().Get("Retry-After")
}

func enrollBody(token string) string { return fmt.Sprintf(`{"token":%q,"publicKey":"UABC"}`, token) }

// TestEnrollAnswers (T6): every refusal and failure of the enroll route is exactly one of §6.3's rows. A bad
// token gets the same bytes whatever is wrong with it, and no text of the issuer's gets out (AC2).
func TestEnrollAnswers(t *testing.T) {
	const marker = "marker-of-the-issuer"
	says := func(code issuer.Code) *issuer.Client {
		return clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code.Status())
			_ = json.NewEncoder(w).Encode(issuer.ErrorBody{Error: issuer.Error{Code: code, Message: marker}})
		}))
	}
	closes := clientOf(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	hollow := clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{}`) }))
	good := enrollBody(issuer.NewToken().Reveal())
	const jsonType, refusedToken = "application/json", `{"version":1,"error":"token_refused","tokenUnused":false}` //nolint:gosec // G101: an answer, not a credential

	for _, r := range []struct {
		name              string
		client            *issuer.Client
		problem           enrollment.Problem
		contentType, body string
		status            int
		want, retryAfter  string
		outcome           any // of the one action line; nil: none
	}{
		{"media type", says(issuer.CodeInternal), "", "text/plain", good, 415, `{"version":1,"error":"unsupported_media_type","tokenUnused":true}`, "", nil},
		{"unknown field", says(issuer.CodeInternal), "", jsonType, `{"token":"a","publicKey":"b","seed":"c"}`, 400, `{"version":1,"error":"bad_request","tokenUnused":true}`, "", nil},
		{"no public key", says(issuer.CodeInternal), "", jsonType, `{"token":"a"}`, 400, `{"version":1,"error":"bad_request","tokenUnused":true}`, "", nil},
		{"not set up", says(issuer.CodeInternal), enrollment.Loopback, jsonType, good, 409, `{"version":1,"error":"central_not_set_up","tokenUnused":true}`, "", "refused"},
		{"malformed token", says(issuer.CodeInternal), "", jsonType, enrollBody("obs_enroll_x"), 403, refusedToken, "", "refused"},
		{"empty token", says(issuer.CodeInternal), "", jsonType, enrollBody(""), 403, refusedToken, "", "refused"},
		{"refused token", says(issuer.CodeTokenRefused), "", jsonType, good, 403, refusedToken, "", "refused"},
		{"public key", says(issuer.CodeInvalidRequest), "", jsonType, good, 400, `{"version":1,"error":"invalid_public_key","tokenUnused":true}`, "", "refused"},
		{"key in use", says(issuer.CodeKeyInUse), "", jsonType, good, 409, `{"version":1,"error":"key_in_use","tokenUnused":true}`, "", "refused"},
		{"issuer busy", says(issuer.CodeBusy), "", jsonType, good, 503, `{"version":1,"error":"busy","tokenUnused":true}`, "5", "refused"},
		{"never reached", noIssuer(t), "", jsonType, good, 503, `{"version":1,"error":"issuer_unavailable","tokenUnused":true}`, "5", "failed"},
		{"connection lost", closes, "", jsonType, good, 503, `{"version":1,"error":"outcome_unknown","tokenUnused":false}`, "", "unknown"},
		{"hollow answer", hollow, "", jsonType, good, 503, `{"version":1,"error":"outcome_unknown","tokenUnused":false}`, "", "unknown"},
		{"failed inside", says(issuer.CodeStateInvalid), "", jsonType, good, 503, `{"version":1,"error":"outcome_unknown","tokenUnused":false}`, "", "unknown"},
	} {
		k := newHostKit(t, r.client)
		k.central.Problem = r.problem
		status, got, retryAfter := enrollFrom(NewEnrollHandler(k.deps()), "192.0.2.4", r.contentType, r.body)
		if status != r.status || got != r.want || retryAfter != r.retryAfter {
			t.Errorf("%s: %d %s, Retry-After %q; want %d %s, %q", r.name, status, got, retryAfter, r.status, r.want, r.retryAfter)
		}
		lines := k.logs.records("host management")
		if r.outcome == nil && len(lines) != 0 || r.outcome != nil && (len(lines) != 1 || lines[0]["outcome"] != r.outcome ||
			lines[0]["remote_addr"] != "192.0.2.4" || lines[0]["user_id"] != nil || lines[0]["host_id"] != nil) {
			t.Errorf("%s: the action lines are %v; want the outcome %v", r.name, lines, r.outcome)
		}
		if strings.Contains(k.logs.String(), marker) || strings.Contains(k.logs.String(), issuer.TokenPrefix) {
			t.Errorf("%s: a line holds the issuer's message or a token", r.name)
		}
	}
}

// TestEnrollListenerServesNothingElse (T7): over real TLS the listener answers 404 to every path but its four,
// speaks HTTP/1.1 only and logs nothing of what a request holds; the enroll route is not on the API (AC1).
func TestEnrollListenerServesNothingElse(t *testing.T) {
	k := newHostKit(t, noIssuer(t))
	addr := k.listen()
	config := func(protocols ...string) *tls.Config {
		return &tls.Config{InsecureSkipVerify: true, NextProtos: protocols} //nolint:gosec // G402: the test compares the pin
	}
	marker := issuer.NewToken().Reveal()
	send := func(conn net.Conn, method, target string) *http.Response { // raw, so that no client cleans the path
		t.Helper()
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		if _, err := fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: central\r\nX-Token: %s\r\n\r\n", method, target, marker); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("%s %s: %v", method, target, err)
		}
		_ = resp.Body.Close()
		return resp
	}
	request := func(method, target string) *http.Response {
		t.Helper()
		conn, err := tls.Dial("tcp", addr, config())
		if err != nil {
			t.Fatal(err)
		}
		if got := pinOfCert(conn.ConnectionState().PeerCertificates[0]); got != k.central.Pin {
			t.Errorf("the listener shows the pin %s; want %s", got, k.central.Pin)
		}
		return send(conn, method, target)
	}

	targets := [][2]string{{"OPTIONS", "*"}, {"POST", "//api/v1/agents/enroll"}, {"POST", "/api/v1/agents/enroll/"}, {"POST", "/a/../api/v1/agents/enroll"},
		{"GET", "/"}, {"GET", "/health/live"}, {"GET", "/metrics"}, {"POST", "/mcp"}, {"POST", "/api/v1/auth/login"}, {"POST", "/api/v1/auth/logout"},
		{"POST", "/centrifugo/subscribe"}, {"POST", "/centrifugo/sub_refresh"}, {"GET", "/" + marker}, {"GET", "/?token=" + marker},
		{"GET", "/install/"}, {"GET", "/install/agent-image.tar/"}, {"GET", "/install/install.json"}, {"GET", "//install"}, {"GET", "/a/../install"},
		{"GET", "/install/../install"}, {"GET", "/INSTALL"}}
	for _, route := range protectedRoutes(Deps{}) {
		method, path := requestFor(route.pattern, "host_01")
		targets = append(targets, [2]string{method, path})
	}
	for _, target := range targets {
		if resp := request(target[0], target[1]); resp.StatusCode != http.StatusNotFound || resp.Header.Get("Location") != "" {
			t.Errorf("%s %s: %d; want 404", target[0], target[1], resp.StatusCode)
		}
	}
	if resp := request(http.MethodGet, enrollPath); resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") != http.MethodPost || !resp.Close {
		t.Errorf("GET on the enroll path: %d, Allow %q, close %v; want 405, POST and no keep-alive", resp.StatusCode, resp.Header.Get("Allow"), resp.Close)
	}
	for _, path := range []string{installPath, installImagePath, installUnitPath} {
		for _, method := range []string{http.MethodPost, http.MethodHead} {
			if resp := request(method, path); resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") != http.MethodGet {
				t.Errorf("%s %s: %d, Allow %q; want 405 and GET", method, path, resp.StatusCode, resp.Header.Get("Allow"))
			}
		}
	}
	if conn, err := tls.Dial("tcp", addr, config("h2")); err == nil {
		_ = conn.Close()
		t.Error("a client that speaks only HTTP/2 was accepted")
	}
	plain, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if resp := send(plain, http.MethodGet, "/"+marker); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("plain HTTP: %d; want 400", resp.StatusCode)
	}
	if n := len(k.logs.records("host management")); n != 0 {
		t.Errorf("%d action lines; want none", n)
	}
	text := strings.TrimSpace(k.logs.String())
	if status, _ := k.admin(http.MethodPost, enrollPath, enrollBody(marker)); status != http.StatusNotFound {
		t.Errorf("the API answers %d on the enroll path; want 404", status)
	}
	if strings.Contains(text+k.logs.String(), marker) {
		t.Error("a log line holds the token that was sent in the wrong place")
	}
	handshakes := 0
	for _, line := range strings.Split(text, "\n") {
		got := map[string]any{}
		if json.Unmarshal([]byte(line), &got) != nil || got["level"] != "DEBUG" {
			t.Errorf("the log line %s; want JSON at debug level", line)
		}
		if got["msg"] == "enrollment listener" {
			handshakes++
		}
	}
	if handshakes == 0 {
		t.Error("the failed handshakes wrote no structured line")
	}
}

// TestEnrollLimits (T8): one address cannot use up the listener for the others, the table of addresses is
// bounded, and at most four redemptions run at once (AC2).
func TestEnrollLimits(t *testing.T) {
	var calls atomic.Int32
	hold := make(chan struct{})
	var holding atomic.Bool
	k := newHostKit(t, clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		if holding.Load() {
			<-hold
		}
		_, _ = io.WriteString(w, `{"host_id":"host_07","kind":"enroll","jwt":"j"}`)
	})))
	e := newEnroller(k.deps())
	now := time.Now()
	e.rate.now = func() time.Time { return now }
	h := e.listener()
	body := enrollBody(issuer.NewToken().Reveal())
	try := func(address string) (int, string) {
		status, answer, retryAfter := enrollFrom(h, address, "application/json", body)
		return status, answer + retryAfter
	}
	const overRate, busy = `{"version":1,"error":"rate_limited","tokenUnused":true}3`, `{"version":1,"error":"busy","tokenUnused":true}5`

	for i := range enrollBurst {
		if status, answer := try("192.0.2.1"); status != http.StatusOK {
			t.Fatalf("request %d: %d %s; want 200", i+1, status, answer)
		}
	}
	if status, answer := try("::ffff:192.0.2.1"); status != http.StatusTooManyRequests || answer != overRate || calls.Load() != enrollBurst {
		t.Errorf("request 21, from the same address as IPv6: %d %s after %d calls; want 429 %s and no call", status, answer, calls.Load(), overRate)
	}
	if status, _ := try("192.0.2.2"); status != http.StatusOK {
		t.Errorf("another address: %d; want 200", status)
	}
	now = now.Add(enrollInterval)
	one, _ := try("192.0.2.1")
	if two, _ := try("192.0.2.1"); one != http.StatusOK || two != http.StatusTooManyRequests {
		t.Errorf("3 s later: %d and %d; want one more request", one, two)
	}

	for i := range enrollMaxAddresses { // the two above are in the table too, so the last ones find it full
		e.rate.allow(peerAddress(fmt.Sprintf("10.1.%d.%d:1", i/256, i%256)))
	}
	if status, _ := try("192.0.2.3"); status != http.StatusTooManyRequests || len(e.rate.buckets) != enrollMaxAddresses {
		t.Errorf("a new address with %d busy ones: %d; want 429", len(e.rate.buckets), status)
	}
	now = now.Add(enrollBurst * enrollInterval)
	if status, _ := try("192.0.2.3"); status != http.StatusOK || len(e.rate.buckets) != 1 {
		t.Errorf("after they are idle: %d with %d addresses; want 200 and the new one alone", status, len(e.rate.buckets))
	}

	holding.Store(true)
	before, ended := calls.Load(), make(chan int, maxRedemptions)
	for i := range maxRedemptions {
		go func() {
			status, _ := try(fmt.Sprintf("192.0.2.%d", 10+i))
			ended <- status
		}()
	}
	for deadline := time.Now().Add(10 * time.Second); calls.Load() < before+maxRedemptions; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("only %d redemptions reached the issuer", calls.Load()-before)
		}
	}
	if status, answer := try("192.0.2.20"); status != http.StatusServiceUnavailable || answer != busy {
		t.Errorf("the fifth redemption: %d %s; want 503 %s", status, answer, busy)
	}
	holding.Store(false)
	hold <- struct{}{}
	if status := <-ended; status != http.StatusOK {
		t.Errorf("a held redemption: %d; want 200", status)
	}
	if status, answer := try("192.0.2.20"); status != http.StatusOK {
		t.Errorf("after one ended: %d %s; want 200", status, answer)
	}
	close(hold)
	for range maxRedemptions - 1 {
		<-ended
	}
}
