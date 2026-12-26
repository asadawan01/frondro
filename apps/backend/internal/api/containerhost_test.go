//go:build containerhost

// The install command in a real container host (spec L2-M5-I09 §10.4): a clean server with its own Docker engine,
// on a network without a way out, and central's real listener beside it. No suite runs this test: it starts a
// privileged container. Prepare its images by hand, with a word of your own for <r>, from the repository root:
//
//	docker build -f apps/agent/Dockerfile --build-arg AGENT_VERSION=v0.0.0-a -t frondro-i09-<r>:a .
//	docker build -f apps/agent/Dockerfile --build-arg AGENT_VERSION=v0.0.0-b -t frondro-i09-<r>:b .
//	printf 'FROM docker:29.10.2-dind\nRUN apk add --no-cache curl\n' | docker build -t frondro-i09-<r>:host -
//
// run it:
//
//	go test -tags=containerhost -count=1 -v -timeout 20m -run '^TestContainerHost$' ./apps/backend/internal/api/ -args -images=frondro-i09-<r>
//
// and afterwards remove the three images by their tags. It also needs alpine:3. It publishes no port, never names
// docker-observability-agent on the engine it is started on, and removes every container, network and volume it made.
package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/install"
	"github.com/asadawan01/frondro/internal/identitystate/statetest"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
)

var containerHostImages = flag.String("images", "", "the repository of the three prepared images a, b and host")

const (
	centralEnv     = "CONTAINERHOST_CENTRAL" // set in the container that plays central, and nowhere else
	centralAnswer  = "central: "
	newHostID      = "web-07"
	hostAgentImage = "docker-observability-agent" // named inside the two container hosts only
)

// --- central, inside its container ---

// centralListener is the real enrollment handler, with a count of its requests and one planned fault.
type centralListener struct {
	next     http.Handler
	mu       sync.Mutex
	requests int
	fault    string // "", or "cut <path>" or "change <path>"
}

// wholeAnswer keeps an answer to change it. The image's handler sets write deadlines, which a recorder refuses.
type wholeAnswer struct{ *httptest.ResponseRecorder }

func (wholeAnswer) SetWriteDeadline(time.Time) error { return nil }

func (c *centralListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.requests++
	fault, path, _ := strings.Cut(c.fault, " ")
	c.mu.Unlock()
	if fault == "" || r.URL.Path != path {
		c.next.ServeHTTP(w, r)
		return
	}
	rec := wholeAnswer{httptest.NewRecorder()}
	c.next.ServeHTTP(rec, r)
	body := rec.Body.Bytes()
	w.Header().Set("Content-Length", fmt.Sprint(len(body)))
	if fault == "change" {
		body[len(body)/2] ^= 1
		_, _ = w.Write(body)
		return
	}
	_, _ = w.Write(body[:len(body)/2])
	_ = http.NewResponseController(w).Flush()
	time.Sleep(200 * time.Millisecond) // the client has the half before the connection breaks
	panic(http.ErrAbortHandler)
}

// natsPort passes connections on from the published port to the server that statetest started on loopback.
type natsPort struct {
	addr, target string
	mu           sync.Mutex
	ln           net.Listener
	conns        []net.Conn
}

func (p *natsPort) open() error {
	ln, err := net.Listen("tcp", p.addr)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = in.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			for _, way := range [][2]net.Conn{{in, out}, {out, in}} {
				go func() {
					_, _ = io.Copy(way[0], way[1])
					_ = way[0].Close()
				}()
			}
		}
	}()
	return nil
}

func (p *natsPort) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = p.ln.Close()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// TestContainerHostCentral is not a test: it is the program of the central container. It serves until its standard
// input ends, and answers each line on it with one line of JSON.
func TestContainerHostCentral(t *testing.T) {
	if os.Getenv(centralEnv) == "" {
		t.Skip("runs only inside TestContainerHost's central container")
	}
	var ip net.IP
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && n.IP.To4() != nil {
			ip = n.IP.To4()
		}
	}
	data, err := os.ReadFile("/files/permissions.json")
	if err != nil {
		t.Fatal(err)
	}
	grants, err := natsgrants.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	state, natsPKI := statetest.NewWith(t, grants, "host_01"), natstest.NewPKI(t, ip)
	nc := statetest.Serve(t, state, statetest.Options{PKI: natsPKI})
	loads, err := nats.Connect(nc.URL, nats.UserCredentials(filepath.Join(state, "creds", "backend.creds")), nats.RootCAs(natsPKI.CAFile))
	if err != nil { // a client of the account, which loads it, as the backend's own connection does
		t.Fatal(err)
	}
	t.Cleanup(loads.Close)
	port := &natsPort{addr: net.JoinHostPort(ip.String(), "4222"), target: strings.TrimPrefix(nc.URL, "tls://")}
	if err := port.open(); err != nil {
		t.Fatal(err)
	}

	k := newHostKit(t, realIssuer(t, state, nc.URL, natsPKI.CAFile, false, io.Discard))
	k.installDir = "/install"
	k.central, err = enrollment.Load(enrollment.Options{PublishAddr: ip.String(), PublishPort: "8443", CertFile: k.pki.CertFile, KeyFile: k.pki.KeyFile,
		NATSCertFile: natsPKI.CertFile, CAFile: natsPKI.CAFile, Heartbeat: 10 * time.Second, LogLevel: slog.LevelInfo})
	if err != nil || k.central.Problem != "" {
		t.Fatalf("central is not ready for remote hosts: %v, %q", err, k.central.Problem)
	}
	k.fixture.deps.Enrollment = k.central
	listener := &centralListener{next: NewEnrollHandler(k.deps())}
	ln, err := net.Listen("tcp", ":8443") //nolint:gosec // G102: inside a container on an internal network
	if err != nil {
		t.Fatal(err)
	}
	srv := NewEnrollServer(listener, k.central, k.fixture.deps.Logger)
	go func() { _ = srv.ServeTLS(LimitConnections(ln, EnrollMaxConnections), "", "") }()

	answer := func(v map[string]any) {
		line, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println(centralAnswer + string(line))
	}
	answer(map[string]any{"url": k.central.URL, "pin": k.central.Pin})
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		word, rest, _ := strings.Cut(in.Text(), " ")
		out := map[string]any{}
		switch word {
		case "add":
			out["token"] = k.mustAdmin(http.MethodPost, hostsPath, `{"hostId":"`+rest+`","name":"New","description":""}`, http.StatusCreated)["secret"]
		case "rotate":
			made := k.mustAdmin(http.MethodPost, hostsPath+"/"+rest+"/token", `{"restartRotation":false}`, http.StatusCreated)
			out["token"], out["kind"] = made["secret"], made["kind"]
		case "fault":
			listener.mu.Lock()
			listener.fault, listener.requests = rest, 0
			listener.mu.Unlock()
		case "requests":
			listener.mu.Lock()
			out["requests"] = listener.requests
			listener.mu.Unlock()
		case "nats-off":
			port.close()
		case "nats-on":
			if err := port.open(); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("no command %q", word)
		}
		answer(out)
	}
	_ = srv.Close()
}

// --- the test ---

// containerHost drives the three containers of one run.
type containerHost struct {
	t        *testing.T
	repo     string // the three images
	prefix   string // of every name this run gives
	work     string
	host     string // the container host's name
	url, pin string
	central  io.WriteCloser
	answers  chan map[string]any
	secrets  []string
}

func (h *containerHost) hide(s string) string {
	for _, secret := range h.secrets {
		s = strings.ReplaceAll(s, secret, "<token>")
	}
	return s
}

// run is one command of the development machine; a non-zero exit is a result.
func (h *containerHost) run(stdin string, env []string, name string, args ...string) (int, string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // G204: the test's own commands
	cmd.Dir, cmd.Stdin = h.work, strings.NewReader(stdin)
	if env != nil {
		cmd.Env = append(os.Environ(), env...)
	}
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		h.t.Fatalf("%s %s: %v", name, args[0], err)
	}
	return cmd.ProcessState.ExitCode(), string(out)
}

func (h *containerHost) docker(args ...string) string {
	h.t.Helper()
	code, out := h.run("", nil, "docker", args...)
	if code != 0 {
		h.t.Fatalf("docker %s: exit %d: %s", strings.Join(args, " "), code, h.hide(out))
	}
	return strings.TrimSpace(out)
}

// sh runs a script in a container and requires that it works.
func (h *containerHost) sh(container, script string) string {
	h.t.Helper()
	code, out := h.run(script, nil, "docker", "exec", "-i", container, "sh")
	if code != 0 {
		h.t.Fatalf("in %s: exit %d: %s\n%s", container, code, script, h.hide(out))
	}
	return strings.TrimSpace(out)
}

// engine starts a container host: a Docker engine of its own, on a unix socket only.
func (h *containerHost) engine(name string, more ...string) {
	h.t.Helper()
	volume := name + "-docker"
	h.t.Cleanup(func() { h.docker("volume", "rm", volume) })
	h.docker("volume", "create", volume)
	h.t.Cleanup(func() { h.run("", nil, "docker", "rm", "-f", "-v", name) })
	h.docker(append(append([]string{"run", "-d", "--pull", "never", "--privileged", "--name", name, "-e", "DOCKER_TLS_CERTDIR=",
		"--mount", "type=volume,source=" + volume + ",target=/var/lib/docker"}, more...),
		h.repo+":host", "dockerd", "--host=unix:///var/run/docker.sock")...)
	for deadline := time.Now().Add(90 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		if code, _ := h.run("", nil, "docker", "exec", name, "docker", "info"); code == 0 {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("the engine of %s did not start:\n%s", name, h.docker("logs", "--tail", "20", name))
		}
	}
}

// ask sends central one command.
func (h *containerHost) ask(command string) map[string]any {
	h.t.Helper()
	if _, err := io.WriteString(h.central, command+"\n"); err != nil {
		h.t.Fatal(err)
	}
	return h.answer()
}

func (h *containerHost) answer() map[string]any {
	h.t.Helper()
	select {
	case a, ok := <-h.answers:
		if !ok {
			h.t.Fatal("central ended")
		}
		return a
	case <-time.After(60 * time.Second):
		h.t.Fatal("central gave no answer")
	}
	return nil
}

func (h *containerHost) token(command string) string {
	h.t.Helper()
	token := fmt.Sprint(h.ask(command)["token"])
	h.secrets = append(h.secrets, token)
	return token
}

// paste pastes the lines of one use on the container host, as command.txt has them.
func (h *containerHost) paste(use, pin, token, limit string) (int, string) {
	h.t.Helper()
	block, err := install.Command(use, "<token>", token, "<pin>", pin, "<url>", h.url, "<host_id>", newHostID, "<limit>", limit)
	if err != nil {
		h.t.Fatal(err)
	}
	began := time.Now()
	code, out := h.run(block, nil, "docker", "exec", "-i", h.host, "sh")
	h.t.Logf("%s: exit %d after %.1f s\n%s", use, code, time.Since(began).Seconds(), h.hide(out))
	return code, out
}

// listing is what a run may leave on the container host: images with their names, containers, networks, volumes,
// and every file of the home and of /tmp with its mode and content.
func (h *containerHost) listing() string {
	h.t.Helper()
	return h.sh(h.host, `set -e
docker image ls -a --no-trunc --format 'image {{.ID}} {{.Repository}}:{{.Tag}}' | sort
docker ps -a --no-trunc --format 'container {{.ID}} {{.Names}} {{.State}}' | sort
docker network ls --no-trunc --format 'network {{.ID}} {{.Name}}' | sort
docker volume ls --format 'volume {{.Name}}' | sort
find /root /tmp -exec stat -c '%F %a %u:%g %n' {} \; | sort
find /root /tmp -type f -exec sha256sum {} \; | sort`)
}

// refusals is T13: what a wrong pin, a download that is cut and a changed byte leave behind, which is nothing.
func (h *containerHost) refusals(use, token string) {
	h.t.Helper()
	other := sha256.Sum256([]byte("another key"))
	for _, c := range []struct{ name, pin, fault, want string }{
		{"a wrong pin", "sha256//" + base64.StdEncoding.EncodeToString(other[:]), "", ""},
		{"a script cut half way", h.pin, "cut " + installPath, ""},
		{"an image cut half way", h.pin, "cut " + installImagePath, "could not download agent-image.tar (curl exit 18)"},
		{"an image with one changed byte", h.pin, "change " + installImagePath, "agent-image.tar does not match its checksum"},
	} {
		h.ask("fault " + c.fault)
		before := h.listing()
		code, out := h.paste(use, c.pin, token, "0")
		if code == 0 || !strings.Contains(out, c.want) {
			h.t.Errorf("%s: exit %d; want a failure and %q", c.name, code, c.want)
		}
		requests := h.ask("requests")["requests"]
		if none := c.fault == ""; none != (requests == float64(0)) {
			h.t.Errorf("%s: the listener had %v requests", c.name, requests)
		}
		if after := h.listing(); after != before {
			h.t.Errorf("%s changed the machine.\nbefore:\n%s\nafter:\n%s", c.name, before, after)
		}
	}
	h.ask("fault ")
}

// running is the version label of the image that the agent's container runs.
func (h *containerHost) running() string {
	h.t.Helper()
	return h.sh(h.host, `docker inspect -f '{{index .Config.Labels "org.opencontainers.image.version"}} {{.State.Running}}' obs-agent-agent-1`)
}

func (h *containerHost) versionOf(tag string) string {
	h.t.Helper()
	return h.sh(h.host, `docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.version"}}' `+hostAgentImage+":"+tag)
}

// identity is the checksums of the three files that make the host what it is.
func (h *containerHost) identity() string {
	h.t.Helper()
	return h.sh(h.host, "cd /root/"+newHostID+" && sha256sum agent.env agent-"+newHostID+".creds ca.crt")
}

// developerDocker is every container, network, volume and image of the engine that the test was started on, by ID
// and name, without this run's own.
func (h *containerHost) developerDocker() string {
	h.t.Helper()
	var all []string
	for _, args := range [][]string{
		{"ps", "-a", "--no-trunc", "--format", "container {{.ID}} {{.Names}}"}, {"network", "ls", "--no-trunc", "--format", "network {{.ID}} {{.Name}}"},
		{"volume", "ls", "--format", "volume {{.Name}}"}, {"image", "ls", "-a", "--no-trunc", "--format", "image {{.ID}} {{.Repository}}:{{.Tag}}"},
	} {
		for _, line := range strings.Split(h.docker(args...), "\n") {
			if !strings.Contains(line, h.prefix) {
				all = append(all, line)
			}
		}
	}
	slices.Sort(all)
	return strings.Join(all, "\n")
}

func TestContainerHost(t *testing.T) {
	if *containerHostImages == "" {
		t.Fatal("no -images: the first lines of containerhost_test.go say how to prepare and run this test")
	}
	raw := make([]byte, 4)
	_, _ = rand.Read(raw)
	h := &containerHost{t: t, repo: *containerHostImages, prefix: "frondro-i09-" + hex.EncodeToString(raw) + "-", work: t.TempDir()}
	for _, image := range []string{h.repo + ":a", h.repo + ":b", h.repo + ":host", "alpine:3"} {
		if code, _ := h.run("", nil, "docker", "image", "inspect", image); code != 0 {
			t.Fatalf("there is no image %s: the first lines of containerhost_test.go say how to prepare it", image)
		}
	}
	root, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	mine := h.developerDocker()
	t.Cleanup(func() { // runs last: everything of this run is gone by then
		if now := h.developerDocker(); now != mine {
			t.Errorf("the development machine's Docker changed.\nbefore:\n%s\nafter:\n%s", mine, now)
		}
	})

	// The two agent images, saved under the agent's real name by an engine that has nothing to do with this one.
	engine := h.prefix + "engine"
	ids := map[string]string{}
	h.engine(engine, "--network", "none")
	for _, v := range []string{"a", "b"} {
		tar := filepath.Join(h.work, v+".loaded.tar")
		h.docker("save", "-o", tar, h.repo+":"+v)
		h.docker("cp", tar, engine+":/"+v+".loaded.tar")
		ids[v] = h.sh(engine, "docker load -q -i /"+v+".loaded.tar >&2 && docker tag "+h.repo+":"+v+" "+hostAgentImage+
			" && docker save -o /"+v+".tar "+hostAgentImage+" && docker image inspect -f '{{.Id}}' "+hostAgentImage)
		ids[v] = ids[v][strings.LastIndexByte(ids[v], '\n')+1:]
		h.docker("cp", engine+":/"+v+".tar", filepath.Join(h.work, v+".tar"))
	}
	h.docker("rm", "-f", "-v", engine)

	// What make install-files does, with a built hostctl in a directory of its own.
	hostctl, state := filepath.Join(h.work, "hostctl.exe"), filepath.Join(h.work, "state")
	build := func(env []string, args ...string) {
		t.Helper()
		cmd := exec.Command("go", args...) //nolint:gosec // G204: the test's own builds
		cmd.Dir, cmd.Env = root, append(os.Environ(), env...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("go %s: %v\n%s", args[0], err, out)
		}
	}
	build(nil, "build", "-o", hostctl, "./scripts/hostctl")
	unit := filepath.Join(root, "deploy", "agent", "docker-compose.yml")
	publish := func(v string) {
		t.Helper()
		args := []string{"publish", "-env-file", "", "-unit", unit, "-image-id", ids[v], "-platform", "linux/amd64", "-version", "v0.0.0-" + v}
		env := []string{"HOSTCTL_STATE_DIR=" + state}
		code, out := h.run("", env, hostctl, args...)
		save := regexp.MustCompile(`(?m)^hostctl publish: save the image to (.+?)\r?$`).FindStringSubmatch(out)
		if code != 0 || save == nil {
			t.Fatalf("publish %s: exit %d: %s", v, code, out)
		}
		data, err := os.ReadFile(filepath.Join(h.work, v+".tar")) //nolint:gosec // G304: a file of this run
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(save[1], data, 0o600); err != nil { //nolint:gosec // G703: the file that hostctl named, in this run's own state
			t.Fatal(err)
		}
		if code, out := h.run("", env, hostctl, append(args, "-saved")...); code != 0 || !strings.Contains(out, "install files written") {
			t.Fatalf("publish %s -saved: exit %d: %s", v, code, out)
		}
	}
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	publish("a")

	// Central: this package's own test binary on a network without a way out.
	files := filepath.Join(h.work, "files")
	if err := os.MkdirAll(files, 0o755); err != nil { //nolint:gosec // G301: the central container reads it
		t.Fatal(err)
	}
	build([]string{"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"}, "test", "-c", "-tags=containerhost", "-o", filepath.Join(files, "central.test"), "./apps/backend/internal/api")
	permissions, err := os.ReadFile(filepath.Join(root, "deploy", "nats", "permissions.json")) //nolint:gosec // G304: the repository's own file
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(files, "permissions.json"), permissions, 0o644); err != nil { //nolint:gosec // G306: public
		t.Fatal(err)
	}
	network := h.prefix + "net"
	t.Cleanup(func() { h.docker("network", "rm", network) })
	h.docker("network", "create", "--internal", network)
	h.startCentral(network, files, filepath.Join(state, "install"))
	h.host = h.prefix + "host"
	h.engine(h.host, "--network", network)

	// The control: a clean server, which cannot reach the internet.
	control := h.listing()
	if strings.Contains(control, "image ") || strings.Contains(control, "container ") || strings.Contains(control, "regular") {
		t.Fatalf("the container host is not clean:\n%s", control)
	}
	first := h.token("add " + newHostID)

	h.t = t
	sub := func(name string, f func()) {
		t.Run(name, func(t *testing.T) {
			outer := h.t
			h.t = t
			defer func() { h.t = outer }()
			f()
		})
		if t.Failed() {
			t.FailNow()
		}
	}
	sub("TestContainerHostRefusals/clean", func() { h.refusals("enroll", first) })
	sub("TestContainerHostLifecycle/enroll", func() { h.enrolls(first, unit) })
	sub("TestContainerHostRefusals/enrolled", func() { h.refusals("upgrade", "") })
	sub("TestContainerHostLifecycle/upgrade", func() { publish("b"); h.upgrades() })
	sub("TestContainerHostLifecycle/rotate", h.rotates)
	sub("TestContainerHostLifecycle/way back", func() { publish("a"); h.goesBack() })
	sub("TestContainerHostLifecycle/no token left", h.keepsNoToken)
}

// startCentral starts the central container and waits until it says where it listens.
func (h *containerHost) startCentral(network, files, installDir string) {
	h.t.Helper()
	name := h.prefix + "central"
	h.t.Cleanup(func() { h.run("", nil, "docker", "rm", "-f", "-v", name) })
	cmd := exec.Command("docker", "run", "-i", "--pull", "never", "--name", name, "--network", network, "--log-driver", "none", //nolint:gosec // G204: the test's own container
		"-e", centralEnv+"=1", "--mount", "type=bind,source="+files+",target=/files,readonly", "--mount", "type=bind,source="+installDir+",target=/install,readonly",
		"alpine:3", "/files/central.test", "-test.run=^TestContainerHostCentral$", "-test.v", "-test.timeout=30m")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		h.t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		h.t.Fatal(err)
	}
	var trouble bytes.Buffer
	cmd.Stderr = &trouble
	if err := cmd.Start(); err != nil {
		h.t.Fatal(err)
	}
	h.central, h.answers = stdin, make(chan map[string]any, 1)
	other := make(chan string, 1)
	go func() {
		defer close(h.answers)
		var rest strings.Builder
		lines := bufio.NewScanner(stdout)
		for lines.Scan() {
			text, ok := strings.CutPrefix(lines.Text(), centralAnswer)
			got := map[string]any{}
			if !ok || json.Unmarshal([]byte(text), &got) != nil {
				rest.WriteString(lines.Text() + "\n")
				continue
			}
			h.answers <- got
		}
		other <- rest.String()
	}()
	h.t.Cleanup(func() {
		_ = stdin.Close()
		err := cmd.Wait()
		if said := <-other; err != nil && h.t.Failed() {
			h.t.Logf("central: %v\n%s%s", err, h.hide(said), h.hide(trouble.String()))
		}
	})
	where := h.answer()
	h.url, h.pin = fmt.Sprint(where["url"]), fmt.Sprint(where["pin"])
}

func (h *containerHost) enrolls(token, unit string) {
	code, out := h.paste("enroll", h.pin, token, "0")
	want := "install: host " + newHostID + " is connected (agent v0.0.0-a). Its files are in /root/" + newHostID + "."
	if code != 0 || !strings.Contains(out, want) {
		h.t.Fatalf("exit %d; want %q", code, want)
	}
	if got := h.running(); got != "v0.0.0-a true" {
		h.t.Errorf("the agent's container: %s", got)
	}
	wantFiles := []string{"agent-" + newHostID + ".creds", "agent.env", "ca.crt", "docker-compose.yml"}
	if got := strings.Fields(h.sh(h.host, "ls -A /root/"+newHostID)); !slices.Equal(got, wantFiles) {
		h.t.Errorf("the host's directory holds %v; want %v", got, wantFiles)
	}
	if got := h.sh(h.host, "ls -A /root"); got != newHostID && got != ".docker\n"+newHostID {
		h.t.Errorf("the home holds %q", got)
	}
	data, err := os.ReadFile(unit) //nolint:gosec // G304: the repository's own unit
	if err != nil {
		h.t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if got := h.sh(h.host, "sha256sum </root/"+newHostID+"/docker-compose.yml | cut -c1-64"); got != hex.EncodeToString(sum[:]) {
		h.t.Error("the unit is not the repository's, byte for byte")
	}
	if got := h.sh(h.host, "grep -c '^LOG_ARCHIVE_BACKFILL_MAX_AGE=0$' /root/"+newHostID+"/agent.env"); got != "1" {
		h.t.Errorf("the chosen limit stands %s times in agent.env", got)
	}

	before := h.listing()
	if code, _ := h.paste("enroll", h.pin, token, "0"); code == 0 {
		h.t.Error("a used token was accepted")
	}
	if after := h.listing(); after != before {
		h.t.Errorf("a used token changed the machine.\nbefore:\n%s\nafter:\n%s", before, after)
	}
}

func (h *containerHost) upgrades() {
	before := h.identity()
	code, out := h.paste("upgrade", h.pin, "", "")
	if code != 0 || !strings.Contains(out, "is connected (agent v0.0.0-b)") {
		h.t.Fatalf("exit %d", code)
	}
	if after := h.identity(); after != before {
		h.t.Errorf("the upgrade changed the identity or agent.env.\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if got := h.running(); got != "v0.0.0-b true" {
		h.t.Errorf("the agent's container: %s", got)
	}
	if got := h.versionOf("previous"); got != "v0.0.0-a" {
		h.t.Errorf("the way back is %s", got)
	}
}

func (h *containerHost) rotates() {
	env := "sha256sum </root/" + newHostID + "/agent.env"
	creds := "sha256sum </root/" + newHostID + "/agent-" + newHostID + ".creds"
	envBefore, credsBefore := h.sh(h.host, env), h.sh(h.host, creds)
	code, out := h.paste("rotate", h.pin, h.token("rotate "+newHostID), "")
	if code != 0 || !strings.Contains(out, "is connected (agent v0.0.0-b)") {
		h.t.Fatalf("exit %d", code)
	}
	if h.sh(h.host, env) != envBefore || h.sh(h.host, creds) == credsBefore {
		h.t.Error("a rotation keeps agent.env and brings another identity; this one did not")
	}
	if got := h.versionOf("previous"); got != "v0.0.0-a" {
		h.t.Errorf("a rotation moved the way back to %s", got)
	}
}

func (h *containerHost) goesBack() {
	h.ask("nats-off")
	code, out := h.paste("upgrade", h.pin, "", "")
	_, back, ok := strings.Cut(strings.ReplaceAll(out, "\r", ""), "install: to go back to the image that worked before:\n")
	if code != 1 || !ok || !strings.Contains(out, "the agent started but did not connect within 60 seconds") {
		h.t.Fatalf("exit %d; want 1, the reason and the way back", code)
	}
	if got := h.running(); got != "v0.0.0-a true" {
		h.t.Errorf("after the failed upgrade the agent's container is %s", got)
	}
	h.sh(h.host, back) // the printed lines, as printed
	if got := h.running(); got != "v0.0.0-b true" {
		h.t.Errorf("the printed lines brought back %s", got)
	}
	h.ask("nats-on")
	h.sh(h.host, "n=0; until docker logs obs-agent-agent-1 2>&1 | grep -q 'nats connected'; do n=$((n + 1)); [ $n -lt 90 ] || exit 1; sleep 1; done")
}

func (h *containerHost) keepsNoToken() {
	kept := h.sh(h.host, `set -e
find /root /tmp -type f -exec cat {} \;
docker inspect $(docker ps -aq)
docker logs obs-agent-agent-1 2>&1`)
	if len(kept) < 1000 {
		h.t.Errorf("only %d characters were searched", len(kept))
	}
	for i, secret := range h.secrets {
		if strings.Contains(kept, secret) {
			h.t.Errorf("token %d is still on the machine", i+1)
		}
	}
}
