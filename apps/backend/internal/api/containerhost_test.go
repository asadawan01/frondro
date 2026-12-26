//go:build containerhost

// A remote host's whole life in a real container host (specs L2-M5-I09 section 10.4 and L2-M5-X15 section 6.3): a
// clean server with its own Docker engine, on a network without a way out, and central beside it
// (containerhost_central_test.go). No suite runs this test: it starts a privileged container. Run it with
//
//	make host-drill
//
// which prepares its three images, runs it and removes them again (scripts/drills/host-lifecycle.sh). It publishes
// no port, never names docker-observability-agent on the engine it is started on, and removes every container,
// network and volume it made.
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
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"

	"github.com/asadawan01/frondro/apps/backend/internal/install"
)

var containerHostImages = flag.String("images", "", "the repository of the three prepared images a, b and host")

const (
	newHostID      = "web-07"
	bundleHostID   = "db-02"                      // a host of the older kind: hostctl made its key
	hostAgentImage = "docker-observability-agent" // named inside the two container hosts only
	hostAgent      = "obs-agent-agent-1"          // the agent's container there
	hostNetwork    = "obs-agent_default"
)

// containerHost drives the three containers of one run.
type containerHost struct {
	t        *testing.T
	repo     string // the three images
	prefix   string // of every name this run gives
	work     string
	root     string // the repository
	host     string // the container host's name
	id       string // the host id that the steps act on
	url, pin string
	ip       string // central's
	state    string // central's state directory, in its container
	central  io.WriteCloser
	answers  chan map[string]any
	tokens   []string
	secrets  []string // what hide replaces: the tokens, and each identity that the test read

	// The host's present and previous .creds. They stay in memory and reach central on standard input only.
	creds, previous string
}

func (h *containerHost) hide(s string) string {
	for _, secret := range h.secrets {
		s = strings.ReplaceAll(s, secret, "<secret>")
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
	case <-time.After(90 * time.Second):
		h.t.Fatal("central gave no answer")
	}
	return nil
}

func (h *containerHost) token(command string) string {
	h.t.Helper()
	token := fmt.Sprint(h.ask(command)["token"])
	h.tokens, h.secrets = append(h.tokens, token), append(h.secrets, token)
	return token
}

// paste pastes the lines of one use on the container host, as command.txt has them.
func (h *containerHost) paste(use, pin, token, limit string) (int, string) {
	h.t.Helper()
	block, err := install.Command(use, "<token>", token, "<pin>", pin, "<url>", h.url, "<host_id>", h.id, "<limit>", limit)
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
	return h.sh(h.host, `docker inspect -f '{{index .Config.Labels "org.opencontainers.image.version"}} {{.State.Running}}' `+hostAgent)
}

func (h *containerHost) versionOf(tag string) string {
	h.t.Helper()
	return h.sh(h.host, `docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.version"}}' `+hostAgentImage+":"+tag)
}

// identity is the checksums of the three files that make the host what it is.
func (h *containerHost) identity() string {
	h.t.Helper()
	return h.sh(h.host, "cd /root/"+h.id+" && sha256sum agent.env agent-"+h.id+".creds ca.crt")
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
		t.Fatal("no -images: run this test with make host-drill")
	}
	raw := make([]byte, 4)
	_, _ = rand.Read(raw)
	h := &containerHost{t: t, repo: *containerHostImages, prefix: "frondro-drill-" + hex.EncodeToString(raw) + "-", work: t.TempDir(), id: newHostID}
	for _, image := range []string{h.repo + ":a", h.repo + ":b", h.repo + ":host", "alpine:3"} {
		if code, _ := h.run("", nil, "docker", "image", "inspect", image); code != 0 {
			t.Fatalf("there is no image %s: run this test with make host-drill, which prepares it", image)
		}
	}
	root, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	h.root = root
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
	for _, tool := range []string{"hostctl", "provision-streams"} {
		build([]string{"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"}, "build", "-o", filepath.Join(files, tool), "./scripts/"+tool)
	}
	deploy := filepath.Join(root, "deploy")
	for _, from := range []string{filepath.Join("nats", "permissions.json"), filepath.Join("nats", "nats-server.conf"), filepath.Join("backend", "persistence.json"),
		filepath.Join("agent", "docker-compose.yml"), filepath.Join("agent", "agent.env.example")} {
		data, err := os.ReadFile(filepath.Join(deploy, from)) //nolint:gosec // G304: the repository's own files
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(files, filepath.Base(from)), data, 0o644); err != nil { //nolint:gosec // G306: public
			t.Fatal(err)
		}
	}
	copyTree(t, filepath.Join(deploy, "nats", "streams"), filepath.Join(files, "streams"))
	writeOtherGrants(t, filepath.Join(deploy, "nats", "permissions.json"), filepath.Join(files, "permissions-changed.json"))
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
	const refusals, life = "TestContainerHostRefusals/", "TestContainerHostLifecycle/"
	sub(refusals+"clean", func() { h.refusals("enroll", first) })
	sub(life+"enroll", func() { h.enrolls(first, unit) })
	sub(life+"stream logs", h.streamsLogs)
	sub(refusals+"enrolled", func() { h.refusals("upgrade", "") })
	sub(life+"upgrade", func() { publish("b"); h.upgrades() })
	sub(life+"no key on central", h.noKeyOnCentral)
	sub(life+"rotate", h.rotates)
	sub(life+"finish", h.finishes)
	sub(life+"way back", func() { publish("a"); h.goesBack() })
	sub(life+"pack", func() { h.takesPack(hostctl, state, unit) })
	sub(life+"no token left", h.keepsNoToken)
	sub(life+"remove", h.removes)
	sub(life+"make up with other grants", h.staysRemoved)
	sub(life+"cleanup", h.cleansUp)
	sub(life+"bundle host", func() { h.bundleHost(func() { publish("b") }) })
}

// startCentral starts the central container and waits until it says where it listens.
func (h *containerHost) startCentral(network, files, installDir string) {
	h.t.Helper()
	name := h.prefix + "central"
	h.t.Cleanup(func() { h.run("", nil, "docker", "rm", "-f", "-v", name) })
	user := fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()) // not root, for which hostctl would give files away; its own, so that it can read /files
	if os.Getuid() <= 0 {
		user = "1000:1000"
	}
	cmd := exec.Command("docker", "run", "-i", "--pull", "never", "--name", name, "--user", user, "--network", network, "--log-driver", "none", //nolint:gosec // G204: the test's own container
		"-e", centralEnv+"=1", "--mount", "type=bind,source="+files+",target=/files,readonly", "--mount", "type=bind,source="+installDir+",target=/install,readonly",
		"alpine:3", "/files/central.test", "-test.run=^TestContainerHostCentral$", "-test.v", "-test.timeout=40m")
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
	h.url, h.pin, h.ip, h.state = fmt.Sprint(where["url"]), fmt.Sprint(where["pin"]), fmt.Sprint(where["ip"]), fmt.Sprint(where["state"])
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

// askAbout sends central a secret on its standard input, so that it reaches no command line and no file.
func (h *containerHost) askAbout(command, secret string) map[string]any {
	h.t.Helper()
	return h.ask(command + " " + base64.StdEncoding.EncodeToString([]byte(secret)))
}

// dials is what NATS says to an identity: connected, refused or other.
func (h *containerHost) dials(creds string) string {
	h.t.Helper()
	return fmt.Sprint(h.askAbout("dial", creds)["result"])
}

// readCreds reads an identity into memory and hides both parts of it from every output.
func (h *containerHost) readCreds(container, file string) (creds, seed string) {
	h.t.Helper()
	creds = h.sh(container, "cat "+file)
	kp, err := jwt.ParseDecoratedUserNKey([]byte(creds))
	if err != nil {
		h.t.Fatalf("%s holds no identity", file)
	}
	raw, _ := kp.Seed()
	userJWT, _ := jwt.ParseDecoratedJWT([]byte(creds))
	h.secrets = append(h.secrets, string(raw), userJWT)
	return creds, string(raw)
}

func (h *containerHost) hostCreds() string { return "/root/" + h.id + "/agent-" + h.id + ".creds" }

// within polls ok until it holds. The limit, never a sleep, is what the step claims.
func (h *containerHost) within(limit time.Duration, what string, ok func() bool) {
	h.t.Helper()
	began := time.Now()
	for !ok() {
		if time.Since(began) > limit {
			h.t.Fatalf("%s: not within %s", what, limit)
		}
		time.Sleep(500 * time.Millisecond)
	}
	h.t.Logf("%s: after %.1f s", what, time.Since(began).Seconds())
}

func (h *containerHost) agentConnects() {
	h.t.Helper()
	h.within(90*time.Second, "the agent says that it is connected", func() bool {
		return strings.Contains(h.sh(h.host, "docker logs "+hostAgent+" 2>&1"), "nats connected")
	})
}

// texts are the lines of an answer to `lines`.
func texts(answer map[string]any) []string {
	var out []string
	entries, _ := answer["entries"].([]any)
	for _, e := range entries {
		entry, _ := e.(map[string]any)
		out = append(out, fmt.Sprint(entry["text"]))
	}
	return out
}

// writes makes the container web write lines to its standard output.
func (h *containerHost) writes(lines ...string) {
	h.t.Helper()
	for _, line := range lines {
		h.sh(h.host, `docker exec web sh -c 'echo "`+line+`" >/proc/1/fd/1'`)
	}
}

// stream starts a log stream of the container web.
func (h *containerHost) stream() {
	h.t.Helper()
	if got := h.ask("stream " + h.id + " " + h.sh(h.host, "docker inspect -f '{{.Id}}' web")); got["accepted"] != true {
		h.t.Fatalf("the agent did not accept the stream: %v", got["error"])
	}
}

// brings requires exactly these lines from the stream, once and in order, from this host alone; and again after the
// stream was stopped, so that nothing came late.
func (h *containerHost) brings(want ...string) {
	h.t.Helper()
	check := func(when string) {
		h.t.Helper()
		got := h.ask(fmt.Sprintf("lines %d", len(want)))
		if !slices.Equal(texts(got), want) || got["hosts"] != float64(1) || got["fromHost"] != true || got["generations"] != float64(1) || got["ordered"] != true {
			h.t.Errorf("%s: central received %v; want %q in order from %s alone, in one generation", when, got, want, h.id)
		}
	}
	check("while the stream runs")
	if got := h.ask("stop-stream"); got["accepted"] != true {
		h.t.Error("the agent did not accept the stop")
	}
	check("after the stop")
}

// streamsLogs is T3: lines written after the start was accepted arrive through the log stream, with the
// identity that the host enrolled.
func (h *containerHost) streamsLogs() {
	tar := filepath.Join(h.work, "alpine.tar")
	h.docker("save", "-o", tar, "alpine:3")
	h.docker("cp", tar, h.host+":/alpine.tar")
	h.sh(h.host, "docker load -q -i /alpine.tar && rm /alpine.tar && docker run -d --pull never --name web alpine:3 sleep 86400")
	h.stream()
	h.writes("line 1 of 3", "line 2 of 3", "line 3 of 3")
	h.brings("line 1 of 3", "line 2 of 3", "line 3 of 3")
}

// noKeyOnCentral is T4: central's state and logs do not hold the key of a host that enrolled. The control is the
// key of a host that hostctl added, which the same search finds.
func (h *containerHost) noKeyOnCentral() {
	_, own := h.readCreds(h.host, h.hostCreds())
	h.absent(own)
	_, made := h.readCreds(h.prefix+"central", h.state+"/creds/agent-"+bundleHostID+".creds")
	if got := h.askAbout("holds", made); len(got["files"].([]any)) == 0 {
		h.t.Errorf("the search does not find the key of %s, which hostctl made; it proves nothing", bundleHostID)
	}
}

func (h *containerHost) absent(seed string) {
	h.t.Helper()
	got := h.askAbout("holds", seed)
	searched, _ := got["searched"].(float64)
	if files, _ := got["files"].([]any); len(files) > 0 || got["logs"] != float64(0) || searched <= 10 {
		h.t.Errorf("the key of %s is in central's files %v and in %v logs, of %v files searched; want none of more than 10", h.id, files, got["logs"], searched)
	}
}

// runbookBlock is the sh block of a section of the operator's runbook that holds a text, without its comment line.
func (h *containerHost) runbookBlock(section, holds string) []string {
	h.t.Helper()
	data, err := os.ReadFile(filepath.Join(h.root, "docs", "operator-runbook.md"))
	if err != nil {
		h.t.Fatal(err)
	}
	_, text, _ := strings.Cut(string(data), "\n## "+section+". ")
	text, _, _ = strings.Cut(text, "\n## ")
	for _, block := range strings.Split(text, "```sh\n")[1:] {
		if block, _, _ = strings.Cut(block, "```"); strings.Contains(block, holds) {
			return slices.DeleteFunc(strings.Split(strings.TrimSpace(block), "\n"), func(l string) bool { return strings.HasPrefix(l, "#") })
		}
	}
	h.t.Fatalf("section %s of the runbook has no sh block with %q", section, holds)
	return nil
}

// egressRule applies the runbook's rule for the running agent, and returns how many packets it let through. The
// machine itself still reaches the enrollment port, which a rotation and an upgrade need.
func (h *containerHost) egressRule() (accepted func() string) {
	h.t.Helper()
	reach := func(network, port string) bool {
		code, _ := h.run("", nil, "docker", "exec", h.host, "docker", "run", "--rm", "--pull", "never", "--network", network, "alpine:3", "nc", "-z", "-w", "3", h.ip, port)
		return code == 0
	}
	if !reach(hostNetwork, "8443") {
		h.t.Fatal("before the rule the agent's network does not reach 8443; the rule would prove nothing")
	}
	rule := slices.DeleteFunc(h.runbookBlock("3", "DOCKER-USER"), func(l string) bool { return strings.HasPrefix(l, "docker compose") })
	h.t.Logf("the rule:\n%s", h.sh(h.host, strings.NewReplacer("sudo ", "", "<central-ipv4>", h.ip).Replace("set -e\n"+strings.Join(rule, "\n"))))
	if !reach(hostNetwork, "4222") || reach(hostNetwork, "8443") || !reach("bridge", "8443") {
		h.t.Fatal("the rule must leave 4222 to the agent's network and close 8443 to it alone")
	}
	return func() string {
		return h.sh(h.host, "iptables -nvxL DOCKER-USER | awk '/ACCEPT/ && /dpt:4222/ {print $1}'")
	}
}

func (h *containerHost) rotates() {
	h.within(60*time.Second, "central has seen the agent", func() bool { return h.ask("list " + h.id)["heartbeat"] == true })
	h.previous, _ = h.readCreds(h.host, h.hostCreds())
	accepted := h.egressRule()
	before := accepted()
	env := "sha256sum </root/" + h.id + "/agent.env"
	envBefore := h.sh(h.host, env)
	code, out := h.paste("rotate", h.pin, h.token("rotate "+h.id), "")
	if code != 0 || !strings.Contains(out, "is connected (agent v0.0.0-b)") {
		h.t.Fatalf("exit %d", code)
	}
	h.creds, _ = h.readCreds(h.host, h.hostCreds())
	if h.sh(h.host, env) != envBefore || h.creds == h.previous {
		h.t.Error("a rotation keeps agent.env and brings another identity; this one did not")
	}
	if got := h.versionOf("previous"); got != "v0.0.0-a" {
		h.t.Errorf("a rotation moved the way back to %s", got)
	}
	if after := accepted(); after == before || after == "" {
		h.t.Errorf("the rule let %q packets through before the rotation and %q after it; the agent did not connect through it", before, after)
	}
}

// finishes is T5: central offers Finish once it saw the restart that the paste made, the previous identity is
// refused from then on, and nothing else on the host restarts.
func (h *containerHost) finishes() {
	h.within(60*time.Second, "central has seen the agent restart", func() bool {
		rotation, _ := h.ask("list " + h.id)["rotation"].(map[string]any)
		return rotation["restartedAt"] != nil
	})
	if got := h.ask("list " + h.id); !slices.Contains(got["actions"].([]any), any("finish")) {
		h.t.Errorf("the host is %v; want Finish offered", got)
	}
	if got := h.dials(h.previous); got != "connected" {
		h.t.Errorf("before Finish the previous identity is %s; want connected", got)
	}
	container := func() string {
		return h.sh(h.host, "docker inspect -f '{{.Id}} {{.State.StartedAt}} {{.RestartCount}}' "+hostAgent) + fmt.Sprint(h.ask("connections " + h.id)["ids"])
	}
	before := container()
	if got := h.ask("finish " + h.id); got["status"] != float64(200) || got["retiredFile"] != "" {
		h.t.Fatalf("finish answered %v; want 200 and no retired file", got)
	}
	if got := h.dials(h.previous); got != "refused" {
		h.t.Errorf("after Finish the previous identity is %s; want refused", got)
	}
	if got := h.dials(h.creds); got != "connected" {
		h.t.Errorf("after Finish the new identity is %s; want connected", got)
	}
	if got := h.ask("list " + h.id); got["state"] != "active" || got["rotation"] != nil {
		h.t.Errorf("after Finish the host is %v; want active", got)
	}
	_, seed := h.readCreds(h.host, h.hostCreds())
	h.absent(seed)
	// A stream begins with what the container wrote before, up to the agent's own limit.
	h.stream()
	h.writes("a line after Finish")
	h.brings("line 1 of 3", "line 2 of 3", "line 3 of 3", "a line after Finish")
	if after := container(); after != before {
		h.t.Errorf("Finish restarted or disconnected the agent: %s, before %s", after, before)
	}
}

// takesPack is T6: the upgrade pack, installed with the lines of upgrade_steps.txt, upgrades a host that enrolled
// and leaves its identity and its settings alone.
func (h *containerHost) takesPack(hostctl, state, unit string) {
	const version = "v0.0.0-a"
	before := h.identity()
	if code, out := h.run("", []string{"HOSTCTL_STATE_DIR=" + state}, hostctl, "pack", "-env-file", "", "-unit", unit, "-version", version); code != 0 {
		h.t.Fatalf("pack: exit %d: %s", code, out)
	}
	h.docker("cp", filepath.Join(state, "upgrade", version)+"/.", h.host+":/root/"+h.id+"/")
	h.docker("cp", filepath.Join(h.work, "a.tar"), h.host+":/root/"+h.id+"/agent-image.tar")
	steps, err := os.ReadFile(filepath.Join(h.root, "scripts", "hostctl", "upgrade_steps.txt"))
	if err != nil {
		h.t.Fatal(err)
	}
	lines := "set -e\n"
	for _, line := range strings.Split(string(steps), "\n") {
		if step, ok := strings.CutPrefix(line, "remote: "); ok {
			lines += strings.ReplaceAll(step, "<host_id>", h.id) + "\n"
		}
	}
	h.sh(h.host, lines)
	h.agentConnects()
	if got := h.running(); got != version+" true" {
		h.t.Errorf("the agent's container: %s; want %s", got, version)
	}
	if after := h.identity(); after != before {
		h.t.Errorf("the pack changed the identity or agent.env.\nbefore:\n%s\nafter:\n%s", before, after)
	}
}

// turnedAway waits until NATS refused the running agent, which keeps trying: it ends after some refusals, and
// Docker starts it again about once a minute.
func (h *containerHost) turnedAway() {
	h.t.Helper()
	var got map[string]any
	h.within(150*time.Second, "NATS turned the agent away", func() bool {
		got = h.ask("connections " + h.id)
		refused, _ := got["refused"].(float64)
		return refused >= 1
	})
	if got["open"] != float64(0) {
		h.t.Errorf("the removed host has %v open connections", got["open"])
	}
	if got := h.dials(h.creds); got != "refused" {
		h.t.Errorf("the removed host's identity is %s; want refused", got)
	}
	h.otherHostConnects()
}

func (h *containerHost) otherHostConnects() {
	h.t.Helper()
	if got := h.ask("dial-host_01"); got["result"] != "connected" {
		h.t.Errorf("host_01 is %v; want connected: an identity that nobody removed", got["result"])
	}
}

// removes is T7: Remove closes the live agent's connection within 5 seconds and NATS refuses it from then on.
func (h *containerHost) removes() {
	got := h.ask("remove " + h.id)
	closed, measured := got["closedAfterMs"].(float64)
	if got["status"] != float64(200) || got["retiredFile"] != "" || got["reason"] != "Credentials Revoked" || !measured || closed > 5000 {
		h.t.Fatalf("remove answered %v; want 200, no retired file, and the connection closed as revoked within 5000 ms", got)
	}
	h.t.Logf("the connection was closed %.0f ms after the request", closed)
	h.turnedAway()
}

// staysRemoved is T8: make up signs the account again with other grants and recreates NATS, while the removed
// host's agent keeps trying. It is still refused.
func (h *containerHost) staysRemoved() {
	if got := h.ask("make-up changed"); got["accountUpdated"] != true || got["responseTTL"] != "3m0s" {
		h.t.Fatalf("make up answered %v; want the account signed again, and in use, with 3 minutes", got)
	}
	h.turnedAway()
	if got := h.ask("list " + h.id); got["absent"] != true {
		h.t.Errorf("the removed host is listed: %v", got)
	}
}

// cleansUp is T9: the lines for after a removal leave nothing of the agent, and nothing else is touched.
func (h *containerHost) cleansUp() {
	if code, _ := h.paste("cleanup", h.pin, "", ""); code != 0 {
		h.t.Fatalf("exit %d", code)
	}
	if got, want := h.sh(h.host, "docker ps -a --format '{{.Names}}'; docker image ls -a --format '{{.Repository}}:{{.Tag}}'; docker network ls --format '{{.Name}}' | sort; ls /root"),
		"web\nalpine:3\nbridge\nhost\nnone"; got != want {
		h.t.Errorf("the server holds\n%s\nwant only\n%s", got, want)
	}
}

// bundleHost is T10: a host installed from a bundle, by the runbook's own lines, is upgraded by the pasted command
// and keeps its agent.env and identity. Removed from the page, its key on central goes with the next make up.
func (h *containerHost) bundleHost(publishNext func()) {
	h.id = bundleHostID
	central, dir := h.prefix+"central", "/root/"+h.id
	where := h.ask("bundle " + h.id + " " + h.sh(h.host, "stat -c %g /var/run/docker.sock"))["dir"]
	bundle := exec.Command("docker", "exec", central, "tar", "-cf", "-", "-C", fmt.Sprint(where), ".") //nolint:gosec // G204: the test's own container
	files, err := bundle.Output()
	if err != nil {
		h.t.Fatal("the bundle could not be read")
	}
	h.sh(h.host, "mkdir "+dir)
	if code, out := h.run(string(files), nil, "docker", "exec", "-i", h.host, "tar", "-xf", "-", "-C", dir); code != 0 {
		h.t.Fatalf("copying the bundle: exit %d: %s", code, h.hide(out))
	}
	h.creds, _ = h.readCreds(h.host, h.hostCreds())
	h.docker("cp", filepath.Join(h.work, "a.tar"), h.host+":"+dir+"/agent-image.tar")
	h.sh(h.host, "set -e\n"+strings.ReplaceAll(strings.Join(h.runbookBlock("2", "docker load -i agent-image.tar"), "\n"), "host_03", h.id))
	h.agentConnects()
	h.sh(h.host, "echo '# kept by hand' >>"+dir+"/agent.env")
	before := h.identity()

	publishNext()
	if code, out := h.paste("upgrade", h.pin, "", ""); code != 0 || !strings.Contains(out, "install: host "+h.id+" is connected (agent v0.0.0-b)") {
		h.t.Fatalf("exit %d", code)
	}
	if got := h.running(); got != "v0.0.0-b true" {
		h.t.Errorf("the agent's container: %s", got)
	}
	if after := h.identity(); after != before || h.sh(h.host, "grep -c '^# kept by hand$' "+dir+"/agent.env") != "1" {
		h.t.Errorf("the upgrade changed the identity or agent.env.\nbefore:\n%s\nafter:\n%s", before, after)
	}

	retired := "creds/agent-" + h.id + ".creds"
	kept := func() bool {
		code, _ := h.run("", nil, "docker", "exec", central, "test", "-e", h.state+"/"+retired)
		return code == 0
	}
	if got := h.ask("remove " + h.id); got["status"] != float64(200) || got["retiredFile"] != retired || got["reason"] != "Credentials Revoked" || !kept() {
		h.t.Fatalf("remove answered %v; want 200 and the retired file %s, still there", got, retired)
	}
	h.ask("make-up same")
	if kept() {
		h.t.Errorf("after make up central still holds %s", retired)
	}
	if got := h.dials(h.creds); got != "refused" {
		h.t.Errorf("the removed host's identity is %s; want refused", got)
	}
	h.otherHostConnects()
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
	h.agentConnects()
}

func (h *containerHost) keepsNoToken() {
	kept := h.sh(h.host, `set -e
find /root /tmp -type f -exec cat {} \;
docker inspect $(docker ps -aq)
docker logs `+hostAgent+` 2>&1`)
	if len(kept) < 1000 {
		h.t.Errorf("only %d characters were searched", len(kept))
	}
	for i, secret := range h.tokens {
		if strings.Contains(kept, secret) {
			h.t.Errorf("token %d is still on the machine", i+1)
		}
	}
}
