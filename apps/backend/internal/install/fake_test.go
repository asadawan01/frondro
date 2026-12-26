package install

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// shell is the sh the scripts run in: dash on most Linux systems, Bash on Windows.
func shell(t *testing.T) string {
	t.Helper()
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh on this machine")
	}
	return sh
}

// cleanEnv is the environment of a shell under test: nothing of the developer's, no Docker setting above all.
func cleanEnv(more ...string) []string {
	env := more
	for _, key := range []string{"SYSTEMROOT", "TEMP", "TMP", "TMPDIR"} {
		if v, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+v)
		}
	}
	return env
}

// posixPath is dir as sh writes it.
func posixPath(t *testing.T, sh, dir string) string {
	t.Helper()
	cmd := exec.Command(sh, "-c", "pwd")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: a file of this test
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func writeTool(t *testing.T, bin, name, body string) {
	t.Helper()
	path := filepath.Join(bin, name)
	writeFile(t, path, "#!/bin/sh\n"+body+"\n")
	if err := os.Chmod(path, 0o755); err != nil { //nolint:gosec // G302: a fake program has to be executable
		t.Fatal(err)
	}
}

// fakeDocker keeps tags, images and containers as small files under $FAKE and knows exactly the calls of
// install.sh and of the cleanup lines. What it says about names and IDs was measured on a real engine; the container-host test repeats it.
const fakeDocker = `
printf 'docker %s\n' "$*" >>"$FAKE/calls"
if [ "$1" = logs ]; then # asked once for each second of the wait: builtins only, no new process
  while read -r line; do echo "$line" >&2; done <"$FAKE/engine/containers/$2/log"
  exit 0
fi
env >>"$FAKE/env"
agent=docker-observability-agent
file_of() { case "$1" in *:*) echo "$FAKE/engine/tags/${1#*:}" ;; *) echo "$FAKE/engine/tags/latest" ;; esac; }
id_of() { case "$1" in sha256:*) echo "${1#sha256:}" ;; *) cat "$(file_of "$1")" ;; esac; }
start() { # [force]
  id=$(cat "$FAKE/engine/tags/latest") || exit 1
  [ ! -e "$FAKE/up-fails" ] || { echo 'fake: up failed' >&2; exit 1; }
  [ -e docker-compose.yml ] || { echo 'fake: no unit' >&2; exit 14; }
  for c in "$FAKE"/engine/containers/*; do
    [ -d "$c" ] && [ "$(cat "$c/project")" = obs-agent ] && rm -rf "$c"
  done
  n=$(($(cat "$FAKE/count" 2>/dev/null || echo 0) + 1)); echo "$n" >"$FAKE/count"
  c=$FAKE/engine/containers/run$n; mkdir "$c"
  echo obs-agent >"$c/project"; echo "$id" >"$c/image"; pwd >"$c/dir"; echo 'true 0' >"$c/state"
  if [ -e "$FAKE/silent/$id" ]; then echo 'nats connect failed' >"$c/log"; else echo '{"msg":"nats connected"}' >"$c/log"; fi
}
case "$*" in
  'version -f {{.Server.Os}}/{{.Server.Arch}}')
    [ -e "$FAKE/platform" ] || exit 1
    cat "$FAKE/platform" ;;
  'compose version') [ ! -e "$FAKE/no-compose" ] ;;
  'compose --project-directory '*' config --quiet')
    [ ! -e "$FAKE/old-compose" ] && [ -s "$5" ] && [ -s "$7" ] ;;
  'compose --env-file agent.env up -d --force-recreate') start ;;
  'compose --env-file agent.env down')
    [ -e agent.env ] || { echo "fake: couldn't find env file: agent.env" >&2; exit 1; }
    for c in "$FAKE"/engine/containers/*; do
      [ -d "$c" ] && [ "$(cat "$c/project")" = obs-agent ] && rm -rf "$c"
    done
    exit 0 ;;
  'compose --env-file agent.env ps -a -q agent')
    for c in "$FAKE"/engine/containers/*; do
      [ -d "$c" ] && [ "$(cat "$c/project")" = obs-agent ] && basename "$c"
    done
    exit 0 ;;
  'ps -aq --filter label=com.docker.compose.project='*)
    want=${4##*=}
    for c in "$FAKE"/engine/containers/*; do
      [ -d "$c" ] && [ "$(cat "$c/project")" = "$want" ] && basename "$c"
    done
    exit 0 ;;
  'inspect -f {{.Name}} '*) shift 3; for c; do echo "/name-$c"; done ;;
  'inspect -f {{index .Config.Labels "com.docker.compose.project.working_dir"}} '*) cat "$FAKE/engine/containers/$4/dir" ;;
  'inspect -f {{.Image}} '*) echo "sha256:$(cat "$FAKE/engine/containers/$4/image")" ;;
  'inspect -f {{.State.Running}} {{.RestartCount}} '*) cat "$FAKE/engine/containers/$4/state" ;;
  "image inspect -f {{.Id}} $agent"*)
    [ -e "$(file_of "$5")" ] || exit 1
    echo "sha256:$(id_of "$5")" ;;
  "tag "*" $agent"*) id=$(id_of "$2") && echo "$id" >"$(file_of "$3")" ;;
  "image rm $agent"*)
    shift 2; failed=0 # a name that cannot go does not stop the others
    for name; do
      f=$(file_of "$name"); [ -e "$f" ] || { echo "fake: no such image: $name" >&2; failed=1; continue; }
      id=$(cat "$f")
      if [ "$(cat "$FAKE"/engine/tags/* | grep -c "^$id\$")" = 1 ]; then
        if cat "$FAKE"/engine/containers/*/image 2>/dev/null | grep -q "^$id\$"; then
          echo 'fake: image is being used by running container' >&2; failed=1; continue
        fi
        rm "$FAKE/engine/images/$id"
      fi
      rm "$f"
    done
    exit "$failed" ;;
  'load -i '*)
    [ ! -e "$FAKE/load-fails" ] || { echo 'fake: invalid tar header' >&2; exit 1; }
    id=$(cat "$3"); echo image >"$FAKE/engine/images/$id"; echo "$id" >"$FAKE/engine/tags/latest"
    if [ -e "$FAKE/interrupt" ]; then kill -TERM "$PPID"; fi
    echo "Loaded image: $agent:latest" ;;
  'run --rm -i --pull never --user '*" --mount type=bind,source="*",target=/host $agent enroll -url "*)
    cat >"$FAKE/stdin"
    dir=${9#type=bind,source=}; dir=${dir%,target=/host}
    enrolls=$(cat "$FAKE/enrolls")
    if [ "$enrolls" = refused ]; then echo 'agent enroll: the token is not valid' >&2; exit 1; fi
    [ -d "$dir" ] || exit 125
    [ -e "$dir/agent.env" ] || printf 'HOST_ID=%s\n' "$enrolls" >"$dir/agent.env"
    echo "ca $enrolls" >"$dir/ca.crt"; date +%s%N >"$dir/$enrolls.creds" ;;
  *) echo "fake docker: unknown call: $*" >&2; exit 3 ;;
esac`

// fakeCurl serves $FAKE/www, to the pasted line on standard output and to the script into its file.
const fakeCurl = `
printf 'curl %s\n' "$*" >>"$FAKE/calls"
env >>"$FAKE/env"
out=''; url=''
while [ "$#" -gt 0 ]; do
  case "$1" in
    -o) out=$2; shift ;;
    https://*) url=$1 ;;
  esac
  shift
done
[ -n "$out" ] || exec cat "$FAKE/www/install"
if [ -e "$FAKE/curl-fails" ]; then exit 22; fi
cat "$FAKE/www/${url##*/}" >"$out"`

// machine is a server on which lines are pasted: a home directory with a space in its path, a fake engine, and a
// fake central host behind the fake curl.
type machine struct {
	t        *testing.T
	sh       string
	fake     string // the engine's files, and switches for the fakes
	home     string
	homeSh   string // home as sh writes it
	fakeSh   string
	path     string // the PATH of the pasted lines
	prologue string // more shell before the pasted lines
	brief    bool   // publish a script that asks 3 times for the connection, not 60: each question is two processes
}

const (
	testHost  = "host-1"
	testToken = "obs_enroll_" + "Zz0-_Zz0-_Zz0-_Zz0-_Zz0-_Zz0-_Zz0-_Zz0-_Zz0"
	imageA    = "aaaa"
	imageB    = "bbbb"
)

func newMachine(t *testing.T) *machine {
	t.Helper()
	m := &machine{t: t, sh: shell(t), fake: t.TempDir(), home: filepath.Join(t.TempDir(), "ho me")}
	for _, dir := range []string{m.home, filepath.Join(m.fake, "engine", "tags"), filepath.Join(m.fake, "engine", "images"),
		filepath.Join(m.fake, "engine", "containers"), filepath.Join(m.fake, "silent")} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	bin := t.TempDir()
	writeTool(t, bin, "docker", fakeDocker)
	writeTool(t, bin, "curl", fakeCurl)
	writeTool(t, bin, "sleep", "exit 0")
	writeTool(t, bin, "stat", `case "$*" in *docker.sock) [ ! -e "$FAKE/no-socket" ] && echo 998 ;; *) exec /usr/bin/stat "$@" ;; esac`)
	m.homeSh, m.fakeSh = posixPath(t, m.sh, m.home), posixPath(t, m.sh, m.fake)
	m.path = posixPath(t, m.sh, bin) + ":/usr/bin:/bin"
	m.set("platform", "linux/amd64\n")
	m.set("enrolls", testHost)
	m.publish(imageB)
	return m
}

func (m *machine) set(name, text string) {
	m.t.Helper()
	writeFile(m.t, filepath.Join(m.fake, name), text)
}

func (m *machine) dir() string   { return filepath.Join(m.home, testHost) }
func (m *machine) dirSh() string { return m.homeSh + "/" + testHost }

// publish lets central offer the agent image id.
func (m *machine) publish(id string) {
	m.t.Helper()
	unit := "# the unit that came with " + id + "\n"
	sum := func(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
	m.set("www/agent-image.tar", id)
	m.set("www/docker-compose.yml", unit)
	v := testValues()
	v.ImageSHA256, v.UnitSHA256 = sum(id), sum(unit)
	script := mustScript(m.t, v)
	if m.brief {
		short := strings.Replace(script, `[ "$n" -le 60 ]`, `[ "$n" -le 3 ]`, 1)
		if short == script {
			m.t.Fatal("the script's wait has another form now")
		}
		script = short
	}
	m.set("www/install", script)
}

// container puts a container on the engine.
func (m *machine) container(name, project, image, dir, log string) {
	m.t.Helper()
	for file, text := range map[string]string{"project": project, "image": image, "dir": dir, "log": log, "state": "true 0"} {
		m.set("engine/containers/"+name+"/"+file, text+"\n")
	}
}

// installed makes the machine one on which image A runs and is connected, with an agent.env as an owner may leave it.
func (m *machine) installed() {
	m.t.Helper()
	m.set("engine/images/"+imageA, "image\n")
	m.set("engine/tags/latest", imageA+"\n")
	m.container("old", "obs-agent", imageA, m.dirSh(), "nats connected")
	for name, text := range map[string]string{
		"agent.env": "HOST_ID=\"host-1\" # this one\r\nDOCKER_SOCKET_GID=998\r\n", "host-1.creds": "old creds\n",
		"ca.crt": "old ca\n", "docker-compose.yml": "# an old unit\n",
	} {
		writeFile(m.t, filepath.Join(m.dir(), name), text)
	}
}

// paste runs the lines of one use, as an admin pastes them, and returns the exit code and all output.
func (m *machine) paste(use, token, host, limit string) (int, string) {
	m.t.Helper()
	block, err := Command(use, "<token>", token, "<pin>", testPin, "<url>", testBase, "<host_id>", host, "<limit>", limit)
	if err != nil {
		m.t.Fatal(err)
	}
	return m.run(block)
}

// run runs block in a shell of this machine: its HOME is m.home, and its docker and curl are the fakes.
func (m *machine) run(block string) (int, string) {
	m.t.Helper()
	for _, name := range []string{"calls", "env", "stdin"} {
		if err := os.Remove(filepath.Join(m.fake, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			m.t.Fatal(err)
		}
	}
	cmd := exec.Command(m.sh, "-c", "PATH='"+m.path+"'; HOME='"+m.homeSh+"'; FAKE='"+m.fakeSh+"'; export PATH HOME FAKE\n"+m.prologue+"\n"+block) //nolint:gosec // G204: the pasted lines are what is tested
	cmd.Env = cleanEnv()
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		m.t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), string(out)
}

var workDir = regexp.MustCompile(`agent-install\.[A-Za-z0-9]+`)

// calls are what the last paste asked of docker and curl, with ~ for the home and WORK for the work directory.
func (m *machine) calls() []string {
	m.t.Helper()
	text := workDir.ReplaceAllString(strings.ReplaceAll(readFile(m.t, filepath.Join(m.fake, "calls")), m.homeSh, "~"), "WORK")
	return strings.Split(strings.TrimSpace(text), "\n")
}

// called says whether a call that begins with prefix was made.
func (m *machine) called(prefix string) bool {
	return slices.ContainsFunc(m.calls(), func(c string) bool { return strings.HasPrefix(c, prefix) })
}

func (m *machine) tag(name string) string {
	data, err := os.ReadFile(filepath.Join(m.fake, "engine", "tags", name)) //nolint:gosec // G304: a file of this test
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

// listing is every file of the engine and of the home, with its content.
func (m *machine) listing() map[string]string {
	m.t.Helper()
	out := map[string]string{}
	for _, root := range []string{filepath.Join(m.fake, "engine"), m.home} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			out[path] = "directory"
			if !d.IsDir() {
				out[path] = readFile(m.t, path)
			}
			return nil
		})
		if err != nil {
			m.t.Fatal(err)
		}
	}
	return out
}

// unchanged compares the machine with an earlier listing.
func (m *machine) unchanged(before map[string]string) {
	m.t.Helper()
	after := m.listing()
	if maps.Equal(before, after) {
		return
	}
	for path, text := range after {
		if was, ok := before[path]; !ok || was != text {
			m.t.Errorf("changed or new: %s: %q", path, text)
		}
	}
	for path := range before {
		if _, ok := after[path]; !ok {
			m.t.Errorf("gone: %s", path)
		}
	}
}
