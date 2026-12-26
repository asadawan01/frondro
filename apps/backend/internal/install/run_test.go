package install

import (
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestScriptRefusesTheMachine is T9: each refusal before the first download, with its own words and no trace.
func TestScriptRefusesTheMachine(t *testing.T) {
	limitText := "the line L= must be 0, or whole hours from 1h to 876000h"
	cases := []struct {
		name               string
		use                string // enroll when empty
		token, host, limit string // legal values when empty; - stands for an empty one
		setup              func(m *machine)
		want               string
	}{
		{name: "no host", host: "-", want: "the line H= holds no host id"},
		{name: "host with a dot", host: "host.1", want: "the line H= holds no host id"},
		{name: "host too long", host: strings.Repeat("h", 65), want: "longer than 64 characters"},
		{name: "another token", token: "obs_mcp_abc", want: "the line T= holds no token"},                 //nolint:gosec // G101: a made-up token
		{name: "damaged token", token: "obs_enroll_abc.def", want: "the line T= holds no complete token"}, //nolint:gosec // G101: a made-up token
		{name: "limit in days", limit: "30d", want: limitText},
		{name: "limit of no hours", limit: "0h", want: limitText},
		{name: "limit without digits", limit: "h", want: limitText},
		{name: "limit too long", limit: "876001h", want: limitText},
		{name: "limit of ten digits", limit: "9999999999h", want: limitText},

		{name: "a tool is missing", want: "docker is not installed", setup: func(m *machine) {
			bin := m.t.TempDir()
			// Full paths, and PATH stays as it is: /usr/bin may hold the machine's own docker and curl.
			for _, tool := range []string{"/bin/sh", "/bin/cat", "/usr/bin/env", "/bin/rm"} {
				writeTool(m.t, bin, path.Base(tool), `exec `+tool+` "$@"`)
			}
			writeTool(m.t, bin, "curl", fakeCurl)
			m.path = posixPath(m.t, m.sh, bin)
		}},
		{name: "no engine", want: "cannot use Docker: start it, or run this as root", setup: func(m *machine) {
			if err := os.Remove(filepath.Join(m.fake, "platform")); err != nil {
				m.t.Fatal(err)
			}
		}},
		{name: "another platform", want: "this machine is linux/arm64; the agent image is for linux/amd64 only",
			setup: func(m *machine) { m.set("platform", "linux/arm64\n") }},
		{name: "no Compose", want: "the Docker Compose plugin is not installed", setup: func(m *machine) { m.set("no-compose", "") }},
		{name: "no socket", want: "Docker's socket is not at /var/run/docker.sock", setup: func(m *machine) { m.set("no-socket", "") }},
		{name: "no home", want: "HOME names no directory", setup: func(m *machine) { m.prologue = "unset HOME" }},

		{name: "the central host", want: "this machine runs the central stack", setup: func(m *machine) {
			m.container("central", "docker-observability", imageA, "/srv/central", "")
		}},
		{name: "two agents", want: "more than one agent on this machine: /name-old /name-other.", setup: func(m *machine) {
			m.installed()
			m.container("other", "obs-agent", imageA, "/srv/other", "")
		}},
		{name: "an agent of unknown origin", want: "does not say where it was started", setup: func(m *machine) {
			m.container("old", "obs-agent", imageA, "", "")
		}},
		{name: "a path with a comma", want: "holds a comma, a quote or a line break", setup: func(m *machine) {
			m.container("old", "obs-agent", imageA, "/srv/a,b", "")
		}},

		{name: "another host", host: "host-2", want: "this machine already runs host host-1, and the command is for host host-2",
			setup: (*machine).installed},
		{name: "two host ids", want: "has no usable HOST_ID", setup: func(m *machine) {
			m.installed()
			writeFile(m.t, filepath.Join(m.dir(), "agent.env"), "HOST_ID=host-1\nHOST_ID=host-1\n")
		}},
		{name: "an agent without its file", want: "which has no agent.env. If that agent is no longer wanted, run: docker rm -f old",
			setup: func(m *machine) {
				m.installed()
				if err := os.Remove(filepath.Join(m.dir(), "agent.env")); err != nil {
					m.t.Fatal(err)
				}
			}},

		{name: "nothing to upgrade", use: "upgrade", want: "no agent is installed here. To add this machine, paste the command from Add Host"},
		{name: "a used directory", want: "exists and is not empty", setup: func(m *machine) {
			writeFile(m.t, filepath.Join(m.dir(), "notes.txt"), "mine\n")
		}},
		{name: "a directory of someone else", use: "upgrade", want: "this user cannot write", setup: func(m *machine) {
			m.installed()
			if err := os.Chmod(m.dir(), 0o555); err != nil { //nolint:gosec // G302: a directory without the right to write
				m.t.Fatal(err)
			}
			m.t.Cleanup(func() { _ = os.Chmod(m.dir(), 0o755) }) //nolint:gosec // G302: a directory
			probe := filepath.Join(m.dir(), "probe")
			if os.WriteFile(probe, nil, 0o600) == nil {
				_ = os.Remove(probe)
				m.t.Skip("a mode does not stop this user from writing")
			}
		}},
	}
	legal := func(value, fallback string) string {
		switch value {
		case "":
			return fallback
		case "-":
			return ""
		}
		return value
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := newMachine(t)
			if c.setup != nil {
				c.setup(m)
			}
			before := m.listing()
			token := legal(c.token, testToken)
			code, out := m.paste(legal(c.use, "enroll"), token, legal(c.host, testHost), legal(c.limit, "720h"))
			if code != 1 || !strings.Contains(out, "install: ") || !strings.Contains(out, c.want) {
				t.Errorf("exit %d, want 1 and %q:\n%s", code, c.want, out)
			}
			if strings.Contains(out, token) {
				t.Errorf("the output holds the token:\n%s", out)
			}
			for _, call := range m.calls()[1:] { // the first is the pasted curl
				if strings.HasPrefix(call, "curl ") || strings.HasPrefix(call, "docker run ") {
					t.Errorf("the refusal came after %q", call)
				}
			}
			m.unchanged(before)
		})
	}
}

// noTokenLeft fails when the token is anywhere but on the enroll step's standard input.
func (m *machine) noTokenLeft(out string) {
	m.t.Helper()
	if got := readFile(m.t, filepath.Join(m.fake, "stdin")); got != testToken+"\n" {
		m.t.Errorf("the enroll step read %q", got)
	}
	if strings.Contains(out, testToken) {
		m.t.Error("the output holds the token")
	}
	for _, root := range []string{m.fake, m.home} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && d.Name() != "stdin" && strings.Contains(readFile(m.t, path), testToken) {
				m.t.Errorf("%s holds the token", path)
			}
			return err
		})
		if err != nil {
			m.t.Fatal(err)
		}
	}
}

// homeEntries are the names in the home directory.
func (m *machine) homeEntries() []string {
	m.t.Helper()
	entries, err := os.ReadDir(m.home)
	if err != nil {
		m.t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// TestScriptUses is T10: the three uses of the pasted lines, and an agent that logs warnings only.
func TestScriptUses(t *testing.T) {
	const find = "docker ps -aq --filter label=com.docker.compose.project="
	t.Run("new host", func(t *testing.T) {
		t.Parallel()
		m := newMachine(t)
		code, out := m.paste("enroll", testToken, testHost, "720h")
		if code != 0 || !strings.Contains(out, "install: host host-1 is connected (agent v0.2.0-3-gabc1234). Its files are in "+m.dirSh()+".") {
			t.Fatalf("exit %d:\n%s", code, out)
		}
		m.noTokenLeft(out)
		get := "curl -fsSk --pinnedpubkey " + testPin
		load := " --connect-timeout 10 --max-time 900 --retry 8 --retry-max-time 300 -o ~/WORK/"
		want := []string{
			get + " " + testBase + "/install",
			"docker version -f {{.Server.Os}}/{{.Server.Arch}}",
			"docker compose version",
			find + "docker-observability --filter label=com.docker.compose.service=backend",
			find + "obs-agent --filter label=com.docker.compose.service=agent --filter label=com.docker.compose.oneoff=False",
			get + load + "docker-compose.yml " + testBase + "/install/docker-compose.yml",
			get + load + "agent-image.tar " + testBase + "/install/agent-image.tar",
			"docker compose --project-directory ~/WORK/check --env-file ~/WORK/check/agent.env -f ~/WORK/docker-compose.yml config --quiet",
			"docker image inspect -f {{.Id}} docker-observability-agent",
			"docker load -i ~/WORK/agent-image.tar",
			"docker image inspect -f {{.Id}} docker-observability-agent",
			"docker run --rm -i --pull never --user USER --mount type=bind,source=~/host-1,target=/host docker-observability-agent " +
				"enroll -url " + testBase + " -pin " + testPin + " -docker-gid 998 -dir /host",
			"docker compose --env-file agent.env up -d --force-recreate",
			"docker compose --env-file agent.env ps -a -q agent",
			"docker logs run1",
		}
		got := m.calls()
		for i, call := range got {
			if before, after, ok := strings.Cut(call, " --user "); ok {
				_, after, _ = strings.Cut(after, " ")
				got[i] = before + " --user USER " + after
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("calls:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		wantEnv := "HOST_ID=host-1\n\n# The oldest log line this host sends to the archive: hours, or 0 for everything Docker still has.\n" +
			"LOG_ARCHIVE_BACKFILL_MAX_AGE=720h\n"
		if env := readFile(t, filepath.Join(m.dir(), "agent.env")); env != wantEnv {
			t.Errorf("agent.env: %q", env)
		}
		entries, _ := os.ReadDir(m.dir())
		if names := m.homeEntries(); len(entries) != 4 || !slices.Equal(names, []string{testHost}) {
			t.Errorf("home holds %v, the host's directory %v", names, entries)
		}
		if m.tag("latest") != imageB || m.tag("previous") != "" || m.tag("before-install") != "" {
			t.Error("a first install left other tags")
		}
	})
	for limit, want := range map[string]string{"0": "0", "": "720h", "48h": "48h"} {
		t.Run("new host with limit "+limit, func(t *testing.T) {
			t.Parallel()
			m := newMachine(t)
			if code, out := m.paste("enroll", testToken, testHost, limit); code != 0 {
				t.Fatalf("exit %d:\n%s", code, out)
			}
			if env := readFile(t, filepath.Join(m.dir(), "agent.env")); !strings.HasSuffix(env, "\nLOG_ARCHIVE_BACKFILL_MAX_AGE="+want+"\n") {
				t.Errorf("agent.env: %q", env)
			}
		})
	}
	identity := func(m *machine) string {
		return readFile(m.t, filepath.Join(m.dir(), "agent.env")) + readFile(m.t, filepath.Join(m.dir(), "ca.crt")) +
			readFile(m.t, filepath.Join(m.dir(), "host-1.creds"))
	}
	t.Run("upgrade", func(t *testing.T) {
		t.Parallel()
		m := newMachine(t)
		m.installed()
		// The directory comes from the container, not from the home directory of whoever pastes.
		other := filepath.Join(filepath.Dir(m.home), "somebody else")
		if err := os.Mkdir(other, 0o750); err != nil {
			t.Fatal(err)
		}
		before := identity(m)
		// A token left over in the admin's shell from an earlier paste must not turn the upgrade into a rotation.
		m.prologue = "HOME='" + posixPath(t, m.sh, other) + "'; T=" + testToken
		code, out := m.paste("upgrade", "", testHost, "")
		if code != 0 || m.called("docker run ") {
			t.Fatalf("exit %d, enroll step %v:\n%s", code, m.called("docker run "), out)
		}
		if identity(m) != before {
			t.Error("the upgrade changed the host's identity or its agent.env")
		}
		if unit := readFile(t, filepath.Join(m.dir(), "docker-compose.yml")); !strings.Contains(unit, "came with bbbb") {
			t.Errorf("the unit is still %q", unit)
		}
		if m.tag("latest") != imageB || m.tag("previous") != imageA || m.tag("before-install") != "" {
			t.Errorf("tags: latest %s, previous %s, before-install %s", m.tag("latest"), m.tag("previous"), m.tag("before-install"))
		}
		if entries, _ := os.ReadDir(other); len(entries) != 0 {
			t.Errorf("left behind: %v", entries)
		}
	})
	t.Run("rotation", func(t *testing.T) {
		t.Parallel()
		m := newMachine(t)
		m.installed()
		m.publish(imageA)
		env := readFile(t, filepath.Join(m.dir(), "agent.env"))
		code, out := m.paste("rotate", testToken, testHost, "")
		if code != 0 || !m.called("docker compose --env-file agent.env up -d --force-recreate") {
			t.Fatalf("exit %d:\n%s", code, out)
		}
		m.noTokenLeft(out)
		if got := readFile(t, filepath.Join(m.dir(), "agent.env")); got != env {
			t.Errorf("agent.env: %q", got)
		}
		if readFile(t, filepath.Join(m.dir(), "host-1.creds")) == "old creds\n" {
			t.Error("the identity is still the old one")
		}
		if m.tag("previous") != "" {
			t.Error("the same image became the way back to itself")
		}
	})
	t.Run("an agent that logs warnings only", func(t *testing.T) {
		t.Parallel()
		m := newMachine(t)
		m.installed()
		writeFile(t, filepath.Join(m.dir(), "agent.env"), "HOST_ID=host-1\nLOG_LEVEL=WARN\n")
		m.set("silent/"+imageB, "")
		code, out := m.paste("upgrade", "", testHost, "")
		if code != 0 || !strings.Contains(out, "With LOG_LEVEL=warn it does not say that it is connected: check that in the dashboard.") {
			t.Errorf("exit %d:\n%s", code, out)
		}
	})
}

// TestScriptUndoes is T11: a failure before the agent is replaced leaves the machine as it was.
func TestScriptUndoes(t *testing.T) {
	fail := func(name string) func(m *machine) { return func(m *machine) { m.set(name, "") } }
	for name, c := range map[string]struct {
		use   string
		fresh bool
		setup func(m *machine)
		want  string
	}{
		"damaged image":             {use: "upgrade", setup: func(m *machine) { m.set("www/agent-image.tar", "bbbc") }, want: "agent-image.tar does not match its checksum"},
		"damaged unit":              {use: "upgrade", setup: func(m *machine) { m.set("www/docker-compose.yml", "x") }, want: "docker-compose.yml does not match its checksum"},
		"no download":               {use: "upgrade", setup: fail("curl-fails"), want: "could not download docker-compose.yml (curl exit 22)"},
		"old Compose":               {use: "rotate", setup: fail("old-compose"), want: "version 2.24 or later is needed"},
		"failed load":               {use: "upgrade", setup: fail("load-fails"), want: "docker load refused the agent image"},
		"failed load on new host":   {use: "enroll", fresh: true, setup: fail("load-fails"), want: "docker load refused the agent image"},
		"interrupted load":          {use: "upgrade", setup: fail("interrupt")},
		"interrupt on new host":     {use: "enroll", fresh: true, setup: fail("interrupt")},
		"refused token":             {use: "rotate", setup: func(m *machine) { m.set("enrolls", "refused") }, want: "enrollment did not finish; nothing was changed here"},
		"refused token on new host": {use: "enroll", fresh: true, setup: func(m *machine) { m.set("enrolls", "refused") }, want: "enrollment did not finish; nothing was changed here"},
		"no install files yet":      {use: "upgrade", setup: func(m *machine) { m.set("www/install", string(NotReady())) }, want: "install: central has no install files yet"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := newMachine(t)
			if !c.fresh {
				m.installed()
			}
			c.setup(m)
			before := m.listing()
			code, out := m.paste(c.use, testToken, testHost, "720h")
			if code == 0 || !strings.Contains(out, c.want) {
				t.Errorf("exit %d, want a failure and %q:\n%s", code, c.want, out)
			}
			if m.called("docker compose --env-file") {
				t.Error("the agent was started")
			}
			m.unchanged(before)
		})
	}
	t.Run("a token of another host", func(t *testing.T) {
		m := newMachine(t)
		m.set("enrolls", "host-9")
		code, out := m.paste("enroll", testToken, testHost, "720h")
		if want := "the token was for host host-9, not host-1. Delete " + m.dirSh() + " and use a new token"; code != 1 || !strings.Contains(out, want) {
			t.Errorf("exit %d, want %q:\n%s", code, want, out)
		}
		if m.called("docker compose --env-file") || m.tag("latest") != "" {
			t.Error("the agent was started, or its image stayed")
		}
		if _, err := os.Stat(filepath.Join(m.dir(), "host-9.creds")); err != nil {
			t.Error("the identity that the token gave was deleted without a word")
		}
	})
}

// TestScriptWayBack is T12: the image named previous is always the last one that was connected.
func TestScriptWayBack(t *testing.T) {
	t.Parallel()
	m := newMachine(t)
	m.brief = true // the first install below waits all of the 60 times
	m.installed()
	back := "install: to go back to the image that worked before:\n  cd '" + m.dirSh() + "'\n" +
		"  docker tag docker-observability-agent:previous docker-observability-agent\n  docker compose --env-file agent.env up -d\n"
	why := "install: the agent started but did not connect within 60 seconds. It keeps trying. To see why:\n  cd '" + m.dirSh() + "'\n" +
		"  docker compose --env-file agent.env logs --tail 20 agent\n"
	for _, id := range []string{imageB, "b2b2"} {
		m.set("silent/"+id, "")
	}
	steps := []struct {
		image    string
		fails    bool
		previous string
	}{
		{imageB, true, imageA},
		{imageB, true, imageA},
		{"b2b2", true, imageA},
		{"cccc", false, imageA},
		{"dddd", false, "cccc"},
	}
	for i, step := range steps {
		m.publish(step.image)
		code, out := m.paste("upgrade", "", testHost, "")
		if (code == 1) != step.fails || (code == 0) == step.fails {
			t.Fatalf("run %d with %s: exit %d:\n%s", i+1, step.image, code, out)
		}
		if step.fails != strings.Contains(out, why+back) {
			t.Errorf("run %d with %s: the way back is missing, or not wanted:\n%s", i+1, step.image, out)
		}
		if m.tag("latest") != step.image || m.tag("previous") != step.previous || m.tag("before-install") != "" {
			t.Errorf("run %d with %s: latest %s, previous %s, before-install %s", i+1, step.image, m.tag("latest"), m.tag("previous"), m.tag("before-install"))
		}
		if names := m.homeEntries(); !slices.Equal(names, []string{testHost}) {
			t.Errorf("run %d: home holds %v", i+1, names)
		}
	}

	t.Run("first install", func(t *testing.T) {
		t.Parallel()
		m := newMachine(t)
		m.set("silent/"+imageB, "")
		code, out := m.paste("enroll", testToken, testHost, "720h")
		asked := 0
		for _, call := range m.calls() {
			if strings.HasPrefix(call, "docker logs ") {
				asked++
			}
		}
		if asked != 61 {
			t.Errorf("asked %d times for the connection, once a second; want 61, for 60 seconds", asked)
		}
		if code != 1 || strings.Contains(out, "go back") ||
			!strings.Contains(out, "Do not paste the token again; to retry, paste the upgrade command.") {
			t.Errorf("exit %d:\n%s", code, out)
		}
	})
	t.Run("no start", func(t *testing.T) {
		t.Parallel()
		m := newMachine(t)
		m.installed()
		m.set("up-fails", "")
		code, out := m.paste("upgrade", "", testHost, "")
		if code != 1 || !strings.Contains(out, "install: the agent did not start. To see why:") || !strings.Contains(out, "go back") {
			t.Errorf("exit %d:\n%s", code, out)
		}
	})
}

// TestCleanupLines (spec L2-M5-W24, T3): the lines to paste after a removal take the named host's agent, its
// directory and its images off the machine. On another machine, or without their first line, they do nothing (AC5).
func TestCleanupLines(t *testing.T) {
	t.Parallel()
	installed := func(previous bool) *machine {
		m := newMachine(t)
		m.installed()
		if previous { // no container uses it, so nothing but the lines themselves protects it
			m.set("engine/images/"+imageB, "image\n")
			m.set("engine/tags/previous", imageB+"\n")
		}
		m.container("other", "web", "cccc", "/srv/web", "")
		m.set("engine/images/cccc", "image\n")
		writeFile(t, filepath.Join(m.home, "notes.txt"), "mine\n")
		return m
	}
	for _, previous := range []bool{true, false} {
		m := installed(previous)
		_, out := m.paste("cleanup", "", testHost, "")
		if names := m.homeEntries(); !slices.Equal(names, []string{"notes.txt"}) {
			t.Errorf("previous %v: the home holds %v; want the other file alone\n%s", previous, names, out)
		}
		var left []string
		for path := range m.listing() {
			if rel, err := filepath.Rel(filepath.Join(m.fake, "engine"), path); err == nil && strings.Count(filepath.ToSlash(rel), "/") == 1 && !strings.HasPrefix(rel, "..") {
				left = append(left, filepath.ToSlash(rel))
			}
		}
		if slices.Sort(left); !slices.Equal(left, []string{"containers/other", "images/cccc"}) {
			t.Errorf("previous %v: the engine holds %v; want nothing of the agent and all of the rest\n%s", previous, left, out)
		}
		if strings.Contains(out, "no such image") == previous {
			t.Errorf("previous %v: the output is\n%s", previous, out)
		}
	}

	block, err := Command("cleanup", "<host_id>", testHost)
	if err != nil {
		t.Fatal(err)
	}
	_, withoutID, _ := strings.Cut(block, "\n")
	for name, lines := range map[string]string{
		"another host's machine": strings.Replace(block, "H="+testHost, "H=host-2", 1),
		"the first line missing": withoutID,
	} {
		m := installed(true)
		before := m.listing()
		if code, out := m.run(lines); code == 0 {
			t.Errorf("%s: exit 0; want a failure\n%s", name, out)
		}
		m.unchanged(before)
	}
}
