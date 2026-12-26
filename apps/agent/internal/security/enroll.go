// Package security is `agent enroll`, the one-shot command that gives a new host its identity (L2_SCOPE.md
// §3.3.1; spec L2-M5-A02). It checks central's enrollment listener by its pinned key, makes the host's own key
// pair, exchanges a one-time token for a signed identity, and writes agent-<host_id>.creds, ca.crt and
// agent.env into the host's directory. The private key never leaves the machine.
//
// The running agent never uses this package: it holds no token and opens no listener (invariant 3). The
// command needs neither the Docker socket nor NATS, reads no environment variable, and never prints a token, a
// seed, a JWT or a text that came from the network (invariant 2).
package security

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/apps/agent/internal/config"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The exit codes. The install script reads them, and nothing that is printed.
const (
	exitDone   = 0
	exitFailed = 1
	exitUsage  = 2 // the command line, or the form of the token
)

const (
	// maxAttempts is how often a fresh key is sent in all, when central asks to try again.
	maxAttempts   = 5
	maxTokenInput = 1024
	tokenPrefix   = "obs_enroll_" //nolint:gosec // G101: a public prefix, not a credential
	tokenBytes    = 32
)

const (
	usageLine = "Usage: agent enroll -url https://<address>:<port> -pin sha256//<base64> -dir <directory> [-docker-gid <id>] [-token-file <file>]"
	// usageDocker is one line, so that it can be copied.
	usageDocker = `With the image, as the user who owns the host's directory $dir: printf '%s\n' "$T" | docker run --rm -i --pull never ` +
		`--user "$(id -u):$(id -g)" --mount "type=bind,source=$dir,target=/host" docker-observability-agent ` +
		`enroll -url "$base" -pin "$P" -docker-gid "$gid" -dir /host`

	leakedToken = "If it was the token, ask for a new one: other users of this machine may have seen it."

	tokenKept = "The token was not used and still works until it expires."
	tokenUsed = "Do not use this token again. Ask for a new one in the dashboard (New token)." //nolint:gosec // G101: a sentence, not a credential
	unchanged = "Nothing was changed in the directory."
)

// token is an enrollment token. It prints as [redacted] everywhere; only reveal returns it.
type token struct{ text string }

func (token) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, logging.Redacted) }
func (token) LogValue() slog.Value       { return slog.StringValue(logging.Redacted) }
func (t token) reveal() string           { return t.text }

// parseToken accepts only the exact form of a token, the issuer's own rule
// (apps/backend/internal/issuer/secret.go): central would refuse, and count, anything else.
func parseToken(text string) (token, bool) {
	rest, ok := strings.CutPrefix(text, tokenPrefix)
	raw, err := base64.RawURLEncoding.Strict().DecodeString(rest)
	if !ok || err != nil || len(raw) != tokenBytes || strings.ContainsAny(rest, "\r\n") {
		return token{}, false
	}
	return token{text}, true
}

// steps are the two actions that tests replace.
type steps struct {
	wait   func(ctx context.Context, d time.Duration) error
	rename func(from, to string) error
}

func waitFor(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Enroll is `agent enroll`: it exchanges a one-time token for this host's identity and returns the exit code.
func Enroll(ctx context.Context, args []string, stdin io.Reader, stderr io.Writer) int {
	return enroll(ctx, args, stdin, stderr, steps{wait: waitFor, rename: os.Rename})
}

func enroll(ctx context.Context, args []string, stdin io.Reader, stderr io.Writer, s steps) int {
	c := &command{stderr: stderr, steps: s}
	if code, ok := c.parse(args); !ok {
		return code
	}
	return c.run(ctx, stdin)
}

// command is one run.
type command struct {
	stderr io.Writer
	steps  steps

	server    listener
	dirPath   string
	gid       string
	tokenFile string
	dir       *directory
}

// say prints one line.
func (c *command) say(format string, args ...any) {
	_, _ = fmt.Fprintf(c.stderr, "agent enroll: "+format+"\n", args...)
}

// fail prints what happened, what became of the token (nothing when none was read), and that the directory is
// as it was.
func (c *command) fail(code int, what, tokenState string) int {
	for _, line := range []string{what, tokenState, unchanged} {
		if line != "" {
			c.say("%s", line)
		}
	}
	return code
}

func (c *command) badUsage(what string) (int, bool) {
	c.say("%s", what)
	c.say("%s", usageLine)
	c.say("%s", unchanged)
	return exitUsage, false
}

// parse reads the command line. It never repeats a value: any of them may be the token. The flag package would,
// so its own output is discarded.
func (c *command) parse(args []string) (code int, ok bool) {
	flags := flag.NewFlagSet("enroll", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	base, pin := flags.String("url", "", ""), flags.String("pin", "", "")
	flags.StringVar(&c.dirPath, "dir", "", "")
	flags.StringVar(&c.gid, "docker-gid", "", "")
	flags.StringVar(&c.tokenFile, "token-file", "", "")
	err := flags.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		c.say("%s", usageLine)
		c.say("The token is read from standard input, or from -token-file. Never give it as an argument.")
		c.say("-docker-gid is the group of this host's Docker socket (stat -c %%g /var/run/docker.sock); a directory without agent.env needs it.")
		c.say("%s", usageDocker)
		return exitDone, false
	}
	if err != nil || flags.NArg() > 0 {
		return c.badUsage("There is an argument that this command does not know, or an option without its value. " + leakedToken)
	}
	leaked := false
	flags.Visit(func(f *flag.Flag) {
		_, isToken := parseToken(strings.TrimSpace(f.Value.String()))
		leaked = leaked || isToken
	})
	if leaked {
		return c.badUsage("The token was given as an argument. Ask for a new one: other users of this machine may have seen it.")
	}
	if c.server.address, ok = parseBase(*base); !ok {
		return c.badUsage("-url is required, in the form https://<address>:<port> with nothing behind the port.")
	}
	if c.server.pin, ok = parsePin(*pin); !ok {
		return c.badUsage("-pin is required, in the form sha256//<base64> as the dashboard shows it.")
	}
	if c.dirPath == "" {
		return c.badUsage("-dir is required: the host's directory, which must exist.")
	}
	if c.gid != "" && !socketGID.MatchString(c.gid) {
		return c.badUsage("-docker-gid must be a number: the group of this host's Docker socket (stat -c %g /var/run/docker.sock).")
	}
	return exitDone, true
}

// run does everything that can fail before the token is sent, and then sends it.
func (c *command) run(ctx context.Context, stdin io.Reader) int {
	var err error
	if c.dir, err = openDirectory(c.dirPath, c.steps.rename); err != nil {
		return c.fail(exitFailed, err.Error()+".", "")
	}
	if c.dir.env == nil && c.gid == "" {
		code, _ := c.badUsage("-docker-gid is required, because the directory has no agent.env yet: " +
			"the group of this host's Docker socket (stat -c %g /var/run/docker.sock).")
		return code
	}
	if err := c.dir.removeLeftovers(); err != nil {
		return c.fail(exitFailed, c.cannotWrite(err), "")
	}

	t, err := c.readToken(ctx, stdin)
	if ctx.Err() != nil {
		return c.fail(exitFailed, "Stopped.", tokenKept)
	}
	if err != nil {
		return c.fail(exitUsage, err.Error()+".", "")
	}
	kept, err := c.dir.restrict()
	if err != nil {
		return c.fail(exitFailed, fmt.Sprintf("Cannot take the rights of other users on %s away: %v. Run it as the owner of the directory.", c.dirPath, bare(err)), tokenKept)
	}
	if !kept {
		c.say("Note: this file system does not keep file modes, so other users of this machine may be able to read %s, which holds this host's private key.", c.dirPath)
	}
	if err := c.dir.probe(); err != nil {
		return c.fail(exitFailed, c.cannotWrite(err), tokenKept)
	}
	return c.redeem(ctx, t)
}

func (c *command) cannotWrite(err error) string {
	return fmt.Sprintf("Cannot write in %s: %v. Run it as the owner of the directory.", c.dirPath, bare(err))
}

// readToken reads the token from -token-file or standard input. No error quotes what was read, nor the value
// of -token-file. A read of standard input that ctx ends is left behind; the process exits right after.
func (c *command) readToken(ctx context.Context, stdin io.Reader) (token, error) {
	source, name := stdin, "standard input"
	if c.tokenFile != "" {
		name = "the file of -token-file"
		info, err := os.Stat(c.tokenFile)
		if err != nil {
			return token{}, fmt.Errorf("cannot read %s: %w", name, bare(err))
		}
		if !info.Mode().IsRegular() {
			return token{}, errors.New("-token-file must name a regular file")
		}
		f, err := os.Open(c.tokenFile)
		if err != nil {
			return token{}, fmt.Errorf("cannot read %s: %w", name, bare(err))
		}
		defer func() { _ = f.Close() }()
		source = f
	}
	type input struct {
		data []byte
		err  error
	}
	got := make(chan input, 1)
	go func() {
		data, err := io.ReadAll(io.LimitReader(source, maxTokenInput+1))
		got <- input{data, err}
	}()
	var in input
	select {
	case <-ctx.Done():
		return token{}, ctx.Err()
	case in = <-got:
	}
	text := strings.TrimSpace(string(in.data))
	switch {
	case in.err != nil:
		return token{}, fmt.Errorf("cannot read the token from %s: %w", name, bare(in.err))
	case text == "" && c.tokenFile == "":
		return token{}, errors.New("no token on standard input; docker run needs -i")
	case len(in.data) > maxTokenInput:
		return token{}, fmt.Errorf("there is more than a token on %s. Nothing was sent", name)
	}
	t, ok := parseToken(text)
	if !ok {
		return token{}, fmt.Errorf("what was read from %s is not a complete token. Nothing was sent. Copy the token from the dashboard again", name)
	}
	return t, nil
}

// redeem sends the token, each time with a key of its own: central refuses a key that it has seen (D20).
func (c *command) redeem(ctx context.Context, t token) int {
	for attempt := 1; ; attempt++ {
		key, publicKey, err := newKey()
		if err != nil {
			return c.fail(exitFailed, "Could not make a key pair. Nothing was sent.", tokenKept)
		}
		answer, connected, err := c.server.exchange(ctx, t, publicKey)
		if err == nil && answer.status == http.StatusOK {
			code := c.accept(answer.body, key)
			key.Wipe()
			return code
		}
		key.Wipe()
		if err != nil {
			return c.noAnswer(ctx, connected, err)
		}
		refused := answer.refusal()
		if refused.retryAfter == 0 || attempt == maxAttempts {
			state := tokenUsed
			if refused.tokenUnused {
				state = tokenKept
			}
			what := refused.sentence()
			if refused.retryAfter > 0 {
				what = refusal{code: "busy"}.sentence()
			}
			return c.fail(exitFailed, what, state)
		}
		c.say("Central is busy; trying again in %d s (attempt %d of %d).", int(refused.retryAfter/time.Second), attempt+1, maxAttempts)
		if c.steps.wait(ctx, refused.retryAfter) != nil {
			return c.fail(exitFailed, "Stopped.", tokenKept)
		}
	}
}

func newKey() (key nkeys.KeyPair, publicKey string, err error) {
	if key, err = nkeys.CreateUser(); err != nil {
		return nil, "", err
	}
	publicKey, err = key.PublicKey()
	return key, publicKey, err
}

// noAnswer explains an attempt without a complete answer. Before a verified connection nothing can have been
// sent, so the token still works (D6). After it, err may hold a text of the server's and is not printed (D23).
func (c *command) noAnswer(ctx context.Context, connected bool, err error) int {
	state := tokenKept
	if connected {
		state = tokenUsed
	}
	switch {
	case ctx.Err() != nil:
		return c.fail(exitFailed, "Stopped.", state)
	case connected:
		return c.fail(exitFailed, "Central did not answer in time, or the connection broke.", state)
	case errors.Is(err, errWrongPin):
		return c.fail(exitFailed, "The server's key does not match -pin. Nothing was sent. Copy the command from the dashboard again; "+
			"if it still fails, something else is answering at this address.", state)
	}
	return c.fail(exitFailed, fmt.Sprintf("Could not connect to %s: %v. Nothing was sent.", c.server.address, err), state)
}

// identity is the answer that delivers a host's identity.
type identity struct {
	Version  int      `json:"version"`
	HostID   string   `json:"hostId"`
	Kind     string   `json:"kind"`
	JWT      string   `json:"jwt"` //nolint:gosec // G117: only decoded, never encoded
	CACert   string   `json:"caCrt"`
	Settings settings `json:"settings"`
}

const kindRotate = "rotate"

// creds checks the answer (spec §6.5, steps 1 to 5) and returns the .creds file it makes with key. Each error is
// a fixed sentence; the only text of the answer in one is a host id that has passed its check.
func (id identity) creds(env hostEnv, key nkeys.KeyPair) ([]byte, error) {
	if id.Version != replyVersion || (id.Kind != "enroll" && id.Kind != kindRotate) {
		return nil, errors.New("this agent does not understand it")
	}
	if subjects.ValidateHostID(id.HostID) != nil {
		return nil, errors.New("it names no valid host")
	}
	if env != nil && env.hostID() != id.HostID {
		return nil, fmt.Errorf("this directory belongs to host %s, but the token was for host %s. Use a directory of its own for %s",
			env.hostID(), id.HostID, id.HostID)
	}
	for _, s := range id.Settings.list() {
		if !envValue.MatchString(s.value) {
			return nil, fmt.Errorf("its value for %s is missing or not safe to write", s.key)
		}
	}
	if _, err := logging.ParseLevel(id.Settings.LogLevel); err != nil {
		return nil, fmt.Errorf("its value for %s is not a log level", logging.LevelEnv)
	}
	seed, err := key.Seed()
	if err != nil {
		return nil, errors.New("the new key pair cannot be read")
	}
	defer clear(seed)
	creds, err := jwt.FormatUserConfig(id.JWT, seed)
	if err != nil {
		return nil, errors.New("its identity does not belong to the key that this host made")
	}
	if claims, err := jwt.DecodeUserClaims(id.JWT); err != nil || claims.Name != credsPrefix+id.HostID {
		return nil, errors.New("its identity belongs to another host")
	}
	return creds, nil
}

// accept puts a good answer in place, all of it or nothing. It does not stop for a cancelled run: the token is
// already used.
func (c *command) accept(body []byte, key nkeys.KeyPair) int {
	unusable := func(reason string) int {
		return c.fail(exitFailed, "Central's answer cannot be used: "+reason+".", tokenUsed)
	}
	var id identity
	if json.Unmarshal(body, &id) != nil {
		return unusable("this agent does not understand it")
	}
	creds, err := id.creds(c.dir.env, key)
	if err != nil {
		return unusable(err.Error())
	}
	defer c.dir.discard()
	changes, err := c.dir.stageAll(id.HostID, []byte(id.CACert), creds, newEnv(id.HostID, c.gid, id.Settings))
	if err != nil {
		return c.fail(exitFailed, fmt.Sprintf("Could not write the files: %v.", err), tokenUsed)
	}
	if !c.agentAccepts(id, changes) {
		return unusable("the agent would not start with it")
	}
	if err := c.dir.replace(changes); err != nil {
		what := fmt.Sprintf("Could not write the files: %v.", err)
		var half *halfDoneError
		if !errors.As(err, &half) {
			return c.fail(exitFailed, what, tokenUsed)
		}
		c.say("%s", what)
		c.say("%s", tokenUsed)
		for _, f := range half.stuck {
			if f.backup == "" {
				c.say("%s is new and could not be removed again: delete it before the next run.", f.name)
				continue
			}
			c.say("%s is new, and its old content is in %s beside it: rename that file to %s before the next run, which would delete it.", f.name, filepath.Base(f.backup), f.name)
		}
		return exitFailed
	}
	if err := c.dir.flush(); err != nil {
		c.say("Note: the files are in place, but the directory could not be flushed to disk: %v.", bare(err))
	}
	c.succeeded(id, changes)
	return exitDone
}

// agentAccepts runs the agent's own check of its configuration on the staged files, so that what is put in place
// is what the agent starts with (D21). The paths are the ones that the unit binds in the container.
func (c *command) agentAccepts(id identity, changes []change) bool {
	env := map[string]string{config.EnvHostID: id.HostID,
		config.EnvNATSTLSCA: c.dir.file(caName)} // the present one, when it is equal to central's
	for _, s := range id.Settings.list() {
		env[s.key] = s.value
	}
	for _, f := range changes {
		switch f.name {
		case caName:
			env[config.EnvNATSTLSCA] = f.staged
		case credsName(id.HostID):
			env[config.EnvNATSCredsFile] = f.staged
		}
	}
	_, err := config.Load(func(key string) string { return env[key] })
	return err == nil
}

// succeeded says what was written, and where a kept agent.env differs from what central gives now.
func (c *command) succeeded(id identity, changes []change) {
	names := make([]string, len(changes))
	for i, f := range changes {
		names[i] = f.name
	}
	what, after := "is enrolled", ""
	if id.Kind == kindRotate {
		what, after = "has a new identity", " The old identity works until Finish is chosen in the dashboard."
	}
	c.say("host %s %s. Written: %s.%s", id.HostID, what, strings.Join(names, ", "), after)
	if c.dir.env == nil {
		return
	}
	c.say("%s was kept.", envName)
	for _, s := range id.Settings.list() {
		if s.key != logging.LevelEnv && c.dir.env.differs(s.key, s.value) { // the level is the host's own choice
			c.say("%s was kept. Central now gives %s=%s; the file says something else. Correct it if the agent does not connect.", envName, s.key, s.value)
		}
	}
}
