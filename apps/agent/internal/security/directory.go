package security

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/agent/internal/config"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The files of a host's directory, as deploy/agent/docker-compose.yml binds them. The agent runs as uid 65532
// and reads them through single-file binds, so they are 0644; the directory's 0700 is what guards the seed
// (spec L2-M5-A02 D3).
const (
	caName      = "ca.crt"
	envName     = "agent.env"
	credsPrefix = "agent-"
	credsSuffix = ".creds"

	dirMode  fs.FileMode = 0o700
	fileMode fs.FileMode = 0o644

	tempPattern = ".agent-enroll-*.tmp"
	probeBytes  = 64 << 10

	// envSocketGID is the unit's own key: compose reads it, the agent does not.
	envSocketGID = "DOCKER_SOCKET_GID"
)

var (
	tempName  = regexp.MustCompile(`^\.agent-enroll-[0-9]+\.tmp$`)
	socketGID = regexp.MustCompile(`^[0-9]{1,10}$`)
	// envValue is what a value in agent.env may hold: compose gives a meaning to $, #, quotes and spaces, and a
	// line break would add a key (D22).
	envValue = regexp.MustCompile(`^[A-Za-z0-9.:/_\[\]-]+$`)
	envLine  = regexp.MustCompile(`^\s*(?:export\s+)?([A-Z_]+)\s*=(.*)$`)
)

func credsName(hostID string) string { return credsPrefix + hostID + credsSuffix }

// hostEnv is an existing agent.env: the raw values of each key, in the order of its lines.
type hostEnv map[string][]string

// parseEnv reads the lines that assign a key, as compose does.
func parseEnv(text string) hostEnv {
	env := hostEnv{}
	for line := range strings.SplitSeq(text, "\n") {
		if m := envLine.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			env[m[1]] = append(env[m[1]], envLineValue(strings.TrimSpace(m[2])))
		}
	}
	return env
}

// envLineValue takes the quotes or the comment off a value.
func envLineValue(v string) string {
	if v != "" && (v[0] == '"' || v[0] == '\'') {
		if inside, after, ok := strings.Cut(v[1:], v[:1]); ok {
			if after = strings.TrimSpace(after); after == "" || after[0] == '#' {
				return inside
			}
		}
	}
	v, _, _ = strings.Cut(v, " #")
	return strings.TrimSpace(v)
}

func (e hostEnv) hostID() string { return e[config.EnvHostID][0] }

// usable requires exactly one valid value for the two keys that the unit itself needs.
func (e hostEnv) usable() error {
	valid := map[string]func(string) bool{
		config.EnvHostID: func(v string) bool { return subjects.ValidateHostID(v) == nil },
		envSocketGID:     socketGID.MatchString,
	}
	for _, key := range []string{config.EnvHostID, envSocketGID} {
		if v := e[key]; len(v) != 1 || !valid[key](v[0]) {
			return fmt.Errorf("%s has no usable %s; correct it first", envName, key)
		}
	}
	return nil
}

// differs says whether the file gives key another value than central does. The last line wins, as in compose; a
// missing or empty value is no difference, and neither are two ways to write one duration.
func (e hostEnv) differs(key, central string) bool {
	v := e[key]
	if len(v) == 0 || v[len(v)-1] == "" || v[len(v)-1] == central {
		return false
	}
	have, err1 := time.ParseDuration(v[len(v)-1])
	want, err2 := time.ParseDuration(central)
	return err1 != nil || err2 != nil || have != want
}

// settings are the values of agent.env that central decides.
type settings struct {
	NATSURL           string `json:"natsUrl"`
	NATSTLSServerName string `json:"natsTlsServerName"`
	HeartbeatInterval string `json:"agentHeartbeatInterval"`
	LogLevel          string `json:"logLevel"`
}

// setting is one key of agent.env with central's value.
type setting struct{ key, value string }

func (s settings) list() []setting {
	return []setting{{config.EnvNATSURL, s.NATSURL}, {config.EnvNATSTLSServerName, s.NATSTLSServerName},
		{config.EnvHeartbeatInterval, s.HeartbeatInterval}, {logging.LevelEnv, s.LogLevel}}
}

// newEnv is the agent.env of a new host. It ends with a line break, so the install script may append a line.
func newEnv(hostID, gid string, s settings) []byte {
	return fmt.Appendf(nil, `# This host's settings, written by `+"`agent enroll`"+`. No value here is a secret.
# Docker Compose reads this file twice: always pass --env-file agent.env.
# Optional settings and their defaults: deploy/agent/agent.env.example in the frondro repository.
# NATS_TLS_CA and NATS_CREDS_FILE are fixed by docker-compose.yml: never set them here.
# Write a comment on a line of its own, never behind a value.

# This host's id. It also names the file agent-<HOST_ID>.creds.
%s=%s

# The central NATS server, and the name on its certificate.
%s=%s
%s=%s

# The group of this host's Docker socket: stat -c %%g /var/run/docker.sock
%s=%s

# Must equal the central server's AGENT_HEARTBEAT_INTERVAL.
%s=%s

# debug, info, warn or error.
%s=%s
`, config.EnvHostID, hostID, config.EnvNATSURL, s.NATSURL, config.EnvNATSTLSServerName, s.NATSTLSServerName,
		envSocketGID, gid, config.EnvHeartbeatInterval, s.HeartbeatInterval, logging.LevelEnv, s.LogLevel)
}

// directory is the host's directory. Its files change only in replace; everything before that is done on
// temporary files beside them.
type directory struct {
	path   string
	rename func(from, to string) error
	env    hostEnv  // nil when there is no agent.env
	temps  []string // the paths of the temporary files that discard removes
}

// openDirectory checks what is there and changes nothing. A link in place of a file is refused, and so is a
// file that could not be copied later, when the token would already be used up.
func openDirectory(path string, rename func(from, to string) error) (*directory, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("-dir is not a directory that can be used: %w", bare(err))
	}
	if !info.IsDir() {
		return nil, errors.New("-dir is not a directory")
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read %s: %w", path, bare(err))
	}
	d := &directory{path: path, rename: rename}
	for _, e := range entries {
		name := e.Name()
		if name != caName && name != envName && (!strings.HasPrefix(name, credsPrefix) || !strings.HasSuffix(name, credsSuffix)) {
			continue
		}
		old, err := d.read(name)
		if err != nil {
			return nil, err
		}
		if name == envName && old != nil {
			d.env = parseEnv(string(old.data))
			if err := d.env.usable(); err != nil {
				return nil, err
			}
		}
	}
	return d, nil
}

// bare drops the path that package os puts into an error, where the sentence names the file itself.
func bare(err error) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Err
	}
	return err
}

func (d *directory) file(name string) string { return filepath.Join(d.path, name) }

// oldFile is a file as it was found.
type oldFile struct {
	info fs.FileInfo
	data []byte
}

// read returns nil for a missing file. It never follows a link.
func (d *directory) read(name string) (*oldFile, error) {
	info, err := os.Lstat(d.file(name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	var data []byte
	if err == nil {
		data, err = os.ReadFile(d.file(name))
	}
	if err != nil {
		return nil, fmt.Errorf("cannot read %s: %w", name, bare(err))
	}
	return &oldFile{info: info, data: data}, nil
}

// removeLeftovers deletes the temporary files of a run that was killed.
func (d *directory) removeLeftovers() error {
	entries, err := os.ReadDir(d.path)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Type().IsRegular() && tempName.MatchString(e.Name()) {
			if err := os.Remove(d.file(e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

// restrict takes the directory away from every other user of the machine: it holds the seed. kept is false when
// the file system does not keep modes.
func (d *directory) restrict() (kept bool, err error) {
	open := func() (bool, error) {
		info, err := os.Stat(d.path)
		return err == nil && info.Mode().Perm()&0o077 != 0, err
	}
	if isOpen, err := open(); err != nil || !isOpen {
		return true, err
	}
	if err := os.Chmod(d.path, dirMode); err != nil {
		return false, err
	}
	isOpen, err := open()
	return !isOpen, err
}

// probe proves, before the token is sent, that files can be written and replaced here.
func (d *directory) probe() error {
	defer d.discard()
	from, err := d.stage(make([]byte, probeBytes), fileMode, nil)
	if err != nil {
		return err
	}
	to, err := d.stage(nil, fileMode, nil)
	if err != nil {
		return err
	}
	return d.rename(from, to)
}

// stage writes one complete, flushed temporary file and returns its path. As root the file gets the owner of
// like, or of the directory without one: the admin's directory must not fill with root's files.
func (d *directory) stage(data []byte, mode fs.FileMode, like fs.FileInfo) (path string, err error) {
	f, err := os.CreateTemp(d.path, tempPattern)
	if err != nil {
		return "", err
	}
	d.temps = append(d.temps, f.Name())
	defer func() { err = errors.Join(err, f.Close()) }()
	if _, err := f.Write(data); err != nil {
		return "", err
	}
	if err := f.Chmod(mode); err != nil {
		return "", err
	}
	if os.Geteuid() == 0 {
		if like == nil {
			if like, err = os.Stat(d.path); err != nil {
				return "", err
			}
		}
		if err := f.Chown(fileOwner(like)); err != nil {
			return "", err
		}
	}
	return f.Name(), f.Sync()
}

// discard removes the temporary files that are still there, but not those in keep.
func (d *directory) discard(keep ...string) {
	for _, path := range d.temps {
		if !slices.Contains(keep, path) {
			_ = os.Remove(path)
		}
	}
	d.temps = nil
}

// change is one file to put in place: its new content, and a copy of the old one, as temporary files.
type change struct {
	name   string
	staged string
	backup string // empty when there is no old file
}

// stageChange prepares name with data, and the way back.
func (d *directory) stageChange(name string, data []byte) (change, error) {
	c := change{name: name}
	old, err := d.read(name)
	if err != nil {
		return c, err
	}
	if c.staged, err = d.stage(data, fileMode, nil); err != nil || old == nil {
		return c, err
	}
	c.backup, err = d.stage(old.data, old.info.Mode().Perm(), old.info)
	return c, err
}

// stageAll prepares a host's files. ca.crt comes first, so that no moment has the new identity without its CA,
// and agent.env last, so that a new directory with that file is complete (D8). An existing agent.env and an
// equal ca.crt are left out.
func (d *directory) stageAll(hostID string, ca, creds, env []byte) ([]change, error) {
	var changes []change
	old, err := d.read(caName)
	if err != nil {
		return nil, err
	}
	for _, f := range []struct {
		name string
		data []byte
		skip bool
	}{
		{caName, ca, old != nil && bytes.Equal(old.data, ca)},
		{credsName(hostID), creds, false},
		{envName, env, d.env != nil},
	} {
		if f.skip {
			continue
		}
		c, err := d.stageChange(f.name, f.data)
		if err != nil {
			return nil, err
		}
		changes = append(changes, c)
	}
	return changes, nil
}

// halfDoneError is a failed replacement that could not be undone: stuck are the files that are still new.
type halfDoneError struct {
	cause error
	stuck []change
}

func (e *halfDoneError) Error() string { return e.cause.Error() }
func (e *halfDoneError) Unwrap() error { return e.cause }

// replace renames every staged file into place, or, after a failure, undoes the ones before it.
func (d *directory) replace(changes []change) error {
	for i, c := range changes {
		err := d.rename(c.staged, d.file(c.name))
		if err == nil {
			continue
		}
		failed := &halfDoneError{cause: err}
		var keep []string
		for _, done := range slices.Backward(changes[:i]) {
			undo := func() error { return d.rename(done.backup, d.file(done.name)) }
			if done.backup == "" {
				undo = func() error { return os.Remove(d.file(done.name)) }
			}
			if undo() != nil {
				failed.stuck = append(failed.stuck, done)
				keep = append(keep, done.backup)
			}
		}
		d.discard(keep...)
		if len(failed.stuck) > 0 {
			return failed
		}
		return err
	}
	return nil
}

// flush makes the renames durable. Windows cannot flush a directory.
func (d *directory) flush() error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(d.path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
