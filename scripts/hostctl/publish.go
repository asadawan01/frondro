package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/installfiles"
)

const publishSummary = "write <state>/install/: the agent image, the agent unit and their checksums, which new hosts download from central (make install-files)"

// The install files (spec L2-M5-I09 §6.3, §6.4): one set, replaced by the rename of its manifest, so a running
// backend offers the old set or the new one. Make runs publish twice: the first call says whether an image has
// to be saved, and where; the second, with -saved, writes the set (D24). Unlike the upgrade pack, the set may
// be a dev build, and there is only one.
const (
	installDirName   = "install"
	incomingImage    = "agent-image.incoming.tar" // written by docker save, 0600; only hostctl's copy is served (D9)
	publishPlatform  = "linux/amd64"
	publishDirAdvice = "run make install-files, which saves the image first"
)

var (
	platformForm = regexp.MustCompile(`^[a-z0-9]+/[a-z0-9]+$`)
	// setFile, savePart and writePart match all that this feature leaves in the directory: the files of a set,
	// what an interrupted docker save leaves, and what a killed WriteAtomic leaves.
	setFile   = regexp.MustCompile(`^(agent-image-[0-9a-f]{64}\.tar|docker-compose-[0-9a-f]{64}\.yml)$`)
	savePart  = regexp.MustCompile(`^\.tmp-agent-image\.incoming\.tar`)
	writePart = regexp.MustCompile(`^\..+\.tmp-[0-9]+$`)
)

// runPublish is `hostctl publish`: every input is checked (exit 2) before the directory is touched. It takes no
// lock and reads nothing else of the state.
func runPublish(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("hostctl publish", flag.ContinueOnError)
	flags.SetOutput(stderr)
	envFile := flags.String("env-file", ".env", "env file consulted after the process env, for "+stateDirEnv+" only (empty: none)")
	unitPath := flags.String("unit", agentUnitPath, "the remote agent unit, copied byte for byte (never written)")
	id := flags.String("image-id", "", "the agent image's ID, as docker image inspect prints it")
	platform := flags.String("platform", "", "the agent image's platform, os/arch; only "+publishPlatform+" is published")
	version := flags.String("version", "", "the agent image's version label; dev is allowed")
	saved := flags.Bool("saved", false, "the image was saved to the file that the call without -saved named: write the set")
	flags.Usage = func() {
		_, _ = fmt.Fprintf(flags.Output(), "Usage: hostctl publish [-env-file F] [-unit FILE] -image-id sha256:<id> -platform os/arch -version V [-saved]\n\n%s, in %s.\n\n",
			publishSummary, stateDirEnv)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(code int, err error) int {
		_, _ = fmt.Fprintf(stderr, "hostctl publish: %v\n", err)
		return code
	}
	switch {
	case flags.NArg() != 0:
		return fail(2, fmt.Errorf("takes no operand, got %q", flags.Args()))
	case !installfiles.ValidImageID(*id):
		return fail(2, fmt.Errorf("-image-id %q: want sha256: and 64 hex digits", *id))
	case !platformForm.MatchString(*platform):
		return fail(2, fmt.Errorf("-platform %q: want os/arch, such as %s", *platform, publishPlatform))
	case !installfiles.ValidVersion(*version):
		return fail(2, fmt.Errorf("-version %q: want letters, digits, . _ + -, at most 64 bytes, starting with a letter or digit", *version))
	}
	unit, err := os.ReadFile(*unitPath)
	if err == nil && len(bytes.TrimSpace(unit)) == 0 {
		err = fmt.Errorf("%s is empty", *unitPath)
	}
	if err != nil {
		return fail(2, fmt.Errorf("-unit: %w", err))
	}
	env, err := newLookupEnv(*envFile)
	if err != nil {
		return fail(2, err)
	}
	state, err := resolveStateDir(env)
	if err != nil {
		return fail(2, err)
	}

	// Every input is valid; nothing was created before this point.
	out := &audit{w: stdout, sub: "publish"}
	if *platform != publishPlatform { // no failure: make up has to work on such a machine (D19)
		out.line("notice: the agent image is %s; the install command serves %s hosts only, so no install files were written; use make agent-bundle",
			*platform, publishPlatform)
		if err := out.failed(); err != nil {
			return fail(1, err)
		}
		return 0
	}
	p := publisher{dir: filepath.Join(state, installDirName), unit: unit, id: *id, version: *version, out: out}
	if err := identitystate.EnsureDir(state); err != nil {
		return fail(1, err)
	}
	if err := identitystate.EnsureDirMode(p.dir, identitystate.OpenDirMode); err != nil { // the backend's uid reads it
		return fail(1, err)
	}
	if *saved {
		err = p.write()
	} else {
		err = p.plan()
	}
	if err := errors.Join(err, out.failed()); err != nil {
		return fail(1, err)
	}
	return 0
}

// publisher is one run on dir.
type publisher struct {
	dir         string
	unit        []byte
	id, version string
	out         *audit
}

func fileOf(data []byte) installfiles.File {
	sum := sha256.Sum256(data)
	return installfiles.File{SHA256: hex.EncodeToString(sum[:]), Bytes: int64(len(data))}
}

// plan says that the set is up to date, or where to save the image. An unusable manifest is no reason to stop:
// the next set replaces it.
func (p publisher) plan() error {
	set, err := installfiles.Load(p.dir)
	if err == nil && set.ImageID == p.id && set.AgentVersion == p.version && set.Unit == fileOf(p.unit) &&
		p.stored(set.ImageName(), set.Image) && p.stored(set.UnitName(), set.Unit) {
		p.out.line("install files kept (agent %s)", p.version)
		return p.clean(set)
	}
	p.out.line("save the image to %s", filepath.Join(p.dir, incomingImage))
	return nil
}

// stored says whether name is there with the size that the manifest gives.
func (p publisher) stored(name string, f installfiles.File) bool {
	info, err := os.Lstat(filepath.Join(p.dir, name))
	return err == nil && info.Mode().IsRegular() && info.Size() == f.Bytes
}

// write puts the saved image and the unit in place under names that hold their checksums, and then the
// manifest, which makes them the set.
func (p publisher) write() error {
	image, ok, err := identitystate.ReadFile(filepath.Join(p.dir, incomingImage), installDirName+"/"+incomingImage)
	switch {
	case err != nil:
		return err
	case !ok:
		return fmt.Errorf("there is no %s/%s: %s", installDirName, incomingImage, publishDirAdvice)
	case len(image) == 0:
		return fmt.Errorf("%s/%s is empty: %s", installDirName, incomingImage, publishDirAdvice)
	}
	set := installfiles.New(p.version, p.id, fileOf(image), fileOf(p.unit))
	if err := set.Check(); err != nil {
		return err
	}
	manifest, err := json.Marshal(set)
	if err != nil {
		return fmt.Errorf("encoding %s: %w", installfiles.Manifest, err)
	}
	for _, f := range []struct {
		name string
		data []byte
	}{{set.ImageName(), image}, {set.UnitName(), p.unit}, {installfiles.Manifest, append(manifest, '\n')}} {
		if err := identitystate.WriteAtomic(p.dir, f.name, f.data, identitystate.PublicMode); err != nil {
			return err
		}
	}
	p.out.line("install files written (agent %s, %d bytes)", p.version, set.Image.Bytes+set.Unit.Bytes)
	return p.clean(set)
}

// clean deletes what this feature made and set does not name; everything else in the directory stays. A file
// that cannot be deleted, as one that Docker Desktop's share still has open, is left for the next run.
func (p publisher) clean(set installfiles.Set) error {
	entries, err := os.ReadDir(p.dir)
	if err != nil {
		return fmt.Errorf("listing %s: %w", p.dir, err)
	}
	for _, e := range entries {
		name := e.Name()
		ours := setFile.MatchString(name) && name != set.ImageName() && name != set.UnitName() ||
			name == incomingImage || savePart.MatchString(name) || writePart.MatchString(name)
		if !ours || !e.Type().IsRegular() {
			continue
		}
		if os.Remove(filepath.Join(p.dir, name)) != nil {
			p.out.line("notice: %s could not be deleted; the next run tries again", name)
		}
	}
	return nil
}
