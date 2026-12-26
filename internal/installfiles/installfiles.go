// Package installfiles is the manifest of the files that a new host downloads from central: the saved agent
// image, the agent unit and their checksums, in <state>/install/ (spec L2-M5-I09 §6.3). hostctl writes the
// directory and the backend reads it. The manifest is the last file to be replaced, so a reader sees the old
// set or the new one, never a mix.
package installfiles

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
)

// Manifest is the file that names the current set.
const Manifest = "install.json"

const (
	manifestVersion = 1
	maxManifest     = 4 << 10
	maxVersionLen   = 64
)

var (
	hexDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)
	imageID   = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	version   = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._+-]*$`) // the version rule of the Makefile and of hostctl pack
)

// File is one file of a set: its checksum, which is also in its name, and its size.
type File struct {
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// Set is the content of the manifest.
type Set struct {
	Version      int    `json:"version"`
	AgentVersion string `json:"agentVersion"`
	ImageID      string `json:"imageId"`
	Image        File   `json:"image"`
	Unit         File   `json:"unit"`
}

// New is the set of an image and a unit.
func New(agentVersion, imageID string, image, unit File) Set {
	return Set{Version: manifestVersion, AgentVersion: agentVersion, ImageID: imageID, Image: image, Unit: unit}
}

// ImageName is the image's file name in the directory.
func (s Set) ImageName() string { return "agent-image-" + s.Image.SHA256 + ".tar" }

// UnitName is the unit's file name in the directory.
func (s Set) UnitName() string { return "docker-compose-" + s.Unit.SHA256 + ".yml" }

// ValidImageID says whether id has the form of a Docker image ID.
func ValidImageID(id string) bool { return imageID.MatchString(id) }

// ValidVersion says whether v can be an image's version; dev can.
func ValidVersion(v string) bool { return len(v) <= maxVersionLen && version.MatchString(v) }

// Check refuses a set that breaks a rule of the manifest. The file names are made of checked digits only, so a
// manifest cannot name a path.
func (s Set) Check() error {
	switch {
	case s.Version != manifestVersion:
		return fmt.Errorf("%s: version %d; want %d", Manifest, s.Version, manifestVersion)
	case !ValidVersion(s.AgentVersion):
		return fmt.Errorf("%s: agentVersion is not a version", Manifest)
	case !ValidImageID(s.ImageID):
		return fmt.Errorf("%s: imageId is not an image ID", Manifest)
	case !hexDigest.MatchString(s.Image.SHA256) || !hexDigest.MatchString(s.Unit.SHA256):
		return fmt.Errorf("%s: a sha256 is not 64 lower-case hex digits", Manifest)
	case s.Image.Bytes <= 0 || s.Unit.Bytes <= 0:
		return fmt.Errorf("%s: a size is not above 0", Manifest)
	}
	return nil
}

// Load reads and checks dir's manifest. The error wraps fs.ErrNotExist when none was written yet.
func Load(dir string) (Set, error) {
	f, err := os.Open(filepath.Join(dir, Manifest)) //nolint:gosec // G304: the caller's own directory and a fixed name
	if err != nil {
		return Set{}, fmt.Errorf("opening %s: %w", Manifest, err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxManifest+1))
	if err != nil {
		return Set{}, fmt.Errorf("reading %s: %w", Manifest, err)
	}
	if len(data) > maxManifest {
		return Set{}, fmt.Errorf("%s is longer than %d bytes", Manifest, maxManifest)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var s Set
	if err := dec.Decode(&s); err != nil {
		return Set{}, fmt.Errorf("%s: %w", Manifest, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Set{}, fmt.Errorf("%s: there is more after the object", Manifest)
	}
	return s, s.Check()
}
