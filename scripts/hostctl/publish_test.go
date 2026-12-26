package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/internal/installfiles"
)

func publishArgs(rest ...string) []string {
	return append([]string{"publish", "-env-file=", "-unit=" + agentUnitFile}, rest...)
}

// imageArgs describe the image whose ID is made of digit.
func imageArgs(digit, version string, rest ...string) []string {
	return publishArgs(append([]string{"-image-id", "sha256:" + strings.Repeat(digit, 64), "-platform", "linux/amd64", "-version", version}, rest...)...)
}

// saveImage is docker save: it writes data to the file that publish named, 0600.
func saveImage(t *testing.T, out string, data []byte) {
	t.Helper()
	path, ok := strings.CutPrefix(strings.TrimSpace(out), "hostctl publish: save the image to ")
	if !ok {
		t.Fatalf("publish printed %q; want where to save the image", out)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func hexSum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// TestPublish (T1): a run leaves exactly one readable set, dev included, and touches nothing when image,
// version and unit are the same; a file that is missing or short is saved again (AC2; invariant 2).
func TestPublish(t *testing.T) {
	root := setup(t)
	dir := filepath.Join(root, ".hostctl", "install")
	unit := readFile(t, agentUnitFile)
	imageA, imageB := []byte("image A"), []byte("the bytes of image B")
	names := func(image []byte, more ...string) []string {
		return slices.Sorted(slices.Values(append(more, "install.json", "agent-image-"+hexSum(image)+".tar", "docker-compose-"+hexSum(unit)+".yml")))
	}

	saveImage(t, mustRun(t, imageArgs("a", "dev")...), imageA)
	if out := mustRun(t, imageArgs("a", "dev", "-saved")...); !strings.HasPrefix(out, "hostctl publish: install files written (agent dev, ") {
		t.Errorf("-saved printed %q", out)
	}
	if got := listNames(t, dir); !slices.Equal(got, names(imageA)) {
		t.Fatalf("install/ holds %q; want exactly %q", got, names(imageA))
	}
	set, err := installfiles.Load(dir)
	want := installfiles.New("dev", "sha256:"+strings.Repeat("a", 64), installfiles.File{SHA256: hexSum(imageA), Bytes: int64(len(imageA))},
		installfiles.File{SHA256: hexSum(unit), Bytes: int64(len(unit))})
	if err != nil || set != want {
		t.Errorf("the manifest is %+v, %v; want %+v", set, err, want)
	}
	if !bytes.Equal(readFile(t, filepath.Join(dir, set.UnitName())), unit) || !bytes.Equal(readFile(t, filepath.Join(dir, set.ImageName())), imageA) {
		t.Error("the published image or unit is not a byte copy")
	}
	if runtime.GOOS != "windows" { // the backend's uid 65532 has to read what docker save wrote 0600
		for _, name := range append([]string{"."}, names(imageA)...) {
			mode := os.FileMode(0o644)
			if name == "." {
				mode = 0o755
			}
			if got := statDir(t, filepath.Join(dir, name)).Mode().Perm(); got != mode {
				t.Errorf("%s has the mode %o; want %o", name, got, mode)
			}
		}
	}

	foreign := filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(foreign, []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	before, written := snapshot(t, root), statDir(t, filepath.Join(dir, "install.json")).ModTime()
	if out := mustRun(t, imageArgs("a", "dev")...); out != "hostctl publish: install files kept (agent dev)\n" {
		t.Errorf("the same image again printed %q; want kept", out)
	}
	if !maps.Equal(before, snapshot(t, root)) || !statDir(t, filepath.Join(dir, "install.json")).ModTime().Equal(written) {
		t.Error("a kept run changed the disk")
	}

	// A rebuild of dev has the same version and another ID; what an interrupted save and write left goes too.
	for _, name := range []string{".tmp-agent-image.incoming.tar123", ".install.json.tmp-42"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("part"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	saveImage(t, mustRun(t, imageArgs("b", "dev")...), imageB)
	mustRun(t, imageArgs("b", "dev", "-saved")...)
	if got := listNames(t, dir); !slices.Equal(got, names(imageB, "notes.txt")) {
		t.Errorf("after another image install/ holds %q; want the new set and the unknown file", got)
	}

	for what, damage := range map[string]func(string) error{"deleted": os.Remove, "shortened": func(p string) error { return os.Truncate(p, 3) }} {
		if err := damage(filepath.Join(dir, "agent-image-"+hexSum(imageB)+".tar")); err != nil {
			t.Fatal(err)
		}
		saveImage(t, mustRun(t, imageArgs("b", "dev")...), imageB)
		mustRun(t, imageArgs("b", "dev", "-saved")...)
		if out := mustRun(t, imageArgs("b", "dev")...); !strings.Contains(out, "kept") {
			t.Errorf("a %s image was not written again: %q", what, out)
		}
	}
	if out := mustRun(t, imageArgs("b", "v0.2.0")...); !strings.Contains(out, "save the image to") {
		t.Errorf("another version printed %q; want a new save", out)
	}
}

// TestPublishRefuses (T2): a wrong call and an unusable save leave the set as it was, and an image that the
// install command cannot serve is a notice, so that make up still works (AC2; D19).
func TestPublishRefuses(t *testing.T) {
	root := setup(t)
	dir := filepath.Join(root, ".hostctl", "install")
	saveImage(t, mustRun(t, imageArgs("a", "v1")...), []byte("image A"))
	mustRun(t, imageArgs("a", "v1", "-saved")...)
	id := "sha256:" + strings.Repeat("b", 64)
	incoming := func(data string) func() {
		return func() {
			if err := os.WriteFile(filepath.Join(dir, incomingImage), []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, r := range []struct {
		name    string
		prepare func()
		args    []string
		code    int
		says    string
	}{
		{"operand", nil, imageArgs("b", "v2", "host_03"), 2, "no operand"},
		{"no image ID", nil, publishArgs("-platform", "linux/amd64", "-version", "v2"), 2, "-image-id"},
		{"short image ID", nil, publishArgs("-image-id", "sha256:abc", "-platform", "linux/amd64", "-version", "v2"), 2, "-image-id"},
		{"no platform", nil, publishArgs("-image-id", id, "-version", "v2"), 2, "-platform"},
		{"version with a quote", nil, imageArgs("b", "v'2"), 2, "-version"},
		{"no unit", nil, imageArgs("b", "v2", "-unit", "missing.yml"), 2, "-unit"},
		{"arm64", nil, publishArgs("-image-id", id, "-platform", "linux/arm64", "-version", "v2"), 0,
			"hostctl publish: notice: the agent image is linux/arm64; the install command serves linux/amd64 hosts only, so no install files were written; use make agent-bundle\n"},
		{"nothing saved", nil, imageArgs("b", "v2", "-saved"), 1, "make install-files"},
		{"an empty save", incoming(""), imageArgs("b", "v2", "-saved"), 1, "is empty"},
	} {
		if r.prepare != nil {
			r.prepare()
		}
		before := snapshot(t, root)
		code, out, errOut := runTool(t, r.args...)
		if code != r.code || !strings.Contains(out+errOut, r.says) {
			t.Errorf("%s: exit %d, %q; want exit %d with %q", r.name, code, out+errOut, r.code, r.says)
		}
		if set, err := installfiles.Load(dir); !maps.Equal(before, snapshot(t, root)) || err != nil || set.AgentVersion != "v1" {
			t.Errorf("%s: changed the disk, or the old set is gone (%v)", r.name, err)
		}
	}
}
