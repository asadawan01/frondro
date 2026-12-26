package installfiles

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLoad (T4): the backend offers only files that a complete manifest names, and a manifest cannot name a
// path (AC2).
func TestLoad(t *testing.T) {
	dir := t.TempDir()
	if _, err := Load(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("without a manifest: %v; want fs.ErrNotExist", err)
	}
	a, b := strings.Repeat("a", 64), strings.Repeat("0b", 32)
	good := `{"version":1,"agentVersion":"dev","imageId":"sha256:` + a + `","image":{"sha256":"` + a + `","bytes":7},"unit":{"sha256":"` + b + `","bytes":3}}`
	load := func(text string) (Set, error) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, Manifest), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return Load(dir)
	}
	want := New("dev", "sha256:"+a, File{a, 7}, File{b, 3})
	if got, err := load(good + "\n"); err != nil || got != want || got.ImageName() != "agent-image-"+a+".tar" || got.UnitName() != "docker-compose-"+b+".yml" {
		t.Errorf("a good manifest: %+v, %v", got, err)
	}
	for _, r := range []struct{ name, old, new string }{
		{"another version", `"version":1`, `"version":2`},
		{"an unknown field", `"version":1`, `"version":1,"path":"x"`},
		{"upper-case hex", `"sha256":"` + a, `"sha256":"` + strings.ToUpper(a)},
		{"a path in a checksum", `"sha256":"` + b, `"sha256":"../` + b[3:]},
		{"size 0", `"bytes":7`, `"bytes":0`},
		{"an image ID without its prefix", `"sha256:` + a, `"` + a},
		{"a version with a quote", `"dev"`, `"d'v"`},
		{"trailing data", `"bytes":3}}`, `"bytes":3}}{}`},
		{"over 4 KiB", `{"version"`, strings.Repeat(" ", 4096) + `{"version"`},
		{"cut short", `"bytes":3}}`, `"bytes":3`},
	} {
		text := strings.Replace(good, r.old, r.new, 1)
		if _, err := load(text); text == good || err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: %v; want an error that is not fs.ErrNotExist", r.name, err)
		}
	}
}
