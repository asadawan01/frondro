package mcp

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

// B09-T3 — the icon is the embedded fern mark, the same bytes from any checkout, script-free, and the identity
// that rides every 2026-07-28 result stays bounded (spec L2-M4-B09 AC2, D4, D6).
func TestServerIcon(t *testing.T) {
	const prefix = "data:image/svg+xml;base64,"
	t.Run("embedded_mark", func(t *testing.T) {
		enc, ok := strings.CutPrefix(markIconSrc, prefix)
		if !ok {
			t.Fatalf("markIconSrc %.40q; want the %q prefix", markIconSrc, prefix)
		}
		svg, err := base64.StdEncoding.Strict().DecodeString(enc)
		if err != nil {
			t.Fatalf("decoding the icon: %v", err)
		}
		if want := bytes.ReplaceAll(markSVG, []byte("\r\n"), []byte("\n")); !bytes.Equal(svg, want) {
			t.Errorf("the icon decodes to %d bytes; want the %d-byte LF form of frondro-mark.svg", len(svg), len(want))
		}
		lower := bytes.ToLower(svg)
		if !bytes.HasPrefix(svg, []byte("<svg")) || bytes.ContainsRune(svg, '\r') ||
			bytes.Contains(lower, []byte("<script")) || bytes.Contains(lower, []byte("javascript:")) {
			t.Errorf("the icon must be an LF <svg> document with no script")
		}
		b, err := json.Marshal(serverImplementation())
		if err != nil || len(b) > 16<<10 {
			t.Errorf("serverInfo is %d bytes (%v); want at most 16 KiB, it rides every 2026-07-28 result", len(b), err)
		}
		t.Logf("serverInfo JSON %d bytes, icon src %d bytes", len(b), len(markIconSrc))
	})
	t.Run("crlf_input", func(t *testing.T) {
		lf := "<svg>\n<path d=\"M0 0\"/>\n</svg>\n"
		if got, want := svgDataURI([]byte(strings.ReplaceAll(lf, "\n", "\r\n"))), svgDataURI([]byte(lf)); got != want {
			t.Errorf("a CRLF checkout sends %q; want the LF form's %q", got, want)
		}
	})
}
