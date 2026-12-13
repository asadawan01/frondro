package archive

import (
	"math"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// U8 (AC5; D16) — a row's message is byte for byte the live view's (centrifugo.RenderLogLine,
// imported by this test only), its level is the shared grammar's, and its key and metadata come
// from the entry and the batch; a gap row carries the fixed text at (T, stream, MaxUint32).
func TestRowsMatchTheLiveView(t *testing.T) {
	c := &messagingv1.ArchiveContainer{Name: "web-1", Image: "nginx:1", ComposeProject: "p", ComposeService: "web", ComposeNumber: 2}
	want := logstore.Container{Name: "web-1", Image: "nginx:1", ComposeProject: "p", ComposeService: "web", ComposeNumber: 2}
	for _, data := range [][]byte{[]byte("ERROR bad \xff\xfe input"), {}, []byte("WARN 日本語 ✓ 😀")} {
		for _, s := range []messagingv1.LogEntry_Stream{messagingv1.LogEntry_STREAM_STDOUT, messagingv1.LogEntry_STREAM_STDERR} {
			e := &messagingv1.ArchiveLogEntry{TimestampUnixNano: 42, Stream: s, Ordinal: 3, Data: data, Split: true}
			r := entryRow("host_a", cid(1), c, e)
			_, stream, msg := centrifugo.RenderLogLine(42, s, data)
			if r.Message != msg || r.Stream != stream || r.Level != loglevel.Of(msg) || r.TimeUnixNano != 42 || r.Ordinal != 3 ||
				!r.Split || r.HostID != "host_a" || r.ContainerID != cid(1) || r.Container != want || r.Kind != "" {
				t.Errorf("%q on %v: %+v; want the live view's message %q on %s", data, s, r, msg, stream)
			}
		}
	}
	g := gapRow("host_a", cid(1), "stderr", c, 77)
	if g.Kind != "gap" || g.Message != gapMessage || g.TimeUnixNano != 77 || g.Stream != "stderr" || g.Ordinal != math.MaxUint32 || g.Container != want {
		t.Errorf("gap row %+v", g)
	}
}
