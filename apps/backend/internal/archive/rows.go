package archive

import (
	"math"
	"strings"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// gapMessage is the fixed text of a gap row (spec §6.6): it names no batch, host or line.
const gapMessage = "archive gap: batches expired in transit before they were archived"

// gapOrdinal puts a gap row after every real line of its timestamp (D5).
const gapOrdinal = math.MaxUint32

// streamName maps the two wire streams; anything else was refused at admission (D16).
func streamName(s messagingv1.LogEntry_Stream) string {
	if s == messagingv1.LogEntry_STREAM_STDERR {
		return "stderr"
	}
	return "stdout"
}

// message is entryMessage's exact policy (centrifugo/envelope.go): each run of invalid UTF-8
// becomes one U+FFFD, so a stored line equals the live view's (D16).
func message(data []byte) string { return strings.ToValidUTF8(string(data), "�") }

func rowContainer(c *messagingv1.ArchiveContainer) logstore.Container {
	return logstore.Container{Name: c.GetName(), Image: c.GetImage(), ComposeProject: c.GetComposeProject(),
		ComposeService: c.GetComposeService(), ComposeNumber: c.GetComposeNumber()}
}

// entryRow is one entry's row (spec §6.3): ids from the verified subject, level from the shared
// grammar over the stored message.
func entryRow(host, container string, c *messagingv1.ArchiveContainer, e *messagingv1.ArchiveLogEntry) logstore.Row {
	msg := message(e.GetData())
	return logstore.Row{HostID: host, ContainerID: container, TimeUnixNano: e.GetTimestampUnixNano(),
		Stream: streamName(e.GetStream()), Ordinal: e.GetOrdinal(), Message: msg, Level: loglevel.Of(msg),
		Split: e.GetSplit(), Container: rowContainer(c)}
}

// gapRow marks a stream whose next line follows batches that expired unarchived (spec §6.6). It
// sits at the stream's mark time, after every real line of that instant.
func gapRow(host, container, stream string, c *messagingv1.ArchiveContainer, t int64) logstore.Row {
	return logstore.Row{HostID: host, ContainerID: container, TimeUnixNano: t, Stream: stream, Ordinal: gapOrdinal,
		Message: gapMessage, Kind: "gap", Container: rowContainer(c)}
}
