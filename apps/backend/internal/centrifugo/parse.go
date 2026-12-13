package centrifugo

// ParseChannel is the total inverse of the three builders in channel.go, and it lives beside
// them so an accepted channel and a built one can never drift (spec MVP-M3-B10 D4). It is the
// first thing the subscribe proxy runs on the one untrusted string Centrifugo hands the backend,
// which is why it is strict rather than forgiving: exact namespace, exact segment count, and both
// packages/subjects validators applied to the ids before anything downstream sees them
// (MVP_DESIGN.md §2 invariant 4).
//
// It calls packages/subjects; it does not extend it. A Centrifugo channel is not a NATS subject
// (channel.go:18-19), so nothing here may be reused as one.

import (
	"errors"
	"fmt"
	"strings"

	"github.com/asadawan01/frondro/packages/subjects"
)

// ChannelKind is which of the three channel shapes a name carries. The zero value is not a kind,
// so a Channel that was never parsed cannot pass for a logs channel.
type ChannelKind uint8

const (
	KindLogs ChannelKind = iota + 1
	KindStats
	KindEvents
)

// String is the namespace the kind came from; it is what the proxy logs as channel_kind.
func (k ChannelKind) String() string {
	switch k {
	case KindLogs:
		return logsNamespace
	case KindStats:
		return statsNamespace
	case KindEvents:
		return eventsNamespace
	}
	return "unknown"
}

// Channel is one parsed channel name. ContainerID is empty for KindEvents, the only shape that
// names no container (spec MVP-M3-B10 D13).
type Channel struct {
	Kind        ChannelKind
	HostID      string
	ContainerID string
}

// ErrInvalidChannel is wrapped by every ParseChannel error. Where an id is at fault the
// subjects sentinel is wrapped too, so errors.Is still tells host from container.
var ErrInvalidChannel = errors.New("centrifugo: invalid channel")

// maxChannelInError bounds how much of a rejected name reaches an error or a log line.
const maxChannelInError = 96

// ParseChannel parses logs:<host_id>:<container_id>, stats:<host_id>:<container_id> or
// events:<host_id> and nothing else. The namespace is the text before the first ":" — the same
// split Centrifugo itself makes — and the segment count is exact, so a fourth segment, a missing
// one or an empty one is invalid rather than ignored.
func ParseChannel(name string) (Channel, error) {
	segments := strings.Split(name, ":")
	var kind ChannelKind
	var want int
	switch segments[0] {
	case logsNamespace:
		kind, want = KindLogs, 3
	case statsNamespace:
		kind, want = KindStats, 3
	case eventsNamespace:
		kind, want = KindEvents, 2
	default:
		return Channel{}, fmt.Errorf("%w %.*q: unknown namespace", ErrInvalidChannel, maxChannelInError, name)
	}
	if len(segments) != want {
		return Channel{}, fmt.Errorf("%w %.*q: %s takes %d segments, got %d", ErrInvalidChannel,
			maxChannelInError, name, kind, want, len(segments))
	}

	channel := Channel{Kind: kind, HostID: segments[1]}
	if err := subjects.ValidateHostID(channel.HostID); err != nil {
		return Channel{}, fmt.Errorf("%w: %w", ErrInvalidChannel, err)
	}
	if kind != KindEvents {
		channel.ContainerID = segments[2]
		if err := subjects.ValidateContainerID(channel.ContainerID); err != nil {
			return Channel{}, fmt.Errorf("%w: %w", ErrInvalidChannel, err)
		}
	}
	return channel, nil
}
