package centrifugo

import (
	"errors"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/packages/subjects"
)

// T1 — ParseChannel accepts exactly the three builder shapes and refuses everything else: an
// unknown namespace, the wrong segment count for a kind, an empty segment, and any id carrying a
// wildcard, a separator or more than 64 bytes. Every rejection wraps ErrInvalidChannel, and an
// id fault also wraps its subjects sentinel, so the subject alphabet reaches the parse layer
// rather than being restated here (spec MVP-M3-B10 AC2, D4; MVP_DESIGN.md §2 invariant 4).
func TestParseChannel(t *testing.T) {
	host, cid := "host_01", strings.Repeat("a1", 32)
	for _, row := range []struct {
		name    string
		channel string
		want    Channel
		sub     error // the subjects sentinel the error must also wrap, if any
	}{
		{"logs", LogsChannel(host, cid), Channel{KindLogs, host, cid}, nil},
		{"stats", StatsChannel(host, cid), Channel{KindStats, host, cid}, nil},
		{"events", EventsChannel(host), Channel{KindEvents, host, ""}, nil},
		{"unknown_namespace", "logz:" + host + ":" + cid, Channel{}, nil},
		{"empty_name", "", Channel{}, nil},
		{"no_namespace", host + ":" + cid, Channel{}, nil},
		{"logs_two_segments", "logs:" + host, Channel{}, nil},
		{"logs_four_segments", "logs:" + host + ":" + cid + ":tail", Channel{}, nil},
		{"events_three_segments", "events:" + host + ":" + cid, Channel{}, nil},
		{"empty_host", "logs::" + cid, Channel{}, subjects.ErrInvalidHostID},
		{"empty_container", "logs:" + host + ":", Channel{}, subjects.ErrInvalidContainerID},
		{"empty_events_host", "events:", Channel{}, subjects.ErrInvalidHostID},
		{"host_wildcard_star", "logs:*:" + cid, Channel{}, subjects.ErrInvalidHostID},
		{"host_wildcard_gt", "events:>", Channel{}, subjects.ErrInvalidHostID},
		{"container_wildcard_star", "logs:" + host + ":*", Channel{}, subjects.ErrInvalidContainerID},
		{"container_dot", "stats:" + host + ":a.b", Channel{}, subjects.ErrInvalidContainerID},
		{"container_hash", "logs:" + host + ":a#b", Channel{}, subjects.ErrInvalidContainerID},
		{"container_dollar", "logs:" + host + ":a$b", Channel{}, subjects.ErrInvalidContainerID},
		{"container_space", "logs:" + host + ":a b", Channel{}, subjects.ErrInvalidContainerID},
		{"host_65_bytes", "logs:" + strings.Repeat("h", 65) + ":" + cid, Channel{}, subjects.ErrInvalidHostID},
		{"container_65_bytes", "logs:" + host + ":" + strings.Repeat("c", 65), Channel{}, subjects.ErrInvalidContainerID},
	} {
		t.Run(row.name, func(t *testing.T) {
			got, err := ParseChannel(row.channel)
			if row.want != (Channel{}) {
				if err != nil || got != row.want {
					t.Fatalf("ParseChannel(%q) = %+v, %v; want %+v and no error", row.channel, got, err, row.want)
				}
				return
			}
			if err == nil || !errors.Is(err, ErrInvalidChannel) || got != (Channel{}) {
				t.Fatalf("ParseChannel(%q) = %+v, %v; want the zero Channel and an ErrInvalidChannel", row.channel, got, err)
			}
			if row.sub != nil && !errors.Is(err, row.sub) {
				t.Errorf("ParseChannel(%q) error %v does not wrap %v", row.channel, err, row.sub)
			}
		})
	}
}

// T2 — the parser is the builders' inverse for every valid pair, which is the drift guard that
// justifies it living beside them (spec MVP-M3-B10 AC2, D4).
func TestParseChannelRoundTripsBuilders(t *testing.T) {
	for _, host := range []string{"h", "host_01", strings.Repeat("h", 64)} {
		for _, cid := range []string{"c", strings.Repeat("a1", 32), "A-b_9"} {
			for _, row := range []struct {
				channel string
				want    Channel
			}{
				{LogsChannel(host, cid), Channel{KindLogs, host, cid}},
				{StatsChannel(host, cid), Channel{KindStats, host, cid}},
				{EventsChannel(host), Channel{KindEvents, host, ""}},
			} {
				got, err := ParseChannel(row.channel)
				if err != nil || got != row.want {
					t.Errorf("ParseChannel(%q) = %+v, %v; want %+v", row.channel, got, err, row.want)
				}
			}
		}
	}
}
