package centrifugo

import (
	"strings"
	"testing"
)

// T6 — every Centrifugo channel comes from these three helpers in the shape
// ARCHITECTURE.md:282-284 fixes, with the full 64-hex container id (D11) and a namespace
// Centrifugo can find before the first colon (spec AC3, D3).
func TestChannelNames(t *testing.T) {
	for _, tc := range []struct {
		name, got, want, namespace string
	}{
		{"logs", LogsChannel(testHostID, testContainerID), "logs:" + testHostID + ":" + testContainerID, "logs"},
		{"stats", StatsChannel(testHostID, testContainerID), "stats:" + testHostID + ":" + testContainerID, "stats"},
		{"events", EventsChannel(testHostID), "events:" + testHostID, "events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Errorf("channel %q, want %q", tc.got, tc.want)
			}
			// Centrifugo resolves the namespace from the part before the FIRST colon, so the
			// id pair's own colon must not move the channel out of its configured namespace.
			if ns, _, found := strings.Cut(tc.got, ":"); !found || ns != tc.namespace {
				t.Errorf("namespace %q, want %q (deploy/centrifugo/config.json:10-12)", ns, tc.namespace)
			}
		})
	}

	// A truncated container id would make the browser's subscription miss (D11).
	if ch := LogsChannel(testHostID, testContainerID); !strings.HasSuffix(ch, testContainerID) {
		t.Errorf("logs channel %q does not end in the full 64-hex container id", ch)
	}
}
