package subjects

import (
	"errors"
	"strings"
	"testing"
)

// TestParseTelemetry guards invariant 8's building block: a parser that accepted a wrong
// token count, a wildcard or a near-miss root would hand the backend a forged host
// (spec L1-M1-P01 §6.1, AC2).
func TestParseTelemetry(t *testing.T) {
	t.Run("round_trips_every_constructor", func(t *testing.T) {
		// The third pair builds the longest subjects, which the length bound must admit.
		for _, ids := range [][2]string{{host, cid}, {"production-01", "A"}, {strings.Repeat("h", maxIDLength), cid}} {
			for _, s := range catalogue {
				subject, err := s.build(ids[0], ids[1])
				if err != nil {
					t.Fatalf("%s(%q, %q): %v", s.name, ids[0], ids[1], err)
				}
				want := Telemetry{Kind: s.kind, HostID: ids[0]}
				if s.container {
					want.ContainerID = ids[1]
				}
				got, err := ParseTelemetry(subject)
				switch {
				case s.kind == "" && (got != Telemetry{} || !errors.Is(err, ErrInvalidSubject)):
					t.Errorf("ParseTelemetry(%q) = %+v, %v; an RPC subject is not telemetry", subject, got, err)
				case s.kind != "" && (got != want || err != nil):
					t.Errorf("ParseTelemetry(%q) = %+v, %v; want %+v, nil", subject, got, err, want)
				}
			}
		}
	})

	positions := func(char string) []string { // char in each token of a logs subject
		var out []string
		for i := range 5 {
			tokens := strings.Split("obs.telemetry.logs.h.c", ".")
			tokens[i] = char
			out = append(out, strings.Join(tokens, "."))
		}
		return out
	}
	over := "obs.telemetry.stream_status." + strings.Repeat("h", maxIDLength) + "." + strings.Repeat("c", maxIDLength+1)
	for _, tc := range []struct {
		name string
		rows map[string]error // subject → the id sentinel it must also wrap; nil means neither
	}{
		{"rejects_foreign_roots", map[string]error{
			"nats.telemetry.logs.h.c": nil, "OBS.telemetry.logs.h.c": nil, "x.obs.telemetry.logs.h.c": nil,
			".obs.telemetry.logs.h.c": nil, "$JS.API.INFO": nil, "_INBOX_agent.host_01.x": nil, "": nil,
		}},
		{"rejects_wrong_shape", map[string]error{
			"obs.telemetry.logs.h": nil, "obs.telemetry.logs.h.c.x": nil, "obs.telemetry.logs.h.c.": nil,
			"obs.telemetry.events.h.c": nil, "obs.agent.h.heartbeat.x": nil, "obs.telemetry.metrics.h.c": nil,
			"obs.telemetry.Logs.h.c": nil, "obs.agent.h.heartbeats": nil, "obs": nil, "obs.telemetry": nil,
			over: nil, // one byte past the bound: refused before the container is ever validated
		}},
		{"rejects_invalid_ids", map[string]error{
			"obs.telemetry.logs..c":                           ErrInvalidHostID,
			"obs.telemetry.events." + strings.Repeat("a", 65): ErrInvalidHostID,
			"obs.agent.h:1.heartbeat":                         ErrInvalidHostID,
			"obs.telemetry.stats.é.c":                         ErrInvalidHostID,
			"obs.telemetry.stream_status.h.c ":                ErrInvalidContainerID,
			"obs.telemetry.logs.h.c\r\n":                      ErrInvalidContainerID,
			"obs.telemetry.logs.h:1.c:1":                      ErrInvalidHostID, // the host is checked first
		}},
		{"rejects_wildcards", func() map[string]error {
			rows := map[string]error{TelemetryStatsAll: nil, TelemetryLogsAll: nil, TelemetryEventsAll: nil,
				TelemetryStreamStatusAll: nil, AgentHeartbeatAll: nil}
			for _, s := range append(positions("*"), positions(">")...) {
				rows[s] = nil
			}
			return rows
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for subject, also := range tc.rows {
				got, err := ParseTelemetry(subject)
				if got != (Telemetry{}) || !errors.Is(err, ErrInvalidSubject) {
					t.Errorf("ParseTelemetry(%q) = %+v, %v; want Telemetry{} and ErrInvalidSubject", subject, got, err)
				}
				for _, sentinel := range []error{ErrInvalidHostID, ErrInvalidContainerID} {
					if errors.Is(err, sentinel) != (sentinel == also) {
						t.Errorf("ParseTelemetry(%q) error %v: wraps %v is %v, want %v",
							subject, err, sentinel, errors.Is(err, sentinel), sentinel == also)
					}
				}
			}
		})
	}
}

// TestParseArchive (L1-M8-I11 T1, AC3) guards the archiver's admission: ParseArchive must accept
// exactly ArchiveLogs' output, so a live-log, state or near-miss subject never reaches the archive.
func TestParseArchive(t *testing.T) {
	t.Run("round_trips_ArchiveLogs", func(t *testing.T) {
		for _, ids := range [][2]string{{host, cid}, {"production-01", "A"}, {strings.Repeat("h", maxIDLength), cid}} {
			subject, err := ArchiveLogs(ids[0], ids[1])
			if err != nil {
				t.Fatalf("ArchiveLogs(%q, %q): %v", ids[0], ids[1], err)
			}
			want := Telemetry{Kind: KindLogs, HostID: ids[0], ContainerID: ids[1]}
			if got, err := ParseArchive(subject); got != want || err != nil {
				t.Errorf("ParseArchive(%q) = %+v, %v; want %+v, nil", subject, got, err, want)
			}
		}
	})

	t.Run("rejects_everything_else", func(t *testing.T) {
		built := func(s string, err error) string {
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		rows := map[string]error{ // subject → the id sentinel it must also wrap; nil means neither
			built(TelemetryLogs(host, cid)):    nil,
			built(ArchiveStateSubject(host)):   nil,
			built(ArchiveStateDirectGet(host)): nil,
			ArchiveLogsAll:                     nil,
			ArchiveStateAll:                    nil,
			"obs.archive.logs.h":               nil,
			"obs.archive.logs.h.c.x":           nil,
			"obs.archive.Logs.h.c":             nil,
			"obs.archive.stats.h.c":            nil,
			"obs.telemetry.logs.h.c":           nil,
			"":                                 nil,
			"obs.archive.logs." + strings.Repeat("h", maxIDLength) + "." + strings.Repeat("c", maxIDLength+1): nil,
			"obs.archive.logs..c":      ErrInvalidHostID,
			"obs.archive.logs.h:1.c":   ErrInvalidHostID,
			"obs.archive.logs.h.c ":    ErrInvalidContainerID,
			"obs.archive.logs.h:1.c:1": ErrInvalidHostID, // the host is checked first
		}
		for i := range 5 {
			for _, w := range []string{"*", ">"} {
				tokens := strings.Split("obs.archive.logs.h.c", ".")
				tokens[i] = w
				rows[strings.Join(tokens, ".")] = nil
			}
		}
		for subject, also := range rows {
			got, err := ParseArchive(subject)
			if got != (Telemetry{}) || !errors.Is(err, ErrInvalidSubject) {
				t.Errorf("ParseArchive(%q) = %+v, %v; want Telemetry{} and ErrInvalidSubject", subject, got, err)
			}
			for _, sentinel := range []error{ErrInvalidHostID, ErrInvalidContainerID} {
				if errors.Is(err, sentinel) != (sentinel == also) {
					t.Errorf("ParseArchive(%q) error %v: wraps %v is %v, want %v", subject, err, sentinel, errors.Is(err, sentinel), sentinel == also)
				}
			}
		}
	})
}

// TestParseMetrics (L2-M1-P01 T1, AC3) guards the metrics-writer's admission (invariant 8):
// ParseMetrics must accept exactly MetricsStats' output, and the live and archive parsers none of it.
func TestParseMetrics(t *testing.T) {
	built := func(s string, err error) string {
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	t.Run("round_trips_MetricsStats", func(t *testing.T) {
		for _, h := range []string{host, "production-01", strings.Repeat("h", maxIDLength)} {
			subject := built(MetricsStats(h))
			want := Telemetry{Kind: KindStats, HostID: h}
			if got, err := ParseMetrics(subject); got != want || err != nil {
				t.Errorf("ParseMetrics(%q) = %+v, %v; want %+v, nil", subject, got, err, want)
			}
		}
	})

	t.Run("rejects_everything_else", func(t *testing.T) {
		rows := map[string]error{ // subject → the id sentinel it must also wrap; nil means none
			built(TelemetryStats(host, cid)): nil,
			built(TelemetryEvents(host)):     nil,
			built(ArchiveLogs(host, cid)):    nil,
			built(MetricsStateSubject(host)): nil,
			MetricsStateDirectGetAll:         nil,
			MetricsStatsAll:                  nil,
			"obs.metrics.stats":              nil,
			"obs.metrics.stats.host_01.x":    nil,
			"obs.Metrics.stats.host_01":      nil,
			"obs.metrics.stat.host_01":       nil,
			"":                               nil,
			"obs.metrics.stats." + strings.Repeat("h", maxIDLength+1): nil,
			"obs.metrics.stats.":        ErrInvalidHostID,
			"obs.metrics.stats.host 01": ErrInvalidHostID,
		}
		for _, w := range []string{"*", ">"} {
			rows["obs.metrics."+w+".host_01"] = nil
			rows["obs.metrics.stats."+w] = nil
		}
		for subject, also := range rows {
			got, err := ParseMetrics(subject)
			if got != (Telemetry{}) || !errors.Is(err, ErrInvalidSubject) {
				t.Errorf("ParseMetrics(%q) = %+v, %v; want Telemetry{} and ErrInvalidSubject", subject, got, err)
			}
			if errors.Is(err, ErrInvalidHostID) != (also == ErrInvalidHostID) {
				t.Errorf("ParseMetrics(%q) error %v: wraps ErrInvalidHostID is %v, want %v", subject, err, errors.Is(err, ErrInvalidHostID), also == ErrInvalidHostID)
			}
		}
	})

	t.Run("live_and_archive_parsers_reject_metrics_subjects", func(t *testing.T) {
		for _, subject := range []string{built(MetricsStats(host)), built(MetricsStateSubject(host))} {
			for name, parse := range map[string]func(string) (Telemetry, error){"ParseTelemetry": ParseTelemetry, "ParseArchive": ParseArchive} {
				if got, err := parse(subject); got != (Telemetry{}) || !errors.Is(err, ErrInvalidSubject) {
					t.Errorf("%s(%q) = %+v, %v; want Telemetry{} and ErrInvalidSubject", name, subject, got, err)
				}
			}
		}
	})
}
