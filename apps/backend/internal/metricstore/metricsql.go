package metricstore

import (
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// Func is the one rollup function a RangeQuery applies. Counters are stored raw and rated on read
// (ARCHITECTURE.md §21), so Rate is the only way a counter is charted.
type Func uint8

// The functions; each renders <func>(<name><selector>[<window>s]), RateMax with its fixed second
// argument and Rate with its guard.
const (
	Rate         Func = iota + 1 // rate(name{S}[w]) if count_over_time(name{S}[w]): counters; an empty window is null, not 0 (B08 D10)
	AvgOverTime                  // avg_over_time(name{S}[w])
	MaxOverTime                  // max_over_time(name{S}[w])
	LastOverTime                 // last_over_time(name{S}[w])
	RateMax                      // rollup_rate(name{S}[w], "max"): the largest per-second rate between adjacent raw samples (spec L2-M2-B05 D2)
)

var funcNames = [...]string{Rate: "rate", AvgOverTime: "avg_over_time", MaxOverTime: "max_over_time", LastOverTime: "last_over_time",
	RateMax: "rollup_rate"}

// rateMaxArg is RateMax's second argument: a literal written here, never caller input.
const rateMaxArg = `, "max"`

// rateGuard makes Rate's empty window null, not 0. It is a literal written here, never caller
// input (spec L2-M2-B08 D10).
const rateGuard = " if count_over_time("

func (f Func) String() string {
	if f >= Rate && f <= RateMax {
		return funcNames[f]
	}
	return fmt.Sprintf("func(%d)", uint8(f))
}

// Store limits the client mirrors, each named by its flag (D23); the integration test checks each
// against the pin's own flag values.
const (
	maxPointsPerTimeseries = 30000 // -search.maxPointsPerTimeseries
	maxSpan                = 366 * 24 * time.Hour
)

// metricName is a metric name, a colon included (X01 §6.3).
var metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)

func validName(s string) bool {
	return len(s) >= 1 && len(s) <= maxLabelNameLen && metricName.MatchString(s)
}

// RangeQuery is one typed range query: no raw text is ever accepted.
type RangeQuery struct {
	Func       Func
	Name       string        // the import's name rule
	Scope      Scope         // the only access control (L2_SCOPE.md §3.4.9)
	Window     time.Duration // whole seconds, 1s-366d
	Start, End time.Time     // at or after the epoch, Start ≤ End, both multiples of Step (D21)
	Step       time.Duration // whole seconds, 1s-366d; (End-Start)/Step + 1 ≤ 30000 points
	// PinLatencyOffset sends latency_offset=SettleLag: the history reader's queries only (B08 D9).
	// False sends no latency_offset, the store's default (Reader.Held, the writer's cleanup).
	PinLatencyOffset bool
}

// Validate refuses, never clamps: a step-misaligned Start or End is an error, because nocache=1
// turns the store's own alignment off (D21).
func (q RangeQuery) Validate() error {
	switch {
	case q.Func < Rate || q.Func > RateMax:
		return invalid("query func")
	case !validName(q.Name):
		return invalid("query name")
	case !wholeSeconds(q.Window):
		return invalid("query window must be whole seconds from 1s to 366d")
	case !wholeSeconds(q.Step):
		return invalid("query step must be whole seconds from 1s to 366d")
	}
	if err := q.Scope.Validate(); err != nil {
		return err
	}
	if err := ValidateWindow(q.Start, q.End); err != nil {
		return err
	}
	step := int64(q.Step / time.Second)
	if q.Start.Nanosecond() != 0 || q.End.Nanosecond() != 0 || q.Start.Unix()%step != 0 || q.End.Unix()%step != 0 {
		return invalid("query start and end must be multiples of step")
	}
	if (q.End.Unix()-q.Start.Unix())/step+1 > maxPointsPerTimeseries {
		return invalid("query has more than 30000 points")
	}
	return nil
}

func wholeSeconds(d time.Duration) bool {
	return d >= time.Second && d <= maxSpan && d%time.Second == 0
}

// ValidateWindow requires both ends at or after the Unix epoch and from ≤ to, in milliseconds.
func ValidateWindow(from, to time.Time) error {
	if from.UnixMilli() < 0 || to.UnixMilli() < 0 || from.UnixMilli() > to.UnixMilli() {
		return invalid("window must start at or after the epoch and not after its end")
	}
	return nil
}

// lit is the only literal writer: MetricsQL decodes a double-quoted string with strconv.Unquote
// (D13, F8).
func lit(s string) string { return strconv.Quote(s) }

// selector is the one {host_id, container_id} filter every query, export and delete sends; no other
// path builds MetricsQL or a match[].
func selector(s Scope) (string, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	return `{host_id=` + lit(s.HostID) + `,container_id=` + lit(s.ContainerID) + `}`, nil
}

// expr renders a validated query.
func expr(q RangeQuery) (string, error) {
	if err := q.Validate(); err != nil {
		return "", err
	}
	sel, err := selector(q.Scope)
	if err != nil {
		return "", err
	}
	arg := ""
	if q.Func == RateMax {
		arg = rateMaxArg
	}
	inner := q.Name + sel + "[" + strconv.FormatInt(int64(q.Window/time.Second), 10) + "s]"
	text := q.Func.String() + "(" + inner + arg + ")"
	if q.Func == Rate { // the same one selector, twice: still one scope (B08 D10)
		text += rateGuard + inner + ")"
	}
	return text, nil
}

// storeTime writes a millisecond time as the store's decimal seconds, <s>.<ms> (ms ≥ 0).
func storeTime(t time.Time) string {
	ms := t.UnixMilli()
	return fmt.Sprintf("%d.%03d", ms/1000, ms%1000)
}
