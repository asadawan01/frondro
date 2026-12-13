package logstore

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
)

// The LogsQL builder (spec §6.6). It takes typed inputs only, and every value that is not an
// int64-derived time or a count reaches the query through lit (D9).

// lit is the one literal function. LogsQL cuts a "…" token with strconv.QuotedPrefix and decodes
// it with strconv.Unquote, so strconv.Quote(s) lexes back to exactly s (§7).
func lit(s string) string { return strconv.Quote(s) }

// timeFormat always carries nine fraction digits; a trimmed bound widens a range (§7).
const timeFormat = "2006-01-02T15:04:05.000000000Z"

func ftime(ns int64) string { return time.Unix(0, ns).UTC().Format(timeFormat) }

func pord(o uint64) string { return lit(fmt.Sprintf("%0*d", ordDigits, o)) }

// ordTop sorts above every 13-digit ord.
var ordTop = lit(":")

type direction int8

const (
	older direction = iota // descending keys: before
	newer                  // ascending keys: after
)

func scopeExpr(s Scope) string {
	return "{host_id=" + lit(s.HostID) + ",container_id=" + lit(s.ContainerID) + "}"
}

// scopeSetExpr selects a search's streams (spec L1-M9-W22 §6.5, §7 F1): one {host_id=…,container_id
// in (…)} group per host, OR'd, hosts and ids ascending in byte order, so the text is deterministic.
// Every stream is exactly one (host_id, container_id) (client.go insertPath).
func scopeSetExpr(ss []Scope) string {
	byHost := map[string][]string{}
	for _, s := range ss {
		byHost[s.HostID] = append(byHost[s.HostID], s.ContainerID)
	}
	hosts := slices.Sorted(maps.Keys(byHost))
	groups := make([]string, 0, len(hosts))
	for _, h := range hosts {
		ids := slices.Sorted(slices.Values(byHost[h]))
		quoted := make([]string, len(ids))
		for i, id := range ids {
			quoted[i] = lit(id)
		}
		groups = append(groups, "{host_id="+lit(h)+",container_id in ("+strings.Join(quoted, ",")+")}")
	}
	return "(" + strings.Join(groups, " OR ") + ")"
}

func rangeExpr(lo, hi int64) string { return "_time:[" + ftime(lo) + ", " + ftime(hi) + ")" }

func streamIs(s string) string { return "log_stream:=" + lit(s) }

// searchRegex is the regex a search runs: q's metacharacters escaped, (?i) unless case-sensitive.
func searchRegex(q string, caseSensitive bool) string {
	if caseSensitive {
		return regexp.QuoteMeta(q)
	}
	return "(?i)" + regexp.QuoteMeta(q)
}

// filterExpr is " <stream> <level> <search>", each part only when set.
func filterExpr(f Filter) string {
	var b strings.Builder
	if f.Stream != "" {
		b.WriteString(" " + streamIs(f.Stream))
	}
	if f.MinLevel != loglevel.None {
		names := make([]string, 0, int(loglevel.Error-f.MinLevel)+1)
		for l := f.MinLevel; l <= loglevel.Error; l++ {
			names = append(names, lit(l.String()))
		}
		b.WriteString(" level:in(" + strings.Join(names, ",") + ")") // a row without a level never matches
	}
	if f.Q != "" {
		b.WriteString(" _msg:~" + lit(searchRegex(f.Q, f.CaseSensitive)))
	}
	return b.String()
}

// tieExpr selects the rows at k's nanosecond on the far side of k in direction dir; inclusive
// (newer only) keeps k itself. It is "" when no row can match.
func tieExpr(dir direction, k Key, inclusive bool) string {
	var sel string
	switch {
	case dir == older && k.Stream == streamStdout && k.Ord == 0:
		sel = streamIs(streamStderr)
	case dir == older && k.Stream == streamStdout:
		sel = streamIs(streamStderr) + " OR (" + streamIs(streamStdout) + " AND ord:string_range(" + pord(0) + ", " + pord(k.Ord) + "))"
	case dir == older && k.Ord == 0: // stderr
		return ""
	case dir == older:
		sel = streamIs(streamStderr) + " AND ord:string_range(" + pord(0) + ", " + pord(k.Ord) + ")"
	default:
		from, open := k.Ord, true
		if !inclusive {
			from, open = k.Ord+1, k.Ord < OrdMax
		}
		switch {
		case k.Stream == streamStderr && open:
			sel = "(" + streamIs(streamStderr) + " AND ord:string_range(" + pord(from) + ", " + ordTop + ")) OR " + streamIs(streamStdout)
		case k.Stream == streamStderr:
			sel = streamIs(streamStdout)
		case open:
			sel = streamIs(streamStdout) + " AND ord:string_range(" + pord(from) + ", " + ordTop + ")"
		default:
			return ""
		}
	}
	return "(_time:[" + ftime(k.TimeUnixNano) + ", " + ftime(k.TimeUnixNano) + "] (" + sel + "))"
}

// whereExpr is the slice [lo, hi) when hasRange, OR'd with the tie clause when there is one.
func whereExpr(hasRange bool, lo, hi int64, tie string) string {
	switch {
	case hasRange && tie != "":
		return "(" + rangeExpr(lo, hi) + " OR " + tie + ")"
	case hasRange:
		return rangeExpr(lo, hi)
	}
	return tie
}

const pageFields = " | fields _time, _msg, log_stream, ord, level, split, kind"

// searchFields adds each row's stream fields, so a search can name and check every row's scope
// (spec L1-M9-W22 §6.5, §7 F3). pageFields itself never changes: the single-scope texts are pinned.
const searchFields = pageFields + ", host_id, container_id"

// pageQuery is one slice over the selector sel, returning fields (pageFields, or searchFields for a
// search). The order is the key alone: never host_id or container_id, which the store sorts
// naturally, not in byte order (spec L1-M9-W22 D3, §7 F2).
func pageQuery(sel string, f Filter, dir direction, where string, limit int, fields string) string {
	order := "_time desc, log_stream desc, ord desc"
	if dir == newer {
		order = "_time, log_stream, ord"
	}
	return sel + " " + where + filterExpr(f) + " | sort by (" + order + ") limit " + strconv.Itoa(limit) + fields
}

// groupQuery reads a search's whole tie group at k, up to limit rows in no order (spec L1-M9-W22
// D4, §7 gotcha 3): Go orders them.
func groupQuery(sel string, f Filter, k Key, limit int) string {
	return sel + " _time:[" + ftime(k.TimeUnixNano) + ", " + ftime(k.TimeUnixNano) + "] " + streamIs(k.Stream) + " ord:=" + pord(k.Ord) +
		filterExpr(f) + " | limit " + strconv.Itoa(limit) + searchFields
}

// probeQuery measures _msg bytes per step over the selector and time only, so it overestimates (safe).
func probeQuery(sel string, lo, hi int64, step time.Duration) string {
	return sel + " " + rangeExpr(lo, hi) + " | stats by (_time:" + durationExpr(step) + ") sum_len(_msg) as b"
}

// summaryQuery is the store-wide per-host summary (spec L1-M9-W21 D7, D8; §7 F5): a constant with
// no user text. "24h" is the store's clock.
func summaryQuery() string {
	return "* | stats by (host_id) min(_time) as first, count() as rows, count() if (_time:24h) as rows_24h"
}

func boundsQuery(sel string) string {
	return sel + " | stats min(_time) as first, max(_time) as last"
}

func histogramQuery(sel string, f Filter, lo, hi int64, step time.Duration) string {
	return sel + " " + rangeExpr(lo, hi) + filterExpr(f) + " | stats by (_time:" + durationExpr(step) + ", log_stream) count() as n"
}

func newestTimeQuery(s Scope, stream string) string {
	return scopeExpr(s) + " " + streamIs(stream) + " | stats max(_time) as last"
}

func newestOrdQuery(s Scope, stream string, last int64) string {
	return scopeExpr(s) + " " + streamIs(stream) + " _time:[" + ftime(last) + ", " + ftime(last) + "] | sort by (ord desc) limit 1 | fields _time, ord"
}

// durationExpr writes a whole-second step in seconds; steps are never finer.
func durationExpr(d time.Duration) string { return strconv.FormatInt(int64(d/time.Second), 10) + "s" }
