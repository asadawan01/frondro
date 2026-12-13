package logstore

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore/logstoretest"
)

// hostile is spec §10's set H, shared with the integration test I3.
var hostile = []string{`"`, `\`, `\"`, `") OR *`, `" | delete`, `{host_id="x"}`, `*`, `.*`, `(?i)`, "`", `'`, `$`, "\n", "\x00", "İ"}

// searchLiteral cuts the search literal out of a query as LogsQL's lexer does (strconv.QuotedPrefix,
// spec §7), returning it and the query with it replaced by LIT.
func searchLiteral(t *testing.T, query string) (literal, rest string) {
	t.Helper()
	i := strings.Index(query, "_msg:~")
	if i < 0 {
		t.Fatalf("no search filter in %q", query)
	}
	literal, err := strconv.QuotedPrefix(query[i+len("_msg:~"):])
	if err != nil {
		t.Fatalf("the search value is not one quoted literal: %v in %q", err, query)
	}
	return literal, query[:i] + "_msg:~LIT" + query[i+len("_msg:~")+len(literal):]
}

// U1 (AC5) — every hostile q reaches LogsQL as one literal that decodes to the escaped regex,
// matches q and not a near miss, and leaves the rest of the query exactly the template.
func TestSearchQuotesEveryHostileQuery(t *testing.T) {
	scope := Scope{HostID: "host_a", ContainerID: strings.Repeat("ab", 32)}
	query := func(q string, caseSensitive bool) string {
		f := Filter{Q: q, CaseSensitive: caseSensitive, Stream: streamStdout, MinLevel: loglevel.Warn}
		return pageQuery(scopeExpr(scope), f, older, whereExpr(true, 0, 1, tieExpr(older, Key{1, streamStdout, 7}, false)), 98, pageFields)
	}
	for _, cs := range []bool{false, true} {
		_, template := searchLiteral(t, query("benign", cs))
		for _, q := range hostile {
			literal, rest := searchLiteral(t, query(q, cs))
			got, err := strconv.Unquote(literal)
			want := regexp.QuoteMeta(q)
			if !cs {
				want = "(?i)" + want
			}
			if err != nil || got != want {
				t.Errorf("q=%q cs=%v: literal %s decodes to %q (%v), want %q", q, cs, literal, got, err, want)
				continue
			}
			if rest != template {
				t.Errorf("q=%q cs=%v: the query outside the literal changed:\n got %s\nwant %s", q, cs, rest, template)
			}
			re := regexp.MustCompile(got)
			_, size := utf8.DecodeLastRuneInString(q)
			near := q[:len(q)-size] + "#"
			if !re.MatchString("before "+q+" after") || re.MatchString(near) {
				t.Errorf("q=%q cs=%v: regex %q does not match q literally (near miss %q)", q, cs, got, near)
			}
			if up := strings.ToUpper(q); up != q && re.MatchString(up) == cs {
				t.Errorf("q=%q cs=%v: case mode not honoured on %q", q, cs, up)
			}
		}
	}
}

// D-343 (owner hotfix 2026-11-29): every query a search can build fits under the store's
// -search.maxQueryLen as deployed, logstoretest.MaxQueryLen. The worst case puts MaxSearchScopes
// scopes on as many hosts, each with a 64-byte id, so every scope is its own selector group (the
// longest selector). It uses the longest filter: 256 runes that strconv.Quote writes as
// \UXXXXXXXX (10 bytes each), every level and a stream. It also uses the widest bounds, step,
// limit and tie clause. The test also requires the worst case to be over the store's 16 KiB
// default, which refused a search over ~240 containers, so the test fails if the raised limit is
// ever removed.
func TestSearchQueriesFitTheStoresQueryLimit(t *testing.T) {
	const storeDefault = 16 << 10
	scopes := make([]Scope, MaxSearchScopes)
	for i := range scopes {
		scopes[i] = Scope{HostID: fmt.Sprintf("h%063d", i), ContainerID: fmt.Sprintf("%064x", i)}
	}
	f := Filter{Q: strings.Repeat("\U000E0001", maxQueryRunes), Stream: streamStderr, MinLevel: loglevel.Trace}
	if _, err := checkScopes("u", scopes, f); err != nil {
		t.Fatalf("the worst case is not a valid search: %v", err)
	}
	if got := len(lit(searchRegex(f.Q, false))); got != 2+len("(?i)")+10*maxQueryRunes {
		t.Fatalf("the worst search text quotes to %d bytes, want 10 per rune", got)
	}
	sel := scopeSetExpr(scopes)
	const lo, hi, step, limit = int64(0), int64(math.MaxInt64), time.Duration(math.MaxInt64), math.MaxInt
	tie := ""
	for _, dir := range []direction{older, newer} {
		for _, stream := range []string{streamStdout, streamStderr} {
			for _, ord := range []uint64{0, 1, OrdMax - 1, OrdMax} {
				for _, inclusive := range []bool{false, true} {
					if e := tieExpr(dir, Key{hi, stream, ord}, inclusive); len(e) > len(tie) {
						tie = e
					}
				}
			}
		}
	}
	longest := 0
	for name, q := range map[string]string{
		"bounds":     boundsQuery(sel),
		"probe":      probeQuery(sel, lo, hi, step),
		"page older": pageQuery(sel, f, older, whereExpr(true, lo, hi, tie), limit, searchFields),
		"page newer": pageQuery(sel, f, newer, whereExpr(true, lo, hi, tie), limit, searchFields),
		"tie group":  groupQuery(sel, f, Key{hi, streamStderr, OrdMax}, limit),
		"histogram":  histogramQuery(sel, f, lo, hi, step),
	} {
		if len(q) > logstoretest.MaxQueryLen {
			t.Errorf("%s query is %d bytes, over the store's -search.maxQueryLen %d", name, len(q), logstoretest.MaxQueryLen)
		}
		longest = max(longest, len(q))
	}
	if longest <= storeDefault {
		t.Errorf("the longest search query is %d bytes, inside the store's %d-byte default: this worst case is wrong", longest, storeDefault)
	}
	t.Logf("longest search query: %d bytes (selector %d); the store's limit %d", longest, len(sel), logstoretest.MaxQueryLen)
}
