// Command check-nats-tls is the nats-tls-required standing gate (L1_DESIGN.md §7 item 12; §2
// invariant 10): the NATS client listener requires TLS, and every NATS URL the stack configures
// is tls://.
//
// Usage: go run ./scripts/check-nats-tls [ROOT]    (ROOT defaults to .; run via `make gates`)
//
// It reads five files under ROOT line by line, with no conf or YAML library (spec L1-M1-X03 D8;
// the two deploy/agent files widened by L1-M3-I10 D3, X03 H4, with no second control):
//   - deploy/nats/nats-server.conf, with # and // comments outside quotes stripped:
//     tls-block-missing, no tls key (optionally quoted, then an optional : or =) opens a { at
//     brace depth 0, counting {} and [] outside quotes; a tls block nested under cluster, gateway,
//     leafnodes, websocket or mqtt does not secure port 4222.
//     allow-non-tls, the key allow_non_tls appears at any depth, with any value.
//   - the compose rule, on deploy/docker-compose/docker-compose.yml and deploy/agent/docker-compose.yml,
//     with YAML comments stripped: plaintext-nats-url, a NATS_URL line whose value is empty,
//     interpolated ($: the gate cannot prove it, D9) or holds a comma-separated entry not starting
//     tls://; or any other line that contains nats://.
//   - the env rule, on .env.example and deploy/agent/agent.env.example, assignment lines only
//     (#KEY=value counts; descriptions are ignored): plaintext-nats-url, a NATS_URL value with an
//     entry not starting tls://, or any other key whose value contains nats://.
//   - no-nats-url: the central compose file has no NATS_URL line, or an env file has no
//     uncommented, non-empty NATS_URL=, so the gate never passes vacuously. The remote unit is
//     exempt: its NATS_URL is per host and lives in its env file (L1-M3-I10 D3).
//
// Findings print as <path>[:<line>]: <rule>: <detail>. A detail names the key and the offending
// scheme, never a URL value, which may carry userinfo. Exit 0 = clean, 1 = findings, 2 = usage
// or a missing or unreadable file.
package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	confPath         = "deploy/nats/nats-server.conf"
	composePath      = "deploy/docker-compose/docker-compose.yml"
	envPath          = ".env.example"
	agentComposePath = "deploy/agent/docker-compose.yml"
	agentEnvPath     = "deploy/agent/agent.env.example"
)

// urlChecks are the compose and env files, in report order, each with its rule.
var urlChecks = []struct {
	path  string
	check func(path string, lines []string) (findings []string, urls int)
}{
	{composePath, func(p string, l []string) ([]string, int) { return checkCompose(p, l, true) }},
	{envPath, checkEnv},
	{agentComposePath, func(p string, l []string) ([]string, int) { return checkCompose(p, l, false) }},
	{agentEnvPath, checkEnv},
}

var (
	composeURLKey = regexp.MustCompile(`^\s*(-\s*)?["']?NATS_URL["']?\s*[:=]`)
	envAssignment = regexp.MustCompile(`^#?([A-Z][A-Z0-9_]*)=(\S*)`)
	schemeName    = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*$`)
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		_, _ = fmt.Fprintln(stderr, "usage: check-nats-tls [ROOT]")
		return 2
	}
	root := "."
	if len(args) == 1 {
		root = args[0]
	}
	files := map[string][]string{}
	for _, rel := range []string{confPath, composePath, envPath, agentComposePath, agentEnvPath} {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel))) //nolint:gosec // G304: a fixed file under the scanned root
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "check-nats-tls: %v\n", err)
			return 2
		}
		files[rel] = strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	}

	findings, urls := checkConf(files[confPath]), 0
	for _, c := range urlChecks {
		found, n := c.check(c.path, files[c.path])
		findings = append(findings, found...)
		urls += n
	}

	for _, line := range findings {
		_, _ = fmt.Fprintln(stdout, line)
	}
	if len(findings) > 0 {
		_, _ = fmt.Fprintf(stdout, "check-nats-tls: %d finding(s)\n", len(findings))
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "check-nats-tls: ok (tls {} present, no allow_non_tls, %d NATS URL(s), all tls://)\n", urls)
	return 0
}

// token is one conf word (quoted or bare) or one punctuation rune.
type token struct {
	text   string
	quoted bool
	line   int
}

// confTokens splits the conf into tokens after stripping # and // comments outside quotes.
// NATS conf strings never span lines, so quote state resets per line.
func confTokens(lines []string) []token {
	var toks []token
	for i, line := range lines {
		n := i + 1
		for j := 0; j < len(line); {
			c := line[j]
			switch {
			case c == '#' || (c == '/' && j+1 < len(line) && line[j+1] == '/'):
				j = len(line)
			case c == '"' || c == '\'':
				end := strings.IndexByte(line[j+1:], c)
				if end < 0 {
					end = len(line) - j - 1
				}
				toks = append(toks, token{text: line[j+1 : j+1+end], quoted: true, line: n})
				j += end + 2
			case strings.ContainsRune("{}[]:=,", rune(c)):
				toks = append(toks, token{text: string(c), line: n})
				j++
			case c == ' ' || c == '\t' || c == ';':
				j++
			default:
				k := j
				for k < len(line) && !strings.ContainsRune(" \t;{}[]:=,\"'#", rune(line[k])) &&
					(line[k] != '/' || k+1 >= len(line) || line[k+1] != '/') {
					k++
				}
				toks = append(toks, token{text: line[j:k], line: n})
				j = k
			}
		}
	}
	return toks
}

// isKey reports whether toks[i] is used as a key: a separator or an opening brace follows it.
func isKey(toks []token, i int) bool {
	if i+1 >= len(toks) || toks[i+1].quoted {
		return false
	}
	next := toks[i+1].text
	return next == ":" || next == "=" || next == "{"
}

func checkConf(lines []string) []string {
	var findings []string
	toks := confTokens(lines)
	depth, tlsBlock := 0, false
	for i, t := range toks {
		if !t.quoted {
			switch t.text {
			case "{", "[":
				depth++
				continue
			case "}", "]":
				depth--
				continue
			}
		}
		key := strings.ToLower(t.text)
		if key == "allow_non_tls" && (!t.quoted || isKey(toks, i)) {
			findings = append(findings, fmt.Sprintf("%s:%d: allow-non-tls: the listener must not accept plaintext clients (invariant 10)", confPath, t.line))
		}
		if key == "tls" && depth == 0 && (!t.quoted || isKey(toks, i)) {
			next := i + 1
			if next < len(toks) && !toks[next].quoted && (toks[next].text == ":" || toks[next].text == "=") {
				next++
			}
			if next < len(toks) && !toks[next].quoted && toks[next].text == "{" {
				tlsBlock = true
			}
		}
	}
	if !tlsBlock {
		findings = append([]string{confPath + ": tls-block-missing: no top-level tls { } block secures the client port 4222 (invariant 10)"}, findings...)
	}
	return findings
}

// stripYAMLComment drops a # that starts the line or follows whitespace, outside quotes.
func stripYAMLComment(line string) string {
	var quote byte
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		case c == '#' && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t'):
			return line[:i]
		}
	}
	return line
}

// urlProblem returns why value is not a list of tls:// URLs, naming only schemes, or "" when it is.
func urlProblem(value string) string {
	for _, entry := range strings.Split(value, ",") {
		entry = strings.TrimSpace(entry)
		if strings.HasPrefix(strings.ToLower(entry), "tls://") {
			continue
		}
		scheme, _, found := strings.Cut(entry, "://")
		switch {
		case entry == "":
			return "an empty entry, want tls://"
		case !found || !schemeName.MatchString(scheme):
			return "an entry with no recognisable scheme, want tls://"
		default:
			return "a " + strings.ToLower(scheme) + ":// entry, want tls://"
		}
	}
	return ""
}

// checkCompose is the compose rule over path; requireURL adds no-nats-url (the remote unit has
// none: its NATS_URL is per host, L1-M3-I10 D3).
func checkCompose(path string, lines []string, requireURL bool) (findings []string, urls int) {
	keyLines := 0
	for i, raw := range lines {
		line := stripYAMLComment(raw)
		where := fmt.Sprintf("%s:%d", path, i+1)
		if loc := composeURLKey.FindStringIndex(line); loc != nil {
			keyLines++
			value := strings.Trim(strings.TrimSpace(line[loc[1]:]), `"'`)
			switch {
			case value == "":
				findings = append(findings, where+": plaintext-nats-url: NATS_URL has an empty value; compose maps a literal tls:// list per service")
			case strings.Contains(value, "$"):
				findings = append(findings, where+": plaintext-nats-url: NATS_URL is interpolated, so the gate cannot prove it is tls://; write the literal list (D9)")
			default:
				if why := urlProblem(value); why != "" {
					findings = append(findings, where+": plaintext-nats-url: NATS_URL has "+why)
				} else {
					urls += len(strings.Split(value, ","))
				}
			}
			continue
		}
		if strings.Contains(strings.ToLower(line), "nats://") {
			findings = append(findings, where+": plaintext-nats-url: a nats:// URL outside NATS_URL; every NATS client speaks tls://")
		}
	}
	if requireURL && keyLines == 0 {
		findings = append(findings, path+": no-nats-url: no NATS_URL line, so nothing proves the clients use tls://")
	}
	return findings, urls
}

// checkEnv is the env rule over path, no-nats-url included.
func checkEnv(path string, lines []string) (findings []string, urls int) {
	set := false
	for i, line := range lines {
		m := envAssignment.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		key, value, where := m[1], m[2], fmt.Sprintf("%s:%d", path, i+1)
		if key != "NATS_URL" {
			if strings.Contains(strings.ToLower(value), "nats://") {
				findings = append(findings, where+": plaintext-nats-url: "+key+" holds a nats:// URL; every NATS client speaks tls://")
			}
			continue
		}
		if value == "" {
			continue
		}
		if !strings.HasPrefix(line, "#") {
			set = true
		}
		if why := urlProblem(value); why != "" {
			findings = append(findings, where+": plaintext-nats-url: NATS_URL has "+why)
		} else {
			urls += len(strings.Split(value, ","))
		}
	}
	if !set {
		findings = append(findings, path+": no-nats-url: no uncommented, non-empty NATS_URL=, so nothing proves the documented value is tls://")
	}
	return findings, urls
}
