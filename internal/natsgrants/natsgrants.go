// Package natsgrants loads and renders deploy/nats/permissions.json, the one source of every
// NATS grant (L1_DESIGN.md §2 invariant 4; spec L1-M1-P02 §6.2). It is the only reader of that
// file: the agent-grants-host-scoped gate, hostctl (L1-M1-I05) and the tests import it.
//
// It imports the standard library only. It must never import packages/subjects, whose internal
// tests import this package (an import cycle), nor github.com/nats-io/jwt/v2, which stays in
// hostctl, internal/identitystate and tests (L1_DESIGN.md §5.1). It checks the file's shape, never what a subject
// means: host scope is the gate's job (scripts/check-agent-grants).
package natsgrants

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
)

// Path is permissions.json relative to the repository root.
const Path = "deploy/nats/permissions.json"

// HostTag is the one template function agent_template may use (scope §3.1.3; 🔶1).
const HostTag = "{{tag(host)}}"

var (
	// ErrInvalidFile wraps every Parse failure; the message names the JSON path.
	ErrInvalidFile = errors.New("natsgrants: invalid permissions file")
	// ErrInvalidHost wraps a RenderAgent host id outside L1_SCOPE.md §5 N3: ^[a-z0-9_-]{1,64}$.
	ErrInvalidHost = errors.New("natsgrants: invalid host id")
)

// validHost is N3: the server lower-cases tag values, so an upper-case id would render a grant
// the server never produces (spec D15).
var validHost = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)

// Responses is a response permission: the conf's allow_responses, the JWT's resp.
type Responses struct {
	Max int           // ≥ 1
	TTL time.Duration // > 0
}

// Grants is one identity's allow-lists, in file order.
type Grants struct {
	Publish, Subscribe []string
	Responses          *Responses // nil = no response permission
}

// File is a parsed permissions.json.
type File struct {
	AgentTemplate Grants            // raw: grants hold HostTag
	Users         map[string]Grants // plain users by NATS user name
}

// Load reads and parses the file at path.
func Load(path string) (File, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the caller names the repository's own permissions file
	if err != nil {
		return File{}, fmt.Errorf("natsgrants: reading %s: %w", path, err)
	}
	f, err := Parse(data)
	if err != nil {
		return File{}, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}

// Parse decodes and validates permissions.json (spec §6.2 rules 1–6). Every error wraps
// ErrInvalidFile and names the JSON path.
func Parse(data []byte) (File, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	var top map[string]json.RawMessage
	if err := dec.Decode(&top); err != nil {
		return File{}, invalid("top level", "not a JSON object: %v", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return File{}, invalid("top level", "trailing data after the JSON object")
	}
	if top == nil {
		return File{}, invalid("top level", "not a JSON object")
	}
	if err := checkObject("", top, "_comment", "agent_template", "users"); err != nil {
		return File{}, err
	}

	rawTemplate, ok := top["agent_template"]
	if !ok {
		return File{}, invalid("agent_template", "missing")
	}
	template, err := parseGrants("agent_template", rawTemplate, true)
	if err != nil {
		return File{}, err
	}
	if len(template.Publish) == 0 || len(template.Subscribe) == 0 {
		return File{}, invalid("agent_template", "needs at least one publish and one subscribe grant")
	}

	rawUsers, ok := top["users"]
	if !ok {
		return File{}, invalid("users", "missing")
	}
	var users map[string]json.RawMessage
	if err := json.Unmarshal(rawUsers, &users); err != nil || users == nil {
		return File{}, invalid("users", "not a JSON object")
	}
	out := File{AgentTemplate: template, Users: make(map[string]Grants, len(users))}
	for _, name := range []string{"backend", "provisioner"} {
		if _, ok := users[name]; !ok {
			return File{}, invalid("users."+name, "missing")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(users)) {
		path := "users." + name
		if name == "agent" || strings.HasPrefix(name, "agent-") {
			return File{}, invalid(path, "reserved: agent identities are minted from agent_template, never stored (spec D4)")
		}
		g, err := parseGrants(path, users[name], false)
		if err != nil {
			return File{}, err
		}
		if len(g.Publish)+len(g.Subscribe) == 0 {
			return File{}, invalid(path, "holds no grant")
		}
		out.Users[name] = g
	}
	return out, nil
}

// ValidateHost checks hostID against L1_SCOPE.md §5 N3, the one copy of the rule: RenderAgent
// and hostctl add call it. The class excludes '.' and ':', so no IP literal or FQDN passes (spec
// L1-M1-I05 D9). The error wraps ErrInvalidHost.
func ValidateHost(hostID string) error {
	if !validHost.MatchString(hostID) {
		return fmt.Errorf("%w: %q, want ^[a-z0-9_-]{1,64}$ (L1_SCOPE.md §5 N3)", ErrInvalidHost, hostID)
	}
	return nil
}

// RenderAgent returns the agent template with HostTag replaced by hostID in every grant: the
// grants the scoped signing key gives agent-<hostID>. It is a deep copy.
func (f File) RenderAgent(hostID string) (Grants, error) {
	if err := ValidateHost(hostID); err != nil {
		return Grants{}, err
	}
	render := func(list []string) []string {
		out := make([]string, len(list))
		for i, g := range list {
			out[i] = strings.ReplaceAll(g, HostTag, hostID)
		}
		return out
	}
	g := Grants{Publish: render(f.AgentTemplate.Publish), Subscribe: render(f.AgentTemplate.Subscribe)}
	if r := f.AgentTemplate.Responses; r != nil {
		c := *r
		g.Responses = &c
	}
	return g, nil
}

// UserNames returns the plain users' names, sorted.
func (f File) UserNames() []string {
	return slices.Sorted(maps.Keys(f.Users))
}

func invalid(path, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %s", ErrInvalidFile, path, fmt.Sprintf(format, args...))
}

// checkObject rejects keys outside allowed (rule 1) and a non-string _comment.
func checkObject(path string, obj map[string]json.RawMessage, allowed ...string) error {
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		if !slices.Contains(allowed, k) {
			return invalid(join(path, k), "unknown key")
		}
	}
	if raw, ok := obj["_comment"]; ok {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return invalid(join(path, "_comment"), "not a string")
		}
	}
	return nil
}

func join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// parseGrants decodes one grant set and applies rules 1 and 4–6.
func parseGrants(path string, raw json.RawMessage, template bool) (Grants, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return Grants{}, invalid(path, "not a JSON object")
	}
	if err := checkObject(path, obj, "_comment", "publish", "subscribe", "responses"); err != nil {
		return Grants{}, err
	}
	var g Grants
	for _, l := range []struct {
		key string
		dst *[]string
	}{{"publish", &g.Publish}, {"subscribe", &g.Subscribe}} {
		rawList, ok := obj[l.key]
		if !ok {
			continue
		}
		listPath := path + "." + l.key
		if err := json.Unmarshal(rawList, l.dst); err != nil {
			return Grants{}, invalid(listPath, "not an array of strings")
		}
		seen := map[string]bool{}
		for i, grant := range *l.dst {
			at := fmt.Sprintf("%s[%d] %q", listPath, i, grant)
			if msg := checkGrant(grant, template); msg != "" {
				return Grants{}, invalid(at, "%s", msg)
			}
			if seen[grant] {
				return Grants{}, invalid(at, "duplicate")
			}
			seen[grant] = true
		}
	}
	if rawResp, ok := obj["responses"]; ok {
		r, err := parseResponses(path+".responses", rawResp)
		if err != nil {
			return Grants{}, err
		}
		g.Responses = r
	}
	return g, nil
}

// checkGrant applies rules 4 and 5 to one grant; "" means valid.
func checkGrant(g string, template bool) string {
	switch {
	case g == "":
		return "empty grant"
	case strings.IndexFunc(g, unicode.IsSpace) >= 0:
		return "whitespace (no queue form)"
	case template && strings.ContainsAny(strings.ReplaceAll(g, HostTag, ""), "{}"):
		return "template function other than " + HostTag
	case !template && strings.Contains(g, "{{"):
		return "template text in a plain user"
	}
	tokens := strings.Split(g, ".")
	for i, tok := range tokens {
		switch {
		case tok == "":
			return "empty token"
		case tok == ">" && i != len(tokens)-1:
			return "> is not the last token"
		case tok != "*" && tok != ">" && strings.ContainsAny(tok, "*>"):
			return "wildcard inside a token"
		}
	}
	return ""
}

// parseResponses applies rules 1 and 6 to a responses object.
func parseResponses(path string, raw json.RawMessage) (*Responses, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, invalid(path, "not a JSON object")
	}
	if err := checkObject(path, obj, "max", "ttl"); err != nil {
		return nil, err
	}
	var r Responses
	if err := json.Unmarshal(obj["max"], &r.Max); err != nil || r.Max < 1 {
		return nil, invalid(path+".max", "want an integer ≥ 1")
	}
	var ttl string
	if err := json.Unmarshal(obj["ttl"], &ttl); err != nil {
		return nil, invalid(path+".ttl", "want a Go duration string such as \"2m\"")
	}
	d, err := time.ParseDuration(ttl)
	if err != nil || d <= 0 {
		return nil, invalid(path+".ttl", "%q: want a positive Go duration such as \"2m\"", ttl)
	}
	r.TTL = d
	return &r, nil
}
