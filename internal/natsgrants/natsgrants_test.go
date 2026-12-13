package natsgrants

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// fixture is a minimal valid file. Subjects are neutral (no-subject-literals scans this file).
const (
	templateBlock = `"agent_template": {
    "publish": ["a.{{tag(host)}}.>", "e.{{tag(host)}}"],
    "subscribe": ["b.{{tag(host)}}.>"],
    "responses": {"max": 1, "ttl": "2m"}
  },`
	fixture = `{
  "_comment": "x",
  ` + templateBlock + `
  "users": {
    "backend": {"publish": ["c.*.>"], "subscribe": ["_INBOX_backend.>"]},
    "provisioner": {"subscribe": ["d"]}
  }
}`
)

// T1 (AC2): Parse accepts the shape and rejects each §6.2 rule violation naming its JSON path.
func TestParse(t *testing.T) {
	f, err := Parse([]byte(fixture))
	if err != nil {
		t.Fatalf("Parse(fixture) = %v, want nil", err)
	}
	if want := (Responses{Max: 1, TTL: 2 * time.Minute}); f.AgentTemplate.Responses == nil || *f.AgentTemplate.Responses != want ||
		!slices.Equal(f.UserNames(), []string{"backend", "provisioner"}) || len(f.Users["provisioner"].Subscribe) != 1 {
		t.Errorf("Parse(fixture) = %+v, want template responses {1 2m} and users backend, provisioner", f)
	}

	for _, tc := range []struct{ name, old, new, path string }{
		{"unknown_field", `"responses"`, `"deny": [], "responses"`, "agent_template.deny"},
		{"trailing_data", fixture, fixture + " {}", "top level"},
		{"missing_agent_template", templateBlock, "", "agent_template"},
		{"missing_provisioner", `"provisioner"`, `"other"`, "users.provisioner"},
		{"agent_user_stored", `"provisioner"`, `"agent-host_01": {"publish": ["z"]}, "provisioner"`, "users.agent-host_01"},
		{"foreign_template_function", `"e.{{tag(host)}}"`, `"e.{{name()}}"`, "agent_template.publish[1]"},
		{"template_in_a_user", `"c.*.>"`, `"c.{{tag(host)}}.>"`, "users.backend.publish[0]"},
		{"queue_form", `["d"]`, `["a b"]`, "users.provisioner.subscribe[0]"},
		{"empty_token", `["d"]`, `["a..b"]`, "users.provisioner.subscribe[0]"},
		{"tail_wildcard_mid_subject", `["d"]`, `["a.>.b"]`, "users.provisioner.subscribe[0]"},
		{"duplicate", `["b.{{tag(host)}}.>"]`, `["b.{{tag(host)}}.>", "b.{{tag(host)}}.>"]`, "agent_template.subscribe[1]"},
		{"bad_ttl", `"ttl": "2m"`, `"ttl": "x"`, "agent_template.responses.ttl"},
		{"zero_max", `"max": 1`, `"max": 0`, "agent_template.responses.max"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := strings.Replace(fixture, tc.old, tc.new, 1)
			if data == fixture {
				t.Fatalf("the fixture has no %q: update the row", tc.old)
			}
			_, err := Parse([]byte(data))
			namesPath := err != nil && (strings.Contains(err.Error(), tc.path+":") || strings.Contains(err.Error(), tc.path+" "))
			if !errors.Is(err, ErrInvalidFile) || !namesPath {
				t.Errorf("Parse = %v, want an error wrapping ErrInvalidFile that names %s", err, tc.path)
			}
		})
	}
}

// T2 (AC2): RenderAgent substitutes HostTag everywhere, copies without aliasing, and accepts
// only N3 host ids.
func TestRenderAgent(t *testing.T) {
	f, err := Parse([]byte(fixture))
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{"host_01", "edge-7"} {
		g, err := f.RenderAgent(h)
		if err != nil {
			t.Fatalf("RenderAgent(%q) = %v", h, err)
		}
		want := Grants{Publish: []string{"a." + h + ".>", "e." + h}, Subscribe: []string{"b." + h + ".>"}}
		if !slices.Equal(g.Publish, want.Publish) || !slices.Equal(g.Subscribe, want.Subscribe) ||
			g.Responses == nil || *g.Responses != *f.AgentTemplate.Responses {
			t.Errorf("RenderAgent(%q) = %+v, want %+v with the template's responses", h, g, want)
		}
		g.Publish[0], g.Responses.Max = "mutated", 9
		if f.AgentTemplate.Publish[0] != "a."+HostTag+".>" || f.AgentTemplate.Responses.Max != 1 {
			t.Errorf("mutating RenderAgent(%q)'s result changed the template: %+v", h, f.AgentTemplate)
		}
	}
	for _, bad := range []string{"HOST_01", "a.b", "*", ">", "", strings.Repeat("h", 65)} {
		if g, err := f.RenderAgent(bad); !errors.Is(err, ErrInvalidHost) || g.Publish != nil {
			t.Errorf("RenderAgent(%q) = %+v, %v; want no grants and an error wrapping ErrInvalidHost", bad, g, err)
		}
	}
}
