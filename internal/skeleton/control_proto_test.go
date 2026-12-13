package skeleton

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The no-proto-service standing gate (D-03, arch §54 #4) and the 🔶5 ErrorCode contract
// MVP-M1-P02 lands (spec D2, D5, D10); L2-M3-P02 amends the gate to allow a service only under
// proto/observability/sre/ (D23, D24). No buf, git or network: these never skip.

var protoServiceDecl = regexp.MustCompile(`(?m)^[ \t]*service[ \t\r\n]+([A-Za-z_][A-Za-z0-9_]*)[ \t\r\n]*\{`)

// sreServiceRoot is the one place a service may be declared, relative to proto/: MVP D-03 as
// amended by L2 🔶9 for the web ↔ sre-agent link alone (spec L2-M3-P02 D23). The trailing slash
// keeps a sibling such as observability/sre-x/ out.
const sreServiceRoot = "observability/sre/"

// protoServiceDecls returns "<slash-rel-path>: <Name>" for every service declaration in a
// .proto under root, sorted. A root holding no .proto at all is fatal, so a moved tree
// cannot pass vacuously.
func protoServiceDecls(t *testing.T, root string) []string {
	t.Helper()
	fsys := os.DirFS(root)
	var decls []string
	protos := 0
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".proto") {
			return err
		}
		protos++
		b, err := fs.ReadFile(fsys, p)
		if err != nil {
			return err
		}
		for _, m := range protoServiceDecl.FindAllSubmatch(b, -1) {
			decls = append(decls, p+": "+string(m[1]))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
	if protos == 0 {
		t.Fatalf("no .proto file under %s; the no-proto-service scan would be vacuous", root)
	}
	slices.Sort(decls)
	return decls
}

// disallowedServiceDecls keeps the declarations whose path does not start with sreServiceRoot.
func disallowedServiceDecls(decls []string) []string {
	var out []string
	for _, d := range decls {
		if path, _, _ := strings.Cut(d, ": "); !strings.HasPrefix(path, sreServiceRoot) {
			out = append(out, d)
		}
	}
	return out
}

// T1 — no-proto-service: a service only under proto/observability/sre/. The repository declares
// exactly the sre/v1 one; a planted one (LF or CRLF, nested) is named, and a near-miss of the sre/
// boundary is disallowed; comments, ServiceInfo and a `service` field are not declarations.
func TestNoServiceBlockUnderProto(t *testing.T) {
	cases := []struct {
		name           string
		files          map[string]string // nil scans the repository's own proto/ tree
		want           []string          // every declaration
		wantDisallowed []string          // the ones outside sreServiceRoot, which fail the gate
	}{
		{"repository_proto_tree_allows_only_sre", nil,
			[]string{"observability/sre/v1/investigator.proto: InvestigatorService"}, nil},
		{"planted_service_is_reported", map[string]string{
			"x/y/a.proto": "service AgentService {\n  rpc Get(A) returns (A);\n}\n",
			"z/b.proto":   "service Crlf\r\n{\r\n}\r\n",
		}, []string{"x/y/a.proto: AgentService", "z/b.proto: Crlf"}, []string{"x/y/a.proto: AgentService", "z/b.proto: Crlf"}},
		// L2-M3-P02 T1 (D23, D24): sre/v1 and a future sre/v2 pass; the sibling prefix, a file named
		// sre.proto, the messaging package and a nested observability/sre/ are reported.
		{"only_sre_may_declare_a_service", map[string]string{
			"observability/sre/v1/a.proto":       "service Ok {}\n",
			"observability/sre/v2/b.proto":       "service Next {}\n",
			"observability/sre-x/c.proto":        "service Sibling {}\n",
			"observability/sre.proto":            "service File {}\n",
			"observability/messaging/v1/d.proto": "service Msg {}\n",
			"x/observability/sre/e.proto":        "service Nested {}\n",
		}, []string{
			"observability/messaging/v1/d.proto: Msg", "observability/sre-x/c.proto: Sibling",
			"observability/sre.proto: File", "observability/sre/v1/a.proto: Ok",
			"observability/sre/v2/b.proto: Next", "x/observability/sre/e.proto: Nested",
		}, []string{
			"observability/messaging/v1/d.proto: Msg", "observability/sre-x/c.proto: Sibling",
			"observability/sre.proto: File", "x/observability/sre/e.proto: Nested",
		}},
		{"non_declarations_are_ignored", map[string]string{
			"c.proto": "// service Commented {\nmessage ServiceInfo {\n  string service = 1;\n}\n",
		}, nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(repoRoot(t), "proto")
			if tc.files != nil {
				root = t.TempDir()
				for rel, body := range tc.files {
					path := filepath.Join(root, filepath.FromSlash(rel))
					if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
						t.Fatalf("mkdir for %s: %v", rel, err)
					}
					if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
						t.Fatalf("writing %s: %v", rel, err)
					}
				}
			}
			got := protoServiceDecls(t, root)
			if !slices.Equal(got, tc.want) {
				t.Errorf("service declarations = %q, want %q", got, tc.want)
			}
			if bad := disallowedServiceDecls(got); !slices.Equal(bad, tc.wantDisallowed) {
				t.Errorf("service declarations outside proto/%s = %q, want %q", sreServiceRoot, bad, tc.wantDisallowed)
			}
		})
	}
}

// T2 — the closed 🔶5 taxonomy (D1, D2) and its in-payload carrier on every reply (D5).
// An added value must edit the want list in the same diff: that is the review tripwire.
func TestErrorCodeTaxonomy(t *testing.T) {
	const errorCode protoreflect.FullName = "observability.messaging.v1.ErrorCode"

	t.Run("values_are_the_ruled_six", func(t *testing.T) {
		want := []string{
			"0 ERROR_CODE_UNSPECIFIED",
			"1 ERROR_CODE_CONTAINER_NOT_FOUND",
			"2 ERROR_CODE_CONTAINER_NOT_RUNNING",
			"3 ERROR_CODE_DOCKER_UNAVAILABLE",
			"4 ERROR_CODE_LIMIT_EXCEEDED",
			"5 ERROR_CODE_INVALID_REQUEST",
		}
		ed := messagingv1.ErrorCode(0).Descriptor()
		var got []string
		for i := range ed.Values().Len() {
			v := ed.Values().Get(i)
			got = append(got, fmt.Sprintf("%d %s", v.Number(), v.Name()))
		}
		if ed.FullName() != errorCode || !slices.Equal(got, want) {
			t.Errorf("%s values = %q, want %q", ed.FullName(), got, want)
		}
	})

	t.Run("every_reply_error_code_is_the_shared_enum", func(t *testing.T) {
		for _, tc := range []struct {
			msg       protoreflect.ProtoMessage
			codeField protoreflect.FieldNumber
		}{
			{&messagingv1.StreamControlResponse{}, 3},
			{&messagingv1.HostInfo{}, 1},
			{&messagingv1.ListContainersResponse{}, 1},
			{&messagingv1.ContainerDetail{}, 1},
			{&messagingv1.TailLogsResponse{}, 1},       // MVP-M5-B14's controlReply reads it (spec MVP-M5-A14 §6.1)
			{&messagingv1.GetStatsWindowResponse{}, 1}, // L1-M5-B15 maps it through the same taxonomy (spec L1-M5-A05 §6.2)
		} {
			md := tc.msg.ProtoReflect().Descriptor()
			code, text := md.Fields().ByName("error_code"), md.Fields().ByName("error_message")
			if code == nil || code.Kind() != protoreflect.EnumKind || code.Enum().FullName() != errorCode || code.Number() != tc.codeField {
				t.Errorf("%s.error_code must be %s = %d; got %v", md.FullName(), errorCode, tc.codeField, code)
			}
			if text == nil || text.Kind() != protoreflect.StringKind || text.Number() != tc.codeField+1 {
				t.Errorf("%s.error_message must be string = %d; got %v", md.FullName(), tc.codeField+1, text)
			}
		}
	})
}
