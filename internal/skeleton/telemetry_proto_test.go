package skeleton

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The telemetry.proto contracts MVP-M1-P03 lands and later tasks' Done-when clauses rely on
// (spec D1-D9), including invariant 6's transport split. Descriptors only: these never skip.

const telemetryProtoPath = "observability/messaging/v1/telemetry.proto"

var (
	// telemetryRootIDs maps each published root (D2) to its field-2 dedupe id; "" marks a
	// Core NATS root, which must carry no id, sequence or generation (D9).
	telemetryRootIDs = map[protoreflect.Name]protoreflect.Name{
		"LogBatch": "batch_id", "DockerEvent": "event_id", "StreamStatus": "status_id",
		"ContainerStats": "", "AgentHeartbeat": "",
	}
	telemetryElements   = []protoreflect.Name{"LogEntry", "StreamWarning"}
	coreNATSForbiddenFs = []protoreflect.Name{
		"batch_id", "event_id", "status_id", "sequence", "first_sequence", "last_sequence", "stream_generation",
	}
)

func telemetryFile(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	fd, err := protoregistry.GlobalFiles.FindFileByPath(telemetryProtoPath)
	if err != nil {
		t.Fatalf("finding %s in the registry: %v", telemetryProtoPath, err)
	}
	return fd
}

// transportSplitViolations reports, sorted, every breach of D9 in fd: a JetStream root whose
// field 2 is not its string id, a Core NATS root carrying a durability field, and any field
// (nested and map-entry messages included) whose type is a root.
func transportSplitViolations(fd protoreflect.FileDescriptor) []string {
	isRoot := func(m protoreflect.MessageDescriptor) bool {
		_, ok := telemetryRootIDs[m.Name()]
		return ok && m.FullName() == fd.Package().Append(m.Name())
	}
	var out []string
	var walk func(protoreflect.MessageDescriptors)
	walk = func(msgs protoreflect.MessageDescriptors) {
		for i := range msgs.Len() {
			md := msgs.Get(i)
			if isRoot(md) {
				if id := telemetryRootIDs[md.Name()]; id != "" {
					if f := md.Fields().ByNumber(2); f == nil || f.Name() != id || f.Kind() != protoreflect.StringKind || f.IsList() {
						out = append(out, fmt.Sprintf("%s: field 2 must be string %s", md.Name(), id))
					}
				} else {
					for _, name := range coreNATSForbiddenFs {
						if md.Fields().ByName(name) != nil {
							out = append(out, fmt.Sprintf("%s: carries %s", md.Name(), name))
						}
					}
				}
			}
			for j := range md.Fields().Len() {
				if f := md.Fields().Get(j); f.Message() != nil && isRoot(f.Message()) {
					out = append(out, fmt.Sprintf("%s.%s: embeds root %s", md.Name(), f.Name(), f.Message().Name()))
				}
			}
			walk(md.Messages())
		}
	}
	walk(fd.Messages())
	slices.Sort(out)
	return out
}

// fieldShape renders the wire-relevant facts of a field so one string compare pins them.
func fieldShape(f protoreflect.FieldDescriptor) string {
	s := fmt.Sprintf("%d %s %s", f.Number(), f.Name(), f.Kind())
	if f.IsList() {
		s += " repeated"
	}
	if f.Enum() != nil {
		s += " " + string(f.Enum().FullName())
	}
	if f.Message() != nil {
		s += " " + string(f.Message().FullName())
	}
	if f.HasPresence() {
		s += " presence"
	}
	if o := f.ContainingOneof(); o != nil && !o.IsSynthetic() {
		s += " oneof " + string(o.Name())
	}
	return s
}

func fieldShapes(fd protoreflect.FileDescriptor, msg protoreflect.Name, fields ...protoreflect.Name) []string {
	md := fd.Messages().ByName(msg)
	if md == nil {
		return []string{string(msg) + " missing"}
	}
	var out []string
	for _, name := range fields {
		if f := md.Fields().ByName(name); f != nil {
			out = append(out, fieldShape(f))
		} else {
			out = append(out, fmt.Sprintf("%s.%s missing", msg, name))
		}
	}
	return out
}

// T1 — the Done-when's "every top-level telemetry message carries schema_version", read under
// D2: every message is classified as a root or an element, and only roots lead with it.
func TestTelemetryRootsAreVersioned(t *testing.T) {
	fd := telemetryFile(t)

	t.Run("every_message_is_classified", func(t *testing.T) {
		var got, want []string
		for i := range fd.Messages().Len() {
			got = append(got, string(fd.Messages().Get(i).Name()))
		}
		for name := range telemetryRootIDs {
			want = append(want, string(name))
		}
		for _, name := range telemetryElements {
			want = append(want, string(name))
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("telemetry.proto messages = %q, want roots and elements %q; classify a new message in this test", got, want)
		}
	})

	t.Run("roots_lead_with_schema_version", func(t *testing.T) {
		for name := range telemetryRootIDs {
			if got := fieldShapes(fd, name, "schema_version"); !slices.Equal(got, []string{"1 schema_version uint32"}) {
				t.Errorf("root %s: schema_version = %q, want field 1 uint32", name, got)
			}
		}
		for _, name := range telemetryElements {
			if md := fd.Messages().ByName(name); md != nil && md.Fields().ByName("schema_version") != nil {
				t.Errorf("element %s carries schema_version; it is versioned by its root (D2)", name)
			}
		}
	})
}

// T2 — the field contracts the Done-when and downstream tasks depend on: bytes data (AC1),
// explicit-presence rates beside uint64 totals (D6, M3-A12), and the state|warning union (D3).
func TestTelemetryFieldContracts(t *testing.T) {
	fd := telemetryFile(t)
	const pkg = "observability.messaging.v1."
	cases := []struct {
		name string
		got  func() []string
		want []string
	}{
		{"log_entry_data_is_bytes", func() []string { return fieldShapes(fd, "LogEntry", "data") },
			[]string{"5 data bytes"}},
		{"stats_rates_have_presence", func() []string {
			return fieldShapes(fd, "ContainerStats", "cpu_percent", "network_rx_bytes_total", "network_tx_bytes_total",
				"network_rx_bytes_per_second", "network_tx_bytes_per_second")
		}, []string{
			"5 cpu_percent double presence",
			"8 network_rx_bytes_total uint64",
			"9 network_tx_bytes_total uint64",
			"10 network_rx_bytes_per_second double presence",
			"11 network_tx_bytes_per_second double presence",
		}},
		{"stream_status_kind_is_state_or_warning", func() []string {
			md := fd.Messages().ByName("StreamStatus")
			if md == nil || md.Oneofs().ByName("kind") == nil {
				return []string{"StreamStatus.kind missing"}
			}
			var got []string
			for i, o := 0, md.Oneofs().ByName("kind"); i < o.Fields().Len(); i++ {
				got = append(got, fieldShape(o.Fields().Get(i)))
			}
			return append(got, fieldShapes(fd, "StreamWarning", "dropped_entries")...)
		}, []string{
			"8 state enum " + pkg + "StreamState presence oneof kind",
			"9 warning message " + pkg + "StreamWarning presence oneof kind",
			"2 dropped_entries uint64",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.got(); !slices.Equal(got, tc.want) {
				t.Errorf("shapes = %q\nwant     %q", got, tc.want)
			}
		})
	}
}

// T3 — invariant 6 in the shapes (D9). The planted row is this guard's one negative control.
func TestTelemetryTransportSplit(t *testing.T) {
	cases := []struct {
		name string
		file func(*testing.T) protoreflect.FileDescriptor
		want []string
	}{
		{"repository_file_has_none", telemetryFile, nil},
		{"planted_file_reports_each_rule", plantedTransportSplitFile, []string{
			"ContainerStats.batch: embeds root LogBatch",
			"ContainerStats: carries batch_id",
			"LogBatch: field 2 must be string batch_id",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := transportSplitViolations(tc.file(t)); !slices.Equal(got, tc.want) {
				t.Errorf("violations = %q, want %q", got, tc.want)
			}
		})
	}
}

// plantedTransportSplitFile breaks each D9 rule once, beside a DockerEvent that obeys it.
func plantedTransportSplitFile(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	field := func(name string, num int32, typ descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
		f := &descriptorpb.FieldDescriptorProto{
			Name: proto.String(name), Number: proto.Int32(num), Type: typ.Enum(),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		}
		if typeName != "" {
			f.TypeName = proto.String(typeName)
		}
		return f
	}
	const str, msg = descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("planted.proto"), Package: proto.String("planted"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("LogBatch"), Field: []*descriptorpb.FieldDescriptorProto{field("host_id", 2, str, "")}},
			{Name: proto.String("DockerEvent"), Field: []*descriptorpb.FieldDescriptorProto{field("event_id", 2, str, "")}},
			{Name: proto.String("ContainerStats"), Field: []*descriptorpb.FieldDescriptorProto{
				field("batch_id", 2, str, ""),
				field("batch", 3, msg, ".planted.LogBatch"),
			}},
		},
	}, nil)
	if err != nil {
		t.Fatalf("building the planted fixture: %v", err)
	}
	return fd
}

// T4 — the closed vocabularies (D1, D4, D7). buf breaking does not flag an added value (§7 Y6),
// yet one silently widens what B07 emits (D12), so an addition must edit this list.
func TestTelemetryEnumValues(t *testing.T) {
	cases := []struct {
		ed   protoreflect.EnumDescriptor
		want []string
	}{
		{messagingv1.LogEntry_Stream(0).Descriptor(), []string{"0 STREAM_UNSPECIFIED", "1 STREAM_STDOUT", "2 STREAM_STDERR"}},
		{messagingv1.StreamState(0).Descriptor(), []string{
			"0 STREAM_STATE_UNSPECIFIED", "1 STREAM_STATE_CONNECTED", "2 STREAM_STATE_ENDED",
			"3 STREAM_STATE_CONTAINER_STOPPED", "4 STREAM_STATE_GENERATION_CHANGED",
		}},
		{messagingv1.StreamWarningReason(0).Descriptor(), []string{
			"0 STREAM_WARNING_REASON_UNSPECIFIED", "1 STREAM_WARNING_REASON_MESSAGES_DROPPED",
		}},
		{messagingv1.DockerConnectivity(0).Descriptor(), []string{
			"0 DOCKER_CONNECTIVITY_UNSPECIFIED", "1 DOCKER_CONNECTIVITY_CONNECTED", "2 DOCKER_CONNECTIVITY_UNAVAILABLE",
		}},
	}
	for _, tc := range cases {
		t.Run(strings.TrimPrefix(string(tc.ed.FullName()), "observability.messaging.v1."), func(t *testing.T) {
			var got []string
			for i := range tc.ed.Values().Len() {
				v := tc.ed.Values().Get(i)
				got = append(got, fmt.Sprintf("%d %s", v.Number(), v.Name()))
			}
			if tc.ed.ParentFile().Path() != telemetryProtoPath || !slices.Equal(got, tc.want) {
				t.Errorf("%s (in %s) values = %q, want %q", tc.ed.FullName(), tc.ed.ParentFile().Path(), got, tc.want)
			}
		})
	}
}
