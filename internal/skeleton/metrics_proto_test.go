package skeleton

import (
	"fmt"
	"math"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// metricsStateMaxBytes is the largest legal MetricsState document the bucket is sized for
// (KV_OBS_METRICS_STATE.json _comment, .env.example; spec L2-M1-P01 D6), under max_payload 1MB.
const metricsStateMaxBytes = 512 << 10

// TestMetricsStateDocumentFitsItsBound guards the OBS_METRICS_STATE sizing (spec L2-M1-P01 T10):
// 4096 records (L2_SCOPE.md §3.2.3) with every field present at its widest encoding. Fields are
// filled by reflection, so a later additive field is counted without editing this test.
func TestMetricsStateDocumentFitsItsBound(t *testing.T) {
	st := &messagingv1.MetricsState{}
	n := 0
	fillWidest(st.ProtoReflect(), &n, 4096)
	if got := len(st.GetContainers()); got != 4096 {
		t.Fatalf("filled %d container records, want 4096", got)
	}
	size := proto.Size(st)
	t.Logf("largest legal MetricsState: %d bytes (bound %d)", size, metricsStateMaxBytes)
	if size > metricsStateMaxBytes {
		t.Fatalf("largest legal MetricsState encodes to %d bytes, over the %d-byte bound the bucket is sized for", size, metricsStateMaxBytes)
	}
}

// fillWidest sets every field of m to the value with the longest encoding: strings are distinct
// 64-character ids (the id bound), integers their maxima, and a repeated message field gets rows
// elements (nested repeated fields one). n numbers the strings so container ids stay distinct.
func fillWidest(m protoreflect.Message, n *int, rows int) {
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		switch {
		case fd.IsList() && fd.Kind() == protoreflect.MessageKind:
			list := m.Mutable(fd).List()
			for range rows {
				el := list.NewElement()
				fillWidest(el.Message(), n, 1)
				list.Append(el)
			}
		case fd.IsList() || fd.IsMap():
			panic(fmt.Sprintf("fillWidest: no widest value for %s; extend it", fd.FullName()))
		case fd.Kind() == protoreflect.MessageKind:
			fillWidest(m.Mutable(fd).Message(), n, 1)
		default:
			m.Set(fd, widestScalar(fd, n))
		}
	}
}

func widestScalar(fd protoreflect.FieldDescriptor, n *int) protoreflect.Value {
	switch fd.Kind() {
	case protoreflect.StringKind:
		*n++
		return protoreflect.ValueOfString(fmt.Sprintf("%064x", *n))
	case protoreflect.Int64Kind:
		return protoreflect.ValueOfInt64(math.MaxInt64)
	case protoreflect.Uint64Kind:
		return protoreflect.ValueOfUint64(math.MaxUint64)
	case protoreflect.Uint32Kind:
		return protoreflect.ValueOfUint32(math.MaxUint32)
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(math.MaxFloat64)
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	default:
		panic(fmt.Sprintf("fillWidest: no widest value for %s (%s); extend it", fd.FullName(), fd.Kind()))
	}
}
