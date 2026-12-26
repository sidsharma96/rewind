package record

import (
	"slices"
	"strings"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// NormalizeOwned checks the complete packet before ordering keyed attributes in
// place. The caller must exclusively own every descendant and backing array;
// clone a retained caller's graph explicitly first. Sequences and original
// message presence stay unchanged. Refusal leaves the complete input unchanged.
func (c MetadataCodec) NormalizeOwned(in *tracepb.TracesData) error {
	if err := c.Check(in); err != nil {
		return err
	}
	// An owned graph may contain overlapping slices. Claim each slot for
	// one field and detach later overlapping views before sorting any list.
	// Check bounds the number of fields and slots visited, including aliases.
	fields := make(map[*[]*commonpb.KeyValue]struct{})
	collectOTLPAttributeFields(in.ProtoReflect(), fields)
	claimed := make(map[**commonpb.KeyValue]struct{})
	for field := range fields {
		for i := range *field {
			slot := &(*field)[i]
			if _, overlaps := claimed[slot]; overlaps {
				*field = slices.Clone(*field)
				break
			}
			claimed[slot] = struct{}{}
		}
	}
	for field := range fields {
		if !slices.IsSortedFunc(*field, compareAttributeKeys) {
			slices.SortFunc(*field, compareAttributeKeys)
		}
	}
	return nil
}

func compareAttributeKeys(a, b *commonpb.KeyValue) int {
	return strings.Compare(a.GetKey(), b.GetKey())
}

// The preceding read-only validation bounds this second walk, including shared
// submessages, and refuses cycles. Only the pinned schema's keyed lists sort;
// array values and all other repeated fields retain their sequence order.
func collectOTLPAttributeFields(m protoreflect.Message, fields map[*[]*commonpb.KeyValue]struct{}) {
	if field := otlpAttributeField(m); field != nil && len(*field) != 0 {
		fields[field] = struct{}{}
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Kind() != protoreflect.MessageKind {
			return true
		}
		if fd.IsList() {
			list := v.List()
			for i := 0; i < list.Len(); i++ {
				collectOTLPAttributeFields(list.Get(i).Message(), fields)
			}
		} else {
			collectOTLPAttributeFields(v.Message(), fields)
		}
		return true
	})
}

func otlpAttributeList(m protoreflect.Message) []*commonpb.KeyValue {
	if attrs := otlpAttributeField(m); attrs != nil {
		return *attrs
	}
	return nil
}

// Keep the validator and ordering walk on the same pinned keyed containers.
func otlpAttributeField(m protoreflect.Message) *[]*commonpb.KeyValue {
	switch v := m.Interface().(type) {
	case *resourcepb.Resource:
		return &v.Attributes
	case *commonpb.InstrumentationScope:
		return &v.Attributes
	case *tracepb.Span:
		return &v.Attributes
	case *tracepb.Span_Event:
		return &v.Attributes
	case *tracepb.Span_Link:
		return &v.Attributes
	case *commonpb.KeyValueList:
		return &v.Values
	}
	return nil
}

func validateUniqueAttributeKeys(attrs []*commonpb.KeyValue) error {
	if len(attrs) < 2 {
		return nil
	}
	// The caller has already bounded this message's known fields. Store only
	// key references, never attribute values or copies of their contents.
	seen := make(map[string]struct{}, len(attrs))
	for _, attr := range attrs {
		key := attr.GetKey()
		if _, ok := seen[key]; ok {
			return ErrDuplicateAttribute
		}
		seen[key] = struct{}{}
	}
	return nil
}
