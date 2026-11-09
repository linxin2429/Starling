package audit

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/structpb"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
)

const (
	// Mask 是机密字段在审计、日志与事件中的固定掩码（SENSITIVITY_SECRET）。
	Mask = "******"
	// MaxValueBytes 是 old_value / new_value 各自的大小上限（序列化后），超出时截断（ADR-0028）。
	MaxValueBytes = 32 << 10
)

// Redact 把消息转换为脱敏后的 Struct（字段名为 proto 原名 lower_snake_case）：SECRET 字段替换为 Mask，
// PII 字段部分掩码（MaskPII）；嵌套消息、repeated 与 map 的值递归处理。m 本身不被修改；m 为 nil 时返回 nil。
func Redact(m proto.Message) (*structpb.Struct, error) {
	if m == nil || !m.ProtoReflect().IsValid() {
		return nil, nil
	}
	clone := proto.Clone(m)
	redactMessage(clone.ProtoReflect())
	data, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(clone)
	if err != nil {
		return nil, fmt.Errorf("audit: 序列化 %s: %w", m.ProtoReflect().Descriptor().FullName(), err)
	}
	s := &structpb.Struct{}
	if err := protojson.Unmarshal(data, s); err != nil {
		return nil, fmt.Errorf("audit: %s 不能表示为 JSON 对象: %w", m.ProtoReflect().Descriptor().FullName(), err)
	}
	return s, nil
}

// sensitivityOf 返回字段声明的敏感级别。
func sensitivityOf(fd protoreflect.FieldDescriptor) commonv1.Sensitivity {
	opts := fd.Options()
	if opts == nil || !proto.HasExtension(opts, commonv1.E_Sensitivity) {
		return commonv1.Sensitivity_SENSITIVITY_UNSPECIFIED
	}
	level, _ := proto.GetExtension(opts, commonv1.E_Sensitivity).(commonv1.Sensitivity)
	return level
}

// redactMessage 原地脱敏（先收集已设置的字段再修改，避免在 Range 中修改消息）。
func redactMessage(m protoreflect.Message) {
	var fields []protoreflect.FieldDescriptor
	m.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		fields = append(fields, fd)
		return true
	})
	for _, fd := range fields {
		if level := sensitivityOf(fd); level != commonv1.Sensitivity_SENSITIVITY_UNSPECIFIED {
			maskField(m, fd, level)
			continue
		}
		switch {
		case fd.IsList() && fd.Message() != nil:
			list := m.Mutable(fd).List()
			for i := range list.Len() {
				redactMessage(list.Get(i).Message())
			}
		case fd.IsMap() && fd.MapValue().Message() != nil:
			m.Mutable(fd).Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
				redactMessage(v.Message())
				return true
			})
		case !fd.IsList() && !fd.IsMap() && fd.Message() != nil:
			redactMessage(m.Mutable(fd).Message())
		}
	}
}

// maskField 按敏感级别处理字段：字符串（含 repeated）替换为掩码；SECRET 的 bytes 替换为掩码字节；
// 无法按文本掩码的其他类型一律清除（宁缺勿漏）。
func maskField(m protoreflect.Message, fd protoreflect.FieldDescriptor, level commonv1.Sensitivity) {
	mask := func(s string) string {
		if level == commonv1.Sensitivity_SENSITIVITY_SECRET {
			return Mask
		}
		return MaskPII(s)
	}
	switch {
	case fd.IsList() && fd.Kind() == protoreflect.StringKind:
		list := m.Mutable(fd).List()
		for i := range list.Len() {
			list.Set(i, protoreflect.ValueOfString(mask(list.Get(i).String())))
		}
	case fd.IsList() || fd.IsMap():
		m.Clear(fd)
	case fd.Kind() == protoreflect.StringKind:
		m.Set(fd, protoreflect.ValueOfString(mask(m.Get(fd).String())))
	case fd.Kind() == protoreflect.BytesKind && level == commonv1.Sensitivity_SENSITIVITY_SECRET:
		m.Set(fd, protoreflect.ValueOfBytes([]byte(Mask)))
	default:
		m.Clear(fd)
	}
}

// MaskPII 对个人信息做部分掩码（保留首尾少量字符）：
//
//   - 邮箱保留本地部分的首字符与域名：alice@example.com → a***@example.com；
//   - 长度 ≥ 11 保留前 3 后 4：13812345678 → 138****5678；
//   - 长度 7～10 保留前 2 后 2；长度 3～6 保留首尾各 1 个字符；长度 ≤ 2 全部掩码。
func MaskPII(s string) string {
	if local, domain, ok := strings.Cut(s, "@"); ok && local != "" && domain != "" {
		r, _ := utf8.DecodeRuneInString(local)
		return string(r) + "***@" + domain
	}
	runes := []rune(s)
	n := len(runes)
	switch {
	case n <= 2:
		return strings.Repeat("*", n)
	case n < 7:
		return string(runes[0]) + strings.Repeat("*", n-2) + string(runes[n-1])
	case n < 11:
		return string(runes[:2]) + strings.Repeat("*", n-4) + string(runes[n-2:])
	default:
		return string(runes[:3]) + strings.Repeat("*", n-7) + string(runes[n-4:])
	}
}

// ChangedFields 按顶层字段比较前后两个同类型消息，返回发生变化的字段名（proto 原名，按字段号顺序）。
func ChangedFields(oldMsg, newMsg proto.Message) []string {
	if oldMsg == nil || newMsg == nil {
		return nil
	}
	o, n := oldMsg.ProtoReflect(), newMsg.ProtoReflect()
	if o.Descriptor().FullName() != n.Descriptor().FullName() {
		return nil
	}
	fields := o.Descriptor().Fields()
	var out []string
	for i := range fields.Len() {
		fd := fields.Get(i)
		if o.Has(fd) != n.Has(fd) || o.Has(fd) && !o.Get(fd).Equal(n.Get(fd)) {
			out = append(out, string(fd.Name()))
		}
	}
	return out
}

// fillValues 填充前后值、变化字段与截断标记。
func fillValues(rec *eventv1.AuditRecord, e Entry) error {
	changed := e.ChangedFields
	if changed == nil {
		changed = ChangedFields(e.Old, e.New)
	}
	rec.ChangedFields = slices.Clone(changed)
	oldValue, err := Redact(e.Old)
	if err != nil {
		return err
	}
	newValue, err := Redact(e.New)
	if err != nil {
		return err
	}
	var oldTruncated, newTruncated bool
	rec.OldValue, oldTruncated = limitValue(oldValue, changed)
	rec.NewValue, newTruncated = limitValue(newValue, changed)
	rec.Truncated = oldTruncated || newTruncated
	return nil
}

// limitValue 在值超过 MaxValueBytes 时只保留 changed 涉及的顶层字段；仍超限时整体置空。返回是否截断。
func limitValue(v *structpb.Struct, changed []string) (*structpb.Struct, bool) {
	if v == nil || proto.Size(v) <= MaxValueBytes {
		return v, false
	}
	kept := &structpb.Struct{Fields: map[string]*structpb.Value{}}
	for _, f := range changed {
		top, _, _ := strings.Cut(f, ".")
		if fv, ok := v.GetFields()[top]; ok {
			kept.Fields[top] = fv
		}
	}
	if len(kept.GetFields()) == 0 || proto.Size(kept) > MaxValueBytes {
		return nil, true
	}
	return kept, true
}
