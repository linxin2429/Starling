// Package engine 是规则执行内核与北向协议间的纯转换边界。身份和投影授权由调用方另行核对。
package engine

import (
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

// decoder 只保留是否出错，避免把携带原始参数的校验错误传给业务日志。
type decoder struct{ err error }

func (d *decoder) invalid() { d.err = re.ErrInvalid }

func valid(m proto.Message) bool {
	return checked(m.ProtoReflect()) && protovalidate.Validate(m) == nil
}

// 拒绝客户端自行夹带的未知字段。任何嵌套时间值均在转换为 Go 表示前检查范围。
func checked(m protoreflect.Message) bool {
	if !m.IsValid() || len(m.GetUnknown()) != 0 {
		return false
	}
	switch value := m.Interface().(type) {
	case *durationpb.Duration:
		return value.IsValid() && value.Nanos%1_000_000 == 0 && value.Seconds >= 0 &&
			value.Nanos >= 0 && value.Seconds <= 31*86400
	case *timestamppb.Timestamp:
		return value.IsValid()
	}
	ok := true
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if f.Message() == nil {
			return true
		}
		if !f.IsList() {
			ok = checked(v.Message())
			return ok
		}
		values := v.List()
		for i := 0; i < values.Len(); i++ {
			if !checked(values.Get(i).Message()) {
				ok = false
				break
			}
		}
		return ok
	})
	return ok
}

func (d *decoder) id(collection, name string) string {
	raw, ok := strings.CutPrefix(name, collection+"/")
	id, err := uuid.Parse(raw)
	if !ok || err != nil || id == uuid.Nil || raw != id.String() {
		d.invalid()
		return ""
	}
	return raw
}

func duration(v *durationpb.Duration) *time.Duration {
	if v == nil {
		return nil
	}
	return new(v.AsDuration())
}

func instant(v *timestamppb.Timestamp) time.Time {
	if v == nil {
		return time.Time{}
	}
	return v.AsTime()
}

func scalar(t rulev1.RuleValue_Type) re.Type { return re.Type(strings.TrimPrefix(t.String(), "TYPE_")) }

func (d *decoder) value(v *rulev1.RuleValue) re.Value {
	var out re.Value
	switch x := v.GetValue().(type) {
	case *rulev1.RuleValue_IntValue:
		out = re.Value{Type: re.Int, Int: x.IntValue}
	case *rulev1.RuleValue_DoubleValue:
		out = re.Value{Type: re.Double, Double: x.DoubleValue}
	case *rulev1.RuleValue_BoolValue:
		out = re.Value{Type: re.Bool, Bool: x.BoolValue}
	case *rulev1.RuleValue_TextValue:
		out = re.Value{Type: re.Text, Text: x.TextValue}
	case *rulev1.RuleValue_EnumValue:
		out = re.Value{Type: re.Enum, Int: x.EnumValue}
	case *rulev1.RuleValue_DateTime:
		if x.DateTime.GetNanos()%1_000_000 != 0 {
			d.invalid()
		}
		out = re.Value{Type: re.Date, Int: x.DateTime.AsTime().UnixMilli()}
	case *rulev1.RuleValue_DurationValue:
		out = re.Value{Type: re.Duration, Int: x.DurationValue.AsDuration().Milliseconds()}
	case *rulev1.RuleValue_ResourceValue:
		out = re.Value{Type: re.Resource, Text: x.ResourceValue}
	default:
		d.invalid()
	}
	if !out.Valid() {
		d.invalid()
	}
	return out
}

func (d *decoder) optional(v *rulev1.RuleValue) *re.Value {
	if v == nil {
		return nil
	}
	return new(d.value(v))
}

// Parameters 从稀疏覆盖中提取显式值，重复键、错误类型或未精确表达的毫秒值均被拒绝。
func Parameters(values []*rulev1.RuleParameterValue) (map[string]re.Value, error) {
	if len(values) > 32 {
		return nil, re.ErrBudget
	}
	var d decoder
	out := make(map[string]re.Value, len(values))
	for _, v := range values {
		if !valid(v) {
			return nil, re.ErrInvalid
		}
		if _, ok := out[v.Key]; ok {
			return nil, re.ErrInvalid
		}
		out[v.Key] = d.value(v.Value)
	}
	if d.err != nil {
		return nil, d.err
	}
	return out, nil
}

func (d *decoder) parameters(values []*rulev1.RuleParameterValue) map[string]re.Value {
	out, err := Parameters(values)
	if err != nil {
		d.err = err
	}
	return out
}
