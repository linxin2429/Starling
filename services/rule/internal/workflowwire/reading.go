package workflowwire

import (
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Fields 只提升经过校验的标量、结构字段和固定下标。不能解读的结构保留 UNKNOWN，禁止自动转为零。
func Fields(dst map[string]ruleengine.Reading, key string, base ruleengine.Reading, value *eventv1.PropertyValue) bool {
	ok := VisitFields(key, base, value, func(path string, r ruleengine.Reading) {
		dst[path] = r
	})
	return ok && len(dst) <= wf.MaxInputFields
}

// VisitFields 在转换时逐个返回完整路径和采样值，重复采样不需要为每个点分配临时字段表。
func VisitFields(
	key string, base ruleengine.Reading, value *eventv1.PropertyValue, visit func(string, ruleengine.Reading),
) bool {
	switch v := value.GetValue().(type) {
	case *eventv1.PropertyValue_IntValue:
		base.Value = ruleengine.Value{Type: ruleengine.Int, Int: v.IntValue}
	case *eventv1.PropertyValue_DoubleValue:
		base.Value = ruleengine.Value{Type: ruleengine.Double, Double: v.DoubleValue}
	case *eventv1.PropertyValue_BoolValue:
		base.Value = ruleengine.Value{Type: ruleengine.Bool, Bool: v.BoolValue}
	case *eventv1.PropertyValue_StringValue:
		base.Value = ruleengine.Value{Type: ruleengine.Text, Text: v.StringValue}
	case *eventv1.PropertyValue_JsonValue:
		fields, err := wf.ParseFields(key, []byte(v.JsonValue))
		if err != nil || len(fields) >= wf.MaxInputFields {
			return false
		}
		for sub := range fields {
			r := fields[sub]
			item := base
			item.Value = r.Value
			visit(sub, item)
		}
		base.Reason = "STRUCTURED_VALUE"
	default:
		base.Reason = "INVALID_PROPERTY"
	}
	if base.Reason == "" && !base.Value.Valid() {
		base.Reason = "INVALID_VALUE"
	}
	visit(key, base)
	return true
}
