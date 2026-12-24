// Package queryvalue 将 Valkey 与时序库的共享最新值格式映射为查询领域值。
package queryvalue

import (
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// Samples 区分文本和结构化 JSON，不接收缺失类型的值。
func Samples(values map[string]latest.Value) (query.Samples, error) {
	out := make(query.Samples, len(values))
	for id, v := range values {
		s := query.Sample{TS: v.SampleTime.UnixMilli()}
		switch x := v.Value.GetValue().(type) {
		case *eventv1.PropertyValue_IntValue:
			s.Value = x.IntValue
		case *eventv1.PropertyValue_DoubleValue:
			s.Value = x.DoubleValue
		case *eventv1.PropertyValue_BoolValue:
			s.Value = x.BoolValue
		case *eventv1.PropertyValue_StringValue:
			s.Value = x.StringValue
		case *eventv1.PropertyValue_JsonValue:
			s.Value = query.JSON(x.JsonValue)
		default:
			return nil, biz.ErrUnavailable
		}
		out[id] = s
	}
	return out, nil
}
