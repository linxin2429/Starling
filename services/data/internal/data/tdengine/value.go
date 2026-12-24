package tdengine

import (
	"fmt"
	"math"
	"strconv"

	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// ColumnValue 还原驱动返回的标量。FLOAT 先转为单精度最短十进制，再转换为北向的 double。
func ColumnValue(typ tsl.Type, raw any) (any, error) {
	if raw == nil {
		return nil, nil
	}
	switch typ {
	case tsl.TypeLong, tsl.TypeInt, tsl.TypeEnum, tsl.TypeDate:
		switch v := raw.(type) {
		case int:
			return int64(v), nil
		case int32:
			return int64(v), nil
		case int64:
			return v, nil
		}
	case tsl.TypeFloat, tsl.TypeDouble:
		return floating(typ, raw)
	case tsl.TypeStruct, tsl.TypeArray:
		return nil, schema.ErrInvalidSchema
	case tsl.TypeBool:
		if v, ok := raw.(bool); ok {
			return v, nil
		}
	case tsl.TypeText:
		switch v := raw.(type) {
		case []byte:
			return string(v), nil
		case string:
			return v, nil
		}
	}
	return nil, fmt.Errorf("%w: 列类型 %s 和驱动返回值 %T 不一致", schema.ErrInvalidSchema, typ, raw)
}

func floating(typ tsl.Type, raw any) (float64, error) {
	var n float64
	switch v := raw.(type) {
	case float32:
		n = float64(v)
	case float64:
		n = v
	default:
		return 0, schema.ErrInvalidSchema
	}
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return 0, schema.ErrInvalidSchema
	}
	if typ == tsl.TypeFloat {
		if math.Abs(n) > math.MaxFloat32 {
			return 0, schema.ErrInvalidSchema
		}
		value, err := strconv.ParseFloat(strconv.FormatFloat(n, 'g', -1, 32), 64)
		if err != nil {
			return 0, fmt.Errorf("还原单精度属性: %w", err)
		}
		return value, nil
	}
	return n, nil
}
