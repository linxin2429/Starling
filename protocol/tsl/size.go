package tsl

// 标量取值规范化后 JSON 编码的最坏长度（product 设计第 5.3 节）。
const (
	worstInt    = 11 // -2147483648
	worstLong   = 22 // "-9223372036854775808"（超出 ±(2^53−1) 时为带引号的十进制字符串）
	worstFloat  = 24 // -1.7976931348623157e+308
	worstBool   = 5  // false
	jsonEscape  = 6  // JSON 转义最坏每字节 6 字节（<）
	jsonQuotes  = 2
	jsonKeyCost = 3 // 字段名两侧的引号与冒号
)

// worstValueBytes 返回满足类型约束的取值规范化后 JSON 编码的最坏长度；specs 缺失时按 0 计（结构校验另行报告）。
func worstValueBytes(dt *DataType) int64 {
	switch dt.Type {
	case TypeInt, TypeEnum:
		return worstInt
	case TypeLong, TypeDate:
		return worstLong
	case TypeFloat, TypeDouble:
		return worstFloat
	case TypeBool:
		return worstBool
	case TypeText:
		if dt.Text == nil {
			return jsonQuotes
		}
		return jsonQuotes + jsonEscape*int64(dt.Text.MaxLength)
	case TypeStruct:
		if dt.Struct == nil {
			return 2
		}
		return worstObjectBytes(dt.Struct.Fields)
	case TypeArray:
		if dt.Array == nil || dt.Array.MaxSize <= 0 {
			return 2
		}
		n := int64(dt.Array.MaxSize)
		return 2 + n*worstValueBytes(&dt.Array.Item) + (n - 1)
	default:
		return 0
	}
}

// worstObjectBytes 返回 struct 取值或参数对象的最坏长度：2 + Σ(字段名长度 + 3 + 字段最坏长度) + (字段数 − 1)。
func worstObjectBytes(fields []Field) int64 {
	if len(fields) == 0 {
		return 2
	}
	total := int64(2 + len(fields) - 1)
	for i := range fields {
		total += int64(len(fields[i].Identifier)+jsonKeyCost) + worstValueBytes(&fields[i].DataType)
	}
	return total
}
