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

// 校验器内存占用的估计：按 64 位平台上的结构大小计算，含哈希表的空闲槽位。
const (
	elementBytes  = 160 // 哈希表中的一个属性、事件或服务
	fieldBytes    = 96  // Field
	enumItemBytes = 24  // EnumItem
	rangeBytes    = 64  // IntSpecs、FloatSpecs 与它们指向的约束
	smallBytes    = 32  // 其余 specs
)

func specsBytes(dt *DataType) int64 {
	switch {
	case dt.Int != nil:
		return rangeBytes + int64(len(dt.Int.Unit))
	case dt.Float != nil:
		return rangeBytes + int64(len(dt.Float.Unit))
	case dt.Bool != nil:
		return smallBytes + int64(len(dt.Bool.FalseLabel)+len(dt.Bool.TrueLabel))
	case dt.Enum != nil:
		total := int64(smallBytes)
		for i := range dt.Enum.Items {
			total += int64(enumItemBytes + len(dt.Enum.Items[i].Label))
		}
		return total
	case dt.Text != nil:
		return smallBytes
	case dt.Struct != nil:
		return smallBytes + fieldsBytes(dt.Struct.Fields)
	case dt.Array != nil:
		return fieldBytes + specsBytes(&dt.Array.Item)
	default:
		return 0
	}
}

func fieldsBytes(fields []Field) int64 {
	var total int64
	for i := range fields {
		f := &fields[i]
		total += int64(fieldBytes+len(f.Identifier)+len(f.Name)) + specsBytes(&f.DataType)
	}
	return total
}
