package tsl

// byteSource 把模糊输入当作随机源；输入耗尽后恒为 0。
type byteSource struct {
	data []byte
	pos  int
}

func (s *byteSource) next() byte {
	if s.pos >= len(s.data) {
		return 0
	}
	b := s.data[s.pos]
	s.pos++
	return b
}

func (s *byteSource) intn(n int) int { return int(s.next()) % n }

func pick[T any](s *byteSource, list []T) T { return list[s.intn(len(list))] }

// 标识符词表含大小写变体、保留名与长标识符，使作用域冲突、种类与类型变化、列名超长都容易出现。
var genIdents = []string{
	"a", "A", "b", "pump", "Pump", "speed", "x_y", "value", "Time", "c1", "pos",
	"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz0123456789ab",
}

var genTextLengths = []int{1, 5, 64, 1024, 1025, 2000, 2730, 10240}

// genModel 从模糊输入构造模型（不保证合法，调用方用 Validate 过滤）。
func genModel(data []byte) *Model {
	s := &byteSource{data: data}
	m := &Model{
		Properties: genProperties(s),
		Events:     genEvents(s),
		Services:   genServices(s),
	}
	for range s.intn(3) {
		m.Modules = append(m.Modules, Module{
			Identifier: pick(s, genIdents), Name: "m",
			Properties: genProperties(s), Events: genEvents(s), Services: genServices(s),
		})
	}
	return m
}

// genList 依次生成 n 个元素，n 为 0 时返回 nil（与解析结果的规范化一致）。
func genList[T any](n int, gen func() T) []T {
	if n == 0 {
		return nil
	}
	out := make([]T, n)
	for i := range out {
		out[i] = gen()
	}
	return out
}

func genProperties(s *byteSource) []Property {
	return genList(s.intn(5), func() Property {
		return Property{
			Identifier: pick(s, genIdents), Name: "p",
			AccessMode: AccessMode(1 + s.intn(2)), DataType: genDataType(s, ctxAny),
		}
	})
}

func genEvents(s *byteSource) []Event {
	return genList(s.intn(3), func() Event {
		return Event{
			Identifier: pick(s, genIdents), Name: "e", Level: Level(1 + s.intn(3)), Outputs: genFields(s, ctxAny, 3),
		}
	})
}

func genServices(s *byteSource) []Service {
	return genList(s.intn(3), func() Service {
		return Service{
			Identifier: pick(s, genIdents), Name: "s", CallType: CallType(1 + s.intn(2)),
			Inputs: genFields(s, ctxAny, 3), Outputs: genFields(s, ctxAny, 3),
		}
	})
}

func genFields(s *byteSource, ctx dtContext, maxN int) []Field {
	return genList(s.intn(maxN+1), func() Field {
		return Field{Identifier: pick(s, genIdents), Name: "f", DataType: genDataType(s, ctx)}
	})
}

func genDataType(s *byteSource, ctx dtContext) DataType {
	t := Type(1 + s.intn(10))
	if ctx == ctxField && !t.scalar() {
		t = TypeInt
	}
	if ctx == ctxItem && t == TypeArray {
		t = TypeBool
	}
	dt := DataType{Type: t}
	switch t {
	case TypeInt, TypeLong:
		if s.intn(2) == 1 {
			lo := int64(s.intn(10)) - 5
			dt.Int = &IntSpecs{Min: ptr(lo), Max: ptr(lo + int64(s.intn(20)))}
		}
	case TypeFloat, TypeDouble:
		if s.intn(2) == 1 {
			dt.Float = &FloatSpecs{Max: ptr(float64(s.intn(100)) / 4)}
		}
	case TypeEnum:
		dt.Enum = &EnumSpecs{Items: []EnumItem{{Value: int32(s.intn(3)), Label: "x"}, {Value: 9, Label: "y"}}}
	case TypeText:
		dt.Text = &TextSpecs{MaxLength: pick(s, genTextLengths)}
	case TypeStruct:
		dt.Struct = &StructSpecs{Fields: genFields(s, ctxField, 3)}
	case TypeArray:
		dt.Array = &ArraySpecs{MaxSize: pick(s, []int{1, 2, 10, 512}), Item: genDataType(s, ctxItem)}
	default:
	}
	return dt
}
