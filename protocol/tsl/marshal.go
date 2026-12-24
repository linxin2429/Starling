package tsl

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
)

// maxSafeInteger 是 JSON 数值可以精确表示的最大整数 2^53−1；long 的约束超出 ±maxSafeInteger 时输出十进制字符串。
const maxSafeInteger = 1<<53 - 1

// Marshal 返回规范化的 TSL JSON：固定字段顺序，保留要素的定义顺序，省略空值，没有空白。
// 输出前执行 Validate，并要求输出不超过 MaxDocumentBytes，因此输出总能被 Parse 接受，且是 Parse + Marshal 的不动点。
// 已有字段的输出由 golden 测试冻结（product 设计第 5.5 节）。
func (m *Model) Marshal() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	w := &jsonWriter{}
	w.beginObject()
	w.key("schema")
	w.string(SchemaV1)
	w.properties(m.Properties)
	w.events(m.Events)
	w.services(m.Services)
	if len(m.Modules) > 0 {
		w.key("modules")
		w.beginArray()
		for i := range m.Modules {
			mod := &m.Modules[i]
			w.beginObject()
			w.header(mod.Identifier, mod.Name, mod.Description)
			w.properties(mod.Properties)
			w.events(mod.Events)
			w.services(mod.Services)
			w.endObject()
		}
		w.endArray()
	}
	w.endObject()
	if len(w.buf) > MaxDocumentBytes {
		return nil, &ValidationError{Issues: []Issue{{
			Severity: SeverityError, Rule: RuleLimitExceeded,
			Message: fmt.Sprintf("规范文档 %d 字节，超过上限 %d", len(w.buf), MaxDocumentBytes),
		}}}
	}
	return w.buf, nil
}

// Digest 返回规范文档的 SHA-256（小写十六进制），即 content_sha256。
func Digest(canonical []byte) string {
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}

// jsonWriter 输出紧凑 JSON；comma 表示下一个值或键之前需要逗号。
type jsonWriter struct {
	buf   []byte
	comma bool
}

func (w *jsonWriter) sep() {
	if w.comma {
		w.buf = append(w.buf, ',')
	}
}

func (w *jsonWriter) beginObject() { w.sep(); w.buf = append(w.buf, '{'); w.comma = false }
func (w *jsonWriter) endObject()   { w.buf = append(w.buf, '}'); w.comma = true }
func (w *jsonWriter) beginArray()  { w.sep(); w.buf = append(w.buf, '['); w.comma = false }
func (w *jsonWriter) endArray()    { w.buf = append(w.buf, ']'); w.comma = true }

func (w *jsonWriter) key(k string) {
	w.sep()
	w.buf = appendJSONString(w.buf, k)
	w.buf = append(w.buf, ':')
	w.comma = false
}

func (w *jsonWriter) string(s string) {
	w.sep()
	w.buf = appendJSONString(w.buf, s)
	w.comma = true
}

func (w *jsonWriter) int(v int64) {
	w.sep()
	w.buf = strconv.AppendInt(w.buf, v, 10)
	w.comma = true
}

// float 与 encoding/json 的浮点格式相同。
func (w *jsonWriter) float(f float64) {
	w.sep()
	w.buf = appendFloat(w.buf, f, 1e-6)
	w.comma = true
}

// appendFloat 输出能还原 f 的最少位数：0 与绝对值在 [minFixed, 1e21) 内的数用十进制，其余用指数形式。
func appendFloat(b []byte, f, minFixed float64) []byte {
	abs := math.Abs(f)
	format := byte('f')
	if abs != 0 && (abs < minFixed || abs >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if format == 'e' {
		// 把 e-09 规范为 e-9（指数形式至少有「数字 e - 两位指数」，不会越过本值的起点）
		n := len(b)
		if b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b
}

// optString 输出非空字符串字段。
func (w *jsonWriter) optString(k, v string) {
	if v != "" {
		w.key(k)
		w.string(v)
	}
}

func (w *jsonWriter) header(id, name, desc string) {
	w.optString("identifier", id)
	w.optString("name", name)
	w.optString("description", desc)
}

func (w *jsonWriter) properties(props []Property) {
	if len(props) == 0 {
		return
	}
	w.key("properties")
	w.beginArray()
	for i := range props {
		p := &props[i]
		w.beginObject()
		w.header(p.Identifier, p.Name, p.Description)
		w.optString("accessMode", p.AccessMode.String())
		w.key("dataType")
		w.dataType(&p.DataType)
		w.endObject()
	}
	w.endArray()
}

func (w *jsonWriter) events(events []Event) {
	if len(events) == 0 {
		return
	}
	w.key("events")
	w.beginArray()
	for i := range events {
		e := &events[i]
		w.beginObject()
		w.header(e.Identifier, e.Name, e.Description)
		w.optString("level", e.Level.String())
		w.fields("outputs", e.Outputs)
		w.endObject()
	}
	w.endArray()
}

func (w *jsonWriter) services(services []Service) {
	if len(services) == 0 {
		return
	}
	w.key("services")
	w.beginArray()
	for i := range services {
		s := &services[i]
		w.beginObject()
		w.header(s.Identifier, s.Name, s.Description)
		w.optString("callType", s.CallType.String())
		w.fields("inputs", s.Inputs)
		w.fields("outputs", s.Outputs)
		w.endObject()
	}
	w.endArray()
}

func (w *jsonWriter) fields(k string, fields []Field) {
	if len(fields) == 0 {
		return
	}
	w.key(k)
	w.beginArray()
	for i := range fields {
		f := &fields[i]
		w.beginObject()
		w.optString("identifier", f.Identifier)
		w.optString("name", f.Name)
		w.key("dataType")
		w.dataType(&f.DataType)
		w.endObject()
	}
	w.endArray()
}

func (w *jsonWriter) dataType(dt *DataType) {
	w.beginObject()
	w.key("type")
	w.string(dt.Type.String())
	switch dt.Type {
	case TypeInt, TypeLong:
		w.intSpecs(dt.Int)
	case TypeFloat, TypeDouble:
		w.floatSpecs(dt.Float)
	case TypeBool:
		if s := dt.Bool; s != nil && *s != (BoolSpecs{}) {
			w.key("specs")
			w.beginObject()
			w.optString("falseLabel", s.FalseLabel)
			w.optString("trueLabel", s.TrueLabel)
			w.endObject()
		}
	case TypeEnum:
		w.enumSpecs(dt.Enum)
	case TypeText:
		w.key("specs")
		w.beginObject()
		w.key("maxLength")
		w.int(int64(dt.Text.MaxLength))
		w.endObject()
	case TypeStruct:
		w.key("specs")
		w.beginObject()
		w.fields("fields", dt.Struct.Fields)
		w.endObject()
	case TypeArray:
		w.key("specs")
		w.beginObject()
		w.key("maxSize")
		w.int(int64(dt.Array.MaxSize))
		w.key("item")
		w.dataType(&dt.Array.Item)
		w.endObject()
	default: // TypeDate 没有 specs
	}
	w.endObject()
}

func (w *jsonWriter) intSpecs(s *IntSpecs) {
	if s == nil || *s == (IntSpecs{}) {
		return
	}
	w.key("specs")
	w.beginObject()
	for _, kv := range []struct {
		k string
		v *int64
	}{{"min", s.Min}, {"max", s.Max}, {"step", s.Step}} {
		if kv.v == nil {
			continue
		}
		w.key(kv.k)
		if *kv.v > maxSafeInteger || *kv.v < -maxSafeInteger {
			w.string(strconv.FormatInt(*kv.v, 10))
		} else {
			w.int(*kv.v)
		}
	}
	w.optString("unit", s.Unit)
	w.endObject()
}

func (w *jsonWriter) floatSpecs(s *FloatSpecs) {
	if s == nil || *s == (FloatSpecs{}) {
		return
	}
	w.key("specs")
	w.beginObject()
	for _, kv := range []struct {
		k string
		v *float64
	}{{"min", s.Min}, {"max", s.Max}, {"step", s.Step}} {
		if kv.v != nil {
			w.key(kv.k)
			w.float(*kv.v)
		}
	}
	w.optString("unit", s.Unit)
	w.endObject()
}

func (w *jsonWriter) enumSpecs(s *EnumSpecs) {
	w.key("specs")
	w.beginObject()
	w.key("items")
	w.beginArray()
	for _, it := range s.Items {
		w.beginObject()
		w.key("value")
		w.int(int64(it.Value))
		w.optString("label", it.Label)
		w.endObject()
	}
	w.endArray()
	w.endObject()
}

// appendJSONString 输出 JSON 字符串：只转义引号、反斜杠与控制字符，其余字符原样输出（输入已是合法 UTF-8）。
func appendJSONString(b []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			b = append(b, '\\', c)
		case c == '\n':
			b = append(b, '\\', 'n')
		case c == '\r':
			b = append(b, '\\', 'r')
		case c == '\t':
			b = append(b, '\\', 't')
		case c < 0x20:
			b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		default:
			b = append(b, c)
		}
	}
	return append(b, '"')
}
