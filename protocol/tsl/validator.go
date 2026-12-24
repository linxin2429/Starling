package tsl

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/protocol/alink"
)

// Validator 按一个已发布的物模型校验取值（product 设计第 5.3、5.6 节），可并发使用。它只判定「某个标识符的一个取值
// 是否合法」；{"value","time"} 包装、时间戳、严格与宽松模式由调用方处理。
type Validator struct {
	properties map[string]property
	events     map[string]Event
	services   map[string]Service
	size       int64
	boolAsInt  bool
}

type property struct {
	dataType DataType
	writable bool
}

// ValueError 是取值不符合物模型的错误。
type ValueError struct {
	// Code 是设备错误码，6101～6108（设备协议 §4.4）。
	Code alink.Code
	// Identifier 是属性、事件或服务的标识符，超长时截断。
	Identifier string
	// Path 是取值内部的出错位置，如 pos.x、list[3].a；标识符不存在或取值整体不合法时为空。
	Path string
	// Message 是中文说明，不含取值。
	Message string
}

// Error 返回「tsl: code: identifier.path: message」。
func (e *ValueError) Error() string {
	return fmt.Sprintf("tsl: %d: %s: %s", e.Code, joinValuePath(e.Identifier, e.Path), e.Message)
}

// Value 是通过校验的规范化取值，按 Type 读取对应的字段。
type Value struct {
	// Type 是物模型中的数据类型。
	Type Type
	// Int 是 int、long、enum、date 的取值。
	Int int64
	// Float 是 float、double 的取值。
	Float float64
	// Bool 是 bool 的取值。
	Bool bool
	// Text 是 text 的取值。
	Text string
	// JSON 是 struct、array 的规范化取值：紧凑 JSON，字段次序与输入相同。
	JSON jsontext.Value

	boolAsInt bool
}

// AppendJSON 把规范化取值的 JSON 追加到 dst。超出 ±(2^53−1) 的 long、date 为十进制字符串（设备协议 §4.10）。
func (v Value) AppendJSON(dst []byte) []byte {
	switch v.Type {
	case TypeInt, TypeLong, TypeEnum, TypeDate:
		if v.Int > maxSafeInteger || v.Int < -maxSafeInteger {
			return append(strconv.AppendInt(append(dst, '"'), v.Int, 10), '"')
		}
		return strconv.AppendInt(dst, v.Int, 10)
	case TypeFloat, TypeDouble:
		// 小于 1e-5 时用指数形式：1e-6～1e-5 的负数写成十进制最长 25 字节，超出最坏长度 worstFloat
		return appendFloat(dst, v.Float, 1e-5)
	case TypeBool:
		if !v.boolAsInt {
			return strconv.AppendBool(dst, v.Bool)
		}
		if v.Bool {
			return append(dst, '1')
		}
		return append(dst, '0')
	case TypeText:
		return appendJSONString(dst, v.Text)
	default:
		return append(dst, v.JSON...)
	}
}

// Compile 由物模型建立校验器。m 不符合结构规则时返回 *ValidationError。校验器引用 m 的内容，此后不得修改 m。
func Compile(m *Model) (*Validator, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	v := &Validator{properties: map[string]property{}, events: map[string]Event{}, services: map[string]Service{}}
	v.add("", m.Properties, m.Events, m.Services)
	for i := range m.Modules {
		mod := &m.Modules[i]
		v.add(mod.Identifier+":", mod.Properties, mod.Events, mod.Services)
	}
	return v, nil
}

func (v *Validator) add(prefix string, properties []Property, events []Event, services []Service) {
	for i := range properties {
		p := &properties[i]
		id := prefix + p.Identifier
		v.properties[id] = property{dataType: p.DataType, writable: p.AccessMode == ReadWrite}
		v.size += elementBytes + int64(len(id)) + specsBytes(&p.DataType)
	}
	for i := range events {
		e := events[i]
		e.Name, e.Description = "", "" // 校验用不到，不占用内存
		id := prefix + e.Identifier
		v.events[id] = e
		v.size += elementBytes + int64(len(id)) + fieldsBytes(e.Outputs)
	}
	for i := range services {
		s := services[i]
		s.Name, s.Description = "", ""
		id := prefix + s.Identifier
		v.services[id] = s
		v.size += elementBytes + int64(len(id)) + fieldsBytes(s.Inputs) + fieldsBytes(s.Outputs)
	}
}

// BoolAsInt 返回共用同一物模型的校验器，其规范化 JSON 中的布尔值（含 struct、array 与参数对象内的）写作 0 / 1，
// 用于开启「布尔按整数下发」的产品。
func (v *Validator) BoolAsInt() *Validator {
	c := *v
	c.boolAsInt = true
	return &c
}

// Size 返回占用内存的估计值（字节），供缓存按大小淘汰。
func (v *Validator) Size() int64 { return v.size }

// HasProperty 报告属性是否存在。
func (v *Validator) HasProperty(id string) bool {
	_, ok := v.properties[id]
	return ok
}

// Property 校验属性上报的一个取值。标识符不存在为 6101，类型错误为 6102，超出范围为 6103。
func (v *Validator) Property(id string, raw jsontext.Value) (Value, error) {
	p, ok := v.properties[id]
	if !ok {
		return Value{}, unknown(alink.CodePropertyNotFound, id, "属性不存在")
	}
	return v.property(id, &p, raw)
}

// WritableProperty 校验属性设置的一个取值，规则在 Property 之外增加只读属性的 6104。
func (v *Validator) WritableProperty(id string, raw jsontext.Value) (Value, error) {
	p, ok := v.properties[id]
	switch {
	case !ok:
		return Value{}, unknown(alink.CodePropertyNotFound, id, "属性不存在")
	case !p.writable:
		return Value{}, unknown(alink.CodePropertyReadOnly, id, "属性只读")
	default:
		return v.property(id, &p, raw)
	}
}

func (v *Validator) property(id string, p *property, raw jsontext.Value) (Value, error) {
	val, f := v.value(raw, &p.dataType)
	if f == nil {
		return val, nil
	}
	code := alink.CodePropertyType
	if f.outOfRange {
		code = alink.CodePropertyRange
	}
	return Value{}, &ValueError{Code: code, Identifier: clip(id), Path: f.path, Message: f.message}
}

// Event 校验事件的输出参数对象，返回事件级别与规范化的参数对象。标识符不存在为 6105，参数不合法为 6106。
func (v *Validator) Event(id string, params jsontext.Value) (Level, jsontext.Value, error) {
	e, ok := v.events[id]
	if !ok {
		return 0, nil, unknown(alink.CodeEventNotFound, id, "事件不存在")
	}
	out, err := v.params(alink.CodeEventParams, id, e.Outputs, params)
	if err != nil {
		return 0, nil, err
	}
	return e.Level, out, nil
}

// ServiceInputs 校验服务的输入参数对象，返回调用方式与规范化的参数对象。标识符不存在为 6107，参数不合法为 6108。
func (v *Validator) ServiceInputs(id string, params jsontext.Value) (CallType, jsontext.Value, error) {
	s, ok := v.services[id]
	if !ok {
		return 0, nil, unknown(alink.CodeServiceNotFound, id, "服务不存在")
	}
	out, err := v.params(alink.CodeServiceParams, id, s.Inputs, params)
	if err != nil {
		return 0, nil, err
	}
	return s.CallType, out, nil
}

// ServiceOutputs 校验服务的输出参数对象，错误码与 ServiceInputs 相同。
func (v *Validator) ServiceOutputs(id string, params jsontext.Value) (jsontext.Value, error) {
	s, ok := v.services[id]
	if !ok {
		return nil, unknown(alink.CodeServiceNotFound, id, "服务不存在")
	}
	return v.params(alink.CodeServiceParams, id, s.Outputs, params)
}

func (v *Validator) params(code alink.Code, id string, fields []Field, raw jsontext.Value) (jsontext.Value, error) {
	val, f := v.value(raw, &DataType{Type: TypeStruct, Struct: &StructSpecs{Fields: fields}})
	if f != nil {
		return nil, &ValueError{Code: code, Identifier: clip(id), Path: f.path, Message: f.message}
	}
	return val.JSON, nil
}

func unknown(code alink.Code, id, message string) *ValueError {
	return &ValueError{Code: code, Identifier: clip(id), Message: message}
}

// failure 是一次取值校验的失败；由内向外返回时逐层补上 path。
type failure struct {
	outOfRange    bool // 类型正确但超出范围；否则为类型错误
	path, message string
}

func typeError(message string) *failure  { return &failure{message: message} }
func rangeError(message string) *failure { return &failure{message: message, outOfRange: true} }

func (f *failure) in(segment string) *failure {
	f.path = joinValuePath(segment, f.path)
	return f
}

func joinValuePath(head, tail string) string {
	if tail == "" || tail[0] == '[' {
		return head + tail
	}
	return head + "." + tail
}

const invalidJSON = "不是合法的 JSON，或含有重复的键"

func (v *Validator) value(raw jsontext.Value, dt *DataType) (Value, *failure) {
	if dt.Type.scalar() {
		if !raw.IsValid() {
			return Value{}, typeError(invalidJSON)
		}
		return v.scalar(bytes.Trim(raw, " \t\r\n"), dt)
	}
	dec := jsontext.NewDecoder(bytes.NewReader(raw))
	out, f := v.appendValue(make([]byte, 0, len(raw)), dec, dt)
	if f != nil {
		return Value{}, f
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return Value{}, typeError(invalidJSON)
	}
	return Value{Type: dt.Type, JSON: out}, nil
}

// appendValue 从 dec 读取一个取值，校验后把规范化 JSON 追加到 dst。
func (v *Validator) appendValue(dst []byte, dec *jsontext.Decoder, dt *DataType) ([]byte, *failure) {
	switch dt.Type {
	case TypeStruct:
		return v.appendObject(dst, dec, dt.Struct.Fields)
	case TypeArray:
		return v.appendArray(dst, dec, dt.Array)
	default:
		raw, err := dec.ReadValue()
		if err != nil {
			return nil, typeError(invalidJSON)
		}
		val, f := v.scalar(raw, dt)
		if f != nil {
			return nil, f
		}
		return val.AppendJSON(dst), nil
	}
}

func (v *Validator) appendObject(dst []byte, dec *jsontext.Decoder, fields []Field) ([]byte, *failure) {
	if dec.PeekKind() != '{' {
		return nil, typeError("须为 JSON 对象")
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, typeError(invalidJSON)
	}
	dst = append(dst, '{')
	for n := 0; dec.PeekKind() != '}'; n++ {
		tok, err := dec.ReadToken()
		if err != nil {
			return nil, typeError(invalidJSON)
		}
		name := tok.String()
		i := slices.IndexFunc(fields, func(f Field) bool { return f.Identifier == name })
		if i < 0 {
			return nil, typeError("物模型没有定义该字段").in(clip(name))
		}
		if n > 0 {
			dst = append(dst, ',')
		}
		dst = append(append(append(dst, '"'), name...), '"', ':')
		var f *failure
		if dst, f = v.appendValue(dst, dec, &fields[i].DataType); f != nil {
			return nil, f.in(name)
		}
	}
	return closeComposite(dst, dec, '}')
}

func (v *Validator) appendArray(dst []byte, dec *jsontext.Decoder, specs *ArraySpecs) ([]byte, *failure) {
	if dec.PeekKind() != '[' {
		return nil, typeError("须为 JSON 数组")
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, typeError(invalidJSON)
	}
	dst = append(dst, '[')
	for n := 0; dec.PeekKind() != ']'; n++ {
		if n == specs.MaxSize {
			return nil, rangeError(fmt.Sprintf("元素数量超过上限 %d", specs.MaxSize))
		}
		if n > 0 {
			dst = append(dst, ',')
		}
		var f *failure
		if dst, f = v.appendValue(dst, dec, &specs.Item); f != nil {
			return nil, f.in("[" + strconv.Itoa(n) + "]")
		}
	}
	return closeComposite(dst, dec, ']')
}

func closeComposite(dst []byte, dec *jsontext.Decoder, end byte) ([]byte, *failure) {
	if _, err := dec.ReadToken(); err != nil {
		return nil, typeError(invalidJSON)
	}
	return append(dst, end), nil
}

// scalar 校验标量取值；raw 是前后没有空白的合法 JSON 值。
func (v *Validator) scalar(raw jsontext.Value, dt *DataType) (Value, *failure) {
	val := Value{Type: dt.Type, boolAsInt: v.boolAsInt}
	var f *failure
	switch dt.Type {
	case TypeInt, TypeLong, TypeEnum, TypeDate:
		val.Int, f = integer(raw, dt)
	case TypeFloat, TypeDouble:
		val.Float, f = float(raw, dt)
	case TypeBool:
		switch string(raw) {
		case "true", "1":
			val.Bool = true
		case "false", "0":
		default:
			f = typeError("须为布尔值或 0 / 1")
		}
	default: // TypeText
		if raw.Kind() != '"' {
			return Value{}, typeError("须为字符串")
		}
		b, err := jsontext.AppendUnquote(nil, raw)
		if err != nil {
			return Value{}, typeError(invalidJSON)
		}
		if len(b) > dt.Text.MaxLength {
			f = rangeError(fmt.Sprintf("长度超过上限 %d 字节", dt.Text.MaxLength))
		}
		val.Text = string(b)
	}
	if f != nil {
		return Value{}, f
	}
	return val, nil
}

// integer 解析整数类取值。long 与 date 也接受十进制字符串；2.0、1e3 这类写法不是整数。
func integer(raw jsontext.Value, dt *DataType) (int64, *failure) {
	s := string(raw)
	if raw.Kind() == '"' && (dt.Type == TypeLong || dt.Type == TypeDate) {
		s = s[1 : len(s)-1] // 合法的写法只有数字与负号，不含转义
	}
	if digits := strings.TrimPrefix(s, "-"); digits == "" || strings.Trim(digits, "0123456789") != "" {
		return 0, typeError("须为整数")
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil { // 只可能是溢出
		return 0, rangeError("超出 64 位整数范围")
	}
	switch dt.Type {
	case TypeEnum:
		if !slices.ContainsFunc(dt.Enum.Items, func(it EnumItem) bool { return int64(it.Value) == n }) {
			return 0, rangeError("不在枚举取值中")
		}
	case TypeInt:
		if n < math.MinInt32 || n > math.MaxInt32 {
			return 0, rangeError("超出 32 位整数范围")
		}
	default:
	}
	return n, checkInteger(n, dt.Int)
}

func checkInteger(n int64, s *IntSpecs) *failure {
	if s == nil {
		return nil
	}
	if (s.Min != nil && n < *s.Min) || (s.Max != nil && n > *s.Max) {
		return rangeError("超出 min～max")
	}
	switch {
	case s.Step == nil:
		return nil
	case s.Min == nil && n%*s.Step != 0: // 没有 min 时按 0 计
		return rangeError("不符合步长")
	case s.Min != nil && (uint64(n)-uint64(*s.Min))%uint64(*s.Step) != 0: //nolint:gosec // n ≥ min，按补码相减得到的差正确
		return rangeError("不符合步长")
	default:
		return nil
	}
}

func float(raw jsontext.Value, dt *DataType) (float64, *failure) {
	if raw.Kind() != '0' {
		return 0, typeError("须为数值")
	}
	x, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || (dt.Type == TypeFloat && math.Abs(x) > math.MaxFloat32) {
		return 0, rangeError("超出浮点数范围")
	}
	if s := dt.Float; s != nil && ((s.Min != nil && x < *s.Min) || (s.Max != nil && x > *s.Max)) {
		return 0, rangeError("超出 min～max")
	}
	return x, nil
}
