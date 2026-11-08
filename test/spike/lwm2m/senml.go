package lwm2m

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"strconv"
	"strings"

	"github.com/fxamacker/cbor/v2"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// senmlJSONRecord 是 SenML JSON（RFC 8428）记录，含 LwM2M 1.1 扩展字段 vlo（对象链接）。
type senmlJSONRecord struct {
	BaseName    *string      `json:"bn,omitempty"`
	BaseTime    *json.Number `json:"bt,omitempty"`
	Name        *string      `json:"n,omitempty"`
	Time        *json.Number `json:"t,omitempty"`
	Value       *json.Number `json:"v,omitempty"`
	StringValue *string      `json:"vs,omitempty"`
	BoolValue   *bool        `json:"vb,omitempty"`
	DataValue   *string      `json:"vd,omitempty"`
	ObjlnkValue *string      `json:"vlo,omitempty"`
}

// senmlCBORRecord 是 SenML CBOR 记录：标准字段用整数键（RFC 8428 §6），vlo 用文本键。
type senmlCBORRecord struct {
	BaseName    *string `cbor:"-2,keyasint,omitempty"`
	BaseTime    any     `cbor:"-3,keyasint,omitempty"`
	Name        *string `cbor:"0,keyasint,omitempty"`
	Value       any     `cbor:"2,keyasint,omitempty"`
	StringValue *string `cbor:"3,keyasint,omitempty"`
	BoolValue   *bool   `cbor:"4,keyasint,omitempty"`
	Time        any     `cbor:"6,keyasint,omitempty"`
	DataValue   *[]byte `cbor:"8,keyasint,omitempty"`
	ObjlnkValue *string `cbor:"vlo,omitempty"`
}

// senmlFields 是两种编码共用的中间形式。
type senmlFields struct {
	baseName *string
	name     *string
	value    *Value // v（数值）
	str      *string
	boolean  *bool
	data     []byte
	hasData  bool
	objlnk   *string
}

// DecodeSenMLJSON 解码 SenML JSON 负载，记录名（bn + n）必须是 LwM2M 绝对路径。
func DecodeSenMLJSON(data []byte) ([]Record, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw []senmlJSONRecord
	if err := dec.Decode(&raw); err != nil {
		return nil, senmlErr("JSON 解析失败").WithCause(err)
	}
	fields := make([]senmlFields, 0, len(raw))
	for _, r := range raw {
		f := senmlFields{
			baseName: r.BaseName, name: r.Name, str: r.StringValue, boolean: r.BoolValue, objlnk: r.ObjlnkValue,
		}
		if r.Value != nil {
			v, err := jsonNumberValue(*r.Value)
			if err != nil {
				return nil, err
			}
			f.value = &v
		}
		if r.DataValue != nil {
			b, err := decodeBase64(*r.DataValue)
			if err != nil {
				return nil, err
			}
			f.data, f.hasData = b, true
		}
		fields = append(fields, f)
	}
	return resolveSenML(fields)
}

// DecodeSenMLCBOR 解码 SenML CBOR 负载，记录名（bn + n）必须是 LwM2M 绝对路径。
func DecodeSenMLCBOR(data []byte) ([]Record, error) {
	var raw []senmlCBORRecord
	if err := cbor.Unmarshal(data, &raw); err != nil {
		return nil, senmlErr("CBOR 解析失败").WithCause(err)
	}
	fields := make([]senmlFields, 0, len(raw))
	for _, r := range raw {
		f := senmlFields{
			baseName: r.BaseName, name: r.Name, str: r.StringValue, boolean: r.BoolValue, objlnk: r.ObjlnkValue,
		}
		if r.Value != nil {
			v, err := cborNumberValue(r.Value)
			if err != nil {
				return nil, err
			}
			f.value = &v
		}
		if r.DataValue != nil {
			f.data, f.hasData = *r.DataValue, true
		}
		fields = append(fields, f)
	}
	return resolveSenML(fields)
}

// resolveSenML 按 RFC 8428 §4.5 解析基础名，把记录转换为带路径的资源值。
func resolveSenML(fields []senmlFields) ([]Record, error) {
	out := make([]Record, 0, len(fields))
	baseName := ""
	for _, f := range fields {
		if f.baseName != nil {
			baseName = *f.baseName
		}
		name := baseName
		if f.name != nil {
			name += *f.name
		}
		p, err := ParsePath(name)
		if err != nil {
			return nil, err
		}
		if p.Depth() < 3 {
			return nil, senmlErr("记录名 %q 不是资源路径", name)
		}
		v, err := f.toValue()
		if err != nil {
			return nil, err
		}
		out = append(out, Record{Path: p, Value: v})
	}
	return out, nil
}

func (f senmlFields) toValue() (Value, error) {
	n := 0
	var v Value
	if f.value != nil {
		n++
		v = *f.value
	}
	if f.str != nil {
		n++
		v = StringValue(*f.str)
	}
	if f.boolean != nil {
		n++
		v = BoolValue(*f.boolean)
	}
	if f.hasData {
		n++
		v = OpaqueValue(f.data)
	}
	if f.objlnk != nil {
		n++
		o, err := parseObjlnk(*f.objlnk)
		if err != nil {
			return Value{}, err
		}
		v = Value{Kind: KindObjlnk, Objlnk: o}
	}
	if n != 1 {
		return Value{}, senmlErr("每条记录必须恰好有一个值字段，实际 %d 个", n)
	}
	return v, nil
}

// EncodeSenMLJSON 把记录编码为 SenML JSON，记录名使用绝对路径（不使用基础名）。
func EncodeSenMLJSON(records []Record) ([]byte, error) {
	out := make([]senmlJSONRecord, 0, len(records))
	for i := range records {
		r := &records[i]
		name := r.Path.String()
		rec := senmlJSONRecord{Name: &name}
		switch r.Value.Kind {
		case KindString:
			rec.StringValue = &r.Value.Str
		case KindBoolean:
			rec.BoolValue = &r.Value.Bool
		case KindOpaque, KindRaw:
			s := base64.RawURLEncoding.EncodeToString(r.Value.Bytes)
			rec.DataValue = &s
		case KindObjlnk:
			s := r.Value.Objlnk.String()
			rec.ObjlnkValue = &s
		case KindFloat:
			if math.IsNaN(r.Value.Float) || math.IsInf(r.Value.Float, 0) {
				return nil, senmlErr("JSON 不能表示 %v", r.Value.Float)
			}
			n := json.Number(strconv.FormatFloat(r.Value.Float, 'g', -1, 64))
			rec.Value = &n
		default: // 整数、无符号整数、时间
			n := json.Number(r.Value.AsString())
			rec.Value = &n
		}
		out = append(out, rec)
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, senmlErr("JSON 编码失败").WithCause(err)
	}
	return b, nil
}

// EncodeSenMLCBOR 把记录编码为 SenML CBOR，记录名使用绝对路径（不使用基础名）。
func EncodeSenMLCBOR(records []Record) ([]byte, error) {
	out := make([]senmlCBORRecord, 0, len(records))
	for i := range records {
		r := &records[i]
		name := r.Path.String()
		rec := senmlCBORRecord{Name: &name}
		switch r.Value.Kind {
		case KindString:
			rec.StringValue = &r.Value.Str
		case KindBoolean:
			rec.BoolValue = &r.Value.Bool
		case KindOpaque, KindRaw:
			b := r.Value.Bytes
			if b == nil {
				b = []byte{}
			}
			rec.DataValue = &b
		case KindObjlnk:
			s := r.Value.Objlnk.String()
			rec.ObjlnkValue = &s
		case KindFloat:
			rec.Value = r.Value.Float
		case KindUnsigned:
			rec.Value = r.Value.Uint
		case KindTime:
			rec.Value = r.Value.Time.Unix()
		default: // 整数
			rec.Value = r.Value.Int
		}
		out = append(out, rec)
	}
	b, err := cbor.Marshal(out)
	if err != nil {
		return nil, senmlErr("CBOR 编码失败").WithCause(err)
	}
	return b, nil
}

// jsonNumberValue 把 JSON 数字转为值：不含小数点与指数的按整数，否则按浮点。
func jsonNumberValue(n json.Number) (Value, error) {
	s := n.String()
	if !strings.ContainsAny(s, ".eE") {
		if i, err := n.Int64(); err == nil {
			return IntValue(i), nil
		}
		if u, err := strconv.ParseUint(s, 10, 64); err == nil {
			return Value{Kind: KindUnsigned, Uint: u}, nil
		}
	}
	f, err := n.Float64()
	if err != nil {
		return Value{}, senmlErr("数值无效：%s", s).WithCause(err)
	}
	return FloatValue(f), nil
}

// cborNumberValue 把 CBOR 解码出的数值（uint64 / int64 / float）转为值。
func cborNumberValue(v any) (Value, error) {
	switch x := v.(type) {
	case uint64:
		if x <= math.MaxInt64 {
			return IntValue(int64(x)), nil
		}
		return Value{Kind: KindUnsigned, Uint: x}, nil
	case int64:
		return IntValue(x), nil
	case float64:
		return FloatValue(x), nil
	case float32:
		return FloatValue(float64(x)), nil
	default:
		return Value{}, senmlErr("v 字段类型无效：%T", v)
	}
}

// parseObjlnk 解析 "对象:实例" 形式的对象链接。
func parseObjlnk(s string) (Objlnk, error) {
	obj, inst, ok := strings.Cut(s, ":")
	if !ok {
		return Objlnk{}, senmlErr("对象链接格式无效：%q", s)
	}
	o, err1 := strconv.ParseUint(obj, 10, 16)
	i, err2 := strconv.ParseUint(inst, 10, 16)
	if err1 != nil || err2 != nil {
		return Objlnk{}, senmlErr("对象链接格式无效：%q", s)
	}
	return Objlnk{ObjectID: uint16(o), InstanceID: uint16(i)}, nil
}

// decodeBase64 解码 vd 字段：RFC 8428 规定 base64url 无填充，兼容带填充与标准字母表。
func decodeBase64(s string) ([]byte, error) {
	for _, enc := range []*base64.Encoding{
		base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding,
	} {
		if b, err := enc.DecodeString(s); err == nil {
			return b, nil
		}
	}
	return nil, senmlErr("vd 不是有效的 base64：%q", s)
}

func senmlErr(format string, args ...any) *errorx.Error {
	return errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPayload, "SenML: "+format, args...)
}
