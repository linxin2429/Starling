package lwm2m

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// Kind 是资源值的数据类型（LwM2M 1.1 §C 数据类型的子集）。
type Kind int

// 资源值类型。KindRaw 表示 TLV 等不携带类型信息的格式解出的原始字节，需按对象模型解释。
const (
	KindRaw Kind = iota
	KindString
	KindInteger
	KindUnsigned
	KindFloat
	KindBoolean
	KindOpaque
	KindTime
	KindObjlnk
)

// String 返回类型名。
func (k Kind) String() string {
	switch k {
	case KindRaw:
		return "raw"
	case KindString:
		return "string"
	case KindInteger:
		return "integer"
	case KindUnsigned:
		return "unsigned"
	case KindFloat:
		return "float"
	case KindBoolean:
		return "boolean"
	case KindOpaque:
		return "opaque"
	case KindTime:
		return "time"
	case KindObjlnk:
		return "objlnk"
	default:
		return "kind(" + strconv.Itoa(int(k)) + ")"
	}
}

// Objlnk 是对象链接（Object Link）类型的值。
type Objlnk struct {
	ObjectID   uint16
	InstanceID uint16
}

// String 返回 "对象:实例" 形式。
func (o Objlnk) String() string {
	return strconv.Itoa(int(o.ObjectID)) + ":" + strconv.Itoa(int(o.InstanceID))
}

// Value 是单个资源（或资源实例）的值。按 Kind 读取对应字段；KindRaw 与 KindOpaque 读取 Bytes。
type Value struct {
	Kind   Kind
	Str    string
	Int    int64
	Uint   uint64
	Float  float64
	Bool   bool
	Bytes  []byte
	Time   time.Time
	Objlnk Objlnk
}

// StringValue 构造字符串值。
func StringValue(s string) Value { return Value{Kind: KindString, Str: s} }

// IntValue 构造有符号整数值。
func IntValue(i int64) Value { return Value{Kind: KindInteger, Int: i} }

// FloatValue 构造浮点值。
func FloatValue(f float64) Value { return Value{Kind: KindFloat, Float: f} }

// BoolValue 构造布尔值。
func BoolValue(b bool) Value { return Value{Kind: KindBoolean, Bool: b} }

// OpaqueValue 构造不透明字节值。
func OpaqueValue(b []byte) Value { return Value{Kind: KindOpaque, Bytes: bytes.Clone(b)} }

// TimeValue 构造时间值（秒级精度）。
func TimeValue(t time.Time) Value { return Value{Kind: KindTime, Time: t.Truncate(time.Second)} }

// ObjlnkValue 构造对象链接值。
func ObjlnkValue(objectID, instanceID uint16) Value {
	return Value{Kind: KindObjlnk, Objlnk: Objlnk{ObjectID: objectID, InstanceID: instanceID}}
}

// Record 是带绝对路径的资源值，是各内容格式编解码的公共模型。
type Record struct {
	Path  Path
	Value Value
}

// AsString 以字符串读取值；数值类按十进制文本返回，原始字节按 UTF-8 解释。
func (v Value) AsString() string {
	switch v.Kind {
	case KindString:
		return v.Str
	case KindInteger:
		return strconv.FormatInt(v.Int, 10)
	case KindUnsigned:
		return strconv.FormatUint(v.Uint, 10)
	case KindFloat:
		return strconv.FormatFloat(v.Float, 'g', -1, 64)
	case KindBoolean:
		if v.Bool {
			return "1"
		}
		return "0"
	case KindTime:
		return strconv.FormatInt(v.Time.Unix(), 10)
	case KindObjlnk:
		return v.Objlnk.String()
	default:
		return string(v.Bytes)
	}
}

// AsInt 以有符号整数读取值。KindRaw 按 TLV 规则解释为 1/2/4/8 字节大端补码。
func (v Value) AsInt() (int64, error) {
	switch v.Kind {
	case KindInteger:
		return v.Int, nil
	case KindUnsigned:
		if v.Uint > math.MaxInt64 {
			return 0, valueErr("无符号整数超出 int64 范围：%d", v.Uint)
		}
		return int64(v.Uint), nil
	case KindTime:
		return v.Time.Unix(), nil
	case KindFloat:
		if v.Float != math.Trunc(v.Float) || math.Abs(v.Float) > 1<<53 {
			return 0, valueErr("浮点值不是可精确表示的整数：%v", v.Float)
		}
		return int64(v.Float), nil
	case KindString:
		i, err := strconv.ParseInt(strings.TrimSpace(v.Str), 10, 64)
		if err != nil {
			return 0, valueErr("字符串不是整数：%q", v.Str)
		}
		return i, nil
	case KindRaw:
		return rawInt(v.Bytes)
	default:
		return 0, valueErr("%s 类型不能转为整数", v.Kind)
	}
}

// AsFloat 以浮点数读取值。KindRaw 按 TLV 规则解释为 4/8 字节 IEEE 754。
func (v Value) AsFloat() (float64, error) {
	switch v.Kind {
	case KindFloat:
		return v.Float, nil
	case KindInteger:
		return float64(v.Int), nil
	case KindUnsigned:
		return float64(v.Uint), nil
	case KindString:
		f, err := strconv.ParseFloat(strings.TrimSpace(v.Str), 64)
		if err != nil {
			return 0, valueErr("字符串不是浮点数：%q", v.Str)
		}
		return f, nil
	case KindRaw:
		switch len(v.Bytes) {
		case 4:
			return float64(math.Float32frombits(binary.BigEndian.Uint32(v.Bytes))), nil
		case 8:
			return math.Float64frombits(binary.BigEndian.Uint64(v.Bytes)), nil
		default:
			return 0, valueErr("浮点值长度应为 4 或 8 字节，实际 %d", len(v.Bytes))
		}
	default:
		return 0, valueErr("%s 类型不能转为浮点数", v.Kind)
	}
}

// AsBool 以布尔值读取。KindRaw 按 TLV 规则要求 1 字节 0/1；字符串接受 "0"/"1"/"true"/"false"。
func (v Value) AsBool() (bool, error) {
	switch v.Kind {
	case KindBoolean:
		return v.Bool, nil
	case KindRaw, KindOpaque:
		if len(v.Bytes) == 1 && v.Bytes[0] <= 1 {
			return v.Bytes[0] == 1, nil
		}
		return false, valueErr("布尔值应为 1 字节 0/1")
	case KindString:
		b, err := strconv.ParseBool(strings.TrimSpace(v.Str))
		if err != nil {
			return false, valueErr("字符串不是布尔值：%q", v.Str)
		}
		return b, nil
	case KindInteger:
		if v.Int == 0 || v.Int == 1 {
			return v.Int == 1, nil
		}
		return false, valueErr("整数 %d 不是布尔值", v.Int)
	default:
		return false, valueErr("%s 类型不能转为布尔值", v.Kind)
	}
}

// AsUint 以无符号整数读取值。KindRaw 按 TLV 规则解释为 1/2/4/8 字节大端无符号数。
func (v Value) AsUint() (uint64, error) {
	switch v.Kind {
	case KindUnsigned:
		return v.Uint, nil
	case KindRaw:
		switch len(v.Bytes) {
		case 1, 2, 4, 8:
			var u uint64
			for _, b := range v.Bytes {
				u = u<<8 | uint64(b)
			}
			return u, nil
		default:
			return 0, valueErr("无符号整数长度应为 1/2/4/8 字节，实际 %d", len(v.Bytes))
		}
	case KindString:
		u, err := strconv.ParseUint(strings.TrimSpace(v.Str), 10, 64)
		if err != nil {
			return 0, valueErr("字符串不是无符号整数：%q", v.Str)
		}
		return u, nil
	default:
		i, err := v.AsInt()
		if err != nil {
			return 0, err
		}
		if i < 0 {
			return 0, valueErr("负数 %d 不是无符号整数", i)
		}
		return uint64(i), nil
	}
}

// AsObjlnk 以对象链接读取值：KindRaw 为 4 字节（对象、实例各 2 字节），字符串为 "对象:实例"。
func (v Value) AsObjlnk() (Objlnk, error) {
	switch v.Kind {
	case KindObjlnk:
		return v.Objlnk, nil
	case KindRaw:
		if len(v.Bytes) != 4 {
			return Objlnk{}, valueErr("对象链接长度应为 4 字节，实际 %d", len(v.Bytes))
		}
		return Objlnk{ObjectID: binary.BigEndian.Uint16(v.Bytes), InstanceID: binary.BigEndian.Uint16(v.Bytes[2:])}, nil
	case KindString:
		return parseObjlnk(v.Str)
	default:
		return Objlnk{}, valueErr("%s 类型不能转为对象链接", v.Kind)
	}
}

// AsBytes 以字节读取值：Opaque/Raw 原样返回，其他类型返回 AsString 的 UTF-8 字节。
func (v Value) AsBytes() []byte {
	if v.Kind == KindOpaque || v.Kind == KindRaw {
		return bytes.Clone(v.Bytes)
	}
	return []byte(v.AsString())
}

// rawInt 按 TLV 整数规则（1/2/4/8 字节大端补码）解释原始字节。
//
//nolint:gosec // 按补码把无符号字节解释为有符号整数即预期语义
func rawInt(b []byte) (int64, error) {
	switch len(b) {
	case 1:
		return int64(int8(b[0])), nil
	case 2:
		return int64(int16(binary.BigEndian.Uint16(b))), nil
	case 4:
		return int64(int32(binary.BigEndian.Uint32(b))), nil
	case 8:
		return int64(binary.BigEndian.Uint64(b)), nil
	default:
		return 0, valueErr("整数长度应为 1/2/4/8 字节，实际 %d", len(b))
	}
}

func valueErr(format string, args ...any) *errorx.Error {
	return errorx.New(errorx.CodeInvalidArgument, ReasonInvalidPayload, fmt.Sprintf(format, args...))
}
