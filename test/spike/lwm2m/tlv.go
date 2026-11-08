package lwm2m

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// TLV 标识符类型（OMA-TS-LightweightM2M_Core §7.4.3，Type 字段的 bit 7-6）。
const (
	tlvObjectInstance   byte = 0b00
	tlvResourceInstance byte = 0b01
	tlvMultipleResource byte = 0b10
	tlvResourceValue    byte = 0b11
)

// tlvMaxLength 是 TLV 长度字段（最多 24 位）可表示的最大值。
const tlvMaxLength = 1<<24 - 1

// tlvEntry 是解析出的一个 TLV 条目。
type tlvEntry struct {
	typ   byte
	id    uint16
	value []byte
}

// DecodeTLV 解码 TLV 负载。base 是请求路径（对象、对象实例、资源或资源实例），
// 返回的记录带绝对路径；TLV 不携带数据类型，值的 Kind 为 KindRaw。
func DecodeTLV(base Path, data []byte) ([]Record, error) {
	if base.Depth() == 0 {
		return nil, errorx.InvalidArgument(ReasonInvalidPath, "TLV 不支持根路径")
	}
	entries, err := parseTLV(data)
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, e := range entries {
		recs, err := decodeTLVEntry(base, e)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

func decodeTLVEntry(base Path, e tlvEntry) ([]Record, error) {
	switch e.typ {
	case tlvObjectInstance:
		return decodeTLVObjectInstance(base, e)
	case tlvResourceValue, tlvMultipleResource:
		return decodeTLVResource(base, e)
	default: // tlvResourceInstance
		return decodeTLVResourceInstance(base, e)
	}
}

// decodeTLVObjectInstance 解码对象实例 TLV：请求路径须为对象，或编号相同的对象实例。
func decodeTLVObjectInstance(base Path, e tlvEntry) ([]Record, error) {
	matchesInstance := base.Depth() == 2 && base.InstanceID() == e.id
	if base.Depth() != 1 && !matchesInstance {
		return nil, tlvErr("对象实例 TLV 与请求路径 %s 不匹配", base)
	}
	inst, err := MustPath(int(base.ObjectID())).Child(e.id)
	if err != nil {
		return nil, err
	}
	children, err := parseTLV(e.value)
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, c := range children {
		if c.typ != tlvResourceValue && c.typ != tlvMultipleResource {
			return nil, tlvErr("对象实例内只能包含资源 TLV")
		}
		recs, err := decodeTLVResource(inst, c)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

// decodeTLVResource 解码资源 TLV（单值）或多实例资源 TLV（内含资源实例 TLV）。
func decodeTLVResource(base Path, e tlvEntry) ([]Record, error) {
	res, err := resourcePath(base, e.id)
	if err != nil {
		return nil, err
	}
	if e.typ == tlvResourceValue {
		return []Record{{Path: res, Value: Value{Kind: KindRaw, Bytes: bytes.Clone(e.value)}}}, nil
	}
	children, err := parseTLV(e.value)
	if err != nil {
		return nil, err
	}
	out := make([]Record, 0, len(children))
	for _, c := range children {
		if c.typ != tlvResourceInstance {
			return nil, tlvErr("多实例资源内只能包含资源实例 TLV")
		}
		p, err := res.Child(c.id)
		if err != nil {
			return nil, err
		}
		out = append(out, Record{Path: p, Value: Value{Kind: KindRaw, Bytes: bytes.Clone(c.value)}})
	}
	return out, nil
}

// decodeTLVResourceInstance 解码顶层的资源实例 TLV：请求路径须为资源或编号相同的资源实例。
func decodeTLVResourceInstance(base Path, e tlvEntry) ([]Record, error) {
	if base.Depth() < 3 {
		return nil, tlvErr("顶层资源实例 TLV 要求请求路径至少到资源级，实际 %s", base)
	}
	res := base
	if base.Depth() == 4 {
		if base.ResourceInstanceID() != e.id {
			return nil, tlvErr("资源实例 TLV 编号 %d 与请求路径 %s 不匹配", e.id, base)
		}
		res = base.Parent()
	}
	p, err := res.Child(e.id)
	if err != nil {
		return nil, err
	}
	return []Record{{Path: p, Value: Value{Kind: KindRaw, Bytes: bytes.Clone(e.value)}}}, nil
}

// resourcePath 计算资源 TLV 的绝对路径：请求路径须到对象实例级或资源级。
func resourcePath(base Path, id uint16) (Path, error) {
	switch base.Depth() {
	case 2:
		return base.Child(id)
	case 3:
		if base.ResourceID() != id {
			return Path{}, tlvErr("资源 TLV 编号 %d 与请求路径 %s 不匹配", id, base)
		}
		return base, nil
	default:
		return Path{}, tlvErr("资源 TLV 要求请求路径为对象实例或资源，实际 %s", base)
	}
}

// parseTLV 把字节序列解析为同一层级的 TLV 条目。
func parseTLV(data []byte) ([]tlvEntry, error) {
	var out []tlvEntry
	for len(data) > 0 {
		h := data[0]
		pos := 1
		idLen := 1
		if h&0x20 != 0 {
			idLen = 2
		}
		if len(data) < pos+idLen {
			return nil, tlvErr("TLV 标识符被截断")
		}
		var id uint16
		if idLen == 1 {
			id = uint16(data[pos])
		} else {
			id = binary.BigEndian.Uint16(data[pos:])
		}
		pos += idLen
		lenType := (h >> 3) & 0x03
		length := int(h & 0x07)
		if lenType > 0 {
			n := int(lenType)
			if len(data) < pos+n {
				return nil, tlvErr("TLV 长度字段被截断")
			}
			length = 0
			for i := range n {
				length = length<<8 | int(data[pos+i])
			}
			pos += n
		}
		if len(data)-pos < length {
			return nil, tlvErr("TLV 值被截断：需要 %d 字节，剩余 %d", length, len(data)-pos)
		}
		out = append(out, tlvEntry{typ: h >> 6, id: id, value: data[pos : pos+length]})
		data = data[pos+length:]
	}
	return out, nil
}

// EncodeTLV 把记录编码为 TLV。base 是写入目标路径：
//   - 资源实例：只能有一条记录，编码为资源实例 TLV；
//   - 资源：单值编码为资源 TLV，多条资源实例记录编码为多实例资源 TLV；
//   - 对象实例：编码为资源 TLV 列表；
//   - 对象：按实例编码为对象实例 TLV 列表。
func EncodeTLV(base Path, records []Record) ([]byte, error) {
	for i := range records {
		if p := records[i].Path; !p.HasPrefix(base) || p.Depth() < 3 {
			return nil, tlvErr("记录 %s 不在目标路径 %s 下或不是资源级", p, base)
		}
	}
	var buf bytes.Buffer
	switch base.Depth() {
	case 4:
		if len(records) != 1 || records[0].Path != base {
			return nil, tlvErr("写资源实例 %s 时只能有一条同路径记录", base)
		}
		if err := writeTLVValue(&buf, tlvResourceInstance, base.ResourceInstanceID(), records[0].Value); err != nil {
			return nil, err
		}
	case 3, 2:
		if err := encodeResources(&buf, records); err != nil {
			return nil, err
		}
	case 1:
		for _, inst := range groupBy(records, 1) {
			var inner bytes.Buffer
			if err := encodeResources(&inner, inst); err != nil {
				return nil, err
			}
			if err := writeTLV(&buf, tlvObjectInstance, inst[0].Path.InstanceID(), inner.Bytes()); err != nil {
				return nil, err
			}
		}
	default:
		return nil, tlvErr("TLV 不支持根路径")
	}
	return buf.Bytes(), nil
}

// encodeResources 编码同一对象实例下的资源记录：资源级记录为资源 TLV，资源实例级记录合并为多实例资源 TLV。
func encodeResources(buf *bytes.Buffer, records []Record) error {
	for _, group := range groupBy(records, 2) {
		first := group[0].Path
		if first.Depth() == 3 {
			if len(group) != 1 {
				return tlvErr("资源 %s 出现多条记录", first)
			}
			if err := writeTLVValue(buf, tlvResourceValue, first.ResourceID(), group[0].Value); err != nil {
				return err
			}
			continue
		}
		var inner bytes.Buffer
		for i := range group {
			r := &group[i]
			if r.Path.Depth() != 4 {
				return tlvErr("多实例资源 %s 混入了资源级记录", r.Path.Parent())
			}
			if err := writeTLVValue(&inner, tlvResourceInstance, r.Path.ResourceInstanceID(), r.Value); err != nil {
				return err
			}
		}
		if err := writeTLV(buf, tlvMultipleResource, first.ResourceID(), inner.Bytes()); err != nil {
			return err
		}
	}
	return nil
}

// groupBy 按路径前 depth+1 级编号分组，保持记录的首次出现顺序。
func groupBy(records []Record, level int) [][]Record {
	var keys []uint16
	groups := map[uint16][]Record{}
	for i := range records {
		k := records[i].Path.ids[level]
		if _, ok := groups[k]; !ok {
			keys = append(keys, k)
		}
		groups[k] = append(groups[k], records[i])
	}
	out := make([][]Record, 0, len(keys))
	for _, k := range keys {
		out = append(out, groups[k])
	}
	return out
}

func writeTLVValue(buf *bytes.Buffer, typ byte, id uint16, v Value) error {
	raw, err := tlvValueBytes(v)
	if err != nil {
		return err
	}
	return writeTLV(buf, typ, id, raw)
}

//nolint:gosec // 长度已校验不超过 24 位，按字节截断写入长度字段即预期语义
func writeTLV(buf *bytes.Buffer, typ byte, id uint16, value []byte) error {
	if len(value) > tlvMaxLength {
		return tlvErr("TLV 值过长：%d 字节", len(value))
	}
	h := typ << 6
	if id > math.MaxUint8 {
		h |= 0x20
	}
	n := len(value)
	switch {
	case n < 8:
		h |= byte(n)
	case n <= math.MaxUint8:
		h |= 0x01 << 3
	case n <= math.MaxUint16:
		h |= 0x02 << 3
	default:
		h |= 0x03 << 3
	}
	buf.WriteByte(h)
	if id > math.MaxUint8 {
		buf.Write(binary.BigEndian.AppendUint16(nil, id))
	} else {
		buf.WriteByte(byte(id))
	}
	switch {
	case n < 8:
	case n <= math.MaxUint8:
		buf.WriteByte(byte(n))
	case n <= math.MaxUint16:
		buf.Write(binary.BigEndian.AppendUint16(nil, uint16(n)))
	default:
		buf.Write([]byte{byte(n >> 16), byte(n >> 8), byte(n)})
	}
	buf.Write(value)
	return nil
}

// tlvValueBytes 按 LwM2M TLV 数据类型规则编码值。
func tlvValueBytes(v Value) ([]byte, error) {
	switch v.Kind {
	case KindString:
		return []byte(v.Str), nil
	case KindInteger:
		return minimalInt(v.Int), nil
	case KindTime:
		return minimalInt(v.Time.Unix()), nil
	case KindUnsigned:
		return minimalUint(v.Uint), nil
	case KindFloat:
		if f32 := float32(v.Float); float64(f32) == v.Float {
			return binary.BigEndian.AppendUint32(nil, math.Float32bits(f32)), nil
		}
		return binary.BigEndian.AppendUint64(nil, math.Float64bits(v.Float)), nil
	case KindBoolean:
		if v.Bool {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case KindObjlnk:
		b := binary.BigEndian.AppendUint16(nil, v.Objlnk.ObjectID)
		return binary.BigEndian.AppendUint16(b, v.Objlnk.InstanceID), nil
	case KindOpaque, KindRaw:
		return slices.Clone(v.Bytes), nil
	default:
		return nil, tlvErr("未知的值类型 %s", v.Kind)
	}
}

// minimalInt 按取值范围选择 1/2/4/8 字节，按补码截断即预期语义。
//
//nolint:gosec // 每个分支都已按目标宽度做了范围判断
func minimalInt(i int64) []byte {
	switch {
	case i >= math.MinInt8 && i <= math.MaxInt8:
		return []byte{byte(i)}
	case i >= math.MinInt16 && i <= math.MaxInt16:
		return binary.BigEndian.AppendUint16(nil, uint16(i))
	case i >= math.MinInt32 && i <= math.MaxInt32:
		return binary.BigEndian.AppendUint32(nil, uint32(i))
	default:
		return binary.BigEndian.AppendUint64(nil, uint64(i))
	}
}

func minimalUint(u uint64) []byte {
	switch {
	case u <= math.MaxUint8:
		return []byte{byte(u)}
	case u <= math.MaxUint16:
		return binary.BigEndian.AppendUint16(nil, uint16(u))
	case u <= math.MaxUint32:
		return binary.BigEndian.AppendUint32(nil, uint32(u))
	default:
		return binary.BigEndian.AppendUint64(nil, u)
	}
}

func tlvErr(format string, args ...any) *errorx.Error {
	return errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPayload, "TLV: "+format, args...)
}
