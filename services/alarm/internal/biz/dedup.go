package biz

import (
	"encoding/binary"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"
)

// Cardinality 返回去重维度个数。上限临近整数边界时避免对端点加上过大偏移，避免有符号溢出。
func (d Dimension) Cardinality() int {
	switch d.Type {
	case "BOOL":
		return 2
	case "INT":
		if d.Maximum < d.Minimum || d.Minimum <= math.MaxInt64-64 && d.Maximum >= d.Minimum+64 {
			return 0
		}
		return int(d.Maximum-d.Minimum) + 1
	case "ENUM":
		if len(d.Values) == 0 || len(d.Values) > 64 {
			return 0
		}
		for i, v := range d.Values {
			if v == "" || len(v) > 64 || !utf8.ValidString(v) || slices.Contains(d.Values[:i], v) {
				return 0
			}
		}
		return len(d.Values)
	}
	return 0
}

func (d Dimension) tag(v string) byte {
	if d.Constant != "" && v != d.Constant {
		return 0
	}
	switch d.Type {
	case "BOOL":
		if v == "true" || v == "false" {
			return 1
		}
	case "INT":
		n, err := strconv.ParseInt(v, 10, 64)
		if err == nil && n >= d.Minimum && n <= d.Maximum && strconv.FormatInt(n, 10) == v {
			return 2
		}
	case "ENUM":
		if slices.Contains(d.Values, v) {
			return 3
		}
	}
	return 0
}

func validDimensions(ds []Dimension, dynamic bool) bool {
	if len(ds) > 4 {
		return false
	}
	names := map[string]bool{}
	count := 1
	for _, d := range ds {
		if d.Identifier == "" || names[d.Identifier] || !dynamic && d.Constant == "" {
			return false
		}
		names[d.Identifier] = true
		count *= d.Cardinality()
		if count == 0 || count > 64 || d.Constant != "" && d.tag(d.Constant) == 0 {
			return false
		}
	}
	return true
}

// Tuple 将类型、长度和值按声明顺序编码为索引键。空组合编码为单个零字节。
func Tuple(ds []Dimension, values []string) ([]byte, error) {
	if len(ds) > 4 || len(ds) != len(values) {
		return nil, ErrSignal
	}
	out := []byte{byte(len(ds))} //nolint:gosec // 维度至多 4 个。
	for i, v := range values {
		tag := ds[i].tag(v)
		if tag == 0 || len(v) > 64 || !utf8.ValidString(v) {
			return nil, ErrSignal
		}
		out = binary.BigEndian.AppendUint16(append(out, tag), uint16(len(v))) //nolint:gosec // 字节长度已限制为 64。
		out = append(out, v...)
	}
	if len(out) > 256 {
		return nil, ErrSignal
	}
	return out, nil
}

// DecodeTuple 校验并还原已保存的组合。任何截断或残留字节都视为证据冲突。
func DecodeTuple(ds []Dimension, raw []byte) ([]string, error) {
	if len(raw) < 1 || len(raw) > 256 || len(ds) > 4 || int(raw[0]) != len(ds) {
		return nil, ErrSignal
	}
	raw = raw[1:]
	values := make([]string, len(ds))
	for i, d := range ds {
		if len(raw) < 3 {
			return nil, ErrSignal
		}
		size := int(binary.BigEndian.Uint16(raw[1:3]))
		if size == 0 || size > 64 || size > len(raw)-3 {
			return nil, ErrSignal
		}
		v := string(raw[3 : 3+size])
		if raw[0] == 0 || d.tag(v) != raw[0] || !utf8.ValidString(v) {
			return nil, ErrSignal
		}
		values[i] = v
		raw = raw[3+size:]
	}
	if len(raw) != 0 {
		return nil, ErrSignal
	}
	return values, nil
}
