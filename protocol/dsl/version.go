package dsl

import (
	"encoding/binary"
	"errors"
	"strconv"
	"strings"
)

// ErrInvalidVersion 表示版本串不合法（见 CompareVersion）。
var ErrInvalidVersion = errors.New("dsl: 版本串须为以 . 或 - 分隔的段（字母、数字、下划线），可带 + 开头的构建元数据")

// VersionKey 的段标记：数字段小于非数字段。
const (
	keyNumber    = 0x01
	keyText      = 0x02
	keyTextEnd   = 0x00
	maxNumDigits = 9
)

// segment 是版本的一段：数字段（^[0-9]{1,9}$）按数值，其他段按字节序。
type segment struct {
	text  string
	num   uint32
	isNum bool
}

// ValidVersion 报告 v 是否符合版本序的语法。只检查语法，保留构建元数据等原文供固件签名使用。
func ValidVersion(v string) bool {
	_, ok := splitVersion(v)
	return ok
}

// splitVersion 校验 main [ "+" build ] 的两个部分，比较版本序时只使用 main。
func splitVersion(v string) (string, bool) {
	main, build, hasBuild := strings.Cut(v, "+")
	return main, validSegments(main) && (!hasBuild || validSegments(build))
}

func parseVersion(v string) ([]segment, bool) {
	main, ok := splitVersion(v)
	if !ok {
		return nil, false
	}
	parts := strings.FieldsFunc(main, func(r rune) bool { return r == '.' || r == '-' })
	segs := make([]segment, len(parts))
	for i, s := range parts {
		segs[i].text = s
		if len(s) <= maxNumDigits && strings.Trim(s, "0123456789") == "" {
			n, _ := strconv.ParseUint(s, 10, 32) // 至多 9 位数字，不会溢出
			segs[i].num, segs[i].isNum = uint32(n), true
		}
	}
	return segs, true
}

// validSegments 校验 s 由 . 或 - 分隔的非空段组成，段只含 [A-Za-z0-9_]。
func validSegments(s string) bool {
	if s == "" {
		return false
	}
	prevSep := true
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '.' || c == '-':
			if prevSep {
				return false
			}
			prevSep = true
		case isWordChar(c):
			prevSep = false
		default:
			return false
		}
	}
	return !prevSep
}

// CompareVersion 按「版本序」比较 a 与 b（device 设计第 5.5.7 节），返回 -1、0 或 1：按 . 与 - 切段，逐段比较，
// 数字段（^[0-9]{1,9}$）按数值，其他段按字节序，数字段小于非数字段；缺少的段视为 0；+ 之后的构建元数据
// 不参与比较。例：1.2 = 1.2.0 < 1.2.1 < 1.10；1.2.0-rc1 > 1.2.0。任一版本串不合法时返回 ErrInvalidVersion。
func CompareVersion(a, b string) (int, error) {
	sa, okA := parseVersion(a)
	sb, okB := parseVersion(b)
	if !okA || !okB {
		return 0, ErrInvalidVersion
	}
	zero := segment{isNum: true}
	for i := range max(len(sa), len(sb)) {
		x, y := zero, zero
		if i < len(sa) {
			x = sa[i]
		}
		if i < len(sb) {
			y = sb[i]
		}
		if c := compareSegment(x, y); c != 0 {
			return c, nil
		}
	}
	return 0, nil
}

func compareSegment(x, y segment) int {
	switch {
	case x.isNum && y.isNum:
		return cmpUint(x.num, y.num)
	case x.isNum != y.isNum:
		if x.isNum {
			return -1
		}
		return 1
	default:
		return strings.Compare(x.text, y.text)
	}
}

func cmpUint(a, b uint32) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// VersionKey 把版本串编码为保持「版本序」的字节串：bytes.Compare(VersionKey(a), VersionKey(b)) 与
// CompareVersion(a, b) 一致，版本相等时编码相同。编码（P4 写入 device.fw_version_key，格式冻结）：去掉末尾
// 取值为 0 的数字段后逐段输出，数字段为 0x01 + 4 字节大端数值，非数字段为 0x02 + 原字节 + 0x00；
// 段内字节都不为 0x00，编码没有前缀歧义。版本串不合法时返回 ErrInvalidVersion。
func VersionKey(v string) ([]byte, error) {
	segs, ok := parseVersion(v)
	if !ok {
		return nil, ErrInvalidVersion
	}
	for len(segs) > 0 && segs[len(segs)-1].isNum && segs[len(segs)-1].num == 0 {
		segs = segs[:len(segs)-1]
	}
	key := make([]byte, 0, 6*len(segs))
	for _, s := range segs {
		if s.isNum {
			key = binary.BigEndian.AppendUint32(append(key, keyNumber), s.num)
			continue
		}
		key = append(append(append(key, keyText), s.text...), keyTextEnd)
	}
	return key, nil
}
