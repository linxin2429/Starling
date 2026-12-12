// Package tag 是设备标签规则（设备协议 §4.7、§7.3；device 设计第 5.4 节）：键的字符集、值的长度与字符、
// 每台设备的条数与合计字节数，以及平台保留的 sys_ 前缀。device、connector、SDK 与模拟器共用。
package tag

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// 标签的数量与长度上限。
const (
	// MaxTagsPerDevice 是每台设备的标签条数上限。
	MaxTagsPerDevice = 100
	// MaxKeyBytes 是键的字节数上限。
	MaxKeyBytes = 64
	// MaxValueBytes 是值的字节数上限。
	MaxValueBytes = 256
	// MaxTotalBytes 是全部键与值的字节数合计上限。
	MaxTotalBytes = 4096
	// ReservedPrefix 是平台保留的键前缀，按不区分大小写比较。
	ReservedPrefix = "sys_"
)

// 规则编码（device 映射为 INVALID_ARGUMENT 的 metadata rule）。
const (
	// RuleInvalidKey 表示键不满足 ^[A-Za-z_][A-Za-z0-9_]{0,63}$。
	RuleInvalidKey = "invalid_key"
	// RuleInvalidValue 表示值不是合法的 UTF-8、超过 MaxValueBytes 或含控制字符。
	RuleInvalidValue = "invalid_value"
	// RuleTooMany 表示条数超过 MaxTagsPerDevice。
	RuleTooMany = "too_many"
	// RuleTooLarge 表示全部键与值的字节数合计超过 MaxTotalBytes。
	RuleTooLarge = "too_large"
)

// Error 是标签校验失败的原因。Message 不含输入值。
type Error struct {
	// Rule 是规则编码（Rule* 常量）。
	Rule string
	// Key 是出错的标签键，只在键本身合法而值不合法时填写；键不合法或错误针对整个集合时为空。
	Key string
	// Message 是中文说明。
	Message string
}

// Error 返回「tag: rule: message」。
func (e *Error) Error() string { return "tag: " + e.Rule + ": " + e.Message }

// ValidateKey 校验键：^[A-Za-z_][A-Za-z0-9_]{0,63}$。不检查保留前缀（见 IsReserved）。
func ValidateKey(k string) error {
	if !validKey(k) {
		return &Error{Rule: RuleInvalidKey, Message: "键须以字母或下划线开头，只含字母、数字与下划线，不超过 64 字节"}
	}
	return nil
}

// IsReserved 报告键是否以平台保留前缀 sys_ 开头（不区分大小写）。
func IsReserved(k string) bool {
	return len(k) >= len(ReservedPrefix) && strings.EqualFold(k[:len(ReservedPrefix)], ReservedPrefix)
}

// ValidateValue 校验值：合法的 UTF-8、不超过 MaxValueBytes 字节、不含控制字符（Unicode Cc 类，含制表符与换行）。
// 允许空串。
func ValidateValue(v string) error {
	if !validValue(v) {
		return invalidValue("")
	}
	return nil
}

// ValidateSet 校验一台设备的全部标签：条数不超过 MaxTagsPerDevice，逐个校验键与值（按键的字节序，结果确定），
// 全部键与值的字节数合计不超过 MaxTotalBytes。不检查保留前缀。
func ValidateSet(tags map[string]string) error {
	if len(tags) > MaxTagsPerDevice {
		return &Error{Rule: RuleTooMany, Message: "标签不能超过 100 个"}
	}
	keys := make([]string, 0, len(tags))
	total := 0
	for k, v := range tags {
		keys = append(keys, k)
		total += len(k) + len(v)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := ValidateKey(k); err != nil {
			return err
		}
		if !validValue(tags[k]) {
			return invalidValue(k)
		}
	}
	if total > MaxTotalBytes {
		return &Error{Rule: RuleTooLarge, Message: "全部键与值合计不能超过 4096 字节"}
	}
	return nil
}

func validKey(k string) bool {
	if k == "" || len(k) > MaxKeyBytes || !isKeyStart(k[0]) {
		return false
	}
	for i := 1; i < len(k); i++ {
		if c := k[i]; !isKeyStart(c) && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func validValue(v string) bool {
	return len(v) <= MaxValueBytes && utf8.ValidString(v) && strings.IndexFunc(v, unicode.IsControl) < 0
}

func invalidValue(key string) *Error {
	return &Error{Rule: RuleInvalidValue, Key: key, Message: "值须为不超过 256 字节、不含控制字符的 UTF-8"}
}

func isKeyStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}
