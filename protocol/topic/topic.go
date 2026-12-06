// Package topic 是 Topic 名称规则（设备协议 §3）：P1 提供自定义 Topic 类的校验与模板，P2 增加过滤匹配。
package topic

import (
	"fmt"
	"strings"
)

// Topic 与自定义 Topic 类的长度上限（设备协议 §2.1、§3.1、§3.3）。
const (
	// MaxTopicBytes 是 Topic 的长度上限。
	MaxTopicBytes = 256
	// MaxTopicLevels 是 Topic 的层级上限。
	MaxTopicLevels = 12
	// MaxUserPathBytes 是 Topic 类 {path} 的长度上限（含层级间的 /）。
	MaxUserPathBytes = 150
	// MaxUserPathLevels 是 Topic 类 {path} 的层级上限。
	MaxUserPathLevels = 5
	// MaxDeviceNameBytes 是 deviceName 的长度上限。
	MaxDeviceNameBytes = 64
)

const (
	minProductKeyBytes = 8
	maxProductKeyBytes = 32
	maxLevelBytes      = 64
	deviceNameVar      = "${deviceName}"
	userInfix          = "/user/"
)

// 编译期保证：任何合法的 productKey 与 Topic 类，按 deviceName 最长 64 字节实例化后都不超过 Topic 的长度与层级上限，
// 因此 ValidateUserClass 不需要单独检查实例化后的长度（设备协议 §3.3：1 + 32 + 1 + 64 + 6 + 150 = 254）。
const (
	_ = uint(MaxTopicBytes - (1 + maxProductKeyBytes + 1 + MaxDeviceNameBytes + len(userInfix) + MaxUserPathBytes))
	_ = uint(MaxTopicLevels - (3 + MaxUserPathLevels))
)

// Access 是 Topic 类的设备权限。
type Access int

// 设备权限。
const (
	// AccessPub 设备发布。
	AccessPub Access = iota + 1
	// AccessSub 设备订阅。
	AccessSub
	// AccessAll 设备发布与订阅。
	AccessAll
)

// Topic 类的规则编码（TOPIC_CLASS_INVALID 的 metadata rule）。
const (
	// RuleInvalidProductKey 表示 productKey 不满足 ^[A-Za-z0-9]{8,32}$。
	RuleInvalidProductKey = "invalid_product_key"
	// RuleInvalidAccess 表示权限不是 pub、sub、all 之一。
	RuleInvalidAccess = "invalid_access"
	// RulePathTooLong 表示 {path} 超过 MaxUserPathBytes。
	RulePathTooLong = "path_too_long"
	// RuleLevelCount 表示 {path} 为空或超过 MaxUserPathLevels 级。
	RuleLevelCount = "level_count"
	// RuleInvalidLevel 表示某一级不满足 ^[A-Za-z0-9_-]{1,64}$（含空层级）。
	RuleInvalidLevel = "invalid_level"
	// RuleWildcardNotAllowed 表示非订阅类使用了通配符。
	RuleWildcardNotAllowed = "wildcard_not_allowed"
	// RuleWildcardPosition 表示 # 不在末级。
	RuleWildcardPosition = "wildcard_position"
)

// Error 是 Topic 类校验失败的原因。
type Error struct {
	// Rule 是规则编码（Rule* 常量）。
	Rule string
	// Message 是中文说明。
	Message string
}

// Error 返回「topic: rule: message」。
func (e *Error) Error() string { return "topic: " + e.Rule + ": " + e.Message }

func fail(rule, format string, args ...any) *Error {
	return &Error{Rule: rule, Message: fmt.Sprintf(format, args...)}
}

// ValidateUserClass 校验 Topic 类：{path} 为 1～5 级、每级 [A-Za-z0-9_-]{1,64}，+ 与末级 # 只用于订阅类（AccessSub），
// 总长不超过 150 字节；按 deviceName 最长 64 字节实例化后不超过 256 字节、12 级（设备协议 §3.3，由常量在编译期保证）。
// 失败返回带 Rule 的 *Error。
func ValidateUserClass(productKey, path string, access Access) error {
	if !validProductKey(productKey) {
		return fail(RuleInvalidProductKey, "productKey 须为 8～32 位字母或数字")
	}
	if access < AccessPub || access > AccessAll {
		return fail(RuleInvalidAccess, "权限须为 pub、sub 或 all")
	}
	if len(path) > MaxUserPathBytes {
		return fail(RulePathTooLong, "path %d 字节，超过上限 %d", len(path), MaxUserPathBytes)
	}
	levels := strings.Split(path, "/")
	if path == "" || len(levels) > MaxUserPathLevels {
		return fail(RuleLevelCount, "path 须为 1～%d 级", MaxUserPathLevels)
	}
	for i, lv := range levels {
		switch lv {
		case "+", "#":
			if access != AccessSub {
				return fail(RuleWildcardNotAllowed, "只有订阅类可以使用通配符 %s", lv)
			}
			if lv == "#" && i != len(levels)-1 {
				return fail(RuleWildcardPosition, "# 只能出现在末级")
			}
		default:
			if !validLevel(lv) {
				return fail(RuleInvalidLevel, "第 %d 级须为 1～%d 个字母、数字、下划线或连字符", i+1, maxLevelBytes)
			}
		}
	}
	return nil
}

// UserTopicTemplate 返回 Topic 类的模板 /{pk}/${deviceName}/user/{path}。
func UserTopicTemplate(productKey, path string) string {
	return "/" + productKey + "/" + deviceNameVar + userInfix + path
}

func validProductKey(pk string) bool {
	if len(pk) < minProductKeyBytes || len(pk) > maxProductKeyBytes {
		return false
	}
	for i := 0; i < len(pk); i++ {
		if c := pk[i]; !isAlnum(c) {
			return false
		}
	}
	return true
}

func validLevel(lv string) bool {
	if lv == "" || len(lv) > maxLevelBytes {
		return false
	}
	for i := 0; i < len(lv); i++ {
		if c := lv[i]; !isAlnum(c) && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func isAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}
