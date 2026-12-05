// Package errorenum 封装错误原因枚举的公共规则，供 protoc-gen-go-errors 与 errcodes 共用：
// 自定义选项的读取、枚举值前缀与 reason 的推导、google.rpc.Code 的名称与 HTTP 状态映射。
//
// 错误原因枚举由 (iot.common.v1.error_default_code) 标注，见 api/proto/iot/common/v1/annotations.proto；
// 选项通过解析描述符中的未知字段读取，无需链接任何生成代码。
package errorenum

import (
	"fmt"
	"math"
	"regexp"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// 与 api/proto/iot/common/v1/annotations.proto 中的扩展字段号保持一致。
const (
	// FieldErrorDefaultCode 是枚举选项 error_default_code 的字段号。
	FieldErrorDefaultCode protowire.Number = 51001
	// FieldErrorCode 是枚举值选项 error_code 的字段号。
	FieldErrorCode protowire.Number = 51002
	// FieldHTTPStatus 是枚举值选项 http_status 的字段号（HTTP 入口传输类 reason 的固定北向状态）。
	FieldHTTPStatus protowire.Number = 51004
)

// maxCode 是 google.rpc.Code 的最大合法取值（UNAUTHENTICATED）。
const maxCode = 16

// reasonRE 是 reason 的合法格式（ERR-01，AIP-193：UPPER_SNAKE_CASE，不超过 63 个字符）。
var reasonRE = regexp.MustCompile(`^[A-Z][A-Z0-9_]{1,61}[A-Z0-9]$`)

// codeInfo 是 google.rpc.Code 的名称与 HTTP 状态（与 pkg/errorx.Code.HTTPStatus 保持一致）。
type codeInfo struct {
	name string
	http int
}

var codes = [maxCode + 1]codeInfo{
	{"OK", 200},
	{"CANCELLED", 499}, //nolint:misspell // google.rpc.Code 官方枚举名即为 CANCELLED
	{"UNKNOWN", 500},
	{"INVALID_ARGUMENT", 400},
	{"DEADLINE_EXCEEDED", 504},
	{"NOT_FOUND", 404},
	{"ALREADY_EXISTS", 409},
	{"PERMISSION_DENIED", 403},
	{"RESOURCE_EXHAUSTED", 429},
	{"FAILED_PRECONDITION", 400},
	{"ABORTED", 409},
	{"OUT_OF_RANGE", 400},
	{"UNIMPLEMENTED", 501},
	{"INTERNAL", 500},
	{"UNAVAILABLE", 503},
	{"DATA_LOSS", 500},
	{"UNAUTHENTICATED", 401},
}

// CodeName 返回 google.rpc.Code 的名称；非法取值返回空字符串。
func CodeName(code int32) string {
	if code < 0 || code > maxCode {
		return ""
	}
	return codes[code].name
}

// HTTPStatus 返回 google.rpc.Code 对应的 HTTP 状态码；非法取值返回 0。
func HTTPStatus(code int32) int {
	if code < 0 || code > maxCode {
		return 0
	}
	return codes[code].http
}

// ValidReason 判断 reason 是否符合 ERR-01 的格式。
func ValidReason(reason string) bool { return reasonRE.MatchString(reason) }

// Prefix 把枚举名（CamelCase）转换为 buf lint 要求的值前缀，如 DeviceErrorReason → DEVICE_ERROR_REASON_。
func Prefix(name string) string {
	var b strings.Builder
	for i, r := range name {
		if i > 0 && r >= 'A' && r <= 'Z' {
			prev := rune(name[i-1])
			nextLower := i+1 < len(name) && name[i+1] >= 'a' && name[i+1] <= 'z'
			lowerOrDigit := (prev >= 'a' && prev <= 'z') || (prev >= '0' && prev <= '9')
			if lowerOrDigit || (prev >= 'A' && prev <= 'Z' && nextLower) {
				b.WriteByte('_')
			}
		}
		b.WriteRune(r)
	}
	return strings.ToUpper(b.String()) + "_"
}

// Reason 由枚举名与枚举值名推导 reason（去掉枚举名前缀）；前缀不匹配或去掉前缀后为空时返回错误。
func Reason(enumName, valueName string) (string, error) {
	prefix := Prefix(enumName)
	reason, ok := strings.CutPrefix(valueName, prefix)
	if !ok || reason == "" {
		return "", fmt.Errorf("枚举值 %s 必须以 %s 为前缀", valueName, prefix)
	}
	return reason, nil
}

// CodeOption 读取 google.rpc.Code 类型的选项值（合法取值 0–16）。
func CodeOption(opts protoreflect.ProtoMessage, field protowire.Number) (int32, bool) {
	v, ok := varintOption(opts, field)
	if !ok || v > maxCode {
		return 0, false
	}
	return int32(v), true
}

// HTTPStatusOption 读取枚举值选项 http_status；未设置时 ok 为 false。
// 返回值不做范围校验（合法范围由调用方用 ValidHTTPStatus 检查）；int32 的负数按 64 位补码编码，这里还原为负数。
func HTTPStatusOption(opts protoreflect.ProtoMessage) (int32, bool) {
	v, ok := varintOption(opts, FieldHTTPStatus)
	if !ok {
		return 0, false
	}
	n := int64(v) //nolint:gosec // int32 扩展以 varint 编码，负数为 64 位补码，按位还原
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, false
	}
	return int32(n), true
}

// ValidHTTPStatus 判断 http_status 是否为允许的固定状态（4xx 或 5xx）。
func ValidHTTPStatus(status int32) bool { return status >= 400 && status <= 599 }

// varintOption 从选项消息的未知字段中读取指定字段号的 varint 值（枚举类型与整数类型的扩展都以 varint 编码）。
func varintOption(opts protoreflect.ProtoMessage, field protowire.Number) (uint64, bool) {
	if opts == nil {
		return 0, false
	}
	m := opts.ProtoReflect()
	if !m.IsValid() {
		return 0, false
	}
	raw := m.GetUnknown()
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return 0, false
		}
		raw = raw[n:]
		if num == field && typ == protowire.VarintType {
			v, k := protowire.ConsumeVarint(raw)
			if k < 0 {
				return 0, false
			}
			return v, true
		}
		k := protowire.ConsumeFieldValue(num, typ, raw)
		if k < 0 {
			return 0, false
		}
		raw = raw[k:]
	}
	return 0, false
}
