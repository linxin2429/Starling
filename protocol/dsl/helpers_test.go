package dsl

import (
	"errors"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/identity"
)

const (
	uuidA = "0190f3f5-4e5f-7061-9273-849506172839"
	uuidB = "0190f3f3-0000-7a00-8000-000000000001"
)

// deviceSchema 是 device 设计第 5.5.2 节的设备字段白名单；fwAvailable 控制 firmware_version 是否可用。
func deviceSchema(fwAvailable bool) *Schema {
	eqNe := []Op{OpEq, OpNe}
	order := []Op{OpLt, OpLe, OpGt, OpGe}
	return &Schema{Fields: []Field{
		{
			Name: "product_key", Type: TypeText, Ops: eqNe,
			Validate: func(v Value) bool { return identity.ValidateProductKey(v.Text) == nil },
		},
		{
			Name: "device_name", Type: TypeText, Ops: eqNe, Prefix: true,
			Validate: func(v Value) bool {
				if v.Prefix {
					return identity.ValidateDeviceNamePrefix(v.Text) == nil
				}
				return identity.ValidateDeviceName(v.Text) == nil
			},
		},
		{Name: "display_name", Type: TypeText, Ops: []Op{OpEq}, Prefix: true},
		{
			Name: "state", Type: TypeEnum, Ops: eqNe,
			Enum: []string{"STATE_INACTIVE", "STATE_ONLINE", "STATE_OFFLINE", "STATE_SLEEPING", "STATE_DISABLED"},
		},
		{Name: "tags", DynamicKey: true, Type: TypeText, Ops: []Op{OpEq, OpNe, OpHas}, AllowAny: true},
		{Name: "group", Type: TypeUUID, Collection: "deviceGroups", Ops: []Op{OpEq}},
		{Name: "department", Type: TypeUUID, Collection: "departments", Ops: eqNe},
		{Name: "name", Type: TypeUUID, Collection: "devices", Ops: eqNe},
		{Name: "create_time", Type: TypeTime, Ops: order},
		{Name: "activate_time", Type: TypeTime, Ops: order},
		{
			Name: "firmware_version", Type: TypeVersion, Ops: []Op{OpEq, OpNe, OpLt, OpLe, OpGt, OpGe},
			Unavailable: !fwAvailable,
		},
	}}
}

var knownRules = map[string]bool{
	RuleTooLong: true, RuleTooManyComparisons: true, RuleTooDeep: true, RuleValueTooLong: true, RuleSyntax: true,
	RuleUnknownField: true, RuleOperatorNotAllowed: true, RuleValueInvalid: true, RuleFieldUnavailable: true,
}

// mustParse 解析并返回规范形式。
func mustParse(t *testing.T, s *Schema, src string) *Filter {
	t.Helper()
	f, err := Parse(src, s)
	if err != nil {
		t.Fatalf("Parse(%q) = %v", src, err)
	}
	return f
}

func asError(t *testing.T, err error) *Error {
	t.Helper()
	var de *Error
	if !errors.As(err, &de) {
		t.Fatalf("期望 *Error，得到 %v", err)
	}
	return de
}

// mixed 返回 n 层「a AND b OR (…)」嵌套、最内层为 inner 的条件。源串每层 1 个括号；规范形式在每层 AND 下的 OR
// 与 OR 下的 AND 处各补一层括号，inner 为比较时规范形式深度为 2n-1。
func mixed(n int, inner string) string {
	s := inner
	for range n {
		s = `tags.a="1" AND tags.b="1" OR (` + s + ")"
	}
	return s
}

// longCanon 返回源串不足 1024 字节、规范形式补空格后超过 1024 字节的条件。
func longCanon() string {
	v := `tags.a="` + strings.Repeat("v", 38) + `"`
	return strings.Repeat(v+"AND ", 19) + v
}
