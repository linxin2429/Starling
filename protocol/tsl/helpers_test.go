package tsl

import (
	"encoding/json"
	"errors"
	"strconv"
	"testing"
)

func itoa(i int) string { return strconv.Itoa(i) }

// dump 以 JSON 输出值（指针字段展开为内容），用于比较失败时的诊断信息。
func dump(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "<" + err.Error() + ">"
	}
	return string(b)
}

// assertRule 断言 err 是 *ValidationError 且含指定规则的问题（path 非空时同时匹配路径）。
func assertRule(t *testing.T, err error, rule, path string) {
	t.Helper()
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("期望 *ValidationError，得到 %v", err)
	}
	for _, is := range ve.Issues {
		if is.Rule == rule && (path == "" || is.Path == path) {
			if is.Severity != SeverityError || is.Message == "" {
				t.Fatalf("问题字段不完整：%+v", is)
			}
			return
		}
	}
	t.Fatalf("没有 rule=%s path=%s 的问题，实际：%v", rule, path, ve.Issues)
}

// hasIssue 判断列表中是否有指定规则与路径（path 为空时不比较）的问题。
func hasIssue(list []Issue, sev Severity, rule, path string) bool {
	for _, is := range list {
		if is.Severity == sev && is.Rule == rule && (path == "" || is.Path == path) {
			return true
		}
	}
	return false
}

func prop(id string, dt DataType) Property {
	return Property{Identifier: id, Name: id, AccessMode: ReadWrite, DataType: dt}
}

func field(id string, dt DataType) Field { return Field{Identifier: id, Name: id, DataType: dt} }

func scalar(t Type) DataType { return DataType{Type: t} }

func text(n int) DataType { return DataType{Type: TypeText, Text: &TextSpecs{MaxLength: n}} }

func structOfFields(fields ...Field) DataType {
	return DataType{Type: TypeStruct, Struct: &StructSpecs{Fields: fields}}
}

func arrayOf(n int, item DataType) DataType {
	return DataType{Type: TypeArray, Array: &ArraySpecs{MaxSize: n, Item: item}}
}

func intRange(minV, maxV int64) DataType {
	return DataType{Type: TypeInt, Int: &IntSpecs{Min: ptr(minV), Max: ptr(maxV)}}
}

func enumOfValues(values ...int32) DataType {
	s := &EnumSpecs{}
	for _, v := range values {
		s.Items = append(s.Items, EnumItem{Value: v, Label: "v" + itoa(int(v))})
	}
	return DataType{Type: TypeEnum, Enum: s}
}
