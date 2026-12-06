package tsl

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

const docHead = `{"schema":"starling.tsl/v1",`

// propDoc 返回只含一个属性的文档，dataType 为给定的 JSON。
func propDoc(dataType string) string {
	return docHead + `"properties":[{"identifier":"p","name":"p","accessMode":"r","dataType":` + dataType + `}]}`
}

func TestParseExample(t *testing.T) {
	t.Parallel()
	m, err := Parse([]byte(propDoc(`{"type":"long","specs":{"min":"-9007199254740993","max":10,"step":"2","unit":"u"}}`)))
	if err != nil {
		t.Fatal(err)
	}
	want := &Model{Properties: []Property{{
		Identifier: "p", Name: "p", AccessMode: ReadOnly,
		DataType: DataType{Type: TypeLong, Int: &IntSpecs{
			Min: ptr(int64(-9007199254740993)), Max: ptr(int64(10)), Step: ptr(int64(2)), Unit: "u",
		}},
	}}}
	if !reflect.DeepEqual(m, want) {
		t.Fatalf("解析结果不同\n得到 %s\n期望 %s", dump(m), dump(want))
	}
}

// TestParseStrictAndCanonical 覆盖 Parse 与 ParseCanonical 的差异：只有未知字段的处理不同，
// 其余限制（大小、深度、重复键、UTF-8、JSON 类型、未知语义）两者相同。
func TestParseStrictAndCanonical(t *testing.T) {
	t.Parallel()
	deep := docHead + `"x":` + strings.Repeat(`[`, MaxDepth) + strings.Repeat(`]`, MaxDepth) + `}`
	okDepth := docHead + `"x":` + strings.Repeat(`[`, MaxDepth-1) + strings.Repeat(`]`, MaxDepth-1) + `}`
	tests := []struct {
		name        string
		doc         string
		strictRule  string // 空表示通过
		canonRule   string
		unsupported bool
	}{
		{name: "顶层未知字段", doc: docHead + `"x":1}`, strictRule: RuleUnknownField},
		{
			name: "属性未知字段", strictRule: RuleUnknownField,
			doc: docHead + `"properties":[{"identifier":"p","name":"p","accessMode":"r","dataType":{"type":"bool"},"tags":["a"]}]}`,
		},
		{name: "dataType 未知字段", doc: propDoc(`{"type":"bool","format":"x"}`), strictRule: RuleUnknownField},
		{name: "specs 中不属于该类型的键", doc: propDoc(`{"type":"int","specs":{"maxLength":3}}`), strictRule: RuleUnknownField},
		{name: "date 带 specs", doc: propDoc(`{"type":"date","specs":{"min":1}}`), strictRule: RuleUnknownField},
		{name: "键名大小写不同视为未知字段", doc: propDoc(`{"type":"bool","Specs":{}}`), strictRule: RuleUnknownField},
		{name: "嵌套 32 层的未知字段", doc: okDepth, strictRule: RuleUnknownField},
		{name: "嵌套超过 32 层", doc: deep, strictRule: RuleLimitExceeded, canonRule: RuleLimitExceeded},
		{
			name: "未知 schema", doc: `{"schema":"starling.tsl/v2","properties":[{"x":1}]}`,
			strictRule: RuleUnsupported, canonRule: RuleUnsupported, unsupported: true,
		},
		{name: "缺少 schema", doc: `{"properties":[]}`, strictRule: RuleRequired, canonRule: RuleRequired},
		{name: "schema 不是字符串", doc: `{"schema":1}`, strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{
			name: "未知数据类型", doc: propDoc(`{"type":"decimal"}`),
			strictRule: RuleUnsupported, canonRule: RuleUnsupported, unsupported: true,
		},
		{
			name: "未知读写模式", unsupported: true, strictRule: RuleUnsupported, canonRule: RuleUnsupported,
			doc: docHead + `"properties":[{"identifier":"p","name":"p","accessMode":"w","dataType":{"type":"bool"}}]}`,
		},
		{
			name: "未知事件级别", unsupported: true, strictRule: RuleUnsupported, canonRule: RuleUnsupported,
			doc: docHead + `"events":[{"identifier":"e","name":"e","level":"fatal"}]}`,
		},
		{
			name: "未知调用方式", unsupported: true, strictRule: RuleUnsupported, canonRule: RuleUnsupported,
			doc: docHead + `"services":[{"identifier":"s","name":"s","callType":"oneway"}]}`,
		},
		{name: "重复键", doc: `{"schema":"starling.tsl/v1","schema":"starling.tsl/v1"}`, strictRule: RuleDuplicateKey, canonRule: RuleDuplicateKey},
		{name: "不是合法 JSON", doc: `{"schema":`, strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "多个 JSON 值", doc: `{"schema":"starling.tsl/v1"} {}`, strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "根不是对象", doc: `[]`, strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "非 UTF-8", doc: "{\"schema\":\"\xff\"}", strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "null 值", doc: docHead + `"properties":null}`, strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{
			name: "标识符不是字符串", strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument,
			doc: docHead + `"properties":[{"identifier":1}]}`,
		},
		{name: "int 约束不是整数", doc: propDoc(`{"type":"int","specs":{"min":1.5}}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "整数溢出", doc: propDoc(`{"type":"long","specs":{"min":9223372036854775808}}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "整数约束为布尔", doc: propDoc(`{"type":"long","specs":{"min":true}}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "浮点溢出", doc: propDoc(`{"type":"double","specs":{"max":1e400}}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "浮点约束为字符串", doc: propDoc(`{"type":"double","specs":{"max":"1"}}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "maxLength 超出 32 位", doc: propDoc(`{"type":"text","specs":{"maxLength":4294967296}}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "maxLength 为字符串", doc: propDoc(`{"type":"text","specs":{"maxLength":"8"}}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "specs 不是对象", doc: propDoc(`{"type":"bool","specs":[]}`), strictRule: RuleInvalidDocument, canonRule: RuleInvalidDocument},
		{name: "解析后结构校验", doc: propDoc(`{"type":"text"}`), strictRule: RuleRequired, canonRule: RuleRequired},
		{name: "缺少类型", doc: propDoc(`{"specs":{"maxLength":3}}`), strictRule: RuleRequired, canonRule: RuleRequired},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, mode := range []struct {
				name  string
				parse func([]byte) (*Model, error)
				rule  string
			}{{"Parse", Parse, tt.strictRule}, {"ParseCanonical", ParseCanonical, tt.canonRule}} {
				m, err := mode.parse([]byte(tt.doc))
				if mode.rule == "" {
					if err != nil || m == nil {
						t.Fatalf("%s 期望通过，得到 %v", mode.name, err)
					}
					continue
				}
				if m != nil {
					t.Fatalf("%s 失败时应返回 nil 模型", mode.name)
				}
				assertRule(t, err, mode.rule, "")
				if got := errors.Is(err, ErrUnsupported); got != tt.unsupported {
					t.Fatalf("%s errors.Is(ErrUnsupported) = %v（%v）", mode.name, got, err)
				}
			}
		})
	}
}

func TestParseDocumentSize(t *testing.T) {
	t.Parallel()
	pad := func(n int) []byte {
		base := `{"schema":"starling.tsl/v1"}`
		return []byte(base[:len(base)-1] + strings.Repeat(" ", n-len(base)) + "}")
	}
	if _, err := Parse(pad(MaxDocumentBytes)); err != nil {
		t.Fatalf("恰好 512 KiB 应通过：%v", err)
	}
	_, err := Parse(pad(MaxDocumentBytes + 1))
	assertRule(t, err, RuleLimitExceeded, "")
	_, err = ParseCanonical(pad(MaxDocumentBytes + 1))
	assertRule(t, err, RuleLimitExceeded, "")
}

func TestParseCanonicalIgnoresUnknownFields(t *testing.T) {
	t.Parallel()
	doc := docHead + `"future":{"a":[1,2]},"properties":[{"identifier":"p","name":"p","accessMode":"r","i18n":{"en":"P"},` +
		`"dataType":{"type":"int","specs":{"min":1,"display":"x"},"extra":null}}]}`
	m, err := ParseCanonical([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	want := &Model{Properties: []Property{{
		Identifier: "p", Name: "p", AccessMode: ReadOnly,
		DataType: DataType{Type: TypeInt, Int: &IntSpecs{Min: ptr(int64(1))}},
	}}}
	if !reflect.DeepEqual(m, want) {
		t.Fatalf("解析结果不同\n得到 %s\n期望 %s", dump(m), dump(want))
	}
}

func TestParseNormalizesEmptyValues(t *testing.T) {
	t.Parallel()
	doc := docHead + `"properties":[{"identifier":"p","name":"p","accessMode":"r","dataType":{"type":"bool","specs":{}}},` +
		`{"identifier":"q","name":"q","accessMode":"r","dataType":{"type":"float","specs":{}}}],` +
		`"events":[{"identifier":"e","name":"e","level":"info","outputs":[]}],"modules":[{"identifier":"m","name":"m","properties":[]}]}`
	m, err := Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if m.Properties[0].DataType.Bool != nil || m.Properties[1].DataType.Float != nil {
		t.Fatal("空的可选 specs 应规范为 nil")
	}
	if m.Events[0].Outputs != nil || m.Modules[0].Properties != nil {
		t.Fatal("空数组应规范为 nil")
	}
}

func TestValidationErrorText(t *testing.T) {
	t.Parallel()
	err := &ValidationError{Issues: []Issue{{Severity: SeverityError, Rule: RuleRequired, Path: "a", Message: "m"}}}
	if got := err.Error(); !strings.Contains(got, "required a: m") || !strings.Contains(got, "1 个问题") {
		t.Fatalf("错误文本 %q", got)
	}
	if (&ValidationError{}).Error() == "" {
		t.Fatal("空问题列表也应有文本")
	}
	if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrInvalidLedger) {
		t.Fatal("不含 unsupported 的错误不应匹配 ErrUnsupported")
	}
	if (Issue{Rule: RuleBudgetExceeded, Message: "m"}).String() != "budget_exceeded: m" {
		t.Fatal("无路径的问题文本")
	}
	if SeverityError.String() != "error" || SeverityWarning.String() != "warning" || Severity(0).String() != "unknown" {
		t.Fatal("Severity 文本")
	}
}
