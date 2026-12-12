package dsl

import "fmt"

// 错误规则（device 设计第 5.5.4 节；service 层映射为 INVALID_ARGUMENT，field.filter = "<rule> at <pos>"）。
// group 相关的规则（too_many_groups、group_not_found、group_in_group_filter）需要查询分组，由调用方判定。
const (
	// RuleTooLong 表示条件或其规范形式超过 Limits.MaxBytes 字节。
	RuleTooLong = "too_long"
	// RuleTooManyComparisons 表示比较个数超过 Limits.MaxComparisons。
	RuleTooManyComparisons = "too_many_comparisons"
	// RuleTooDeep 表示括号与 NOT 的层数（源串或规范形式）超过 Limits.MaxDepth。
	RuleTooDeep = "too_deep"
	// RuleValueTooLong 表示单个取值超过 MaxValueBytes 字节。
	RuleValueTooLong = "value_too_long"
	// RuleSyntax 表示不符合文法。
	RuleSyntax = "syntax"
	// RuleUnknownField 表示字段不在 Schema 中，或动态键的有无与字段定义不符。
	RuleUnknownField = "unknown_field"
	// RuleOperatorNotAllowed 表示字段不支持该运算符。
	RuleOperatorNotAllowed = "operator_not_allowed"
	// RuleValueInvalid 表示取值的形式或格式不符合字段定义。
	RuleValueInvalid = "value_invalid"
	// RuleFieldUnavailable 表示字段在文法上存在但当前不可用。
	RuleFieldUnavailable = "field_unavailable"
)

// Error 是条件不合法的原因。Message 不回显取值。
type Error struct {
	// Pos 是出错位置在源串中的字节偏移；整体超长时为 0。
	Pos int
	// Rule 是规则编码（Rule* 常量）。
	Rule string
	// Message 是中文说明。
	Message string
}

// Error 返回「dsl: <rule> at <pos>: <message>」。
func (e *Error) Error() string { return fmt.Sprintf("dsl: %s at %d: %s", e.Rule, e.Pos, e.Message) }

func fail(pos int, rule, format string, args ...any) *Error {
	return &Error{Pos: pos, Rule: rule, Message: fmt.Sprintf(format, args...)}
}
