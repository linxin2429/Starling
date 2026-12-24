package tsl

import (
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Severity 是问题级别；取值与 CheckThingModelDraftResponse.Severity 一致。
type Severity int

// 问题级别。
const (
	// SeverityError 阻止保存或发布。
	SeverityError Severity = iota + 1
	// SeverityWarning 是收紧项：发布须确认。
	SeverityWarning
)

// String 返回 error 或 warning。
func (s Severity) String() string {
	switch s {
	case SeverityError:
		return "error"
	case SeverityWarning:
		return "warning"
	default:
		return "unknown"
	}
}

// 结构规则（解析与 Validate，product 映射为 PRODUCT_TSL_INVALID）。
const (
	// RuleInvalidDocument 表示文档不是合法的 UTF-8 JSON 对象，或字段的 JSON 类型不对。
	RuleInvalidDocument = "invalid_document"
	// RuleDuplicateKey 表示同一 JSON 对象中出现重复键。
	RuleDuplicateKey = "duplicate_key"
	// RuleUnknownField 表示严格解析遇到未定义的字段。
	RuleUnknownField = "unknown_field"
	// RuleUnsupported 表示不支持的 schema 版本、数据类型或枚举取值（errors.Is(err, ErrUnsupported) 为真）。
	RuleUnsupported = "unsupported"
	// RuleRequired 表示缺少必填项。
	RuleRequired = "required"
	// RuleTooLong 表示显示名、描述、单位或标签超长，或不是合法的 UTF-8。
	RuleTooLong = "too_long"
	// RuleInvalidIdentifier 表示标识符格式不合法或超过 64 字节。
	RuleInvalidIdentifier = "invalid_identifier"
	// RuleIdentifierTooLong 表示带模块前缀的完整标识符超过 64 字节。
	RuleIdentifierTooLong = "identifier_too_long"
	// RuleDuplicateIdentifier 表示同一作用域内标识符不区分大小写重复。
	RuleDuplicateIdentifier = "duplicate_identifier"
	// RuleReservedFieldName 表示 struct 字段命名为 value 或 time。
	RuleReservedFieldName = "reserved_field_name"
	// RuleSpecsMismatch 表示 specs 与数据类型不匹配。
	RuleSpecsMismatch = "specs_mismatch"
	// RuleInvalidSpecs 表示取值约束不合法（如 min 大于 max、步长不为正、枚举值重复）。
	RuleInvalidSpecs = "invalid_specs"
	// RuleNestingNotAllowed 表示 struct 字段不是标量，或数组元素为数组。
	RuleNestingNotAllowed = "nesting_not_allowed"
	// RuleLimitExceeded 表示超出数量、长度、文档大小或嵌套深度上限。
	RuleLimitExceeded = "limit_exceeded"
	// RuleValueSizeExceeded 表示取值的最坏编码长度超出存储或报文上限。
	RuleValueSizeExceeded = "value_size_exceeded"
	// RuleColumnNameTooLong 表示展开后的列名超过 64 字节。
	RuleColumnNameTooLong = "column_name_too_long"
	// RuleColumnNameConflict 表示两条不同路径展开后的列名相同（模型内部为结构问题，与台账比较时为不兼容）。
	RuleColumnNameConflict = "column_name_conflict"
)

// RuleReservedServiceIdentifier 表示新增服务使用应答 Topic 的 _reply 后缀。规划时检查，保留旧台账的可读性。
const RuleReservedServiceIdentifier = "reserved_service_identifier"

// 兼容性规则（Plan，product 映射为 PRODUCT_TSL_INCOMPATIBLE），级别为错误。
const (
	// RuleTypeChanged 表示类型签名与台账不同。
	RuleTypeChanged = "type_changed"
	// RuleStorageRelocated 表示属性无法保持台账记录的存储位置。
	RuleStorageRelocated = "storage_relocated"
	// RuleKindChanged 表示同一作用域内的标识符曾以另一种类发布。
	RuleKindChanged = "kind_changed"
	// RuleIdentifierCaseChanged 表示标识符与台账中的小写相同但大小写不同。
	RuleIdentifierCaseChanged = "identifier_case_changed"
)

// 预算规则（Plan，product 映射为 PRODUCT_TSL_BUDGET_EXCEEDED），级别为错误。
const (
	// RuleBudgetExceeded 表示累积行长或列数超限。
	RuleBudgetExceeded = "budget_exceeded"
	// RuleExtLimitExceeded 表示累积 prop_ext 属性超过 MaxExtProperties。
	RuleExtLimitExceeded = "ext_limit_exceeded"
	// RuleLedgerSizeExceeded 表示下一份台账序列化后超过 MaxLedgerBytes。
	RuleLedgerSizeExceeded = "ledger_size_exceeded"
)

// 收紧规则（Plan），级别为警告，发布须确认。
const (
	// RuleElementRemoved 表示删除了最新已发布版本中的要素。
	RuleElementRemoved = "element_removed"
	// RuleRangeNarrowed 表示 min 变大、max 变小，或新增、修改了整数的 step。
	RuleRangeNarrowed = "range_narrowed"
	// RuleEnumItemRemoved 表示删除了枚举项。
	RuleEnumItemRemoved = "enum_item_removed"
	// RuleTextShortened 表示 text 的最大长度变小。
	RuleTextShortened = "text_shortened"
	// RuleArraySizeReduced 表示数组的最大元素数变小。
	RuleArraySizeReduced = "array_size_reduced"
	// RuleAccessModeNarrowed 表示属性由读写改为只读。
	RuleAccessModeNarrowed = "access_mode_narrowed"
	// RuleEventLevelChanged 表示事件级别变化。
	RuleEventLevelChanged = "event_level_changed"
	// RuleCallTypeChanged 表示服务调用方式变化。
	RuleCallTypeChanged = "call_type_changed"
)

// Issue 是一个问题。
type Issue struct {
	Severity Severity
	// Rule 是规则编码（Rule* 常量）。
	Rule string
	// Path 是问题所在的路径，如 modules.pump.properties.speed.data_type；针对整个模型的问题为空。
	Path string
	// Message 是中文说明。
	Message string
}

// String 返回「rule path: message」形式的描述。
func (i Issue) String() string {
	if i.Path == "" {
		return i.Rule + ": " + i.Message
	}
	return i.Rule + " " + i.Path + ": " + i.Message
}

// ValidationError 是解析或结构校验失败的结果，Issues 有 1～MaxIssues 项且级别都是错误。
type ValidationError struct {
	Issues []Issue
}

// Error 返回问题数与首个问题。
func (e *ValidationError) Error() string {
	if len(e.Issues) == 0 {
		return "tsl: 物模型不合法"
	}
	var b strings.Builder
	b.WriteString("tsl: 物模型不合法（")
	b.WriteString(strconv.Itoa(len(e.Issues)))
	b.WriteString(" 个问题），首个：")
	b.WriteString(e.Issues[0].String())
	return b.String()
}

// Is 使含 RuleUnsupported 问题的错误满足 errors.Is(err, ErrUnsupported)。
func (e *ValidationError) Is(target error) bool {
	if !errors.Is(target, ErrUnsupported) {
		return false
	}
	for _, is := range e.Issues {
		if is.Rule == RuleUnsupported {
			return true
		}
	}
	return false
}

// MaxIssues 是解析与 Validate 返回的问题数上限：超出时保留前 MaxIssues−1 项，最后一项为路径为空的
// limit_exceeded，说明问题列表已截断。
const MaxIssues = 200

// maxQuotedBytes 是问题的路径与消息中引用的不受信文本（键名、不合法的标识符、取值字面量）的最大字节数。
const maxQuotedBytes = 64

// clip 把不受信文本截断到 maxQuotedBytes 字节（在 UTF-8 字符边界处）并加省略号，使问题的大小与输入中
// 单个字符串的长度无关。
func clip(s string) string {
	if len(s) <= maxQuotedBytes {
		return s
	}
	i := maxQuotedBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i] + "…"
}

// issues 收集问题。
type issues []Issue

func (s *issues) add(rule, path, msg string) {
	*s = append(*s, Issue{Severity: SeverityError, Rule: rule, Path: path, Message: msg})
}

func (s *issues) warn(rule, path, msg string) {
	*s = append(*s, Issue{Severity: SeverityWarning, Rule: rule, Path: path, Message: msg})
}

func errorOf(list []Issue) error {
	if len(list) == 0 {
		return nil
	}
	return &ValidationError{Issues: list}
}
