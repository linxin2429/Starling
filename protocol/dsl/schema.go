package dsl

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// 条件的上限（device 设计第 5.5.4 节）。Schema.Limits 只能在此基础上收紧。
const (
	// MaxFilterBytes 是条件（及其规范形式）的字节数上限（API-63）。
	MaxFilterBytes = 1024
	// MaxComparisons 是比较个数上限。
	MaxComparisons = 20
	// MaxDepth 是括号与 NOT 的嵌套层数上限。
	MaxDepth = 10
	// MaxValueBytes 是单个取值（去掉引号与转义后）的字节数上限。
	MaxValueBytes = 256
)

// FieldType 是字段的取值类型，决定取值的文法形式与格式校验。
type FieldType int

// 字段的取值类型。
const (
	// TypeText 是文本：取值为带引号字符串。
	TypeText FieldType = iota + 1
	// TypeEnum 是枚举：取值为 Field.Enum 中的裸标识符（区分大小写）。
	TypeEnum
	// TypeUUID 是 UUID 资源名：取值为带引号的 "{Collection}/{uuid}"（Collection 为空时为裸 UUID），
	// uuid 为 36 字符的小写十六进制带连字符形式。
	TypeUUID
	// TypeTime 是时间：取值为带引号、带时区的 RFC 3339 date-time（T、Z 只接受大写，不接受闰秒 60）。
	TypeTime
	// TypeVersion 是版本：取值为带引号的版本串（见 CompareVersion）。
	TypeVersion
)

// Field 是可检索字段的定义。
type Field struct {
	// Name 是字段名（小写字母开头，只含小写字母、数字与下划线）。
	Name string
	// DynamicKey 表示字段形如 name.key（如 tags.region），必须带键；为 false 时不得带键。
	DynamicKey bool
	// Type 是取值类型。
	Type FieldType
	// Ops 是允许的运算符。
	Ops []Op
	// Enum 是 TypeEnum 的取值。
	Enum []string
	// Prefix 允许 = 的前缀匹配（带引号字符串以未转义的 * 结尾，前缀至少 1 个字符）。
	Prefix bool
	// AllowAny 允许 : *（存在判断）；与 Ops 中的 OpHas 须同时设置。
	AllowAny bool
	// Unavailable 表示字段在文法上存在但当前不可用（rule=field_unavailable）。
	Unavailable bool
	// Collection 是 TypeUUID 资源名的集合段，如 devices、deviceGroups。
	Collection string
	// Validate 是可选的附加格式校验，在类型校验通过后调用（如 productKey 的字符集）；返回 false 时
	// rule=value_invalid。前缀匹配时 Value.Prefix 为 true、Text 为前缀。
	Validate func(Value) bool
}

// Schema 是可检索字段的白名单与上限。
type Schema struct {
	// Fields 是字段定义；同名字段按 DynamicKey 区分。
	Fields []Field
	// Limits 是上限；零值取包常量，只能收紧。
	Limits Limits
}

// Limits 是条件的上限；字段为 0 时取包常量（MaxFilterBytes、MaxComparisons、MaxDepth）。
type Limits struct{ MaxBytes, MaxComparisons, MaxDepth int }

// limits 返回生效的上限，并检查 Schema 本身的定义（调用方的编程错误，不是 *Error）。
func (s *Schema) limits() (Limits, error) {
	if s == nil {
		return Limits{}, errors.New("dsl: schema 为空")
	}
	lim := s.Limits
	for _, l := range []struct {
		v   *int
		def int
	}{{&lim.MaxBytes, MaxFilterBytes}, {&lim.MaxComparisons, MaxComparisons}, {&lim.MaxDepth, MaxDepth}} {
		switch {
		case *l.v == 0:
			*l.v = l.def
		case *l.v < 0 || *l.v > l.def:
			return Limits{}, fmt.Errorf("dsl: Limits 只能收紧到 1～%d，得到 %d", l.def, *l.v)
		}
	}
	for i := range s.Fields {
		f := &s.Fields[i]
		if err := f.check(); err != nil {
			return Limits{}, fmt.Errorf("dsl: 字段 %q：%w", f.Name, err)
		}
		same := func(g Field) bool { return g.Name == f.Name && g.DynamicKey == f.DynamicKey }
		if slices.ContainsFunc(s.Fields[:i], same) {
			return Limits{}, fmt.Errorf("dsl: 字段 %q（DynamicKey=%t）重复定义", f.Name, f.DynamicKey)
		}
	}
	return lim, nil
}

// check 检查字段定义能否被文法匹配到、且每个设置都会生效；不合法的定义会让用户只看到 syntax 或 unknown_field。
func (f *Field) check() error {
	switch {
	case !isName(f.Name):
		return errors.New("字段名须小写字母开头，只含小写字母、数字与下划线")
	case f.Type < TypeText || f.Type > TypeVersion:
		return fmt.Errorf("类型 %d 未定义", f.Type)
	case len(f.Ops) == 0:
		return errors.New("运算符列表 Ops 为空")
	case slices.ContainsFunc(f.Ops, func(op Op) bool { return op < OpEq || op > OpHas }):
		return errors.New("运算符列表 Ops 含未定义的运算符")
	case f.AllowAny != slices.Contains(f.Ops, OpHas):
		return errors.New("AllowAny 与 Ops 中的 OpHas 须同时设置")
	case f.Prefix && (f.Type != TypeText || !slices.Contains(f.Ops, OpEq)):
		return errors.New("前缀匹配 Prefix 只用于含 OpEq 的 TypeText 字段")
	case f.Type == TypeEnum && len(f.Enum) == 0:
		return errors.New("TypeEnum 的 Enum 为空")
	case slices.ContainsFunc(f.Enum, func(e string) bool { return !isBareWord(e) }):
		return errors.New("枚举取值 Enum 须为裸标识符（字母或下划线开头，只含字母、数字与下划线，≤ 256 字节）")
	}
	return nil
}

// isBareWord 判断 s 能否作为裸值写出：( letter | "_" ) { letter | digit | "_" }，不超过 MaxValueBytes。
func isBareWord(s string) bool {
	if s == "" || len(s) > MaxValueBytes || (!isLetter(s[0]) && s[0] != '_') {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isWordChar(s[i]) {
			return false
		}
	}
	return true
}

func (s *Schema) field(name string, dynamic bool) *Field {
	for i := range s.Fields {
		if f := &s.Fields[i]; f.Name == name && f.DynamicKey == dynamic {
			return f
		}
	}
	return nil
}

// check 按 Schema 校验一个比较：字段、可用性、运算符、取值。
func (s *Schema) check(c *Compare) *Error {
	f := s.field(c.Field, c.Key != "")
	if f == nil {
		return fail(c.pos, RuleUnknownField, "未知字段 %s", c.Field)
	}
	if f.Unavailable {
		return fail(c.pos, RuleFieldUnavailable, "字段 %s 当前不可用", c.Field)
	}
	if !slices.Contains(f.Ops, c.Op) {
		return fail(c.opPos, RuleOperatorNotAllowed, "字段 %s 不支持运算符 %s", c.Field, c.Op)
	}
	if msg := checkValue(f, c.Op, c.Value); msg != "" {
		return fail(c.valuePos, RuleValueInvalid, "字段 %s 的取值不合法：%s", c.Field, msg)
	}
	return nil
}

// checkValue 返回取值不合法的原因；合法时返回空串。
func checkValue(f *Field, op Op, v Value) string {
	if v.Kind == ValueAny {
		if op == OpHas && f.AllowAny {
			return ""
		}
		return "* 只能用于支持存在判断的字段的 :"
	}
	if op == OpHas {
		return ": 只接受 *"
	}
	if v.Prefix {
		if op != OpEq || !f.Prefix {
			return "该字段或运算符不支持前缀匹配"
		}
		if v.Text == "" {
			return "前缀至少 1 个字符"
		}
	}
	if msg := checkType(f, v); msg != "" {
		return msg
	}
	if f.Validate != nil && !f.Validate(v) {
		return "格式不符合字段要求"
	}
	return ""
}

// checkType 按字段类型校验取值的文法形式与格式。
func checkType(f *Field, v Value) string {
	switch f.Type {
	case TypeEnum:
		if v.Kind != ValueBare || !slices.Contains(f.Enum, v.Text) {
			return "须为不带引号的枚举名"
		}
	case TypeText:
		if v.Kind != ValueString {
			return "须带引号"
		}
	case TypeUUID:
		if v.Kind != ValueString || !validResourceName(f.Collection, v.Text) {
			return "须为带引号的资源名 " + f.Collection + "/<小写 UUID>"
		}
	case TypeTime:
		if v.Kind != ValueString || !validTime(v.Text) {
			return "须为带引号、带时区的 RFC 3339 时间"
		}
	case TypeVersion:
		if _, ok := parseVersion(v.Text); v.Kind != ValueString || !ok {
			return "须为带引号的版本串"
		}
	}
	return ""
}

func validResourceName(collection, s string) bool {
	if collection != "" {
		var ok bool
		if s, ok = strings.CutPrefix(s, collection+"/"); !ok {
			return false
		}
	}
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	}
	return true
}

// validTime 按 RFC 3339 第 5.6 节的 date-time 产生式严格校验：YYYY-MM-DDThh:mm:ss[.小数](Z|±hh:mm)。
// 与 RFC 的差异：T、Z 只接受大写（RFC 允许小写；只接受大写使规范形式唯一，且与 time.RFC3339 一致），
// 秒不接受闰秒 60（time.Parse 不支持）。结构与各字段范围通过后，再用 time.Parse 检查日期是否存在（如 02-30）。
// 不能直接用 time.Parse：它在快速路径失败后退回通用解析，会接受 1 位小时、逗号小数点与偏移小时 24。
func validTime(s string) bool {
	const head = len("2006-01-02T15:04:05")
	if len(s) <= head || !validDateTimeHead(s[:head]) || !validSecFracAndOffset(s[head:]) {
		return false
	}
	_, err := time.Parse(time.RFC3339, s)
	return err == nil
}

// validDateTimeHead 校验 YYYY-MM-DDThh:mm:ss 的分隔符与各字段范围。
func validDateTimeHead(s string) bool {
	if s[4] != '-' || s[7] != '-' || s[10] != 'T' || s[13] != ':' || s[16] != ':' {
		return false
	}
	for _, d := range [...]struct{ at, width, lo, hi int }{
		{0, 4, 0, 9999}, {5, 2, 1, 12}, {8, 2, 1, 31}, {11, 2, 0, 23}, {14, 2, 0, 59}, {17, 2, 0, 59},
	} {
		if !digitsIn(s[d.at:d.at+d.width], d.lo, d.hi) {
			return false
		}
	}
	return true
}

// validSecFracAndOffset 校验秒之后的部分：可选的 "." 加至少 1 位数字，再接 Z 或 ±hh:mm（hh 为 00～23）。
func validSecFracAndOffset(s string) bool {
	if s[0] == '.' {
		n := 1
		for n < len(s) && s[n] >= '0' && s[n] <= '9' {
			n++
		}
		if n == 1 {
			return false
		}
		s = s[n:]
	}
	if s == "Z" {
		return true
	}
	return len(s) == len("+08:00") && (s[0] == '+' || s[0] == '-') && s[3] == ':' &&
		digitsIn(s[1:3], 0, 23) && digitsIn(s[4:6], 0, 59)
}

// digitsIn 判断 s 全为 ASCII 数字且数值在 [lo, hi] 内。
func digitsIn(s string, lo, hi int) bool {
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
		n = n*10 + int(s[i]-'0')
	}
	return n >= lo && n <= hi
}
