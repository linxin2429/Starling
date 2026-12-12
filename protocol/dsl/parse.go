package dsl

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Filter 是解析并校验通过的条件。
type Filter struct {
	// Root 是表达式树的根。
	Root Expr
	// Comparisons 是比较个数。
	Comparisons int
}

// Parse 按文法解析 src，并按 Schema 校验字段、运算符与取值（枚举、UUID 资源名、RFC 3339、版本串，以及字段的
// Validate）。src 为空或只含空白时返回 nil Filter。条件不合法时返回 *Error：先报告文法与上限（按源码顺序），
// 再按源码顺序报告第一个不合法的比较，最后检查规范形式的字节数与层数（规范形式可能比源串更长、更深），
// 因此任何被接受的条件，其规范形式也被接受；上限同时作用于输入与其规范形式，规范形式在 AND、OR 混用处补的
// 括号计入层数。Schema 为 nil 或定义不合法时返回非 *Error 的错误：Limits 放宽或为负；字段名不符合 name 文法、
// 类型未定义、Ops 为空或含未定义的运算符、AllowAny 与 OpHas 不成对、Prefix 用于非 TypeText 或不含 OpEq 的字段、
// TypeEnum 的 Enum 为空或含不能写成裸值的取值、同名字段（DynamicKey 相同）重复。
func Parse(src string, s *Schema) (*Filter, error) {
	lim, err := s.limits()
	if err != nil {
		return nil, err
	}
	if len(src) > lim.MaxBytes {
		return nil, fail(0, RuleTooLong, "条件超过 %d 字节", lim.MaxBytes)
	}
	p := &parser{src: src, lim: lim}
	p.skipWS()
	if p.pos == len(src) {
		return nil, nil
	}
	root, perr := p.expression(0)
	if perr != nil {
		return nil, perr
	}
	p.skipWS()
	if p.pos != len(src) {
		return nil, p.syntax("期望 AND、OR、) 或结束")
	}
	var cerr *Error
	Walk(root, func(e Expr) bool {
		if c, ok := e.(*Compare); ok && cerr == nil {
			cerr = s.check(c)
		}
		return cerr == nil
	})
	if cerr != nil {
		return nil, cerr
	}
	if bad := tooDeep(root, 0, lim.MaxDepth); bad != nil {
		return nil, fail(bad.Pos(), RuleTooDeep, "规范形式的括号与 NOT 超过 %d 层", lim.MaxDepth)
	}
	f := &Filter{Root: root, Comparisons: p.comparisons}
	if n := len(f.String()); n > lim.MaxBytes {
		return nil, fail(0, RuleTooLong, "规范形式超过 %d 字节", lim.MaxBytes)
	}
	return f, nil
}

// parser 是递归下降解析器。嵌套层数在递归前检查，栈深不超过 Limits.MaxDepth 层。
type parser struct {
	src         string
	pos         int
	lim         Limits
	comparisons int
}

// expression = sequence { ws "AND" ws sequence }
func (p *parser) expression(depth int) (Expr, *Error) {
	left, err := p.sequence(depth)
	if err != nil {
		return nil, err
	}
	for {
		p.skipWS()
		if !p.keyword("AND") {
			return left, nil
		}
		right, err := p.sequence(depth)
		if err != nil {
			return nil, err
		}
		left = &And{Left: left, Right: right, pos: left.Pos()}
	}
}

// sequence = factor { ws "OR" ws factor }
func (p *parser) sequence(depth int) (Expr, *Error) {
	left, err := p.factor(depth)
	if err != nil {
		return nil, err
	}
	for {
		p.skipWS()
		if !p.keyword("OR") {
			return left, nil
		}
		right, err := p.factor(depth)
		if err != nil {
			return nil, err
		}
		left = &Or{Left: left, Right: right, pos: left.Pos()}
	}
}

// factor = [ "NOT" ws ] term
func (p *parser) factor(depth int) (Expr, *Error) {
	p.skipWS()
	start := p.pos
	if !p.keyword("NOT") {
		return p.term(depth)
	}
	if depth+1 > p.lim.MaxDepth {
		return nil, fail(start, RuleTooDeep, "括号与 NOT 超过 %d 层", p.lim.MaxDepth)
	}
	x, err := p.term(depth + 1)
	if err != nil {
		return nil, err
	}
	return &Not{X: x, pos: start}, nil
}

// term = "(" ws expression ws ")" | comparison
func (p *parser) term(depth int) (Expr, *Error) {
	p.skipWS()
	if p.peek() != '(' {
		return p.comparison()
	}
	if depth+1 > p.lim.MaxDepth {
		return nil, fail(p.pos, RuleTooDeep, "括号与 NOT 超过 %d 层", p.lim.MaxDepth)
	}
	p.pos++
	e, err := p.expression(depth + 1)
	if err != nil {
		return nil, err
	}
	p.skipWS()
	if p.peek() != ')' {
		return nil, p.syntax("期望 AND、OR 或 )")
	}
	p.pos++
	return e, nil
}

// comparison = field ws comparator ws value；field = name [ "." key ]
func (p *parser) comparison() (Expr, *Error) {
	start := p.pos
	name := p.word()
	if !isName(name) {
		p.pos = start
		return nil, p.syntax("期望字段名（小写字母开头，只含小写字母、数字与下划线）、( 或 NOT")
	}
	c := &Compare{Field: name, pos: start}
	if p.peek() == '.' {
		p.pos++
		keyStart := p.pos
		c.Key = p.word()
		if !isKey(c.Key) {
			p.pos = keyStart
			return nil, p.syntax("动态键须以字母或下划线开头，只含字母、数字与下划线，1～64 字节")
		}
	}
	p.comparisons++
	if p.comparisons > p.lim.MaxComparisons {
		return nil, fail(start, RuleTooManyComparisons, "比较超过 %d 个", p.lim.MaxComparisons)
	}
	p.skipWS()
	c.opPos = p.pos
	if c.Op = p.comparator(); c.Op == 0 {
		return nil, p.syntax("期望比较运算符 = != < <= > >= :")
	}
	p.skipWS()
	c.valuePos = p.pos
	v, err := p.value()
	if err != nil {
		return nil, err
	}
	if len(v.Text) > MaxValueBytes {
		return nil, fail(c.valuePos, RuleValueTooLong, "取值超过 %d 字节", MaxValueBytes)
	}
	c.Value = v
	return c, nil
}

func (p *parser) comparator() Op {
	rest := p.src[p.pos:]
	for _, op := range [...]Op{OpNe, OpLe, OpGe, OpEq, OpLt, OpGt, OpHas} { // 两字符的运算符先匹配
		if strings.HasPrefix(rest, op.String()) {
			p.pos += len(op.String())
			return op
		}
	}
	return 0
}

// value = string | bare；bare = ( letter | "_" | "*" ) { letter | digit | "_" }
func (p *parser) value() (Value, *Error) {
	switch c := p.peek(); {
	case c == '"':
		return p.str()
	case c == '*' || c == '_' || isLetter(c):
		start := p.pos
		p.pos++
		p.word()
		if text := p.src[start:p.pos]; text != "*" {
			return Value{Kind: ValueBare, Text: text}, nil
		}
		return Value{Kind: ValueAny}, nil
	default:
		return Value{}, p.syntax("期望取值：带引号的字符串、枚举名或 *（不支持数值字面量）")
	}
}

// str 解析带引号字符串：只允许 \"、\\、\* 三种转义；字符为不含控制字符的 UTF-8；以未转义的 * 结尾表示前缀。
func (p *parser) str() (Value, *Error) {
	start := p.pos
	p.pos++
	var b strings.Builder
	prefix := false
	for {
		if p.pos >= len(p.src) {
			return Value{}, fail(start, RuleSyntax, "字符串缺少结束引号")
		}
		switch c := p.src[p.pos]; c {
		case '"':
			p.pos++
			text := b.String()
			if prefix {
				text = text[:len(text)-1]
			}
			return Value{Kind: ValueString, Text: text, Prefix: prefix}, nil
		case '\\':
			if p.pos+1 >= len(p.src) || !strings.ContainsRune(`"\*`, rune(p.src[p.pos+1])) {
				return Value{}, p.syntax(`只支持 \"、\\、\* 三种转义`)
			}
			b.WriteByte(p.src[p.pos+1])
			p.pos += 2
			prefix = false
		case '*':
			b.WriteByte(c)
			p.pos++
			prefix = true
		default:
			r, size := utf8.DecodeRuneInString(p.src[p.pos:])
			if r == utf8.RuneError && size == 1 {
				return Value{}, p.syntax("字符串不是合法的 UTF-8")
			}
			if unicode.IsControl(r) {
				return Value{}, p.syntax("字符串不能含控制字符")
			}
			b.WriteString(p.src[p.pos : p.pos+size])
			p.pos += size
			prefix = false
		}
	}
}

// keyword 在当前位置是完整单词 kw 时消费它并返回 true。关键字只认大写，且必须是完整的单词：
// NOTx、STATE_ONLINEAND 都是普通单词。
func (p *parser) keyword(kw string) bool {
	start := p.pos
	if p.word() == kw {
		return true
	}
	p.pos = start
	return false
}

// word 消费并返回 [A-Za-z0-9_] 的最长连续串。
func (p *parser) word() string {
	start := p.pos
	for p.pos < len(p.src) && isWordChar(p.src[p.pos]) {
		p.pos++
	}
	return p.src[start:p.pos]
}

func (p *parser) skipWS() {
	for p.pos < len(p.src) && (p.src[p.pos] == ' ' || p.src[p.pos] == '\t') {
		p.pos++
	}
}

func (p *parser) peek() byte {
	if p.pos < len(p.src) {
		return p.src[p.pos]
	}
	return 0
}

func (p *parser) syntax(msg string) *Error { return &Error{Pos: p.pos, Rule: RuleSyntax, Message: msg} }

// isName：lower { lower | digit | "_" }
func isName(s string) bool {
	if s == "" || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if c := s[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// isKey：( letter | "_" ) { letter | digit | "_" }，1～64 字节（与标签键的规则相同）。
func isKey(s string) bool {
	return s != "" && len(s) <= 64 && (isLetter(s[0]) || s[0] == '_')
}

func isLetter(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }

func isWordChar(c byte) bool { return isLetter(c) || (c >= '0' && c <= '9') || c == '_' }
