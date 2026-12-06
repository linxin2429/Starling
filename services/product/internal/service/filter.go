package service

import (
	"strings"

	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// 过滤表达式的上限（防止异常输入占用资源）。
const (
	maxFilterConditions = 10
	maxFilterValueLen   = 256
)

// FilterField 描述一个可过滤字段。
type FilterField struct {
	// Prefix 为 true 时允许前缀匹配（字符串值以 * 结尾，如 code = "acme*"）。
	Prefix bool
	// Ordered 为 true 时允许 < <= > >=（时间、数值字段）。
	Ordered bool
}

// ParseFilter 解析 AIP-160 的子集：若干个「字段 运算符 值」以 AND（或空白）连接；运算符为 = != < <= > >=；
// 值为带双引号的字符串（支持 \" 与 \\ 转义）或不含空白与括号的裸值；字符串值以 * 结尾表示前缀匹配（只对 Prefix 字段、
// 只与 = 组合）。不支持 OR、NOT、括号与函数调用。字段必须在 fields 中登记，否则返回 INVALID_ARGUMENT（field.filter）。
func ParseFilter(s string, fields map[string]FilterField) ([]biz.FilterCondition, error) {
	p := &filterParser{src: s}
	var out []biz.FilterCondition
	for {
		p.skipSpace()
		if p.eof() {
			break
		}
		if len(out) > 0 && p.keyword("AND") {
			p.skipSpace()
		}
		cond, err := p.condition(fields)
		if err != nil {
			return nil, err
		}
		out = append(out, cond)
		if len(out) > maxFilterConditions {
			return nil, invalidFilter("条件过多")
		}
	}
	return out, nil
}

func invalidFilter(msg string) error { return biz.InvalidField("filter", msg) }

type filterParser struct {
	src string
	pos int
}

func (p *filterParser) eof() bool { return p.pos >= len(p.src) }

// isSpace 判断字节是否为 ASCII 空白。解析按字节进行，只把 ASCII 空白当作分隔符：多字节 UTF-8 字符的后续字节
// （如 Å 的 0x85、à 的 0xA0）按 rune 解释时是 Unicode 空白，不能据此切分，否则会截断字符得到非法的值。
func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

func (p *filterParser) skipSpace() {
	for !p.eof() && isSpace(p.src[p.pos]) {
		p.pos++
	}
}

// keyword 尝试读取独立的关键字（后面紧跟空白）。
func (p *filterParser) keyword(kw string) bool {
	rest := p.src[p.pos:]
	if len(rest) > len(kw) && rest[:len(kw)] == kw && isSpace(rest[len(kw)]) {
		p.pos += len(kw)
		return true
	}
	return false
}

func (p *filterParser) condition(fields map[string]FilterField) (biz.FilterCondition, error) {
	if p.keyword("OR") || p.keyword("NOT") || p.peek() == '(' || p.peek() == '-' {
		return biz.FilterCondition{}, invalidFilter("不支持 OR、NOT 与括号")
	}
	name := p.ident()
	spec, ok := fields[name]
	if name == "" || !ok {
		return biz.FilterCondition{}, invalidFilter("不支持按字段 " + name + " 过滤")
	}
	p.skipSpace()
	op, ok := p.operator()
	if !ok {
		return biz.FilterCondition{}, invalidFilter("字段 " + name + " 后缺少比较运算符")
	}
	if op != biz.OpEq && op != biz.OpNe && !spec.Ordered {
		return biz.FilterCondition{}, invalidFilter("字段 " + name + " 不支持大小比较")
	}
	p.skipSpace()
	value, err := p.value()
	if err != nil {
		return biz.FilterCondition{}, err
	}
	return withPrefix(biz.FilterCondition{Field: name, Op: op, Value: value}, spec)
}

// withPrefix 处理末尾的 * 通配：只对 Prefix 字段、只与 = 组合，且只能出现在末尾。
func withPrefix(cond biz.FilterCondition, spec FilterField) (biz.FilterCondition, error) {
	if !strings.HasSuffix(cond.Value, "*") {
		return cond, nil
	}
	if !spec.Prefix || cond.Op != biz.OpEq {
		return biz.FilterCondition{}, invalidFilter("字段 " + cond.Field + " 不支持通配")
	}
	cond.Value, cond.Prefix = strings.TrimSuffix(cond.Value, "*"), true
	if strings.Contains(cond.Value, "*") {
		return biz.FilterCondition{}, invalidFilter("通配符只能出现在末尾")
	}
	return cond, nil
}

func (p *filterParser) peek() byte {
	if p.eof() {
		return 0
	}
	return p.src[p.pos]
}

func (p *filterParser) ident() string {
	start := p.pos
	for !p.eof() {
		c := p.src[p.pos]
		if c >= 'a' && c <= 'z' || c == '_' || c == '.' || p.pos > start && c >= '0' && c <= '9' {
			p.pos++
			continue
		}
		break
	}
	return p.src[start:p.pos]
}

func (p *filterParser) operator() (biz.FilterOp, bool) {
	ops := []struct {
		text string
		op   biz.FilterOp
	}{
		{"!=", biz.OpNe}, {"<=", biz.OpLe}, {">=", biz.OpGe}, {"=", biz.OpEq}, {"<", biz.OpLt}, {">", biz.OpGt},
	}
	for _, o := range ops {
		if strings.HasPrefix(p.src[p.pos:], o.text) {
			p.pos += len(o.text)
			return o.op, true
		}
	}
	return 0, false
}

func (p *filterParser) value() (string, error) {
	if p.eof() {
		return "", invalidFilter("缺少比较值")
	}
	if p.src[p.pos] == '"' {
		return p.quoted()
	}
	return p.bare()
}

// quoted 读取带双引号的字符串（支持 \" 与 \\ 转义）。
func (p *filterParser) quoted() (string, error) {
	var b strings.Builder
	p.pos++
	for {
		if p.eof() {
			return "", invalidFilter("字符串缺少结束引号")
		}
		c := p.src[p.pos]
		p.pos++
		switch {
		case c == '"':
			return checkValue(b.String())
		case c == '\\' && !p.eof() && (p.src[p.pos] == '"' || p.src[p.pos] == '\\'):
			b.WriteByte(p.src[p.pos])
			p.pos++
		default:
			b.WriteByte(c)
		}
	}
}

// bare 读取不含空白、括号与引号的裸值。
func (p *filterParser) bare() (string, error) {
	var b strings.Builder
	for !p.eof() {
		c := p.src[p.pos]
		if isSpace(c) || c == '(' || c == ')' || c == '"' {
			break
		}
		b.WriteByte(c)
		p.pos++
	}
	if b.Len() == 0 {
		return "", invalidFilter("缺少比较值")
	}
	return checkValue(b.String())
}

func checkValue(v string) (string, error) {
	if len(v) > maxFilterValueLen {
		return "", invalidFilter("比较值过长")
	}
	return v, nil
}

// ParseOrderBy 解析 AIP-132 的 order_by：逗号分隔的「字段 [asc|desc]」；字段必须在 allowed 中（有索引支撑），
// 否则返回 INVALID_ARGUMENT（field.order_by）。
func ParseOrderBy(s string, allowed ...string) ([]biz.OrderField, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var out []biz.OrderField
	for _, part := range strings.Split(s, ",") {
		words := strings.Fields(part)
		if len(words) == 0 || len(words) > 2 {
			return nil, biz.InvalidField("order_by", "格式应为 字段 [asc|desc]")
		}
		f := biz.OrderField{Field: words[0]}
		if len(words) == 2 {
			switch strings.ToLower(words[1]) {
			case "asc":
			case "desc":
				f.Desc = true
			default:
				return nil, biz.InvalidField("order_by", "排序方向只能是 asc 或 desc")
			}
		}
		if !containsString(allowed, f.Field) {
			return nil, biz.InvalidField("order_by", "不支持按字段 "+f.Field+" 排序")
		}
		out = append(out, f)
	}
	return out, nil
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
