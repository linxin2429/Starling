package dsl

import "strings"

// String 返回规范形式（device 设计第 5.5.6 节）：比较与 AND、OR 两侧各一个空格；字符串统一用双引号，只转义 "、\
// 与位于末尾的字面 *；AND 下的 OR、OR 下的 AND、NOT 下的复合表达式加括号，其余括号去掉（AND、OR 各自可结合）；
// NOT 下的 NOT 写作 NOT (NOT …)。规范形式是 Parse 的不动点。f 为 nil 时返回空串。
func (f *Filter) String() string {
	if f == nil || f.Root == nil {
		return ""
	}
	var b strings.Builder
	writeExpr(&b, f.Root)
	return b.String()
}

func writeExpr(b *strings.Builder, e Expr) {
	switch e := e.(type) {
	case *And:
		writeOperand(b, e.Left, isOr(e.Left))
		b.WriteString(" AND ")
		writeOperand(b, e.Right, isOr(e.Right))
	case *Or:
		writeOperand(b, e.Left, isAnd(e.Left))
		b.WriteString(" OR ")
		writeOperand(b, e.Right, isAnd(e.Right))
	case *Not:
		b.WriteString("NOT ")
		_, simple := e.X.(*Compare)
		writeOperand(b, e.X, !simple)
	case *Compare:
		b.WriteString(e.Field)
		if e.Key != "" {
			b.WriteByte('.')
			b.WriteString(e.Key)
		}
		b.WriteByte(' ')
		b.WriteString(e.Op.String())
		b.WriteByte(' ')
		writeValue(b, e.Value)
	}
}

func writeOperand(b *strings.Builder, e Expr, paren bool) {
	if paren {
		b.WriteByte('(')
	}
	writeExpr(b, e)
	if paren {
		b.WriteByte(')')
	}
}

func writeValue(b *strings.Builder, v Value) {
	switch v.Kind {
	case ValueAny:
		b.WriteByte('*')
	case ValueBare:
		b.WriteString(v.Text)
	default:
		b.WriteByte('"')
		for i := 0; i < len(v.Text); i++ {
			c := v.Text[i]
			if c == '"' || c == '\\' || (c == '*' && i == len(v.Text)-1) {
				b.WriteByte('\\')
			}
			b.WriteByte(c)
		}
		if v.Prefix {
			b.WriteByte('*')
		}
		b.WriteByte('"')
	}
}

// tooDeep 返回规范形式中第一个使括号与 NOT 的层数超过 limit 的节点；未超过时返回 nil。
func tooDeep(e Expr, depth, limit int) Expr {
	switch e := e.(type) {
	case *And:
		return tooDeepOperands(e.Left, e.Right, depth, limit, isOr)
	case *Or:
		return tooDeepOperands(e.Left, e.Right, depth, limit, isAnd)
	case *Not:
		depth++
		if _, simple := e.X.(*Compare); !simple {
			depth++
		}
		if depth > limit {
			return e
		}
		return tooDeep(e.X, depth, limit)
	}
	return nil
}

func tooDeepOperands(l, r Expr, depth, limit int, paren func(Expr) bool) Expr {
	for _, x := range [...]Expr{l, r} {
		d := depth
		if paren(x) {
			d++
			if d > limit {
				return x
			}
		}
		if bad := tooDeep(x, d, limit); bad != nil {
			return bad
		}
	}
	return nil
}

func isAnd(e Expr) bool { _, ok := e.(*And); return ok }

func isOr(e Expr) bool { _, ok := e.(*Or); return ok }
