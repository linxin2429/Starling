package dsl

import "strconv"

// Op 是比较运算符。
type Op int

// 比较运算符。
const (
	// OpEq 是 =（带引号字符串以未转义的 * 结尾时为前缀匹配）。
	OpEq Op = iota + 1
	// OpNe 是 !=。
	OpNe
	// OpLt 是 <。
	OpLt
	// OpLe 是 <=。
	OpLe
	// OpGt 是 >。
	OpGt
	// OpGe 是 >=。
	OpGe
	// OpHas 是 :（存在判断，只接受裸值 *）。
	OpHas
)

var opText = [...]string{OpEq: "=", OpNe: "!=", OpLt: "<", OpLe: "<=", OpGt: ">", OpGe: ">=", OpHas: ":"}

// String 返回运算符的文法写法，如 = 与 !=。
func (o Op) String() string {
	if o >= OpEq && o <= OpHas {
		return opText[o]
	}
	return "Op(" + strconv.Itoa(int(o)) + ")"
}

// ValueKind 是取值的文法形式。
type ValueKind int

// 取值的文法形式。
const (
	// ValueString 是带引号的字符串。
	ValueString ValueKind = iota + 1
	// ValueBare 是裸标识符，如枚举名 STATE_ONLINE。
	ValueBare
	// ValueAny 是裸值 *（只用于 :）。
	ValueAny
)

// Value 是比较的取值。
type Value struct {
	// Kind 是文法形式。
	Kind ValueKind
	// Text 是取值文本：字符串已去掉引号、转义与表示前缀匹配的末尾 *；ValueAny 为空。
	Text string
	// Prefix 表示带引号字符串以未转义的 * 结尾（前缀匹配，Text 为前缀本身）。
	Prefix bool
}

// Expr 是表达式节点：*And、*Or、*Not、*Compare。括号不产生节点。
type Expr interface {
	// Pos 返回节点在源串中的起始字节偏移。
	Pos() int
	expr()
}

// And 是 Left AND Right。
type And struct {
	Left, Right Expr
	pos         int
}

// Or 是 Left OR Right。
type Or struct {
	Left, Right Expr
	pos         int
}

// Not 是 NOT X。
type Not struct {
	X   Expr
	pos int
}

// Compare 是一个比较：Field[.Key] Op Value。
type Compare struct {
	// Field 是字段名，如 state、tags。
	Field string
	// Key 是动态键，如 tags.region 的 region；普通字段为空。
	Key string
	// Op 是运算符。
	Op Op
	// Value 是取值。
	Value Value

	pos, opPos, valuePos int
}

// Pos 返回左操作数的起始偏移。
func (e *And) Pos() int { return e.pos }

// Pos 返回左操作数的起始偏移。
func (e *Or) Pos() int { return e.pos }

// Pos 返回 NOT 关键字的偏移。
func (e *Not) Pos() int { return e.pos }

// Pos 返回字段名的偏移。
func (e *Compare) Pos() int { return e.pos }

func (*And) expr()     {}
func (*Or) expr()      {}
func (*Not) expr()     {}
func (*Compare) expr() {}

// Walk 前序遍历 e：先对节点调用 fn，fn 返回 true 时再按源码顺序遍历子节点（And、Or 先左后右）。
// 比较节点按源码顺序被访问。e 为 nil 时不调用 fn。
func Walk(e Expr, fn func(Expr) bool) {
	if e == nil || !fn(e) {
		return
	}
	switch e := e.(type) {
	case *And:
		Walk(e.Left, fn)
		Walk(e.Right, fn)
	case *Or:
		Walk(e.Left, fn)
		Walk(e.Right, fn)
	case *Not:
		Walk(e.X, fn)
	}
}
