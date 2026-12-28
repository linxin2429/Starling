package ruleengine

import (
	"strings"
	"unicode/utf8"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/conf"
	"github.com/expr-lang/expr/file"
	"github.com/expr-lang/expr/parser"
	"github.com/expr-lang/expr/parser/lexer"
)

const (
	maxExpression = 2048
	maxTree       = 256
	maxDepth      = 16
)

type checker struct {
	slots  map[string]Field
	nodes  int
	reason string
	offset int
}

func lexicallySafe(src string) bool {
	if src == "" || len(src) > maxExpression || !utf8.ValidString(src) {
		return false
	}
	tokens, err := lexer.Lex(file.NewSource(src))
	if err != nil || len(tokens) > 2*maxTree {
		return false
	}
	return validTokens(tokens)
}

func validTokens(tokens []lexer.Token) bool {
	depth := 0
	for _, token := range tokens {
		switch token.Kind {
		case lexer.Bracket:
			switch token.Value {
			case "(":
				depth++
			case ")":
				depth--
			default:
				return false
			}
			if depth < 0 || depth > maxDepth {
				return false
			}
		case lexer.Operator:
			if !token.Is(lexer.Operator, ".", "+", "-", "*", "/", "==", "!=", "<", "<=", ">", ">=",
				"&&", "||", "!", "and", "or", "not") {
				return false
			}
		case lexer.Identifier, lexer.Number, lexer.String, lexer.EOF:
		default:
			return false
		}
	}
	return depth == 0
}

func checkExpression(src string, slots map[string]Field) (*expression, int, Diagnostic) {
	if !lexicallySafe(src) {
		return nil, 0, Diagnostic{Reason: "EXPRESSION_SYNTAX"}
	}
	cfg := conf.CreateNew()
	cfg.MaxNodes = maxTree
	tree, err := parser.ParseWithConfig(src, cfg)
	if err != nil || tree == nil || tree.Node == nil {
		return nil, 0, Diagnostic{Reason: "EXPRESSION_SYNTAX"}
	}
	c := checker{slots: slots}
	e := c.build(tree.Node, 1)
	if c.reason != "" {
		return nil, c.nodes, Diagnostic{Reason: c.reason, Offset: c.offset}
	}
	return e, c.nodes, Diagnostic{}
}

func (c *checker) fail(e *expression, reason string) *expression {
	if c.reason == "" {
		c.reason, c.offset = reason, e.offset
	}
	return e
}

func (c *checker) build(node ast.Node, depth int) *expression {
	e := &expression{offset: node.Location().From}
	c.nodes++
	if depth > maxDepth || c.nodes > maxTree {
		return c.fail(e, "EXPRESSION_BUDGET")
	}
	switch n := node.(type) {
	case *ast.MemberNode:
		return c.lookup(e, n)
	case *ast.IntegerNode:
		e.literal = Value{Type: Int, Int: int64(n.Value)}
	case *ast.FloatNode:
		e.literal = Value{Type: Double, Double: n.Value}
	case *ast.StringNode:
		e.literal = Value{Type: Text, Text: n.Value}
	case *ast.BoolNode:
		e.literal = Value{Type: Bool, Bool: n.Value}
	case *ast.UnaryNode:
		e.left = c.build(n.Node, depth+1)
		return c.unary(e, n.Operator)
	case *ast.BinaryNode:
		e.left, e.right = c.build(n.Left, depth+1), c.build(n.Right, depth+1)
		if c.reason != "" {
			return e
		}
		return c.binary(e, n.Operator)
	default:
		return c.fail(e, "EXPRESSION_FORBIDDEN")
	}
	if !e.literal.Valid() {
		return c.fail(e, "INVALID_LITERAL")
	}
	e.field.Type = e.literal.Type
	return e
}

// 不接受动态下标、方法和可选链。属性只通过经宿主投影的别名解析。
func member(n *ast.MemberNode) string {
	suffix := ""
	for range 3 {
		property, ok := n.Property.(*ast.StringNode)
		if !ok || n.Optional || n.Method || !validName(property.Value) {
			return ""
		}
		suffix = "." + property.Value + suffix
		switch parent := n.Node.(type) {
		case *ast.IdentifierNode:
			return parent.Value + suffix
		case *ast.MemberNode:
			n = parent
		default:
			return ""
		}
	}
	return ""
}

func (c *checker) unary(e *expression, op string) *expression {
	if (op == "!" || op == "not") && e.left.field.Type == Bool {
		e.op, e.field = "!", Field{Type: Bool}
		return e
	}
	v := e.left.literal
	if (op == "-" || op == "+") && (v.Type == Int || v.Type == Double) {
		if op == "-" {
			v.Int, v.Double = -v.Int, -v.Double
		}
		e.literal, e.field, e.left = v, Field{Type: v.Type}, nil
		return e
	}
	return c.fail(e, "EXPRESSION_TYPE")
}

func (c *checker) binary(e *expression, op string) *expression {
	e.op = op
	switch op {
	case "&&", "and", "||", "or":
		if e.left.field.Type != Bool || e.right.field.Type != Bool {
			return c.fail(e, "EXPRESSION_TYPE")
		}
		if op == "and" {
			e.op = "&&"
		}
		if op == "or" {
			e.op = "||"
		}
		e.field.Type = Bool
		return e
	case "==", "!=", "<", "<=", ">", ">=":
		if !comparableFields(e) {
			return c.fail(e, "EXPRESSION_TYPE")
		}
		e.field.Type = Bool
	case "+", "-", "*", "/":
		if !arithmetic(e) {
			return c.fail(e, "EXPRESSION_TYPE")
		}
	default:
		return c.fail(e, "EXPRESSION_FORBIDDEN")
	}
	if !e.compileScalar() {
		return c.fail(e, "EXPRESSION_COMPILE")
	}
	return e
}

// 只有能精确表示的小整数常量可以适配声明的浮点槽，绝不把 int64 槽隐式转成 double。
func (e *expression) coerce(f Field) {
	if e.literal.Type != Int {
		return
	}
	n := e.literal.Int
	if f.Type == Double && n >= -(1<<53) && n <= 1<<53 {
		e.literal, e.field.Type = Value{Type: Double, Double: float64(n)}, Double
	}
	if f.Type == Enum || f.Type == Date || f.Type == Duration {
		v := Value{Type: f.Type, Int: n}
		if f.accepts(v) {
			e.literal, e.field.Type = v, f.Type
		}
	}
}

func comparableFields(e *expression) bool {
	l, r := e.left, e.right
	l.coerce(r.field)
	r.coerce(l.field)
	if l.field.Type != r.field.Type || l.field.Type == Resource {
		return false
	}
	if l.literal.Type != "" {
		l.field.Unit = r.field.Unit
	}
	if r.literal.Type != "" {
		r.field.Unit = l.field.Unit
	}
	if l.field.Unit != r.field.Unit {
		return false
	}
	if e.op == "==" || e.op == "!=" {
		return true
	}
	return l.field.Type != Text && l.field.Type != Bool && l.field.Type != Enum
}

func arithmetic(e *expression) bool {
	l, r := e.left, e.right
	l.coerce(r.field)
	r.coerce(l.field)
	if l.field.Type != Double || r.field.Type != Double {
		return false
	}
	e.field = l.field
	switch e.op {
	case "+", "-":
		return l.field.Unit == r.field.Unit
	case "*":
		if l.field.Unit == "" {
			e.field = r.field
		}
		return l.field.Unit == "" || r.field.Unit == ""
	case "/":
		return r.field.Unit == ""
	default:
		return false
	}
}

func (e *expression) compileScalar() bool {
	left, right := Value{Type: e.left.field.Type}, Value{Type: e.right.field.Type}
	env := map[string]any{"x": left.Scalar(), "y": right.Scalar()}
	opts := []expr.Option{expr.Env(env), expr.DisableAllBuiltins(), expr.Optimize(false), expr.MaxNodes(maxTree)}
	if e.field.Type == Bool {
		opts = append(opts, expr.AsBool())
	} else {
		opts = append(opts, expr.AsFloat64())
	}
	opts = append(opts, expr.WarnOnAny())
	program, err := expr.Compile("(x "+e.op+" y)", opts...)
	if err != nil {
		return false
	}
	e.program = program
	return true
}

func (e *expression) visit(fn func(string)) {
	if e == nil {
		return
	}
	if e.slot != "" {
		fn(e.slot)
	}
	e.left.visit(fn)
	e.right.visit(fn)
}

func (c *checker) lookup(e *expression, n *ast.MemberNode) *expression {
	e.slot = member(n)
	e.field = c.slots[e.slot]
	c.nodes += strings.Count(e.slot, ".") * 2
	if e.slot == "" || !e.field.Type.valid() || c.nodes > maxTree {
		return c.fail(e, "UNDECLARED_FIELD")
	}
	return e
}
