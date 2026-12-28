package ruleengine

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

func (t Type) valid() bool {
	switch t {
	case Int, Double, Bool, Text, Enum, Date, Duration, Resource:
		return true
	default:
		return false
	}
}

func (f Field) accepts(v Value) bool {
	if !v.Valid() || f.Type != v.Type {
		return false
	}
	return f.Type != Enum || len(f.Members) == 0 || slices.Contains(f.Members, v.Int)
}

// Valid 判断值是否准确且唯一地表示所声明的标量。
func (v Value) Valid() bool {
	switch v.Type {
	case Double:
		return v.Int == 0 && !v.Bool && v.Text == "" && finite(v.Double)
	case Int, Date, Enum, Duration:
		return !v.Bool && v.Text == "" && v.Double == 0 && (v.Type != Duration || v.Int >= 0)
	case Bool:
		return v.Int == 0 && v.Double == 0 && v.Text == ""
	case Text, Resource:
		return v.validText()
	default:
		return false
	}
}

func (v Value) validText() bool {
	return v.Int == 0 && v.Double == 0 && !v.Bool && len(v.Text) <= 4096 &&
		utf8.ValidString(v.Text) && (v.Type != Resource || v.Text != "")
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// Scalar 返回可以进入无方法标量环境的精确原值，无值时返回 nil。
func (v Value) Scalar() any {
	switch v.Type {
	case Double:
		return v.Double
	case Int, Date, Enum, Duration:
		return v.Int
	case Text, Resource:
		return v.Text
	case Bool:
		return v.Bool
	default:
		return nil
	}
}

func (v Value) compare(w Value) int {
	switch v.Type {
	case Double:
		return cmp.Compare(v.Double, w.Double)
	case Text, Resource:
		return strings.Compare(v.Text, w.Text)
	case Bool:
		if v.Bool == w.Bool {
			return 0
		}
		if v.Bool {
			return 1
		}
		return -1
	default:
		return cmp.Compare(v.Int, w.Int)
	}
}

func (v Value) within(p Parameter) bool {
	return p.accepts(v) && (p.Min == nil || v.compare(*p.Min) >= 0) && (p.Max == nil || v.compare(*p.Max) <= 0) &&
		(len(p.Choices) == 0 || slices.Contains(p.Choices, v))
}

func validName(s string) bool {
	if s == "" || len(s) > 32 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

func validParameter(p Parameter) bool {
	if !validName(p.Key) || !p.Type.valid() || len(p.Choices) > 256 {
		return false
	}
	if p.Min != nil && !p.accepts(*p.Min) || p.Max != nil && !p.accepts(*p.Max) {
		return false
	}
	if p.Min != nil && p.Max != nil && p.Min.compare(*p.Max) > 0 {
		return false
	}
	seen := make(map[Value]bool, len(p.Choices))
	for _, v := range p.Choices {
		if !v.within(p) || seen[v] {
			return false
		}
		seen[v] = true
	}
	return p.Default == nil || p.Default.within(p)
}

// Bind 按设备、产品、模板默认值的顺序固定参数。出现未声明、无效或冲突项时不可发布。
func (p *Plan) Bind(product, device map[string]Value) (Parameters, []Diagnostic) {
	params := Parameters{Values: make(map[string]Value), Sources: make(map[string]string)}
	var ds []Diagnostic
	known := make(map[string]bool, len(p.def.Parameters))
	for i := range p.def.Parameters {
		spec := p.def.Parameters[i]
		known[spec.Key] = true
		v, source := resolve(spec, product, device)
		if source == "" && !spec.Required {
			continue
		}
		if source == "" || !v.within(spec) {
			ds = append(ds, Diagnostic{Path: "parameters." + spec.Key, Reason: "INVALID_PARAMETER"})
			continue
		}
		params.Values[spec.Key], params.Sources[spec.Key] = v, source
	}
	for _, layer := range []map[string]Value{product, device} {
		for key := range layer {
			if !known[key] {
				ds = append(ds, Diagnostic{Path: "parameters", Reason: "UNKNOWN_PARAMETER"})
			}
		}
	}
	if !parameterBudget(params.Values) {
		ds = append(ds, Diagnostic{Path: "parameters", Reason: "RULE_BUDGET_EXCEEDED"})
	}
	if p.window != nil && p.window.Kind == Hold && !p.exclusive(params.Values) {
		ds = append(ds, Diagnostic{NodeID: p.windowID, Path: "window.hold", Reason: "INVALID_HYSTERESIS"})
	}
	return params, sortedDiagnostics(ds)
}

func resolve(p Parameter, product, device map[string]Value) (Value, string) {
	if v, ok := device[p.Key]; ok {
		return v, "DEVICE"
	}
	if v, ok := product[p.Key]; ok {
		return v, "PRODUCT"
	}
	if p.Default != nil {
		return *p.Default, "DEFAULT"
	}
	return Value{}, ""
}

func sortedDiagnostics(ds []Diagnostic) []Diagnostic {
	slices.SortFunc(ds, func(a, b Diagnostic) int {
		return cmp.Or(strings.Compare(a.NodeID, b.NodeID), strings.Compare(a.Path, b.Path),
			cmp.Compare(a.Offset, b.Offset), strings.Compare(a.Reason, b.Reason))
	})
	if len(ds) > 50 {
		ds = ds[:50]
		ds[len(ds)-1].Truncated = true
	}
	return ds
}

// 仅接受可静态证明互斥的托管阈值，例如同一读数高于进入上界，低于退出下界。
func (p *Plan) exclusive(values map[string]Value) bool {
	a, b := p.expressions[p.window.Enter], p.expressions[p.window.Exit]
	x, ok := boundary(a, values)
	y, ok2 := boundary(b, values)
	if !ok || !ok2 || x.path != y.path || x.above == y.above {
		return !p.managed
	}
	if x.above {
		return x.limit.compare(y.limit) > 0
	}
	return x.limit.compare(y.limit) < 0
}

type threshold struct {
	path  string
	above bool
	limit Value
}

func boundary(e *expression, values map[string]Value) (threshold, bool) {
	if e == nil || !slices.Contains([]string{"<", "<=", ">", ">="}, e.op) {
		return threshold{}, false
	}
	left, right, above := e.left, e.right, e.op[0] == '>'
	if !strings.HasPrefix(left.slot, "obs.") {
		left, right, above = right, left, !above
	}
	if !strings.HasPrefix(left.slot, "obs.") {
		return threshold{}, false
	}
	v := right.literal
	if name, ok := strings.CutPrefix(right.slot, "params."); ok {
		v = values[name]
	}
	return threshold{left.slot, above, v}, v.Valid()
}
