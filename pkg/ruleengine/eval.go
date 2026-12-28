package ruleengine

import (
	"cmp"
	"context"
	"strings"

	"github.com/expr-lang/expr/vm"
)

type outcome struct {
	value  Value
	truth  Truth
	reason string
	offset int
}

type scope struct {
	params map[string]Value
	values map[string]Reading
}

func known(v Value) outcome {
	result := outcome{truth: True, value: v}
	if v.Type == Bool && !v.Bool {
		result.truth = False
	}
	return result
}

func (e *expression) fieldValue(s scope) outcome {
	if e.slot == "" {
		return known(e.literal)
	}
	input := s.values[e.slot]
	if key, ok := strings.CutPrefix(e.slot, "params."); ok {
		input = Reading{Value: s.params[key], Unit: e.field.Unit}
	}
	switch {
	case input.Invalid:
		return outcome{truth: Invalid, reason: cmp.Or(input.Reason, "FIELD_TYPE"), offset: e.offset}
	case input.Value.Type == "" || input.Reason != "":
		return outcome{truth: Unknown, reason: cmp.Or(input.Reason, "MISSING_FIELD"), offset: e.offset}
	case !e.field.accepts(input.Value) || input.Unit != e.field.Unit:
		return outcome{truth: Invalid, reason: "FIELD_TYPE", offset: e.offset}
	default:
		return known(input.Value)
	}
}

func (e *expression) evaluate(ctx context.Context, s scope) outcome {
	if ctx.Err() != nil {
		return outcome{truth: Invalid, reason: "CANCELED"}
	}
	if e.left == nil {
		return e.fieldValue(s)
	}
	l := e.left.evaluate(ctx, s)
	switch e.op {
	case "!":
		if l.truth == Unknown || l.truth == Invalid {
			return l
		}
		return known(Value{Type: Bool, Bool: !l.value.Bool})
	case "&&", "||":
		return e.logical(ctx, s, l)
	}
	r := e.right.evaluate(ctx, s)
	if l.truth == Invalid {
		return l
	}
	if r.truth == Invalid {
		return r
	}
	if l.truth == Unknown {
		return l
	}
	if r.truth == Unknown {
		return r
	}
	return e.scalar(l.value, r.value)
}

func (e *expression) logical(ctx context.Context, s scope, l outcome) outcome {
	// 与的决定值为假，或的决定值为真。左侧未知时右侧仍可能取得决定值。
	decisive := False
	if e.op == "||" {
		decisive = True
	}
	if l.truth == Invalid || l.truth == decisive {
		return l
	}
	r := e.right.evaluate(ctx, s)
	if l.truth == Unknown && r.truth != decisive && r.truth != Invalid {
		return l
	}
	return r
}

func (e *expression) scalar(l, r Value) outcome {
	if e.op == "/" && r.Double == 0 {
		return outcome{truth: Invalid, reason: "DIVIDE_BY_ZERO", offset: e.offset}
	}
	// VM 只执行两个已验证的标量操作数。每一步先检查有限性，再传给父节点。
	machine := vm.VM{MemoryBudget: 4096}
	v, err := machine.Run(e.program, map[string]any{"x": l.Scalar(), "y": r.Scalar()})
	if err != nil {
		return outcome{truth: Invalid, reason: "VM_ERROR", offset: e.offset}
	}
	switch n := v.(type) {
	case bool:
		return known(Value{Type: Bool, Bool: n})
	case float64:
		if !finite(n) {
			return outcome{truth: Invalid, reason: "NON_FINITE", offset: e.offset}
		}
		return known(Value{Type: Double, Double: n})
	default:
		return outcome{truth: Invalid, reason: "VM_TYPE", offset: e.offset}
	}
}

func (d *Decision) record(nid, path string, v outcome) {
	d.Trace = append(d.Trace, Trace{NodeID: nid, Path: path, Truth: v.truth, Reason: v.reason})
	if v.truth == Invalid || v.truth == Unknown {
		d.Diagnostics = append(d.Diagnostics, Diagnostic{NodeID: nid, Path: path, Reason: v.reason, Offset: v.offset})
	}
}
