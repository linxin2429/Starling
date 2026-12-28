package ruleengine

import "strings"

func parameterBudget(values map[string]Value) bool {
	n := 0
	for key, v := range values {
		n += len(key) + len(v.Text) + 32
	}
	return n <= maxProjection
}

func (p *Plan) prepare(f *Frame) bool {
	if f.Params.Values != nil {
		return p.acceptsParameters(f.Params.Values)
	}
	var ds []Diagnostic
	f.Params, ds = p.Bind(nil, nil)
	return len(ds) == 0
}

// 重新载入的参数和旧游标与发布时受到相同的白名单及迟滞检查，不能绕过有效参数的类型约束。
func (p *Plan) acceptsParameters(values map[string]Value) bool {
	if len(values) > len(p.def.Parameters) || !parameterBudget(values) {
		return false
	}
	count := 0
	for i := range p.def.Parameters {
		item := &p.def.Parameters[i]
		v, exists := values[item.Key]
		if !exists {
			if item.Required || item.Default != nil {
				return false
			}
			continue
		}
		if !v.within(*item) {
			return false
		}
		count++
	}
	return count == len(values) && (p.window == nil || p.window.Kind != Hold || p.exclusive(values))
}

// 同一共享输入和同一输出别名只计一次，兄弟分支各自持有的中间投影要合在一起计量。
func (x *evaluation) bounded(current map[string]Reading) bool {
	seen := make(map[string]bool)
	size := 0
	add := func(values map[string]Reading) {
		for key := range values {
			if seen[key] || strings.HasPrefix(key, "obs.") {
				continue
			}
			value := values[key]
			size += len(key) + len(value.Value.Text) + len(value.Unit) + len(value.Reason) + 32
			seen[key] = true
		}
	}
	add(current)
	for path := range x.current.Pending {
		add(x.current.Pending[path].Values)
	}
	for id := range x.current.Joins {
		add(x.current.Joins[id].Values)
	}
	if size > maxProjection {
		x.failure = ErrBudget
		return false
	}
	return true
}
